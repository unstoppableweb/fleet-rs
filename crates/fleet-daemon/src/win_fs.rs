//! Handle-based Windows owner-only protected DACLs, private files/directories,
//! and verified handle rename/unlink operations for `fleetd`.

use std::ffi::{OsStr, OsString, c_void};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::mem::{MaybeUninit, align_of, offset_of, size_of};
use std::os::windows::ffi::OsStringExt as _;
use std::os::windows::io::{
    AsHandle as _, AsRawHandle as _, BorrowedHandle, FromRawHandle as _, OwnedHandle,
};
use std::path::Path;
use std::ptr::{self, null_mut};

use fleet_core::win_fs::{
    ChainedError, ChildDisposition, ChildKind, DELETE, DIR_READ_ACCESS, FILE_ATTRIBUTE_DIRECTORY,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_GENERIC_READ, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES,
    FileIdentity, READ_CONTROL, SHARE_ALL, SHARE_NO_DELETE, SHARE_READ, SYNCHRONIZE, StableFileId,
    delete_handle, delete_handle_on_error, dir_is_empty, file_identity,
    open_child_metadata_allow_reparse, open_child_no_follow, open_child_no_follow_raw,
    open_child_no_follow_sd, open_child_no_follow_sd_async, open_dir_walk_pinned_no_follow,
    open_parent_and_leaf_no_follow, rename_handle_to, reopen_dir_handle_no_follow,
    retry_sharing_until, retry_sharing_with, walk_existing_prefix_pinned_no_follow_with,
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

#[derive(Debug)]
struct StepError(&'static str, io::Error, bool);

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.2 {
            f.write_str(self.0)
        } else {
            write!(f, "{}: {}", self.0, self.1)
        }
    }
}

impl std::error::Error for StepError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.1)
    }
}

fn with_step(step: &'static str, source: io::Error) -> io::Error {
    io::Error::new(source.kind(), StepError(step, source, false))
}

fn retryable_publish_os_error(err: &io::Error) -> Option<i32> {
    err.raw_os_error().or_else(|| {
        err.get_ref()
            .and_then(|r| r.downcast_ref::<StepError>())
            .filter(|s| matches!(s.0, "pin existing target" | "move existing target"))
            .and_then(|s| s.1.raw_os_error())
    })
}

fn exhausted_retry_error(e: io::Error) -> io::Error {
    let (k, mut step) = (e.kind(), "publish rename");
    let src = if let Some(s) = e.get_ref().and_then(|r| r.downcast_ref::<StepError>()) {
        step = s.0;
        e.into_inner()
            .and_then(|b| b.downcast::<StepError>().ok())
            .map_or_else(|| io::Error::new(k, step), |s| s.1)
    } else {
        e
    };
    let msg = match step {
        "pin existing target" => "pin existing target: target busy after retries",
        "move existing target" => "move existing target: target busy after retries",
        _ => "publish rename: target busy after retries",
    };
    io::Error::new(k, StepError(msg, src, true))
}

fn chain_err(
    kind: ErrorKind,
    label: String,
    primary: io::Error,
    cleanup: Option<io::Error>,
) -> io::Error {
    let message = match &cleanup {
        Some(ce) => format!("{primary} ({label}: {ce})"),
        None => label,
    };
    ChainedError::into_io_error(kind, message, primary, cleanup)
}

fn open_child_attrs_allow_reparse(dir: &File, name: &OsStr) -> io::Result<File> {
    open_child_no_follow_raw(
        dir,
        name,
        (
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Any,
        ),
    )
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

fn open_current_token() -> io::Result<OwnedHandle> {
    let mut raw: wf::HANDLE = null_mut();
    // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle.
    if unsafe { wth::OpenProcessToken(wth::GetCurrentProcess(), ws::TOKEN_QUERY, &raw mut raw) }
        == 0
        || raw.is_null()
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded with an owned handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw.cast()) })
}

struct UserSid(Vec<usize>);

impl UserSid {
    fn from_current_token(class: ws::TOKEN_INFORMATION_CLASS, min: usize) -> io::Result<Self> {
        let tok = open_current_token()?;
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

fn current_token_is_elevated() -> io::Result<bool> {
    let tok = open_current_token()?;
    let (mut elev, mut got) = (MaybeUninit::<ws::TOKEN_ELEVATION>::zeroed(), 0u32);
    let len = u32::try_from(size_of::<ws::TOKEN_ELEVATION>()).unwrap_or(0);
    let (h, p) = (tok.as_raw_handle().cast(), elev.as_mut_ptr().cast());
    // SAFETY: `h` has `TOKEN_QUERY` and `elev` is writable storage for `TOKEN_ELEVATION`.
    let ok = unsafe { ws::GetTokenInformation(h, ws::TokenElevation, p, len, &raw mut got) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if usize::try_from(got).unwrap_or(0) < size_of::<ws::TOKEN_ELEVATION>() {
        return Err(io::Error::other("short TOKEN_ELEVATION"));
    }
    // SAFETY: `GetTokenInformation` succeeded and initialized `TOKEN_ELEVATION`.
    Ok(unsafe { elev.assume_init() }.TokenIsElevated != 0)
}

/// Builds a self-relative security descriptor pinning explicit owner and protected DACL.
///
/// # Errors
/// Returns an OS error if the current user SID or SDDL conversion fails.
pub(crate) fn owner_only_sd(is_dir: bool) -> io::Result<OwnerOnlySd> {
    OwnerOnlySd::for_user_ace(if is_dir { "A;OICI;FA" } else { "A;;FA" })
}

#[cfg(test)]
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
    let h = handle.as_raw_handle().cast();
    // SAFETY: `h` has `WRITE_DAC` and `sd` is a valid self-relative security descriptor;
    // `SetKernelObjectSecurity` updates only this handle's DACL without walking descendants.
    let ok = unsafe { ws::SetKernelObjectSecurity(h, ws::DACL_SECURITY_INFORMATION, sd) };
    (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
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

#[derive(Clone, Copy)]
struct CallerToken {
    user: ws::PSID,
    owner: ws::PSID,
    is_elevated: bool,
}

fn verify_owner_sid(owner: ws::PSID, caller: CallerToken, strict: bool) -> io::Result<ws::PSID> {
    if owner.is_null() {
        return Err(denied("missing owner SID"));
    }
    // SAFETY: All three SID pointers remain valid for the duration of the call.
    let ok = unsafe {
        ws::EqualSid(owner, caller.user) != 0
            || (!strict
                && caller.is_elevated
                && ws::EqualSid(caller.owner, caller.user) == 0
                && ws::EqualSid(owner, caller.owner) != 0)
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

fn verify_safe_to_tighten(dacl: *mut ws::ACL, user: ws::PSID) -> io::Result<bool> {
    if dacl.is_null() {
        return Err(denied("null DACL grants untrusted access"));
    }
    let mut has_foreign = false;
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
        if !trusted && mask != 0 {
            has_foreign = true;
        }
    }
    Ok(has_foreign)
}

fn verify_private_sd(
    sd: ws::PSECURITY_DESCRIPTOR,
    owner: ws::PSID,
    dacl: *mut ws::ACL,
    caller: CallerToken,
    is_dir: bool,
    strict: bool,
) -> io::Result<()> {
    let verified_owner = verify_owner_sid(owner, caller, strict)?;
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
        // SAFETY: `sid` is validated within ACE bounds; `caller.user` and `verified_owner` are valid.
        let (is_user, is_owner) = unsafe {
            let u = ws::EqualSid(sid, caller.user) != 0;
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
    caller: CallerToken,
) -> io::Result<()> {
    let (mut owner, mut def) = (null_mut::<c_void>(), 0i32);
    // SAFETY: `sd` is a valid self-relative security descriptor.
    if unsafe { ws::GetSecurityDescriptorOwner(sd, &raw mut owner, &raw mut def) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let dacl = dacl_ptr(sd)?;
    verify_private_sd(sd, owner, dacl, caller, is_dir, strict)
}

fn verify_strict_owner_sid(owner: ws::PSID) -> io::Result<()> {
    let user = current_user_sid()?;
    let caller = CallerToken {
        user: user.psid(),
        owner: user.psid(),
        is_elevated: false,
    };
    verify_owner_sid(owner, caller, true).map(|_| ())
}

fn verify_private_secinfo(
    (sd, osid, dacl): (ws::PSECURITY_DESCRIPTOR, ws::PSID, *mut ws::ACL),
    is_dir: bool,
    strict: bool,
) -> io::Result<()> {
    let (user, owner) = (current_user_sid()?, current_owner_sid()?);
    let is_elevated = if strict {
        false
    } else {
        current_token_is_elevated()?
    };
    let caller = CallerToken {
        user: user.psid(),
        owner: owner.psid(),
        is_elevated,
    };
    verify_private_sd(sd, osid, dacl, caller, is_dir, strict)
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
    if strict && !is_dir && id.links != 1 {
        return Err(denied("private file must have a single link"));
    }
    let _ = id.stable_id()?;
    let (sd, osid, dacl, _guard) = query_security(file)?;
    verify_private_secinfo((sd, osid, dacl), is_dir, strict)
}

/// Opens an existing private directory read-only without following reparse points. Never mutates.
///
/// # Errors
/// Fails if any component is a reparse point, missing, or fails strict privacy checks.
pub fn open_existing_private_dir(path: &Path) -> io::Result<File> {
    let pinned = open_dir_walk_pinned_no_follow(path)?;
    let (h, expected) = (pinned.dir(), file_identity(pinned.dir())?.stable_id()?);
    verify_private_handle(h, true, true)?;
    let dir = reopen_dir_handle_no_follow(h, DIR_READ_ACCESS, SHARE_ALL)?;
    if file_identity(&dir)?.stable_id()? != expected {
        return Err(denied("directory changed during open"));
    }
    drop(pinned);
    Ok(dir)
}

/// Opens an existing private child directory read-only relative to `parent`. Never mutates.
///
/// # Errors
/// Fails if missing, a reparse point, not a directory, or fails strict privacy checks.
pub fn open_existing_private_child_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    let (a, s, o, d) = (
        DIR_READ_ACCESS,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::Directory,
    );
    let dir = open_child_no_follow(parent, name, a, s, o, d)?;
    verify_private_handle(&dir, true, true)?;
    Ok(dir)
}

#[cfg(test)]
type RetryHook = Box<dyn FnMut(usize)>;
#[cfg(test)]
type PostRenameBackHook = Box<dyn FnOnce()>;
#[cfg(test)]
thread_local! {
    static RETRY_HOOK: std::cell::RefCell<Option<RetryHook>> =
        const { std::cell::RefCell::new(None) };
    static FAIL_HANDOFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_STAGE_IO: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static FAIL_OW_LOCKED_SEC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_RESTORE_DACL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_AFTER_FILE_ASIDE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static POST_RENAME_BACK: std::cell::RefCell<Option<PostRenameBackHook>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_PUBLISH_RENAME: std::cell::RefCell<Option<PostRenameBackHook>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_TIGHTEN_DACL: std::cell::RefCell<Option<PostRenameBackHook>> =
        const { std::cell::RefCell::new(None) };
    static MOVE_ORIG_OWNER: std::cell::Cell<ws::PSID> = const { std::cell::Cell::new(null_mut()) };
}

#[cfg(test)]
pub(crate) fn set_after_publish_rename_hook(hook: Option<PostRenameBackHook>) {
    AFTER_PUBLISH_RENAME.with(|h| {
        *h.borrow_mut() = hook;
    });
}

fn notify_retry(attempt: usize) {
    #[cfg(test)]
    RETRY_HOOK.with(|h| {
        if let Some(f) = h.borrow_mut().as_mut() {
            f(attempt);
        }
    });
    #[cfg(not(test))]
    let _ = attempt;
}

fn retry_sharing<T>(op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    retry_sharing_with(op, notify_retry)
}

struct DaclRollbackGuard<'a>(&'a File, ws::PSECURITY_DESCRIPTOR, bool);

impl DaclRollbackGuard<'_> {
    fn commit(mut self) {
        self.2 = false;
    }

    fn rollback_with(mut self, err: io::Error) -> io::Error {
        self.2 = false;
        match apply_protected_dacl(self.0.as_handle(), self.1) {
            Ok(()) => err,
            Err(r) => chain_err(err.kind(), "ACL rollback failed".into(), err, Some(r)),
        }
    }
}

impl Drop for DaclRollbackGuard<'_> {
    fn drop(&mut self) {
        if self.2
            && let Err(err) = apply_protected_dacl(self.0.as_handle(), self.1)
        {
            tracing::error!(error = %err, "failed to restore directory DACL during rollback");
        }
    }
}

fn create_private_child_dir_checked(
    parent: &File,
    name: &OsStr,
    allow_tighten: bool,
    verify_new: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    reject_reserved_prefix(name)?;
    create_private_child_dir_inner(parent, name, allow_tighten, verify_new)
}

fn create_private_child_dir_inner(
    parent: &File,
    name: &OsStr,
    allow_tighten: bool,
    verify_new: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    let (sd, a, s) = (owner_only_sd(true)?, DIR_READ_ACCESS, SHARE_ALL);
    let (oe, cr, d) = (
        ChildDisposition::OpenExisting,
        ChildDisposition::CreateNew,
        ChildKind::Directory,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 security descriptor alive for the call.
    match unsafe {
        open_child_no_follow_sd(parent, name, a | DELETE, 0, cr, d, sd.raw_descriptor())
    } {
        Ok(dir) => {
            let initial = match file_identity(&dir)
                .and_then(|id| id.stable_id())
                .and_then(|id| verify_new(&dir).map(|()| id))
            {
                Ok(id) => id,
                Err(err) => return Err(delete_handle_on_error(&dir, err)),
            };
            let reopen = || {
                #[cfg(test)]
                if FAIL_HANDOFF.with(|f| f.replace(false)) {
                    return Err(io::Error::other("handoff reopen failed"));
                }
                reopen_dir_handle_no_follow(&dir, FILE_READ_ATTRIBUTES | SYNCHRONIZE, s)
            };
            let meta = reopen().and_then(|m| {
                (file_identity(&m)?.stable_id()? == initial)
                    .then_some(m)
                    .ok_or_else(|| denied("directory id changed"))
            })?;
            drop(dir);
            #[cfg(test)]
            notify_retry(0);
            let share = if allow_tighten { s } else { SHARE_NO_DELETE };
            let ro = retry_sharing(|| open_child_no_follow(parent, name, a, share, oe, d))?;
            if file_identity(&ro)?.stable_id()? != initial {
                return Err(denied("directory changed after creation"));
            }
            verify_private_handle(&ro, true, true)?;
            drop(meta);
            return Ok(ro);
        }
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
        Err(err) => return Err(err),
    }
    if !allow_tighten {
        let ro = retry_sharing(|| open_child_no_follow(parent, name, a, SHARE_NO_DELETE, oe, d))?;
        verify_private_handle(&ro, true, true)?;
        return Ok(ro);
    }
    let ro = retry_sharing(|| open_child_no_follow(parent, name, a, s, oe, d))?;
    let initial = file_identity(&ro)?.stable_id()?;
    if verify_private_handle(&ro, true, true).is_ok() {
        return Ok(ro);
    }
    let user = current_user_sid()?;
    let strict_caller = CallerToken {
        user: user.psid(),
        owner: user.psid(),
        is_elevated: false,
    };
    let (_, ro_owner, ro_dacl, g1) = query_security(&ro)?;
    let _ = verify_owner_sid(ro_owner, strict_caller, true)?;
    let ro_foreign = verify_safe_to_tighten(ro_dacl, user.psid())?;
    if ro_foreign && !dir_is_empty(&ro)? {
        return Err(denied("existing non-empty directory grants foreign access"));
    }
    drop((g1, ro));

    let dl = std::time::Instant::now() + std::time::Duration::from_millis(250);
    let open_rw = || open_child_no_follow(parent, name, wfs::WRITE_DAC | a, 0, oe, d);
    let rw = retry_sharing_until(dl, open_rw, notify_retry)?;
    if file_identity(&rw)?.stable_id()? != initial {
        return Err(denied("directory changed before ACL update"));
    }
    let (rw_sd, rw_owner, rw_dacl, g2) = query_security(&rw)?;
    let _ = verify_owner_sid(rw_owner, strict_caller, true)?;
    let rw_foreign = verify_safe_to_tighten(rw_dacl, user.psid())?;
    if rw_foreign && !dir_is_empty(&rw)? {
        return Err(denied("existing non-empty directory grants foreign access"));
    }
    apply_protected_dacl(rw.as_handle(), sd.raw_descriptor())?;
    // Reapplies the saved descriptor on drop until verification completes and commit runs.
    let guard = DaclRollbackGuard(&rw, rw_sd, true);
    #[cfg(test)]
    if let Some(f) = AFTER_TIGHTEN_DACL.with(|h| h.borrow_mut().take()) {
        f();
    }
    let post = (|| -> io::Result<File> {
        if rw_foreign && !dir_is_empty(&rw)? {
            return Err(denied("directory became non-empty during ACL update"));
        }
        verify_private_handle(&rw, true, true)?;
        if file_identity(&rw)?.stable_id()? != initial {
            return Err(denied("directory changed during ACL update"));
        }
        let final_ro =
            reopen_dir_handle_no_follow(&rw, FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE, s)?;
        verify_private_handle(&final_ro, true, true)?;
        if file_identity(&final_ro)?.stable_id()? != initial {
            return Err(denied("directory id changed"));
        }
        #[cfg(test)]
        if FAIL_HANDOFF.with(|f| f.replace(false)) {
            return Err(io::Error::other("post-update check failed"));
        }
        Ok(final_ro)
    })();
    let final_ro = match post {
        Ok(final_ro) => final_ro,
        Err(err) => return Err(guard.rollback_with(err)),
    };
    guard.commit();
    drop((g2, rw));
    let listed = retry_sharing(|| reopen_dir_handle_no_follow(&final_ro, a, s))?;
    verify_private_handle(&listed, true, true)?;
    if file_identity(&listed)?.stable_id()? != initial {
        return Err(denied("directory id changed"));
    }
    Ok(listed)
}

pub(crate) fn create_private_intermediate_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    create_private_child_dir_checked(parent, name, false, |d| {
        verify_private_handle(d, true, true)
    })
}

/// Creates a private child directory relative to `parent`, or verifies/tightens an existing one.
///
/// # Errors
/// Fails on reparse points, foreign ownership, identity change during ACL update, or OS errors.
pub fn create_private_child_dir(parent: &File, name: &OsStr) -> io::Result<File> {
    create_private_child_dir_checked(parent, name, true, |d| verify_private_handle(d, true, true))
}

pub(crate) fn dir_sharing_err(path: &Path, e: io::Error) -> io::Error {
    if e.raw_os_error() == Some(32) {
        io::Error::other(format!(
            "directory '{}' is in use by another process",
            path.display()
        ))
    } else {
        e
    }
}

// A directory that passed its own verification is kept when a later step fails; cleanup
// applies only to a new directory that fails its own exclusive verification.
fn create_private_dir_with(
    path: &Path,
    leaf_op: impl FnOnce(&File, &OsStr) -> io::Result<File>,
) -> io::Result<File> {
    let (mut pinned, tail) = walk_existing_prefix_pinned_no_follow_with(path, notify_retry)?;
    for comp in &tail {
        reject_reserved_prefix(comp)?;
    }
    let Some((leaf, intermediates)) = tail.split_last() else {
        return Err(io::Error::new(ErrorKind::InvalidInput, "path has no leaf"));
    };
    for comp in intermediates {
        let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
        pinned.push(create_private_intermediate_dir(parent, comp)?);
    }
    let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
    leaf_op(parent, leaf).map_err(|e| dir_sharing_err(path, e))
}

/// Walks existing ancestors without following reparse points and creates each missing
/// intermediate directory and the leaf with a verified protected owner-only DACL.
/// A directory that passed its own verification is kept when a later step fails; cleanup
/// applies only to a new directory that fails its own exclusive verification.
///
/// # Errors
/// Fails on reparse points, foreign ownership, invalid paths, or OS errors.
pub fn create_private_dir(path: &Path) -> io::Result<File> {
    create_private_dir_with(path, create_private_child_dir)
}

/// Creates a private leaf directory without creating missing parents or tightening an existing
/// directory; if the leaf already exists, verifies strict privacy without mutating its DACL.
pub(crate) fn create_private_dir_no_tighten(path: &Path) -> io::Result<File> {
    let (pinned, tail) = walk_existing_prefix_pinned_no_follow_with(path, notify_retry)?;
    let [leaf] = tail.as_slice() else {
        return Err(io::Error::from(ErrorKind::NotFound));
    };
    let parent = pinned.last().ok_or_else(|| io::Error::other("no parent"))?;
    create_private_child_dir_checked(parent, leaf, false, |d| {
        verify_private_handle(d, true, true)
    })
}

fn create_private_file_new_in_checked(
    dir: &File,
    name: &OsStr,
    verify: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    reject_reserved_prefix(name)?;
    let (sd, a, s, c, f) = (
        owner_only_sd(false)?,
        PRIVATE_FILE_ACCESS,
        SHARE_ALL,
        ChildDisposition::CreateNew,
        ChildKind::File,
    );
    // SAFETY: `sd.raw_descriptor()` is a valid Win32 security descriptor alive for the call.
    let file = unsafe { open_child_no_follow_sd(dir, name, a, s, c, f, sd.raw_descriptor()) }?;
    if let Err(err) = verify(&file) {
        return Err(delete_handle_on_error(&file, err));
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
    let file = create_private_file_new_in(parent.dir(), &leaf)?;
    drop(parent);
    Ok(file)
}

#[repr(C)]
struct Overlapped([usize; 2], u32, u32, wf::HANDLE);
#[repr(C)]
struct OplockIn(u16, u16, u32, u32);

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CancelIoEx(h: wf::HANDLE, ov: *const Overlapped) -> i32;
    fn DeviceIoControl(
        h: wf::HANDLE,
        c: u32,
        ib: *const c_void,
        il: u32,
        ob: *mut c_void,
        ol: u32,
        r: *mut u32,
        ov: *mut Overlapped,
    ) -> i32;
    fn GetOverlappedResult(h: wf::HANDLE, ov: *const Overlapped, n: *mut u32, wait: i32) -> i32;
    fn WriteFile(h: wf::HANDLE, b: *const u8, n: u32, w: *mut u32, ov: *mut Overlapped) -> i32;
}

fn ov_event(off: u64) -> io::Result<(OwnedHandle, Overlapped)> {
    // SAFETY: Creating a local unnamed manual-reset non-signaled Win32 event.
    let raw = unsafe { wth::CreateEventW(ptr::null(), 1, 0, ptr::null()) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateEventW` returned an owned non-null event handle.
    let ev = unsafe { OwnedHandle::from_raw_handle(raw.cast()) };
    let lo = u32::try_from(off & u64::from(u32::MAX)).unwrap_or(0);
    Ok((
        ev,
        Overlapped([0; 2], lo, u32::try_from(off >> 32).unwrap_or(0), raw),
    ))
}

const OPLOCK_REAP_TIMEOUT_MS: u32 = 5_000;

#[derive(Clone, Copy)]
struct OplockCancel(u32, u32, (i32, u32), Option<(i32, u32)>, u32, u32, i32, u32);

fn push_chained_err(
    primary: &mut Option<io::Error>,
    cleanup: &mut Option<io::Error>,
    err: io::Error,
) {
    if primary.is_none() {
        *primary = Some(err);
    } else if let Some(prev) = cleanup.take() {
        let msg = format!("{prev}; {err}");
        *cleanup = Some(ChainedError::into_io_error(
            prev.kind(),
            msg,
            prev,
            Some(err),
        ));
    } else {
        *cleanup = Some(err);
    }
}

fn check_oplock_cancel(
    OplockCancel(ws, we, c1, c2, rw, rwe, go, ge): OplockCancel,
) -> io::Result<()> {
    let mut parts: Vec<String> = Vec::new();
    let mut primary: Option<io::Error> = None;
    let mut cleanup: Option<io::Error> = None;
    let mut broken = false;
    let signaled = ws == wf::WAIT_OBJECT_0;
    match ws {
        wf::WAIT_TIMEOUT | wf::WAIT_OBJECT_0 => {}
        wf::WAIT_FAILED => {
            let e = os_err(we);
            parts.push(format!("oplock wait failed: {e}"));
            push_chained_err(&mut primary, &mut cleanup, e);
        }
        other => {
            parts.push(format!("oplock wait status={other}"));
            push_chained_err(
                &mut primary,
                &mut cleanup,
                io::Error::other(format!("oplock wait status={other}")),
            );
        }
    }
    let mut c1_not_found = false;
    let mut cancel_ok = c1.0 != 0;
    let mut c1_secondary: Option<io::Error> = None;
    if c1.0 == 0 {
        if c1.1 == wf::ERROR_NOT_FOUND {
            c1_not_found = true;
        } else {
            let e1 = os_err(c1.1);
            match c2 {
                Some((0, e2_code)) if e2_code == wf::ERROR_NOT_FOUND => {
                    c1_not_found = true;
                    let e2 = os_err(e2_code);
                    parts.push(format!(
                        "oplock cancel failed: targeted={e1}; fallback={e2}"
                    ));
                    push_chained_err(&mut primary, &mut cleanup, e1);
                    c1_secondary = Some(e2);
                }
                Some((0, e2_code)) => {
                    let e2 = os_err(e2_code);
                    parts.push(format!(
                        "oplock cancel failed: targeted={e1}; fallback={e2}"
                    ));
                    push_chained_err(&mut primary, &mut cleanup, e2);
                    c1_secondary = Some(e1);
                }
                Some(_) => {
                    cancel_ok = true;
                    parts.push(format!("oplock cancel: targeted={e1}; fallback=ok"));
                    push_chained_err(&mut primary, &mut cleanup, e1);
                }
                None => {
                    parts.push(format!("oplock cancel failed: targeted={e1}"));
                    push_chained_err(&mut primary, &mut cleanup, e1);
                }
            }
        }
    }
    match rw {
        wf::WAIT_OBJECT_0 => {
            if go != 0 {
                broken = true;
                parts.insert(0, "oplock broken".to_owned());
            } else if ge != wf::ERROR_OPERATION_ABORTED {
                let e = os_err(ge);
                parts.push(format!("oplock overlapped result failed: {e}"));
                push_chained_err(&mut primary, &mut cleanup, e);
            } else if signaled {
                let e = os_err(ge);
                parts.push(format!("oplock signaled before abort: {e}"));
                push_chained_err(&mut primary, &mut cleanup, e);
            } else if c1_not_found {
                let e = os_err(ge);
                parts.push(format!("oplock aborted before cancel: {e}"));
                push_chained_err(&mut primary, &mut cleanup, e);
            } else if !cancel_ok {
                let e = os_err(ge);
                parts.push(format!("oplock aborted after cancel failed: {e}"));
                push_chained_err(&mut primary, &mut cleanup, e);
            } else if ws != wf::WAIT_TIMEOUT {
                let e = os_err(ge);
                parts.push(format!("oplock aborted after wait error: {e}"));
                push_chained_err(&mut primary, &mut cleanup, e);
            }
        }
        wf::WAIT_FAILED => {
            if signaled {
                parts.push("oplock event signaled".to_owned());
            }
            let e = os_err(rwe);
            parts.push(format!("oplock reap wait failed: {e}"));
            push_chained_err(&mut primary, &mut cleanup, e);
        }
        wf::WAIT_TIMEOUT => {
            if signaled {
                parts.push("oplock event signaled".to_owned());
            }
            parts.push("oplock reap timed out".to_owned());
            push_chained_err(
                &mut primary,
                &mut cleanup,
                io::Error::from(ErrorKind::TimedOut),
            );
        }
        other => {
            if signaled {
                parts.push("oplock event signaled".to_owned());
            }
            parts.push(format!("oplock reap wait status={other}"));
            push_chained_err(
                &mut primary,
                &mut cleanup,
                io::Error::other(format!("oplock reap wait status={other}")),
            );
        }
    }
    if let Some(e1) = c1_secondary {
        push_chained_err(&mut primary, &mut cleanup, e1);
    }
    if broken {
        let msg = parts.join("; ");
        return Err(match primary {
            Some(src) => {
                ChainedError::into_io_error(ErrorKind::PermissionDenied, msg, src, cleanup)
            }
            None => io::Error::new(ErrorKind::PermissionDenied, msg),
        });
    }
    if let Some(src) = primary {
        return Err(ChainedError::into_io_error(
            src.kind(),
            parts.join("; "),
            src,
            cleanup,
        ));
    }
    Ok(())
}

fn cancel_reap_raw(
    fh: wf::HANDLE,
    ev: wf::HANDLE,
    ov: *const Overlapped,
    mut wait_ev: impl FnMut(wf::HANDLE, u32) -> (u32, u32),
    mut cancel_io: impl FnMut(wf::HANDLE, *const Overlapped) -> (i32, u32),
    mut ov_res: impl FnMut(wf::HANDLE, *const Overlapped) -> (i32, u32),
) -> (OplockCancel, bool) {
    let (ws, we) = wait_ev(ev, 0);
    let (co1, ce1) = cancel_io(fh, ov);
    let c2 = (co1 == 0 && ce1 != wf::ERROR_NOT_FOUND).then(|| cancel_io(fh, null_mut()));
    let (rw, rwe) = wait_ev(ev, OPLOCK_REAP_TIMEOUT_MS);
    let (go, ge, done) = if rw == wf::WAIT_OBJECT_0 {
        let (go, ge) = ov_res(fh, ov);
        (go, ge, true)
    } else {
        (0, 0, false)
    };
    (OplockCancel(ws, we, (co1, ce1), c2, rw, rwe, go, ge), done)
}

#[repr(C)]
struct OplockState {
    ov: Overlapped,
    out: [u32; 6],
}

struct Oplock<'a> {
    h: BorrowedHandle<'a>,
    ev: OwnedHandle,
    state: *mut OplockState,
    armed: bool,
}

impl<'a> Oplock<'a> {
    fn arm(file: &'a File) -> io::Result<Self> {
        let ((ev, ov0), req) = (ov_event(0)?, OplockIn(1, 12, 7, 1));
        let state = Box::into_raw(Box::new(OplockState {
            ov: ov0,
            out: [0u32; 6],
        }));
        let h = file.as_raw_handle().cast();
        // SAFETY: `state` comes from `Box::into_raw`; `addr_of_mut!` avoids creating `&mut`
        // while the kernel IRP may access `ov`/`out`, and `h` is an async file handle.
        let (ok, err) = unsafe {
            let ov = ptr::addr_of_mut!((*state).ov);
            let out = ptr::addr_of_mut!((*state).out).cast();
            let r = DeviceIoControl(
                h,
                0x0009_0240,
                (&raw const req).cast(),
                12,
                out,
                24,
                null_mut(),
                ov,
            );
            (r, wf::GetLastError())
        };
        if ok != 0 || err != wf::ERROR_IO_PENDING {
            // SAFETY: `DeviceIoControl` finished synchronously or failed; no IRP holds `state`.
            unsafe { drop(Box::from_raw(state)) };
            return Err(if ok != 0 {
                io::Error::other("oplock arm completed synchronously")
            } else {
                with_step("oplock arm failed", os_err(err))
            });
        }
        Ok(Self {
            h: file.as_handle(),
            ev,
            state,
            armed: true,
        })
    }
    fn event(&self) -> wf::HANDLE {
        self.ev.as_raw_handle().cast()
    }
    fn cancel_reap(&mut self) -> OplockCancel {
        let (fh, ev, state) = (
            self.h.as_raw_handle().cast(),
            self.ev.as_raw_handle().cast(),
            self.state,
        );
        self.armed = false;
        self.state = null_mut();
        let mut nb = 0u32;
        // SAFETY: `fh`/`ev` stay valid via `BorrowedHandle`/`OwnedHandle`; `state` is non-null
        // while `armed` was true and `ov` uses `addr_of_mut!` without creating `&mut`.
        let (res, done) = unsafe {
            let ov = ptr::addr_of_mut!((*state).ov);
            cancel_reap_raw(
                fh,
                ev,
                ov,
                |h, ms| {
                    let r = wth::WaitForSingleObject(h, ms);
                    (
                        r,
                        if r == wf::WAIT_FAILED {
                            wf::GetLastError()
                        } else {
                            0
                        },
                    )
                },
                |h, p| {
                    let r = CancelIoEx(h, p);
                    (r, if r == 0 { wf::GetLastError() } else { 0 })
                },
                |h, p| {
                    let r = GetOverlappedResult(h, p, &raw mut nb, 0);
                    (r, if r == 0 { wf::GetLastError() } else { 0 })
                },
            )
        };
        if done {
            // SAFETY: IRP completion or abort wait finished; no kernel pointer to `state` remains.
            unsafe { drop(Box::from_raw(state)) };
        }
        // On a reap timeout or reap wait error, `state` stays allocated (one `OplockState` per
        // timeout); pending kernel I/O can still write to its `OVERLAPPED` buffer on later
        // completion.
        res
    }
    fn release(mut self) -> io::Result<()> {
        check_oplock_cancel(self.cancel_reap())
    }
}

impl Drop for Oplock<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Err(err) = check_oplock_cancel(self.cancel_reap())
        {
            tracing::warn!(error = %err, "oplock cleanup failed on drop");
        }
    }
}

fn release_oplock_err(op: Oplock<'_>, err: io::Error) -> io::Error {
    match op.release() {
        Ok(()) => err,
        Err(oe) => chain_err(
            err.kind(),
            "oplock release failed".to_owned(),
            err,
            Some(oe),
        ),
    }
}

fn verify_ow_locked_identity(
    file: &File,
    is_dir: bool,
    known_id: &mut Option<StableFileId>,
) -> io::Result<StableFileId> {
    let id = file_identity(file)?;
    let sid = id.stable_id();
    if let Ok(v) = sid {
        *known_id = Some(v);
    }
    if id.is_reparse_point() || id.is_dir() != is_dir || (!is_dir && id.links != 1) {
        return Err(denied("locked entry failed identity check"));
    }
    sid
}

fn verify_ow_locked_security(file: &File, expected_mask: u32) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_OW_LOCKED_SEC.with(|f| f.replace(false)) {
        return Err(denied("injected locked security failure"));
    }
    let (user, (sd, osid, dacl, _g)) = (current_user_sid()?, query_security(file)?);
    let (mut ctrl, mut rev) = (0u16, 0u32);
    if osid.is_null()
        || sd.is_null()
        || dacl.is_null()
        // SAFETY: `osid` and `user.psid()` remain valid inside `_g` and `user`.
        || unsafe { ws::EqualSid(osid, user.psid()) == 0 }
    {
        return Err(denied("locked entry owner or DACL invalid"));
    }
    // SAFETY: `sd` is a valid security descriptor inside `_g`.
    if unsafe { ws::GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if (ctrl & ws::SE_DACL_PROTECTED) == 0 || acl_ace_count(dacl)? != 1 {
        return Err(denied("locked entry DACL must be protected with one ACE"));
    }
    let Some((fl, mask, sid)) = read_allowed_ace(dacl, 0, false)? else {
        return Err(denied("missing locked ACE"));
    };
    if fl != 0
        || mask != expected_mask
        // SAFETY: `sid` was validated by `IsValidSid` inside `read_allowed_ace`.
        || unsafe { ws::IsWellKnownSid(sid, ws::WinCreatorOwnerRightsSid) == 0 }
    {
        return Err(denied("locked entry ACE mismatch"));
    }
    Ok(())
}

fn verify_ow_locked_handle(file: &File, is_dir: bool, expected_mask: u32) -> io::Result<()> {
    let mut ignored = None;
    let _ = verify_ow_locked_identity(file, is_dir, &mut ignored)?;
    verify_ow_locked_security(file, expected_mask)
}

fn open_private_child_in_dir(dir: &File, leaf: &str, access: u32) -> io::Result<Option<File>> {
    let (s, oe, any) = (
        SHARE_NO_DELETE,
        ChildDisposition::OpenExisting,
        ChildKind::Any,
    );
    let f = match retry_sharing(|| open_child_no_follow(dir, OsStr::new(leaf), access, s, oe, any))
    {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) if e.kind() == ErrorKind::IsADirectory => return Err(denied("path is a directory")),
        Err(e) => return Err(e),
    };
    verify_private_handle(&f, false, true)?;
    Ok(Some(f))
}

pub(crate) fn read_private_child_in_dir(
    dir: &File,
    leaf: &str,
) -> io::Result<Option<(StableFileId, Vec<u8>)>> {
    let Some(f) = open_private_child_in_dir(dir, leaf, FILE_GENERIC_READ | READ_CONTROL)? else {
        return Ok(None);
    };
    let id = file_identity(&f)?.stable_id()?;
    let mut buf = Vec::new();
    io::Read::read_to_end(&mut &f, &mut buf)?;
    Ok(Some((id, buf)))
}

pub(crate) fn delete_private_child_in_dir(
    dir: &File,
    leaf: &str,
    expected_id: StableFileId,
) -> io::Result<()> {
    let a = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let Some(h) = open_private_child_in_dir(dir, leaf, a)? else {
        return Ok(());
    };
    if file_identity(&h)?.stable_id()? != expected_id {
        return Err(denied("file id mismatch before unlink"));
    }
    delete_handle(&h)
}

pub(crate) fn is_reserved_prefix(name: &OsStr) -> bool {
    let b = name.as_encoded_bytes();
    [b".fleet-stage-".as_slice(), b".fleet-move-"]
        .into_iter()
        .any(|p| b.get(..p.len()).is_some_and(|s| s.eq_ignore_ascii_case(p)))
        || b.get(..20)
            .is_some_and(|s| s.eq_ignore_ascii_case(b".fleet-delete-vault-"))
}

pub(crate) fn check_existing_leaf(requested: &OsStr, actual: &OsStr) -> io::Result<()> {
    reject_reserved_prefix(actual)?;
    if !fleet_core::win_fs::path_eq_ci(Path::new(requested), Path::new(actual)) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "short filename alias",
        ));
    }
    Ok(())
}

pub(crate) fn long_leaf_name_from_handle(file: &File) -> io::Result<OsString> {
    let mut buf = vec![0u16; 512];
    loop {
        let cap = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `file` is valid and `buf` is writable for `cap` UTF-16 code units.
        let n = unsafe {
            wfs::GetFinalPathNameByHandleW(
                file.as_raw_handle().cast(),
                buf.as_mut_ptr(),
                cap,
                wfs::VOLUME_NAME_NONE | wfs::FILE_NAME_NORMALIZED,
            )
        };
        if n == 0 {
            return Err(io::Error::last_os_error());
        }
        let n_usize = usize::try_from(n).unwrap_or(usize::MAX);
        if n_usize >= buf.len() {
            if n_usize > 32_768 {
                return Err(io::Error::other("normalized file name too long"));
            }
            buf.resize(n_usize.saturating_add(1), 0);
            continue;
        }
        let wide = &buf[..n_usize];
        let leaf = wide
            .rsplit(|&u| u == u16::from(b'\\') || u == u16::from(b'/'))
            .next()
            .unwrap_or(wide);
        return Ok(OsString::from_wide(leaf));
    }
}

pub(crate) fn reject_existing_reserved_alias(dir: &File, name: &OsStr) -> io::Result<()> {
    match open_child_attrs_allow_reparse(dir, name) {
        Ok(existing) => {
            let long_leaf = long_leaf_name_from_handle(&existing)?;
            check_existing_leaf(name, &long_leaf)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn reject_reserved_prefix(name: &OsStr) -> io::Result<()> {
    (!is_reserved_prefix(name))
        .then_some(())
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "reserved prefix"))
}

#[derive(Debug)]
enum StagedIoError {
    Os(i32),
    Custom(ErrorKind, String),
}

impl StagedIoError {
    fn from_io(err: &io::Error) -> Self {
        match err.raw_os_error() {
            Some(code) => Self::Os(code),
            None => Self::Custom(err.kind(), err.to_string()),
        }
    }

    fn to_io(&self) -> io::Error {
        match self {
            Self::Os(code) => io::Error::from_raw_os_error(*code),
            Self::Custom(kind, msg) => io::Error::new(*kind, msg.clone()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VaultSizeClass {
    Standard,
    StandardJson,
    OAuth,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplaceMode {
    CreateOnly,
    Any,
    VaultRecoverable(VaultSizeClass),
    OnlyId(StableFileId),
}

impl From<bool> for ReplaceMode {
    fn from(replace: bool) -> Self {
        if replace { Self::Any } else { Self::CreateOnly }
    }
}

/// Opaque staged private file carrying `O:{sid}D:P(A;;FR;;;OW)` until published via rename.
#[derive(Debug)]
pub struct StagedPrivateFile {
    file: File,
    offset: u64,
    published: bool,
    failed: Option<StagedIoError>,
    synced: bool,
    temp_source: Option<(StableFileId, String)>,
}

impl StagedPrivateFile {
    fn create_in_with(
        dir: &File,
        name: &OsStr,
        before_oplock: impl FnOnce(&File) -> io::Result<()>,
        before_lock: impl FnOnce(wf::HANDLE) -> io::Result<()>,
        lock_dacl: impl FnOnce(BorrowedHandle<'_>, ws::PSECURITY_DESCRIPTOR) -> io::Result<()>,
    ) -> io::Result<Self> {
        verify_private_handle(dir, true, true)?;
        let (i_sd, l_sd) = (
            OwnerOnlySd::from_dacl_body("")?,
            OwnerOnlySd::from_dacl_body("(A;;FR;;;OW)")?,
        );
        let sp = (
            PRIVATE_FILE_ACCESS | wfs::WRITE_DAC,
            0,
            ChildDisposition::CreateNew,
            ChildKind::File,
        );
        // SAFETY: `i_sd` owns a valid Win32 security descriptor alive for the call.
        let file = unsafe { open_child_no_follow_sd_async(dir, name, sp, i_sd.raw_descriptor()) }?;
        let locked = (|| {
            before_oplock(&file)?;
            let op = Oplock::arm(&file)?;
            if let Err(err) = before_lock(op.event())
                .and_then(|()| lock_dacl(file.as_handle(), l_sd.raw_descriptor()))
            {
                return Err(release_oplock_err(op, err));
            }
            op.release()?;
            verify_ow_locked_handle(&file, false, FILE_GENERIC_READ)
        })();
        if let Err(err) = locked {
            return Err(delete_handle_on_error(&file, err));
        }
        Ok(Self {
            file,
            offset: 0,
            published: false,
            failed: None,
            synced: false,
            temp_source: None,
        })
    }
    /// Creates a new staged private file inside `dir` with `O:{sid}D:P(A;;FR;;;OW)`.
    /// Rejects reserved `.fleet-stage-` and `.fleet-move-` prefixes case-insensitively.
    pub fn create_in(dir: &File, name: &OsStr) -> io::Result<Self> {
        reject_reserved_prefix(name)?;
        Self::create_in_with(dir, name, |_| Ok(()), |_| Ok(()), apply_protected_dacl)
    }
    /// Creates a new staged private file inside `dir` under an internal `.fleet-stage-*` name.
    pub fn create_temp_in(dir: &File) -> io::Result<Self> {
        let name = format!(".fleet-stage-{:032x}", rand::random::<u128>());
        let mut staged = Self::create_in_with(
            dir,
            OsStr::new(&name),
            |_| Ok(()),
            |_| Ok(()),
            apply_protected_dacl,
        )?;
        staged.temp_source = Some((file_identity(dir)?.stable_id()?, name));
        Ok(staged)
    }
    /// Deletes the staged file handle without publishing it.
    pub fn abort(mut self) -> io::Result<()> {
        self.published = true;
        delete_handle(&self.file).map_err(|del_err| match self.prior_io_err() {
            Some(primary) => chain_err(
                primary.kind(),
                "abort delete failed".to_owned(),
                primary,
                Some(del_err),
            ),
            None => del_err,
        })
    }
    fn fail_io(&mut self, err: io::Error) -> io::Error {
        self.failed = Some(StagedIoError::from_io(&err));
        err
    }
    fn prior_io_err(&self) -> Option<io::Error> {
        self.failed.as_ref().map(|e| {
            let source = e.to_io();
            let kind = match source.kind() {
                ErrorKind::Interrupted => ErrorKind::Other,
                other => other,
            };
            let err = StepError("staged file write or sync failed", source, false);
            io::Error::new(kind, err)
        })
    }
    fn sync_file(&self) -> io::Result<()> {
        #[cfg(test)]
        {
            let code = FAIL_STAGE_IO.with(|f| f.replace(0));
            if code != 0 {
                return Err(os_err(code));
            }
        }
        self.file.sync_all()
    }
    /// Flushes staged file data and metadata to disk.
    pub fn sync_all(&mut self) -> io::Result<()> {
        if let Some(err) = self.prior_io_err() {
            return Err(err);
        }
        self.sync_file().map_err(|e| self.fail_io(e))?;
        self.synced = true;
        Ok(())
    }
    fn publish_into_with(
        self,
        dst: &File,
        name: &OsStr,
        replace: impl Into<ReplaceMode>,
        before_rename: impl FnOnce() -> io::Result<()>,
        after_restore: impl FnOnce(&File, wf::HANDLE) -> io::Result<()>,
    ) -> io::Result<()> {
        self.publish_into_inner(
            dst,
            name,
            replace.into(),
            false,
            before_rename,
            after_restore,
        )
    }

    fn publish_reserved_create_only(self, dst: &File, name: &OsStr) -> io::Result<()> {
        self.publish_into_inner(
            dst,
            name,
            ReplaceMode::CreateOnly,
            true,
            || Ok(()),
            |_, _| Ok(()),
        )
    }

    fn publish_into_inner(
        mut self,
        dst: &File,
        name: &OsStr,
        mut mode: ReplaceMode,
        permit_reserved: bool,
        before_rename: impl FnOnce() -> io::Result<()>,
        after_restore: impl FnOnce(&File, wf::HANDLE) -> io::Result<()>,
    ) -> io::Result<()> {
        let vault_class = match mode {
            ReplaceMode::VaultRecoverable(c) => Some(c),
            _ => None,
        };
        if let Some(err) = self.prior_io_err() {
            self.published = true;
            return Err(delete_handle_on_error(&self.file, err));
        }
        #[cfg(test)]
        let mut keep_staged_on_err = false;
        let res = (|| {
            if !permit_reserved {
                reject_reserved_prefix(name)?;
            }
            verify_ow_locked_handle(&self.file, false, FILE_GENERIC_READ)?;
            verify_private_handle(dst, true, true)?;
            if !self.synced {
                self.sync_file()
                    .map_err(|e| with_step("sync staged file", e))?;
                self.synced = true;
            }
            let mut pinned_meta = None;
            if matches!(mode, ReplaceMode::Any | ReplaceMode::VaultRecoverable(_)) {
                mode = match open_child_attrs_allow_reparse(dst, name) {
                    Ok(cur) => {
                        let leaf = long_leaf_name_from_handle(&cur)
                            .map_err(|e| with_step("query existing target name", e))?;
                        check_existing_leaf(name, &leaf)?;
                        let id = file_identity(&cur)
                            .map_err(|e| with_step("query existing target identity", e))?;
                        if id.is_reparse_point() || id.is_dir() {
                            return Err(denied("replace target is not a regular file"));
                        }
                        let sid = id.stable_id()?;
                        pinned_meta = Some(cur);
                        ReplaceMode::OnlyId(sid)
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => ReplaceMode::CreateOnly,
                    Err(e) => return Err(with_step("check existing target", e)),
                };
            }
            before_rename()?;
            verify_ow_locked_handle(&self.file, false, FILE_GENERIC_READ)
                .map_err(|e| with_step("pre-rename staged verify", e))?;
            verify_private_handle(dst, true, true)
                .map_err(|e| with_step("pre-rename dst verify", e))?;
            let final_sd = owner_only_sd(false)?;
            let op = Oplock::arm(&self.file)?;
            let restored = apply_protected_dacl(self.file.as_handle(), final_sd.raw_descriptor())
                .map_err(|e| with_step("restore staged dacl", e))
                .and_then(|()| after_restore(&self.file, op.event()))
                .and_then(|()| {
                    verify_private_handle(&self.file, false, true)
                        .map_err(|e| with_step("post-restore staged verify", e))
                });
            if let Err(err) = restored {
                return Err(release_oplock_err(op, err));
            }
            op.release()?;
            let record_fresh = if vault_class.is_none()
                && !name.eq_ignore_ascii_case("shared-session")
                && let Some((src_dir, fname)) = self.temp_source.as_ref()
                && *src_dir == file_identity(dst)?.stable_id()?
            {
                Some((fname.clone(), file_identity(&self.file)?.stable_id()?))
            } else {
                None
            };
            retry_publish_rename(|attempt| {
                #[cfg(test)]
                if !permit_reserved {
                    notify_retry(attempt);
                }
                if attempt > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    verify_private_handle(dst, true, true)
                        .map_err(|e| with_step("retry dst verify", e))?;
                }
                let ReplaceMode::OnlyId(exp) = mode else {
                    return rename_handle_to(&self.file, dst, name, false);
                };
                let acc = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
                let sp = (
                    acc,
                    SHARE_NO_DELETE,
                    ChildDisposition::OpenExisting,
                    ChildKind::Any,
                );
                let existing = match open_child_no_follow_raw(dst, name, sp) {
                    Ok(h) => h,
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        return Err(denied("replace target missing"));
                    }
                    Err(e) => return Err(with_step("pin existing target", e)),
                };
                let leaf = long_leaf_name_from_handle(&existing)
                    .map_err(|e| with_step("query existing target name", e))?;
                check_existing_leaf(name, &leaf)?;
                let id = file_identity(&existing)
                    .map_err(|e| with_step("query existing target identity", e))?;
                if id.is_reparse_point() || id.is_dir() {
                    return Err(denied("replace target is not a regular file"));
                }
                if id.stable_id()? != exp {
                    return Err(denied("replace target id mismatch"));
                }
                if verify_private_handle(&existing, false, true).is_err() {
                    verify_ow_locked_handle(&existing, false, FILE_GENERIC_READ)
                        .map_err(|e| with_step("verify existing target", e))?;
                }
                let aside = if let Some(class) = vault_class {
                    let leaf = name.to_str().ok_or_else(|| {
                        io::Error::new(ErrorKind::InvalidInput, "non-utf8 target")
                    })?;
                    let tag = match class {
                        VaultSizeClass::Standard => "s",
                        VaultSizeClass::StandardJson => "j",
                        VaultSizeClass::OAuth => "o",
                    };
                    format!(
                        ".fleet-move-old-vault-{tag}-{leaf}-{:032x}",
                        rand::random::<u128>()
                    )
                } else {
                    let ss = name.eq_ignore_ascii_case("shared-session");
                    format!(
                        ".fleet-move-old-{}{:032x}",
                        if ss { "shared-session-" } else { "" },
                        rand::random::<u128>()
                    )
                };
                let rec = match record_fresh.as_ref() {
                    Some((fname, fid)) => Some(
                        write_move_recover_record(
                            dst,
                            &MoveRecoverRecord {
                                kind: MoveKind::File,
                                live_name_w: std::os::windows::ffi::OsStrExt::encode_wide(name)
                                    .collect(),
                                backup_name: aside.clone(),
                                backup_vol: exp.0,
                                backup_id: exp.1,
                                fresh_name: fname.clone(),
                                fresh_vol: fid.0,
                                fresh_id: fid.1,
                            },
                        )
                        .map_err(|e| with_step("write move recovery record", e))?,
                    ),
                    None => None,
                };
                if let Err(e) = rename_handle_to(&existing, dst, OsStr::new(&aside), false) {
                    if let Some((rn, rid)) = &rec {
                        let _ = unlink_child_verified(dst, rn, false, *rid);
                    }
                    return Err(with_step("move existing target", e));
                }
                #[cfg(test)]
                if FAIL_AFTER_FILE_ASIDE.with(|f| f.replace(false)) {
                    keep_staged_on_err = true;
                    return Err(io::Error::other("simulated interrupt"));
                }
                if let Err(err) = rename_handle_to(&self.file, dst, name, false) {
                    return Err(match rename_handle_to(&existing, dst, name, false) {
                        Ok(()) => {
                            if let Some((rn, rid)) = &rec {
                                let _ = unlink_child_verified(dst, rn, false, *rid);
                            }
                            err
                        }
                        Err(rb) => {
                            chain_err(err.kind(), "target move-back failed".into(), err, Some(rb))
                        }
                    });
                }
                drop(pinned_meta.take());
                if let Err(err) = delete_handle(&existing) {
                    tracing::warn!(error = %err, "failed to unlink moved target");
                }
                if let Some((rn, rid)) = &rec
                    && let Err(err) = unlink_child_verified(dst, rn, false, *rid)
                {
                    tracing::warn!(error = %err, "failed to unlink move recovery record");
                }
                Ok(())
            })?;
            Ok(())
        })();
        self.published = true;
        if let Err(err) = res {
            #[cfg(test)]
            if keep_staged_on_err {
                return Err(err);
            }
            return Err(delete_handle_on_error(&self.file, err));
        }
        #[cfg(test)]
        if !permit_reserved && let Some(hook) = AFTER_PUBLISH_RENAME.with(|h| h.borrow_mut().take())
        {
            hook();
        }
        Ok(())
    }
    /// Verifies the staged file and destination directory, flushes unsynced data, sets `FA` under
    /// an `RWH` oplock, pins and verifies any replacement target, moves it aside by handle,
    /// commits `&self.file` with `replace = false`, and unlinks the moved target.
    pub(crate) fn stable_id(&self) -> io::Result<StableFileId> {
        file_identity(&self.file)?.stable_id()
    }

    pub(crate) fn publish_into_mode(self, d: &File, n: &OsStr, m: ReplaceMode) -> io::Result<()> {
        self.publish_into_with(d, n, m, || Ok(()), |_, _| Ok(()))
    }

    pub(crate) fn publish_into_recoverable(
        self,
        dst: &File,
        name: &OsStr,
        class: VaultSizeClass,
    ) -> io::Result<()> {
        self.publish_into_mode(dst, name, ReplaceMode::VaultRecoverable(class))
    }

    pub fn publish_into(self, dst: &File, name: &OsStr, replace: bool) -> io::Result<()> {
        self.publish_into_with(dst, name, replace, || Ok(()), |_, _| Ok(()))
    }
}

fn retry_publish_rename(mut step: impl FnMut(usize) -> io::Result<()>) -> io::Result<()> {
    let mut attempt = 0usize;
    loop {
        match step(attempt) {
            Ok(()) => return Ok(()),
            Err(e) if matches!(retryable_publish_os_error(&e), Some(5 | 32)) => {
                if attempt < 9 {
                    attempt += 1;
                } else {
                    return Err(exhausted_retry_error(e));
                }
            }
            Err(e) if matches!(e.get_ref(), Some(r) if r.is::<StepError>() || r.is::<ChainedError>()) =>
            {
                return Err(e);
            }
            Err(e) => return Err(with_step("publish rename", e)),
        }
    }
}

impl io::Write for StagedPrivateFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(err) = self.prior_io_err() {
            return Err(err);
        }
        if buf.is_empty() {
            return Ok(0);
        }
        self.synced = false;
        let (_ev, mut ov) = ov_event(self.offset).map_err(|e| self.fail_io(e))?;
        let (h, len, mut n) = (
            self.file.as_raw_handle().cast(),
            u32::try_from(buf.len()).unwrap_or(u32::MAX),
            0,
        );
        // SAFETY: `h` is async; `buf` and `ov` stay alive until `GetOverlappedResult` completes.
        unsafe {
            if WriteFile(h, buf.as_ptr(), len, null_mut(), &raw mut ov) == 0 {
                let err = wf::GetLastError();
                if err != wf::ERROR_IO_PENDING {
                    return Err(self.fail_io(os_err(err)));
                }
            }
            if GetOverlappedResult(h, &raw const ov, &raw mut n, 1) == 0 {
                return Err(self.fail_io(io::Error::last_os_error()));
            }
        }
        if n == 0 {
            return Err(self.fail_io(io::Error::new(ErrorKind::WriteZero, "staged write zero")));
        }
        self.offset = self
            .offset
            .checked_add(u64::from(n))
            .ok_or_else(|| io::Error::other("offset overflow"))
            .map_err(|e| self.fail_io(e))?;
        Ok(usize::try_from(n).unwrap_or(0))
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some(err) = self.prior_io_err() {
            return Err(err);
        }
        Ok(())
    }
}

impl Drop for StagedPrivateFile {
    fn drop(&mut self) {
        if !self.published
            && let Err(err) = delete_handle(&self.file)
        {
            tracing::warn!(error = %err, "failed to delete unpublished staged file on drop");
        }
    }
}

fn handle_leaf_name(file: &File) -> io::Result<OsString> {
    let off = offset_of!(wfs::FILE_NAME_INFO, FileName);
    let (h, mut class, mut words) = (
        file.as_raw_handle().cast(),
        wfs::FileNormalizedNameInfo,
        132,
    );
    for _ in 0..5 {
        let mut buf = vec![0u32; words];
        let (p, cap) = (
            buf.as_mut_ptr().cast(),
            u32::try_from(words * 4).unwrap_or(0),
        );
        // SAFETY: `file` owns a valid handle and `buf` is 4-byte aligned for `FILE_NAME_INFO`.
        if unsafe { wfs::GetFileInformationByHandleEx(h, class, p, cap) } == 0 {
            let err = io::Error::last_os_error();
            if class == wfs::FileNormalizedNameInfo
                && matches!(err.raw_os_error(), Some(1 | 50 | 87))
            {
                class = wfs::FileNameInfo;
                continue;
            }
            if err.raw_os_error() == Some(234) {
                let need = usize::try_from(buf[0]).unwrap_or(0).saturating_add(off);
                words = need.div_ceil(4).max(words.saturating_mul(2));
                continue;
            }
            return Err(err);
        }
        let n = usize::try_from(buf[0]).unwrap_or(usize::MAX);
        if n == 0 || n & 1 != 0 || off.saturating_add(n) > words * 4 {
            return Err(io::Error::other("invalid FileNameInfo"));
        }
        // SAFETY: `off + n <= words * 4`, `buf` is 4-byte aligned, and `off == 4` is 2-byte aligned.
        let wide =
            unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u16>().add(off / 2), n / 2) };
        let leaf = wide
            .rsplit(|&u| u == 0x5C)
            .next()
            .filter(|s| {
                !s.is_empty()
                    && *s != [0x2E]
                    && *s != [0x2E, 0x2E]
                    && !s.iter().any(|&u| matches!(u, 0 | 0x2F | 0x3A))
            })
            .ok_or_else(|| io::Error::other("invalid handle leaf name"))?;
        return Ok(OsString::from_wide(leaf));
    }
    Err(io::Error::other("handle file name grew"))
}

fn default_post_probe(dst: &File, name: &OsStr) -> io::Result<(File, FileIdentity)> {
    let f = open_child_metadata_allow_reparse(dst, name)?;
    let id = file_identity(&f)?;
    Ok((f, id))
}

fn apply_rollback_dacl(file: &File, sd: ws::PSECURITY_DESCRIPTOR) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_RESTORE_DACL.with(|f| f.replace(false)) {
        return Err(denied("injected dacl rollback failure"));
    }
    apply_protected_dacl(file.as_handle(), sd)
}

fn restore_dacl_err(
    file: &File,
    sd: ws::PSECURITY_DESCRIPTOR,
    leaf: &OsStr,
    id: Option<StableFileId>,
    err: io::Error,
) -> io::Error {
    match apply_rollback_dacl(file, sd) {
        Ok(()) => err,
        Err(de) => {
            let id_s = id.map_or_else(|| "unavailable".to_owned(), |v| format!("{v:?}"));
            let label = format!(
                "dacl restore failed for {} id={id_s}",
                leaf.to_string_lossy()
            );
            chain_err(err.kind(), label, err, Some(de))
        }
    }
}

fn restore_moved_child(
    src: &File,
    (src_parent, src_name, cur_name, pre_id): (&File, &OsStr, &OsStr, StableFileId),
    restore_sd: ws::PSECURITY_DESCRIPTOR,
    err: io::Error,
) -> io::Error {
    let fmt_keep = |why: &str, name: &OsStr, primary: io::Error, re: io::Error| {
        let label = format!("{why} for {} id={pre_id:?}", name.to_string_lossy());
        chain_err(primary.kind(), label, primary, Some(re))
    };
    if let Err(pe) = verify_private_handle(src_parent, true, true) {
        return fmt_keep("restore skipped, src_parent not private", cur_name, err, pe);
    }
    if let Err(re) = rename_handle_to(src, src_parent, src_name, false) {
        return fmt_keep("restore rename failed", cur_name, err, re);
    }
    #[cfg(test)]
    if let Some(hook) = POST_RENAME_BACK.with(|h| h.borrow_mut().take()) {
        hook();
    }
    if let Err(pe) = verify_private_handle(src_parent, true, true) {
        return fmt_keep(
            "restore dacl skipped, src_parent not private",
            src_name,
            err,
            pe,
        );
    }
    match apply_rollback_dacl(src, restore_sd) {
        Ok(()) => err,
        Err(de) => fmt_keep("dacl restore failed", src_name, err, de),
    }
}

fn check_moved_id(id: FileIdentity, pre_id: StableFileId, is_dir: bool) -> io::Result<()> {
    if id.stable_id()? != pre_id || id.is_reparse_point() || id.is_dir() != is_dir {
        return Err(denied("moved entry failed identity check"));
    }
    if !is_dir && id.links != 1 {
        return Err(denied("moved file must have a single link"));
    }
    Ok(())
}

fn move_private_child_into_with(
    (src_parent, src_name, expected_id): (&File, &OsStr, Option<StableFileId>),
    (dst, dst_name): (&File, &OsStr),
    is_dir: bool,
    (before_lock, before_stage, stage_id, before_publish, post_probe): (
        impl FnOnce(wf::HANDLE) -> io::Result<()>,
        impl FnOnce() -> io::Result<()>,
        impl FnOnce(&File) -> io::Result<FileIdentity>,
        impl FnOnce(&OsStr) -> io::Result<()>,
        impl FnOnce(&File, &OsStr) -> io::Result<(File, FileIdentity)>,
    ),
) -> io::Result<()> {
    reject_reserved_prefix(dst_name)?;
    verify_private_handle(src_parent, true, true)?;
    verify_private_handle(dst, true, true)?;
    match open_child_metadata_allow_reparse(dst, dst_name) {
        Ok(_) => return Err(io::Error::from(ErrorKind::AlreadyExists)),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let (lock_sd, final_sd) = (
        OwnerOnlySd::from_dacl_body("(A;;FR;;;OW)")?,
        owner_only_sd(is_dir)?,
    );
    let acc = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | wfs::WRITE_DAC | SYNCHRONIZE;
    let oe = ChildDisposition::OpenExisting;
    let src = if is_dir {
        open_child_no_follow_raw(
            src_parent,
            src_name,
            (acc, SHARE_NO_DELETE, oe, ChildKind::Directory),
        )
    } else {
        let sp = (acc, 0, oe, ChildKind::File);
        // SAFETY: Null security descriptor is always valid for `open_child_no_follow_sd_async`.
        unsafe { open_child_no_follow_sd_async(src_parent, src_name, sp, null_mut()) }
    }
    .map_err(|e| with_step("open source", e))?;
    let rel = |o: Option<Oplock<'_>>, e| match o {
        Some(o) => release_oplock_err(o, e),
        None => e,
    };
    let op = (!is_dir).then(|| Oplock::arm(&src)).transpose()?;
    let (orig_sd, orig_owner, orig_dacl, _orig_guard) =
        match query_security(&src).map_err(|e| with_step("query source security", e)) {
            Ok(sec) => sec,
            Err(err) => return Err(rel(op, err)),
        };
    #[cfg(test)]
    let orig_owner = {
        let ov = MOVE_ORIG_OWNER.with(|o| o.replace(null_mut()));
        if ov.is_null() { orig_owner } else { ov }
    };
    if let Err(err) = verify_strict_owner_sid(orig_owner) {
        return Err(rel(op, err));
    }
    let lock_res = before_lock(op.as_ref().map_or(null_mut(), Oplock::event))
        .and_then(|()| apply_protected_dacl(src.as_handle(), lock_sd.raw_descriptor()));
    if let Err(err) = lock_res {
        return Err(rel(op, err));
    }
    let (mut known_id, mut known_name): (Option<StableFileId>, Option<OsString>) = (None, None);
    let pre_stage = (|| -> io::Result<(StableFileId, String, OsString)> {
        if let Some(o) = op {
            o.release()?;
        }
        verify_private_secinfo((orig_sd, orig_owner, orig_dacl), is_dir, true)?;
        let pre_id = verify_ow_locked_identity(&src, is_dir, &mut known_id)?;
        verify_ow_locked_security(&src, FILE_GENERIC_READ)?;
        if expected_id.is_some_and(|exp| exp != pre_id) {
            return Err(io::Error::new(
                ErrorKind::ResourceBusy,
                "stable id mismatch",
            ));
        }
        let orig_name = handle_leaf_name(&src).map_err(|e| with_step("query source name", e))?;
        known_name = Some(orig_name.clone());
        let staging_name = format!(".fleet-move-{:032x}", rand::random::<u128>());
        before_stage()?;
        rename_handle_to(&src, dst, OsStr::new(&staging_name), false)
            .map_err(|e| with_step("staging rename", e))?;
        Ok((pre_id, staging_name, orig_name))
    })();
    let (pre_id, staging_name, orig_name) = match pre_stage {
        Ok(v) => v,
        Err(err) => {
            let leaf = known_name.as_deref().unwrap_or(src_name);
            return Err(restore_dacl_err(&src, orig_sd, leaf, known_id, err));
        }
    };
    let staging = OsStr::new(&staging_name);
    let restore = |cur: &OsStr, err: io::Error| {
        restore_moved_child(&src, (src_parent, &orig_name, cur, pre_id), orig_sd, err)
    };
    let stage_ok = (|| {
        let staged = open_child_metadata_allow_reparse(dst, staging)?;
        let (sid, cur) = (stage_id(&staged)?, file_identity(&src)?);
        check_moved_id(sid, pre_id, is_dir)?;
        if cur.stable_id()? != pre_id {
            return Err(denied("staged entry identity changed"));
        }
        verify_ow_locked_handle(&staged, is_dir, FILE_GENERIC_READ)
    })();
    if let Err(err) = stage_ok
        .and_then(|()| before_publish(staging))
        .and_then(|()| {
            rename_handle_to(&src, dst, dst_name, false).map_err(|e| with_step("publish rename", e))
        })
    {
        return Err(restore(staging, err));
    }
    let finish = (|| {
        verify_private_handle(dst, true, true)
            .map_err(|e| with_step("post-publish dst verify", e))?;
        let (published, pub_id) = post_probe(dst, dst_name)?;
        check_moved_id(pub_id, pre_id, is_dir)?;
        verify_ow_locked_handle(&published, is_dir, FILE_GENERIC_READ)?;
        drop(published);
        apply_protected_dacl(src.as_handle(), final_sd.raw_descriptor())
    })();
    if let Err(err) = finish {
        return Err(restore(dst_name, err));
    }
    Ok(())
}

/// Moves a private directory from `src_parent/src_name` into private directory `dst/dst_name`.
pub fn move_private_dir_into(
    src_parent: &File,
    src_name: &OsStr,
    expected_id: Option<StableFileId>,
    dst: &File,
    dst_name: &OsStr,
) -> io::Result<()> {
    let h = (
        |_| Ok(()),
        || Ok(()),
        file_identity,
        |_: &OsStr| Ok(()),
        default_post_probe,
    );
    move_private_child_into_with(
        (src_parent, src_name, expected_id),
        (dst, dst_name),
        true,
        h,
    )
}

/// Moves a private regular file from `src_parent/src_name` into private directory `dst/dst_name`.
pub fn move_private_file_into(
    src_parent: &File,
    src_name: &OsStr,
    expected_id: Option<StableFileId>,
    dst: &File,
    dst_name: &OsStr,
) -> io::Result<()> {
    let h = (
        |_| Ok(()),
        || Ok(()),
        file_identity,
        |_: &OsStr| Ok(()),
        default_post_probe,
    );
    move_private_child_into_with(
        (src_parent, src_name, expected_id),
        (dst, dst_name),
        false,
        h,
    )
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
    let kind = if is_dir {
        ChildKind::Directory
    } else {
        ChildKind::File
    };
    let (acc, oe) = (
        DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        ChildDisposition::OpenExisting,
    );
    let h = open_child_no_follow(dir, name, acc, SHARE_NO_DELETE, oe, kind)?;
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

/// Streams direct child `(name, file_attributes, file_id)` entries handle-relative from `dir`.
pub(crate) fn for_each_dir_child_id(
    dir: &File,
    mut visit: impl FnMut(&OsStr, u32, i64) -> io::Result<std::ops::ControlFlow<()>>,
) -> io::Result<()> {
    let scan = reopen_dir_handle_no_follow(
        dir,
        FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        SHARE_ALL,
    )?;
    let (head, entry_min, align) = (
        offset_of!(wfs::FILE_ID_BOTH_DIR_INFO, FileName),
        size_of::<wfs::FILE_ID_BOTH_DIR_INFO>(),
        align_of::<wfs::FILE_ID_BOTH_DIR_INFO>().max(8),
    );
    let (h, mut buf, mut class) = (
        scan.as_raw_handle().cast(),
        vec![0u64; 1024],
        wfs::FileIdBothDirectoryRestartInfo,
    );
    loop {
        let bytes = buf.len() * size_of::<u64>();
        let cap = u32::try_from(bytes).unwrap_or(u32::MAX);
        // SAFETY: `scan` is valid; `buf` is 8-byte aligned and writable for `cap` bytes.
        if unsafe { wfs::GetFileInformationByHandleEx(h, class, buf.as_mut_ptr().cast(), cap) } == 0
        {
            let err = io::Error::last_os_error();
            match err.raw_os_error().map(i32::cast_unsigned) {
                Some(wf::ERROR_NO_MORE_FILES | wf::ERROR_FILE_NOT_FOUND) => return Ok(()),
                Some(wf::ERROR_MORE_DATA | wf::ERROR_INSUFFICIENT_BUFFER) if buf.len() < 65_536 => {
                    buf.resize(buf.len().saturating_mul(2), 0);
                    continue;
                }
                _ => return Err(err),
            }
        }
        class = wfs::FileIdBothDirectoryInfo;
        let mut off = 0usize;
        loop {
            if off.saturating_add(entry_min) > bytes || !off.is_multiple_of(align) {
                return Err(io::Error::other("invalid directory entry alignment"));
            }
            // SAFETY: `off` is 8-byte aligned (>= `FILE_ID_BOTH_DIR_INFO`) and `off + size_of <= bytes`.
            let (next, attrs, nlen, fid) = unsafe {
                let p = buf
                    .as_ptr()
                    .add(off / 8)
                    .cast::<wfs::FILE_ID_BOTH_DIR_INFO>();
                let e = &*p;
                (
                    usize::try_from(e.NextEntryOffset).unwrap_or(usize::MAX),
                    e.FileAttributes,
                    usize::try_from(e.FileNameLength).unwrap_or(usize::MAX),
                    e.FileId,
                )
            };
            let start = off.saturating_add(head);
            if nlen == 0 || ((nlen | start) & 1) != 0 || start.saturating_add(nlen) > bytes {
                return Err(io::Error::other("invalid directory entry name"));
            }
            // SAFETY: `start` is 2-byte aligned and `start + nlen <= bytes`.
            let wide = unsafe {
                std::slice::from_raw_parts(buf.as_ptr().cast::<u16>().add(start / 2), nlen / 2)
            };
            if wide != [u16::from(b'.')] && wide != [u16::from(b'.'), u16::from(b'.')] {
                let name = OsString::from_wide(wide);
                if visit(&name, attrs, fid)?.is_break() {
                    return Ok(());
                }
            }
            if next == 0 {
                break;
            }
            let next_off = off
                .checked_add(next)
                .filter(|&n| n > off && n < bytes)
                .ok_or_else(|| io::Error::other("invalid directory entry offset"))?;
            off = next_off;
        }
    }
}

pub(crate) fn enumerate_dir_children_ids(dir: &File) -> io::Result<Vec<(OsString, u32, i64)>> {
    let mut out = Vec::new();
    for_each_dir_child_id(dir, |name, attrs, fid| {
        out.push((name.to_os_string(), attrs, fid));
        Ok(std::ops::ControlFlow::Continue(()))
    })?;
    Ok(out)
}

/// Enumerates direct child `(name, file_attributes)` entries handle-relative from `dir`.
pub(crate) fn enumerate_dir_children(dir: &File) -> io::Result<Vec<(OsString, u32)>> {
    let entries = enumerate_dir_children_ids(dir)?;
    Ok(entries.into_iter().map(|(n, a, _)| (n, a)).collect())
}

pub(crate) fn nt_file_index(file: &File) -> io::Result<i64> {
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtQueryInformationFile(
            h: *mut c_void,
            io: *mut [usize; 2],
            p: *mut c_void,
            l: u32,
            c: u32,
        ) -> i32;
    }
    let (mut iosb, mut idx) = ([0usize; 2], 0i64);
    let (h, p) = (file.as_raw_handle(), (&raw mut idx).cast());
    // SAFETY: `file` is valid and `idx` holds 8-byte `FILE_INTERNAL_INFORMATION` (class 6).
    let st = unsafe { NtQueryInformationFile(h, &raw mut iosb, p, 8, 6) };
    if st < 0 {
        return Err(match st.cast_unsigned() {
            0xC000_0022 => io::Error::from(ErrorKind::PermissionDenied),
            u => io::Error::other(format!("NTSTATUS 0x{u:08x}")),
        });
    }
    if idx == 0 {
        Err(denied("missing file index"))
    } else {
        Ok(idx)
    }
}

fn open_child_owner_dac_no_follow(parent: &File, name: &OsStr, is_dir: bool) -> io::Result<File> {
    use std::os::windows::ffi::OsStrExt as _;
    type H = *mut c_void;
    #[repr(C)]
    struct UnicodeString(u16, u16, *mut u16);
    #[repr(C)]
    struct ObjectAttributes(u32, H, *mut UnicodeString, u32, H, H);
    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            h: *mut H,
            acc: u32,
            oa: *mut ObjectAttributes,
            io: *mut [usize; 2],
            al: *mut i64,
            at: u32,
            sh: u32,
            dp: u32,
            op: u32,
            ea: H,
            el: u32,
        ) -> i32;
    }
    let mut wide: Vec<u16> = name.encode_wide().collect();
    if wide.is_empty()
        || wide == [u16::from(b'.')]
        || wide == [u16::from(b'.'), u16::from(b'.')]
        || wide.iter().any(|&u| matches!(u, 0 | 0x2F | 0x3A | 0x5C))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid child name",
        ));
    }
    let bytes = u16::try_from(wide.len() * 2)
        .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "child name too long"))?;
    let (mut us, mut h, mut iosb, z) = (
        UnicodeString(bytes, bytes, wide.as_mut_ptr()),
        null_mut(),
        [0usize; 2],
        null_mut(),
    );
    let mut oa = ObjectAttributes(
        u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
        parent.as_raw_handle(),
        &raw mut us,
        0x40,
        z,
        z,
    );
    let (at, opt) = if is_dir {
        (0x10u32, 0x0020_0001u32)
    } else {
        (0x80u32, 0x0020_0040u32)
    };
    // SAFETY: `parent`, `oa`, and `us` stay valid across `NtCreateFile(READ_CONTROL | WRITE_DAC)`.
    let st = unsafe {
        NtCreateFile(
            &raw mut h,
            READ_CONTROL | wfs::WRITE_DAC,
            &raw mut oa,
            &raw mut iosb,
            null_mut(),
            at,
            SHARE_NO_DELETE,
            1,
            opt,
            z,
            0,
        )
    };
    if st < 0 {
        return Err(match st.cast_unsigned() {
            0xC000_0034 | 0xC000_003A => io::Error::from(ErrorKind::NotFound),
            0xC000_0022 => io::Error::from(ErrorKind::PermissionDenied),
            u => io::Error::other(format!("NTSTATUS 0x{u:08x}")),
        });
    }
    if h.is_null() || h == wf::INVALID_HANDLE_VALUE {
        return Err(io::Error::other("NtCreateFile returned invalid handle"));
    }
    // SAFETY: `NtCreateFile` succeeded with an owned handle.
    Ok(unsafe { File::from_raw_handle(h) })
}

fn recover_empty_dacl_leftover(
    parent: &File,
    name: &OsStr,
    is_dir: bool,
) -> io::Result<StableFileId> {
    let h = open_child_owner_dac_no_follow(parent, name, is_dir)?;
    let h_idx = nt_file_index(&h)?;
    let (_, attrs, _) = enumerate_dir_children_ids(parent)?
        .into_iter()
        .find(|(n, _, fid)| n == name && *fid == h_idx)
        .ok_or_else(|| denied("restricted staging leftover id mismatch"))?;
    if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(denied("reparse point in restricted staging leftover"));
    }
    if ((attrs & FILE_ATTRIBUTE_DIRECTORY) != 0) != is_dir {
        return Err(denied("restricted staging leftover type mismatch"));
    }
    let (sd, owner, dacl, _guard) = query_security(&h)?;
    verify_strict_owner_sid(owner)?;
    let (mut ctrl, mut rev) = (0u16, 0u32);
    // SAFETY: `sd` is a valid security descriptor inside `_guard`.
    if unsafe { ws::GetSecurityDescriptorControl(sd, &raw mut ctrl, &raw mut rev) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if (ctrl & ws::SE_DACL_PROTECTED) == 0 || dacl.is_null() || acl_ace_count(dacl)? != 0 {
        return Err(denied("restricted staging leftover has unexpected DACL"));
    }
    if !is_dir {
        let mut std_info = MaybeUninit::<wfs::FILE_STANDARD_INFO>::zeroed();
        let len = u32::try_from(size_of::<wfs::FILE_STANDARD_INFO>()).unwrap_or(0);
        // SAFETY: `h` is a valid file handle and `std_info` is writable `FILE_STANDARD_INFO`.
        if unsafe {
            wfs::GetFileInformationByHandleEx(
                h.as_raw_handle().cast(),
                wfs::FileStandardInfo,
                std_info.as_mut_ptr().cast(),
                len,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `GetFileInformationByHandleEx(FileStandardInfo)` succeeded.
        let std_info = unsafe { std_info.assume_init() };
        if std_info.Directory {
            return Err(denied("restricted staging leftover type mismatch"));
        }
        if std_info.NumberOfLinks != 1 {
            return Err(denied("hard-linked staging leftover"));
        }
    }
    let next_sd = owner_only_sd(is_dir)?;
    apply_protected_dacl(h.as_handle(), next_sd.raw_descriptor())?;
    let reopened = if is_dir {
        reopen_dir_handle_no_follow(&h, FILE_READ_ATTRIBUTES | SYNCHRONIZE, SHARE_NO_DELETE)?
    } else {
        let (acc, fl) = (
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            wfs::FILE_FLAG_OPEN_REPARSE_POINT,
        );
        // SAFETY: `h` owns a valid file handle; `ReOpenFile` returns an owned handle or invalid.
        let raw = unsafe { wfs::ReOpenFile(h.as_raw_handle().cast(), acc, SHARE_NO_DELETE, fl) };
        if raw.is_null() || raw == wf::INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `ReOpenFile` succeeded with an owned handle.
        unsafe { File::from_raw_handle(raw) }
    };
    file_identity(&reopened)?.stable_id()
}

fn sweep_entry_recursive(parent: &File, name: &OsStr, attrs: u32, depth: usize) -> io::Result<()> {
    sweep_entry_recursive_with(parent, name, attrs, depth, recover_empty_dacl_leftover)
}

fn sweep_entry_recursive_with(
    parent: &File,
    name: &OsStr,
    attrs: u32,
    depth: usize,
    recover: fn(&File, &OsStr, bool) -> io::Result<StableFileId>,
) -> io::Result<()> {
    if depth > 32 {
        return Err(denied("staging leftover nesting exceeds limit"));
    }
    if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(denied("reparse point in staging leftover"));
    }
    let is_dir = (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0;
    let acc =
        if is_dir { FILE_LIST_DIRECTORY } else { 0 } | DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let kind = if is_dir {
        ChildKind::Directory
    } else {
        ChildKind::File
    };
    let open = || {
        open_child_no_follow(
            parent,
            name,
            acc,
            SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            kind,
        )
    };
    let (h, expected_id) = match open() {
        Ok(h) => (h, None),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) if e.kind() == ErrorKind::PermissionDenied => match recover(parent, name, is_dir) {
            Ok(id) => match open() {
                Ok(h) => (h, Some(id)),
                Err(e2) if e2.kind() == ErrorKind::NotFound => return Ok(()),
                Err(e2) => return Err(e2),
            },
            Err(e2) if e2.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e2) if e2.kind() == ErrorKind::PermissionDenied => return Err(e2),
            Err(e2) => {
                return Err(chain_err(
                    e.kind(),
                    "empty-DACL leftover recovery failed".to_owned(),
                    e,
                    Some(e2),
                ));
            }
        },
        Err(e) => return Err(e),
    };
    if let Some(id) = expected_id
        && file_identity(&h)?.stable_id()? != id
    {
        return Err(denied("staging leftover id mismatch"));
    }
    if is_dir {
        for (child, child_attrs) in enumerate_dir_children(&h)? {
            sweep_entry_recursive_with(&h, &child, child_attrs, depth + 1, recover)?;
        }
        delete_handle(&h)
    } else {
        let meta = file_identity(&h)?;
        if meta.links != 1 {
            return Err(denied("hard-linked staging leftover"));
        }
        delete_recovery_file_handle(&h, meta.attributes)
    }
}

type AsideGroups = std::collections::BTreeMap<String, (VaultSizeClass, Vec<OsString>)>;

fn parse_aside_leaf(
    mid: &str,
    valid_leaf: &impl Fn(&str) -> bool,
) -> Option<(String, VaultSizeClass)> {
    let low = mid.to_ascii_lowercase();
    if let Some(rest) = low.strip_prefix("s-").filter(|r| valid_leaf(r)) {
        return Some((rest.to_owned(), VaultSizeClass::Standard));
    }
    if let Some(rest) = low.strip_prefix("j-").filter(|r| valid_leaf(r)) {
        return Some((rest.to_owned(), VaultSizeClass::StandardJson));
    }
    if let Some(rest) = low.strip_prefix("o-").filter(|r| valid_leaf(r)) {
        return Some((rest.to_owned(), VaultSizeClass::OAuth));
    }
    valid_leaf(&low).then_some((low, VaultSizeClass::Standard))
}

fn collect_move_asides_in(
    dir: &File,
    prefix: &str,
    valid_leaf: &impl Fn(&str) -> bool,
) -> io::Result<AsideGroups> {
    verify_private_handle(dir, true, true)?;
    let mut groups = AsideGroups::new();
    let (pb, bad) = (
        prefix.as_bytes(),
        FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT,
    );
    for (name, attrs) in enumerate_dir_children(dir)? {
        let b = name.as_encoded_bytes();
        if !b
            .get(..pb.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(pb))
        {
            continue;
        }
        if (attrs & bad) != 0 {
            return Err(denied("non-file move-aside entry"));
        }
        let (leaf, class) = name
            .to_str()
            .filter(|s| s.is_ascii())
            .and_then(|s| s.get(prefix.len()..))
            .and_then(|r| r.len().checked_sub(33).map(|i| (&r[..i], &r[i..])))
            .filter(|(_, s)| {
                s.as_bytes()[0] == b'-' && s[1..].bytes().all(|c| c.is_ascii_hexdigit())
            })
            .and_then(|(m, _)| parse_aside_leaf(m, valid_leaf))
            .ok_or_else(|| denied("invalid move-aside leaf"))?;
        groups
            .entry(leaf)
            .and_modify(|(c, v)| {
                if class != *c {
                    *c = VaultSizeClass::Standard;
                }
                v.push(name.clone());
            })
            .or_insert_with(|| (class, vec![name]));
    }
    Ok(groups)
}

fn verify_delete_marker_handle(f: &File) -> io::Result<()> {
    verify_private_handle(f, false, true)?;
    if file_identity(f)?.size != 0 {
        return Err(denied("nonempty delete marker"));
    }
    Ok(())
}

fn del_private_in(dir: &File, name: &OsStr) -> io::Result<()> {
    let a = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
    match open_child_no_follow(dir, name, a, SHARE_NO_DELETE, oe, cf) {
        Ok(f) => verify_private_handle(&f, false, true).and_then(|()| delete_handle(&f)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Creates or verifies a zero-byte private delete-intent marker `<prefix><leaf>` inside `dir`.
pub(crate) fn write_delete_marker_in(dir: &File, prefix: &str, leaf: &str) -> io::Result<()> {
    verify_private_handle(dir, true, true)?;
    let (name, sd) = (format!("{prefix}{leaf}"), owner_only_sd(false)?);
    let (n, cn, cf, raw) = (
        OsStr::new(&name),
        ChildDisposition::CreateNew,
        ChildKind::File,
        sd.raw_descriptor(),
    );
    // SAFETY: `sd` owns a valid Win32 descriptor alive for this call.
    match unsafe { open_child_no_follow_sd(dir, n, PRIVATE_FILE_ACCESS, SHARE_ALL, cn, cf, raw) } {
        Ok(f) => verify_delete_marker_handle(&f)
            .and_then(|()| f.sync_all())
            .map_err(|e| delete_handle_on_error(&f, e)),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let a = FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
            let f = open_child_no_follow(dir, n, a, SHARE_ALL, ChildDisposition::OpenExisting, cf)?;
            verify_delete_marker_handle(&f)
        }
        Err(e) => Err(e),
    }
}

/// Returns `Ok(true)` only when marker, backups, and live entry are all absent.
pub(crate) fn entry_absent_in(
    dir: &File,
    pfx: (&str, &str),
    leaf: &str,
    ok: impl Fn(&str) -> bool,
) -> io::Result<bool> {
    if delete_marker_leaves_in(dir, pfx.1, &ok)?
        .iter()
        .any(|k| k.eq_ignore_ascii_case(leaf))
        || collect_move_asides_in(dir, pfx.0, &ok)?.contains_key(&leaf.to_ascii_lowercase())
    {
        return Ok(false);
    }
    let (a, oe) = (
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        ChildDisposition::OpenExisting,
    );
    match open_child_no_follow(dir, OsStr::new(leaf), a, SHARE_ALL, oe, ChildKind::Any) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(true),
        Ok(_) => Ok(false),
        Err(e) => Err(e),
    }
}

/// Returns `Ok(true)` if a verified zero-byte delete marker exists, `Ok(false)` if absent.
pub(crate) fn has_delete_marker_in(dir: &File, prefix: &str, leaf: &str) -> io::Result<bool> {
    verify_private_handle(dir, true, true)?;
    let (name, acc) = (
        format!("{prefix}{leaf}"),
        FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE,
    );
    match open_child_no_follow(
        dir,
        OsStr::new(&name),
        acc,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::Any,
    ) {
        Ok(f) => verify_delete_marker_handle(&f).map(|()| true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn finish_delete_with_asides_in(
    dir: &File,
    leaf: &str,
    marker: &File,
    asides: &[OsString],
) -> io::Result<()> {
    for a in asides {
        del_private_in(dir, a)?;
    }
    del_private_in(dir, OsStr::new(leaf))?;
    delete_handle(marker)
}

/// Completes a marked deletion: verify marker, remove backups, unlink live, remove marker.
pub(crate) fn finish_delete_in(
    dir: &File,
    aside_prefix: &str,
    del_prefix: &str,
    leaf: &str,
    valid_leaf: impl Fn(&str) -> bool,
) -> io::Result<()> {
    verify_private_handle(dir, true, true)?;
    let acc = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
    let m_name = format!("{del_prefix}{leaf}");
    let m = open_child_no_follow(dir, OsStr::new(&m_name), acc, SHARE_NO_DELETE, oe, cf)?;
    verify_delete_marker_handle(&m)?;
    let asides = collect_move_asides_in(dir, aside_prefix, &valid_leaf)?
        .remove(&leaf.to_ascii_lowercase())
        .map_or_else(Vec::new, |(_, names)| names);
    finish_delete_with_asides_in(dir, leaf, &m, &asides)
}

/// Retires superseded backups for `leaf` before publishing a replacement; fails closed otherwise.
pub(crate) fn reconcile_asides_before_put_in(
    dir: &File,
    aside_prefix: &str,
    leaf: &str,
    valid_leaf: impl Fn(&str) -> bool,
    valid_live: impl Fn(&str, VaultSizeClass, &File) -> io::Result<()>,
) -> io::Result<()> {
    let Some((class, names)) =
        collect_move_asides_in(dir, aside_prefix, &valid_leaf)?.remove(&leaf.to_ascii_lowercase())
    else {
        return Ok(());
    };
    let r_acc = FILE_GENERIC_READ | READ_CONTROL;
    let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
    let live = match open_child_no_follow(dir, OsStr::new(leaf), r_acc, SHARE_READ, oe, cf) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return Err(denied("unrecovered move-aside without live entry"));
        }
        Err(e) => return Err(e),
    };
    valid_live(leaf, class, &live)?;
    for name in names {
        del_private_in(dir, &name)?;
    }
    drop(live);
    Ok(())
}

fn marker_leaf(
    name: &OsStr,
    attrs: u32,
    del_prefix: &str,
    valid_leaf: &impl Fn(&str) -> bool,
) -> io::Result<Option<String>> {
    let (dpb, bad) = (
        del_prefix.as_bytes(),
        FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT,
    );
    if !name
        .as_encoded_bytes()
        .get(..dpb.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(dpb))
    {
        return Ok(None);
    }
    if (attrs & bad) != 0 {
        return Err(denied("non-file delete marker"));
    }
    name.to_str()
        .filter(|s| s.is_ascii())
        .and_then(|s| s.get(del_prefix.len()..))
        .map(str::to_ascii_lowercase)
        .filter(|k| valid_leaf(k))
        .map(Some)
        .ok_or_else(|| denied("invalid delete marker leaf"))
}

/// Lists parsed delete-marker leaves inside `dir`, failing closed on invalid markers.
pub(crate) fn delete_marker_leaves_in(
    dir: &File,
    del_prefix: &str,
    valid_leaf: impl Fn(&str) -> bool,
) -> io::Result<Vec<String>> {
    verify_private_handle(dir, true, true)?;
    let mut leaves = Vec::new();
    for (name, attrs) in enumerate_dir_children(dir)? {
        if let Some(key) = marker_leaf(&name, attrs, del_prefix, &valid_leaf)? {
            leaves.push(key);
        }
    }
    Ok(leaves)
}

/// Prevalidates and pins all delete markers inside `dir`, finishes every marked deletion, and
/// returns the remaining move-aside groups.
pub(crate) fn settle_delete_markers_in(
    dir: &File,
    pfx: (&str, &str),
    ok: &impl Fn(&str) -> bool,
) -> io::Result<AsideGroups> {
    let acc = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
    let mut asides = collect_move_asides_in(dir, pfx.0, ok)?;
    let mut markers = Vec::new();
    for (name, attrs) in enumerate_dir_children(dir)? {
        let Some(key) = marker_leaf(&name, attrs, pfx.1, ok)? else {
            continue;
        };
        let m = open_child_no_follow(dir, &name, acc, SHARE_NO_DELETE, oe, cf)?;
        verify_delete_marker_handle(&m)?;
        markers.push((key, m));
    }
    for (key, m) in markers {
        let names = asides.remove(&key).map_or_else(Vec::new, |(_, n)| n);
        finish_delete_with_asides_in(dir, &key, &m, &names)?;
    }
    Ok(asides)
}

/// Recovers `<prefix>[s-|j-|o-]<leaf>-<32-hex>` backups and finishes `<del_prefix><leaf>` deletes.
pub(crate) fn recover_move_aside_in(
    dir: &File,
    prefix: &str,
    del_prefix: &str,
    valid_leaf: impl Fn(&str) -> bool,
    valid_live: impl Fn(&str, VaultSizeClass, &File) -> io::Result<()>,
) -> io::Result<()> {
    let m_acc = FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let r_acc = FILE_GENERIC_READ | READ_CONTROL;
    let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
    let asides = settle_delete_markers_in(dir, (prefix, del_prefix), &valid_leaf)?;
    for (leaf, (class, names)) in asides {
        match open_child_no_follow(dir, OsStr::new(&leaf), r_acc, SHARE_READ, oe, cf) {
            Ok(live) => {
                valid_live(&leaf, class, &live)?;
                for name in names {
                    let a =
                        open_child_no_follow(dir, &name, DELETE | m_acc, SHARE_NO_DELETE, oe, cf)?;
                    verify_private_handle(&a, false, true).and_then(|()| delete_handle(&a))?;
                }
                drop(live);
                continue;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if names.len() > 1 {
            return Err(denied("duplicate move-aside entry"));
        }
        let aside = open_child_no_follow(dir, &names[0], DELETE | m_acc, SHARE_NO_DELETE, oe, cf)?;
        verify_private_handle(&aside, false, true)?;
        match rename_handle_to(&aside, dir, OsStr::new(&leaf), false) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let live = open_child_no_follow(dir, OsStr::new(&leaf), r_acc, SHARE_READ, oe, cf)?;
                valid_live(&leaf, class, &live)?;
                delete_handle(&aside)?;
                drop(live);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn create_private_temp_dir_in(parent: &File) -> io::Result<(OsString, File)> {
    let name = format!(".fleet-stage-{:032x}", rand::random::<u128>());
    let ro = create_private_child_dir_inner(parent, OsStr::new(&name), false, |d| {
        verify_private_handle(d, true, true)
    })?;
    let expected = file_identity(&ro)?.stable_id()?;
    drop(ro);
    let dir = retry_sharing(|| {
        open_child_no_follow(
            parent,
            OsStr::new(&name),
            DIR_READ_ACCESS | DELETE,
            SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
    })?;
    if file_identity(&dir)?.stable_id()? != expected {
        return Err(denied("temporary directory identity changed"));
    }
    verify_private_handle(&dir, true, true)?;
    Ok((OsString::from(name), dir))
}

fn recover_ow_locked_file(dir: &File, name: &OsStr, enum_id: i64) -> io::Result<bool> {
    let acc = FILE_GENERIC_READ | READ_CONTROL | SYNCHRONIZE;
    let disp = ChildDisposition::OpenExisting;
    let handle = match open_child_no_follow(dir, name, acc, SHARE_NO_DELETE, disp, ChildKind::File)
    {
        Ok(h) => h,
        Err(err)
            if matches!(
                err.kind(),
                ErrorKind::NotFound | ErrorKind::PermissionDenied
            ) || err.raw_os_error() == Some(32) =>
        {
            return Ok(false);
        }
        Err(err) => return Err(err),
    };
    if nt_file_index(&handle)? != enum_id
        || verify_ow_locked_handle(&handle, false, FILE_GENERIC_READ).is_err()
    {
        return Ok(false);
    }
    let expected = file_identity(&handle)?.stable_id()?;
    let mut staged = StagedPrivateFile::create_temp_in(dir)?;
    io::copy(&mut &handle, &mut staged)?;
    drop(handle);
    staged.publish_into_mode(dir, name, ReplaceMode::OnlyId(expected))?;
    Ok(true)
}

fn copy_ow_locked_tree(src_dir: &File, dst_dir: &File, depth: usize) -> io::Result<()> {
    if depth > 4 {
        return Err(denied("locked directory nesting exceeds limit"));
    }
    let mut children = Vec::new();
    for_each_dir_child_id(src_dir, |cname, cattrs, cid| {
        if is_reserved_prefix(cname) {
            return Ok(std::ops::ControlFlow::Continue(()));
        }
        if cid == 0 || (cattrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(denied("reparse point in locked directory"));
        }
        children.push((cname.to_os_string(), cattrs, cid));
        Ok(std::ops::ControlFlow::Continue(()))
    })?;
    let disp = ChildDisposition::OpenExisting;
    let f_acc = FILE_GENERIC_READ | READ_CONTROL | SYNCHRONIZE;
    for (cname, cattrs, cid) in children {
        if (cattrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
            let ch = open_child_no_follow(
                src_dir,
                &cname,
                DIR_READ_ACCESS,
                SHARE_NO_DELETE,
                disp,
                ChildKind::Directory,
            )?;
            if nt_file_index(&ch)? != cid {
                return Err(denied("directory child identity changed"));
            }
            if verify_private_handle(&ch, true, true).is_err() {
                verify_ow_locked_handle(&ch, true, FILE_GENERIC_READ)?;
            }
            let sub = create_private_child_dir_inner(dst_dir, &cname, false, |d| {
                verify_private_handle(d, true, true)
            })?;
            copy_ow_locked_tree(&ch, &sub, depth + 1)?;
        } else {
            let ch = open_child_no_follow(
                src_dir,
                &cname,
                f_acc,
                SHARE_NO_DELETE,
                disp,
                ChildKind::File,
            )?;
            if nt_file_index(&ch)? != cid {
                return Err(denied("directory child identity changed"));
            }
            if verify_private_handle(&ch, false, true).is_err() {
                verify_ow_locked_handle(&ch, false, FILE_GENERIC_READ)?;
            }
            let mut staged = StagedPrivateFile::create_temp_in(dst_dir)?;
            io::copy(&mut &ch, &mut staged)?;
            staged.publish_into_mode(dst_dir, &cname, ReplaceMode::CreateOnly)?;
        }
    }
    Ok(())
}

const MOVE_RECOVER_REC_PREFIX: &str = ".fleet-move-recover-";

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum MoveKind {
    File,
    Dir,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveRecoverRecord {
    kind: MoveKind,
    live_name_w: Vec<u16>,
    backup_name: String,
    backup_vol: u64,
    backup_id: u128,
    fresh_name: String,
    fresh_vol: u64,
    fresh_id: u128,
}

fn write_move_recover_record(
    dir: &File,
    rec: &MoveRecoverRecord,
) -> io::Result<(OsString, StableFileId)> {
    let rec_name = OsString::from(format!(
        "{MOVE_RECOVER_REC_PREFIX}{:032x}",
        rand::random::<u128>()
    ));
    let bytes = serde_json::to_vec(rec).map_err(io::Error::other)?;
    let mut staged = StagedPrivateFile::create_temp_in(dir)?;
    std::io::Write::write_all(&mut staged, &bytes)?;
    let rec_id = staged.stable_id()?;
    staged.publish_reserved_create_only(dir, &rec_name)?;
    Ok((rec_name, rec_id))
}

const FILE_ATTRIBUTE_READONLY: u32 = 0x1;
const FILE_ATTRIBUTE_NORMAL_ATTR: u32 = 0x80;
const FILE_BASIC_INFO_CLASS: i32 = 0;
const FILE_DISPOSITION_INFO_EX_CLASS: i32 = 21;
const FILE_DISPOSITION_DELETE_READONLY: u32 = 0x13;

#[repr(C)]
struct FileBasicInfo {
    creation_time: i64,
    last_access_time: i64,
    last_write_time: i64,
    change_time: i64,
    file_attributes: u32,
    _pad: u32,
}

fn clear_readonly_and_delete(h: &File, attrs: u32) -> io::Result<()> {
    let cleared_attrs = attrs & !FILE_ATTRIBUTE_READONLY;
    let mut basic = FileBasicInfo {
        creation_time: 0,
        last_access_time: 0,
        last_write_time: 0,
        change_time: 0,
        file_attributes: if cleared_attrs == 0 {
            FILE_ATTRIBUTE_NORMAL_ATTR
        } else {
            cleared_attrs
        },
        _pad: 0,
    };
    let reopen_acc = wfs::FILE_WRITE_ATTRIBUTES | SYNCHRONIZE;
    // SAFETY: `h` owns a valid file handle; `ReOpenFile` returns an owned
    // handle to the same file or `INVALID_HANDLE_VALUE`.
    let raw = unsafe {
        wfs::ReOpenFile(
            h.as_raw_handle().cast(),
            reopen_acc,
            SHARE_ALL,
            wfs::FILE_FLAG_OPEN_REPARSE_POINT,
        )
    };
    if raw.is_null() || raw == wf::INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `ReOpenFile` succeeded and returned an owned handle.
    let reopened = unsafe { File::from_raw_handle(raw) };
    // SAFETY: `reopened` is an open file handle with `FILE_WRITE_ATTRIBUTES`;
    // `basic` is a properly aligned `FILE_BASIC_INFO` struct with zero
    // timestamps (leaving timestamps unchanged) and updated `FileAttributes`
    // for class `FileBasicInfo` (0).
    let cleared = unsafe {
        wfs::SetFileInformationByHandle(
            reopened.as_raw_handle(),
            FILE_BASIC_INFO_CLASS,
            (&raw mut basic).cast(),
            u32::try_from(size_of::<FileBasicInfo>()).unwrap_or(40),
        )
    };
    if cleared == 0 {
        return Err(io::Error::last_os_error());
    }
    drop(reopened);
    delete_handle(h)
}

fn delete_recovery_file_handle(h: &File, attrs: u32) -> io::Result<()> {
    if (attrs & FILE_ATTRIBUTE_READONLY) == 0 {
        return delete_handle(h);
    }
    let mut flags = FILE_DISPOSITION_DELETE_READONLY;
    // SAFETY: `h` is an open file handle with `DELETE`; `flags` is a 4-byte
    // `FILE_DISPOSITION_INFO_EX` value (`DELETE | POSIX_SEMANTICS |
    // IGNORE_READONLY_ATTRIBUTE`) matching class `FileDispositionInfoEx` (21).
    let ok = unsafe {
        wfs::SetFileInformationByHandle(
            h.as_raw_handle(),
            FILE_DISPOSITION_INFO_EX_CLASS,
            (&raw mut flags).cast(),
            4,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !matches!(
        err.raw_os_error().map(i32::cast_unsigned),
        Some(1 | 50 | 87)
    ) {
        return Err(err);
    }
    clear_readonly_and_delete(h, attrs)
}

fn sweep_entry_verified_id(
    dir: &File,
    name: &OsStr,
    expected: StableFileId,
    is_dir: bool,
) -> io::Result<()> {
    let acc = if is_dir {
        FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | READ_CONTROL | DELETE | SYNCHRONIZE
    } else {
        FILE_READ_ATTRIBUTES | READ_CONTROL | DELETE | SYNCHRONIZE
    };
    let h = match open_child_no_follow(
        dir,
        name,
        acc,
        SHARE_NO_DELETE,
        ChildDisposition::OpenExisting,
        ChildKind::Any,
    ) {
        Ok(h) => h,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let meta = file_identity(&h)?;
    if meta.is_reparse_point() || meta.is_dir() != is_dir || meta.stable_id()? != expected {
        return Err(denied("recovery target identity mismatch"));
    }
    if is_dir {
        drop(h);
        sweep_entry_recursive(dir, name, FILE_ATTRIBUTE_DIRECTORY, 0)
    } else {
        if meta.links != 1 {
            return Err(denied("hard-linked recovery target"));
        }
        delete_recovery_file_handle(&h, meta.attributes)
    }
}

fn is_hex_reserved(s: &str, prefix: &str) -> bool {
    s.strip_prefix(prefix)
        .is_some_and(|rest| rest.len() == 32 && rest.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn valid_move_recover_record(rec: &MoveRecoverRecord, dir_vol: u64) -> io::Result<OsString> {
    let backup_prefix = match rec.kind {
        MoveKind::File => ".fleet-move-old-",
        MoveKind::Dir => ".fleet-move-",
    };
    if rec.backup_vol != dir_vol
        || rec.fresh_vol != dir_vol
        || rec.backup_id == 0
        || rec.fresh_id == 0
        || rec.backup_id == rec.fresh_id
        || rec.live_name_w.is_empty()
        || rec.live_name_w.iter().any(|&u| {
            u == 0 || u == u16::from(b'\\') || u == u16::from(b'/') || u == u16::from(b':')
        })
        || !is_hex_reserved(&rec.backup_name, backup_prefix)
        || !is_hex_reserved(&rec.fresh_name, ".fleet-stage-")
    {
        return Err(denied("invalid move recovery record"));
    }
    let live = OsString::from_wide(&rec.live_name_w);
    let live_s = live.to_string_lossy();
    if live == OsStr::new(".")
        || live == OsStr::new("..")
        || live_s.ends_with('.')
        || live_s.ends_with(' ')
        || fleet_core::win_fs::is_reserved_device_name(&live_s)
        || is_reserved_prefix(&live)
    {
        return Err(denied("reserved live entry in recovery record"));
    }
    Ok(live)
}

fn verify_private_or_ow_locked(h: &File, is_dir: bool) -> io::Result<()> {
    if verify_private_handle(h, is_dir, true).is_err() {
        verify_ow_locked_handle(h, is_dir, FILE_GENERIC_READ)?;
    }
    Ok(())
}

fn reconcile_one_move_record(dir: &File, dir_vol: u64, rec_name: &OsStr) -> io::Result<usize> {
    let disp = ChildDisposition::OpenExisting;
    let rec_f = open_child_no_follow(
        dir,
        rec_name,
        FILE_GENERIC_READ | READ_CONTROL | SYNCHRONIZE,
        SHARE_NO_DELETE,
        disp,
        ChildKind::File,
    )?;
    verify_private_handle(&rec_f, false, true)?;
    let rec_id = file_identity(&rec_f)?.stable_id()?;
    let mut buf = Vec::new();
    std::io::Read::read_to_end(&mut io::Read::take(&rec_f, 4097), &mut buf)?;
    drop(rec_f);
    if buf.len() > 4096 {
        return Err(denied("oversized move recovery record"));
    }
    let rec: MoveRecoverRecord =
        serde_json::from_slice(&buf).map_err(|_| denied("invalid move recovery record"))?;
    let live_name = valid_move_recover_record(&rec, dir_vol)?;
    let is_dir = rec.kind == MoveKind::Dir;
    let probe_acc = if is_dir {
        FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE
    } else {
        FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE
    };
    let move_acc = probe_acc | DELETE;
    let backup_id = (rec.backup_vol, rec.backup_id);
    let fresh_id = (rec.fresh_vol, rec.fresh_id);
    match open_child_no_follow(
        dir,
        &live_name,
        probe_acc,
        SHARE_NO_DELETE,
        disp,
        ChildKind::Any,
    ) {
        Ok(live_h) => {
            let live_leaf = long_leaf_name_from_handle(&live_h)?;
            check_existing_leaf(&live_name, &live_leaf)?;
            let live_meta = file_identity(&live_h)?;
            if live_meta.is_reparse_point() || live_meta.is_dir() != is_dir {
                return Err(denied("live entry kind mismatch during recovery"));
            }
            let live_id = live_meta.stable_id()?;
            if live_id == fresh_id {
                verify_private_handle(&live_h, is_dir, true)?;
                drop(live_h);
                sweep_entry_verified_id(dir, OsStr::new(&rec.backup_name), backup_id, is_dir)?;
                unlink_child_verified(dir, rec_name, false, rec_id)?;
                Ok(1)
            } else if live_id == backup_id {
                verify_private_or_ow_locked(&live_h, is_dir)?;
                drop(live_h);
                sweep_entry_verified_id(dir, OsStr::new(&rec.fresh_name), fresh_id, is_dir)?;
                unlink_child_verified(dir, rec_name, false, rec_id)?;
                Ok(0)
            } else {
                Err(denied("live entry identity mismatch during recovery"))
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            match open_child_no_follow(
                dir,
                OsStr::new(&rec.fresh_name),
                move_acc,
                SHARE_NO_DELETE,
                disp,
                ChildKind::Any,
            ) {
                Ok(fresh_h) => {
                    let fresh_meta = file_identity(&fresh_h)?;
                    if fresh_meta.is_reparse_point()
                        || fresh_meta.is_dir() != is_dir
                        || fresh_meta.stable_id()? != fresh_id
                    {
                        return Err(denied("staged entry identity mismatch during recovery"));
                    }
                    verify_private_handle(&fresh_h, is_dir, true)?;
                    rename_handle_to(&fresh_h, dir, &live_name, false)?;
                    verify_private_handle(&fresh_h, is_dir, true)?;
                    drop(fresh_h);
                    let live_h = open_child_no_follow(
                        dir,
                        &live_name,
                        probe_acc,
                        SHARE_NO_DELETE,
                        disp,
                        ChildKind::Any,
                    )?;
                    let live_meta = file_identity(&live_h)?;
                    if live_meta.is_reparse_point()
                        || live_meta.is_dir() != is_dir
                        || live_meta.stable_id()? != fresh_id
                    {
                        return Err(denied("published entry identity mismatch"));
                    }
                    verify_private_handle(&live_h, is_dir, true)?;
                    drop(live_h);
                    sweep_entry_verified_id(dir, OsStr::new(&rec.backup_name), backup_id, is_dir)?;
                    unlink_child_verified(dir, rec_name, false, rec_id)?;
                    Ok(1)
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    let backup_h = open_child_no_follow(
                        dir,
                        OsStr::new(&rec.backup_name),
                        move_acc,
                        SHARE_NO_DELETE,
                        disp,
                        ChildKind::Any,
                    )?;
                    let backup_meta = file_identity(&backup_h)?;
                    if backup_meta.is_reparse_point()
                        || backup_meta.is_dir() != is_dir
                        || backup_meta.stable_id()? != backup_id
                    {
                        return Err(denied("backup entry identity mismatch"));
                    }
                    verify_private_or_ow_locked(&backup_h, is_dir)?;
                    rename_handle_to(&backup_h, dir, &live_name, false)?;
                    drop(backup_h);
                    unlink_child_verified(dir, rec_name, false, rec_id)?;
                    Ok(0)
                }
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

/// Reconciles identity-checked file and directory move recovery records inside `dir`
/// without allocating new copies.
pub(crate) fn reconcile_move_recover_records_in(dir: &File) -> io::Result<usize> {
    verify_private_handle(dir, true, true)?;
    let dir_vol = file_identity(dir)?.volume_serial;
    let prefix = MOVE_RECOVER_REC_PREFIX.as_bytes();
    let mut records = Vec::new();
    for (name, attrs) in enumerate_dir_children(dir)? {
        let b = name.as_encoded_bytes();
        if b.get(..prefix.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(prefix))
        {
            if (attrs & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0
                || !name
                    .to_str()
                    .is_some_and(|s| is_hex_reserved(s, MOVE_RECOVER_REC_PREFIX))
            {
                return Err(denied("invalid move recovery record entry"));
            }
            records.push(name);
        }
    }
    let mut recovered = 0usize;
    for rec_name in records {
        recovered += reconcile_one_move_record(dir, dir_vol, &rec_name)?;
    }
    Ok(recovered)
}

fn recover_ow_locked_dir(dir: &File, name: &OsStr, enum_id: i64) -> io::Result<bool> {
    recover_ow_locked_dir_with_hook(dir, name, enum_id, || Ok(()))
}

fn recover_ow_locked_dir_with_hook(
    dir: &File,
    name: &OsStr,
    enum_id: i64,
    after_aside: impl FnOnce() -> io::Result<()>,
) -> io::Result<bool> {
    let acc = FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | READ_CONTROL | DELETE | SYNCHRONIZE;
    let disp = ChildDisposition::OpenExisting;
    let src =
        match open_child_no_follow(dir, name, acc, SHARE_NO_DELETE, disp, ChildKind::Directory) {
            Ok(h) => h,
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::NotFound | ErrorKind::PermissionDenied
                ) || err.raw_os_error() == Some(32) =>
            {
                return Ok(false);
            }
            Err(err) => return Err(err),
        };
    if nt_file_index(&src)? != enum_id
        || verify_ow_locked_handle(&src, true, FILE_GENERIC_READ).is_err()
    {
        return Ok(false);
    }
    let src_id = file_identity(&src)?.stable_id()?;
    let (temp_name, fresh) = create_private_temp_dir_in(dir)?;
    let fresh_id = file_identity(&fresh)?.stable_id()?;
    if let Err(err) = copy_ow_locked_tree(&src, &fresh, 0) {
        drop(fresh);
        let _ = sweep_entry_recursive(dir, &temp_name, FILE_ATTRIBUTE_DIRECTORY, 0);
        return Err(err);
    }
    let aside = format!(".fleet-move-{:032x}", rand::random::<u128>());
    let rec = MoveRecoverRecord {
        kind: MoveKind::Dir,
        live_name_w: std::os::windows::ffi::OsStrExt::encode_wide(name).collect(),
        backup_name: aside.clone(),
        backup_vol: src_id.0,
        backup_id: src_id.1,
        fresh_name: temp_name.to_string_lossy().into_owned(),
        fresh_vol: fresh_id.0,
        fresh_id: fresh_id.1,
    };
    let (rec_name, rec_id) = match write_move_recover_record(dir, &rec) {
        Ok(pair) => pair,
        Err(err) => {
            drop(fresh);
            let _ = sweep_entry_recursive(dir, &temp_name, FILE_ATTRIBUTE_DIRECTORY, 0);
            return Err(err);
        }
    };
    if let Err(err) = rename_handle_to(&src, dir, OsStr::new(&aside), false) {
        let _ = unlink_child_verified(dir, &rec_name, false, rec_id);
        drop(fresh);
        let _ = sweep_entry_recursive(dir, &temp_name, FILE_ATTRIBUTE_DIRECTORY, 0);
        return Err(err);
    }
    after_aside()?;
    if let Err(err) = rename_handle_to(&fresh, dir, name, false) {
        if rename_handle_to(&src, dir, name, false).is_ok() {
            let _ = unlink_child_verified(dir, &rec_name, false, rec_id);
        }
        drop(fresh);
        let _ = sweep_entry_recursive(dir, &temp_name, FILE_ATTRIBUTE_DIRECTORY, 0);
        return Err(err);
    }
    verify_private_handle(&fresh, true, true)?;
    drop((src, fresh));
    sweep_entry_verified_id(dir, OsStr::new(&aside), src_id, true)?;
    unlink_child_verified(dir, &rec_name, false, rec_id)?;
    Ok(true)
}

fn recover_ow_locked_entries_with_hook(
    dir: &File,
    mut before_copy: impl FnMut(&File) -> io::Result<()>,
) -> io::Result<usize> {
    verify_private_handle(dir, true, true)?;
    let probe_acc = FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let disp = ChildDisposition::OpenExisting;
    let mut locked = Vec::new();
    for_each_dir_child_id(dir, |name, attrs, enum_id| {
        if enum_id == 0 || (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 || is_reserved_prefix(name) {
            return Ok(std::ops::ControlFlow::Continue(()));
        }
        let is_dir = (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0;
        let kind = if is_dir {
            ChildKind::Directory
        } else {
            ChildKind::File
        };
        let probe = match open_child_no_follow(dir, name, probe_acc, SHARE_ALL, disp, kind) {
            Ok(h) => h,
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::NotFound | ErrorKind::PermissionDenied
                ) || err.raw_os_error() == Some(32) =>
            {
                return Ok(std::ops::ControlFlow::Continue(()));
            }
            Err(err) => return Err(err),
        };
        if nt_file_index(&probe)? == enum_id
            && verify_ow_locked_handle(&probe, is_dir, FILE_GENERIC_READ).is_ok()
        {
            locked.push((name.to_os_string(), is_dir, enum_id));
        }
        Ok(std::ops::ControlFlow::Continue(()))
    })?;
    let mut recovered = 0usize;
    for (name, is_dir, enum_id) in locked {
        before_copy(dir)?;
        let done = if is_dir {
            recover_ow_locked_dir(dir, &name, enum_id)?
        } else {
            recover_ow_locked_file(dir, &name, enum_id)?
        };
        if done {
            recovered += 1;
        }
    }
    Ok(recovered)
}

/// Copy-recovers direct children left with the step-1 read-only owner move-lock DACL
/// to strict owner-only DACLs.
pub(crate) fn recover_ow_locked_entries_in(dir: &File) -> io::Result<usize> {
    recover_ow_locked_entries_with_hook(dir, |_| Ok(()))
}

#[cfg(test)]
fn restore_interrupted_move_dacl_in_with_hook(
    dir: &File,
    before_copy: impl FnMut(&File) -> io::Result<()>,
) -> io::Result<usize> {
    let mut recovered = reconcile_move_recover_records_in(dir)?;
    recovered += recover_ow_locked_entries_with_hook(dir, before_copy)?;
    Ok(recovered)
}

#[cfg(test)]
fn restore_interrupted_move_dacl_in(dir: &File) -> io::Result<usize> {
    restore_interrupted_move_dacl_in_with_hook(dir, |_| Ok(()))
}

/// Sweeps `.fleet-stage-*` and `.fleet-move-*` leftovers inside an open strict private directory.
pub(crate) fn sweep_private_staging_leftovers_in(dir: &File) -> io::Result<bool> {
    verify_private_handle(dir, true, true)?;
    let (mut swept, tag) = (false, b".fleet-move-old-shared-session-".as_slice());
    let vtag = b".fleet-move-old-vault-".as_slice();
    let dtag = b".fleet-delete-vault-".as_slice();
    let rtag = MOVE_RECOVER_REC_PREFIX.as_bytes();
    let children = enumerate_dir_children(dir)?;
    for (name, _) in &children {
        if is_reserved_prefix(name) {
            let b = name.as_encoded_bytes();
            if b.get(..vtag.len())
                .is_some_and(|p| p.eq_ignore_ascii_case(vtag))
                || b.get(..dtag.len())
                    .is_some_and(|p| p.eq_ignore_ascii_case(dtag))
                || b.get(..rtag.len())
                    .is_some_and(|p| p.eq_ignore_ascii_case(rtag))
            {
                return Err(denied("unrecovered private entry"));
            }
        }
    }
    for (name, attrs) in children {
        if is_reserved_prefix(&name) {
            let b = name.as_encoded_bytes();
            swept |= b
                .get(..tag.len())
                .is_some_and(|p| p.eq_ignore_ascii_case(tag));
            sweep_entry_recursive(dir, &name, attrs, 0)?;
        }
    }
    Ok(swept)
}

/// Sweeps `.fleet-stage-*` and `.fleet-move-*` leftovers in strict private directory `dir_path`.
/// Returns `Ok(())` if `dir_path` does not exist; fails closed on non-private dirs or reparse points.
#[cfg(test)]
pub(crate) fn sweep_private_staging_leftovers(dir_path: &Path) -> io::Result<()> {
    match open_existing_private_dir(dir_path) {
        Ok(dir) => sweep_private_staging_leftovers_in(&dir).map(|_| ()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
pub(crate) fn create_test_junction(junc: &Path, target: &Path) {
    use std::os::windows::ffi::OsStrExt as _;
    std::fs::create_dir(junc).unwrap();
    let pr = target.canonicalize().unwrap();
    let pr = fleet_core::win_fs::strip_verbatim(&pr.to_string_lossy());
    let sw: Vec<u16> = OsStr::new(&format!(r"\??\{pr}")).encode_wide().collect();
    let pw: Vec<u16> = OsStr::new(&pr).encode_wide().collect();
    let (sb, pb) = (
        u16::try_from(sw.len() * 2).unwrap(),
        u16::try_from(pw.len() * 2).unwrap(),
    );
    let mut rb = 0xA000_0003u32.to_le_bytes().to_vec();
    for w in [8 + sb + 2 + pb + 2, 0, 0, sb, sb + 2, pb] {
        rb.extend_from_slice(&w.to_le_bytes());
    }
    for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
        rb.extend_from_slice(&u.to_le_bytes());
    }
    let jw = fleet_core::win_ipc_acl::encode_wide_nul(junc.as_os_str()).unwrap();
    let mut ret = 0u32;
    // SAFETY: `jw` is NUL-terminated UTF-16 and `rb` is a valid NTFS mount-point reparse buffer.
    unsafe {
        let raw = wfs::CreateFileW(
            jw.as_ptr(),
            wf::GENERIC_WRITE,
            SHARE_ALL,
            null_mut(),
            3,
            0x0220_0000,
            null_mut(),
        );
        assert_ne!(raw, wf::INVALID_HANDLE_VALUE);
        let h = OwnedHandle::from_raw_handle(raw.cast());
        let ok = DeviceIoControl(
            h.as_raw_handle().cast(),
            0x0009_00A4,
            rb.as_ptr().cast(),
            u32::try_from(rb.len()).unwrap(),
            null_mut(),
            0,
            &raw mut ret,
            null_mut(),
        );
        assert_ne!(ok, 0);
    }
}

#[cfg(test)]
pub(crate) fn test_apply_sddl(path: &Path, sddl: &str, is_dir: bool) {
    let sd = tests::sd_from_sddl(sddl).unwrap();
    let (parent, leaf) = open_parent_and_leaf_no_follow(path).unwrap();
    let kind = if is_dir {
        ChildKind::Directory
    } else {
        ChildKind::File
    };
    let h = open_child_no_follow(
        parent.dir(),
        &leaf,
        wfs::WRITE_DAC | READ_CONTROL | SYNCHRONIZE,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        kind,
    )
    .unwrap();
    apply_protected_dacl(h.as_handle(), sd.0).unwrap();
}

#[cfg(test)]
pub(crate) fn test_sd_snapshot(file: &File) -> String {
    tests::sd_snapshot(file)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::path::PathBuf;

    use fleet_core::win_fs::open_dir_walk_no_follow;
    use fleet_core::win_ipc_acl::{current_user_sid_string, encode_wide_nul};

    use super::*;

    pub(super) fn sd_from_sddl(sddl: &str) -> io::Result<LocalMem> {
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

    pub(super) fn sd_snapshot(f: &File) -> String {
        let (sd, _, _, _g) = query_security(f).unwrap();
        let (mut ptr, mut len) = (null_mut::<u16>(), 0u32);
        let fl = ws::OWNER_SECURITY_INFORMATION | ws::DACL_SECURITY_INFORMATION;
        // SAFETY: `sd` is valid inside `_g`; `ptr` is freed by `LocalMem`.
        let ok = unsafe {
            wsa::ConvertSecurityDescriptorToStringSecurityDescriptorW(
                sd,
                wsa::SDDL_REVISION_1,
                fl,
                &raw mut ptr,
                &raw mut len,
            )
        };
        assert!(ok != 0 && !ptr.is_null());
        let _mem = LocalMem(ptr.cast());
        let n = usize::try_from(len).unwrap();
        // SAFETY: `ptr` points to `n` UTF-16 code units allocated by Win32.
        let slice = unsafe { std::slice::from_raw_parts(ptr, n) };
        String::from_utf16_lossy(slice.strip_suffix(&[0]).unwrap_or(slice))
    }

    fn sid_of(f: &File) -> StableFileId {
        file_identity(f).unwrap().stable_id().unwrap()
    }

    fn cleanup_err(e: &io::Error) -> Option<&io::Error> {
        e.get_ref()
            .and_then(|s| s.downcast_ref::<ChainedError>())
            .and_then(ChainedError::cleanup)
    }

    fn mfw(
        src: (&File, &OsStr, Option<StableFileId>),
        dst: (&File, &OsStr),
        bl: impl FnOnce(wf::HANDLE) -> io::Result<()>,
        bs: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let hk = (
            bl,
            bs,
            file_identity,
            |_: &OsStr| Ok(()),
            default_post_probe,
        );
        move_private_child_into_with(src, dst, false, hk)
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
        let chk = |sddl: String, tok_ba: bool, elev: bool, dir: bool, strict: bool, exp: bool| {
            let sd = sd_from_sddl(&sddl).unwrap();
            let u = user.psid();
            let caller = CallerToken {
                user: u,
                owner: if tok_ba { ba_owner } else { u },
                is_elevated: elev,
            };
            assert_eq!(
                verify_private_sd_for(sd.0, dir, strict, caller).is_ok(),
                exp,
                "{sddl} tok_ba={tok_ba} elev={elev} dir={dir} strict={strict}"
            );
        };
        let fa_dir = format!("(A;OICI;FA;;;{us})");
        let fa_file = format!("(A;;FA;;;{us})");
        let ba_base = format!("O:BAD:P{fa_file}(A;;FA;;;SY)(A;;FA;;;BA)");
        let ba_only = "O:BAD:(A;;FA;;;BA)(A;;FA;;;SY)";
        chk(mk(&format!("P{fa_dir}")), false, false, true, true, true);
        chk(mk(&fa_dir), false, false, true, true, false);
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;WD)")),
            false,
            false,
            true,
            true,
            false,
        );
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;WD)")),
            false,
            false,
            true,
            false,
            false,
        );
        chk(
            mk(&format!("P{fa_dir}(A;IOOI;FR;;;BA)")),
            false,
            false,
            true,
            true,
            false,
        );
        chk(mk(&format!("P{fa_file}")), false, false, true, true, false);
        chk(
            mk(&format!("P(A;OICINP;FA;;;{us})")),
            false,
            false,
            true,
            true,
            false,
        );
        chk(format!("O:BAD:P{fa_dir}"), true, true, true, true, false);
        chk(format!("O:BAD:P{fa_file}"), true, true, false, true, false);
        chk(
            "O:BAD:P(A;;FA;;;BA)".to_owned(),
            true,
            true,
            false,
            true,
            false,
        );
        chk(ba_only.to_owned(), true, false, false, false, false);
        chk(ba_only.to_owned(), true, true, false, false, true);
        chk(ba_only.to_owned(), true, true, false, true, false);
        chk(ba_only.to_owned(), false, true, false, false, false);
        chk(
            format!("{ba_only}(A;;FR;;;WD)"),
            true,
            true,
            false,
            false,
            false,
        );
        chk(ba_base.clone(), true, true, false, false, true);
        chk(
            format!("{ba_base}(A;;FW;;;WD)"),
            true,
            true,
            false,
            false,
            false,
        );
        chk(
            format!("{ba_base}(A;;FA;;;S-1-5-21-0-0-0-1001)"),
            true,
            true,
            false,
            false,
            false,
        );
        chk(mk(&format!("P{fa_file}")), false, false, false, true, true);
        chk(mk(&fa_file), false, false, false, true, false);
        chk(
            mk(&format!("P(D;;FW;;;{us}){fa_dir}")),
            false,
            false,
            true,
            true,
            false,
        );
        chk(
            mk(&format!("P(D;;FW;;;{us}){fa_file}")),
            false,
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
            false,
            true,
        );

        let root = tempfile::tempdir().unwrap();
        let acc = wfs::WRITE_DAC | READ_CONTROL | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        let set_dacl = |path: &Path, body: &str| {
            let (p, l) = open_parent_and_leaf_no_follow(path).unwrap();
            let rw = open_child_no_follow(
                p.dir(),
                &l,
                acc,
                SHARE_ALL,
                ChildDisposition::OpenExisting,
                ChildKind::Directory,
            )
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

        // Trailing separator accepted by `create_private_dir`, rejected by `create_private_file_new`.
        let trail_dir = PathBuf::from(format!(r"{}\", root.path().join("trail-ok").display()));
        let _ = create_private_dir(&trail_dir).unwrap();
        assert_eq!(
            create_private_file_new(&PathBuf::from(format!(
                r"{}\",
                root.path().join("bad-f").display()
            )))
            .unwrap_err()
            .kind(),
            ErrorKind::InvalidInput
        );

        // Tightening refuses a non-empty directory with foreign read access (`WD` or `BU`)
        // without mutating its DACL; an empty directory is tightened and an already owner-only
        // directory with existing files is accepted.
        let priv_dir = root.path().join("priv");
        let id1 = sid_of(&create_private_dir(&priv_dir).unwrap());
        assert_eq!(sid_of(&create_private_dir(&priv_dir).unwrap()), id1);
        for foreign in ["WD", "BU"] {
            set_dacl(&priv_dir, &format!("P{fa_dir}(A;OICI;FR;;;{foreign})"));
            let pre_child = priv_dir.join("pre.txt");
            std::fs::write(&pre_child, b"old").unwrap();
            assert!(open_existing_private_dir(&priv_dir).is_err());
            let before_nonempty = sd_snapshot(&open_dir_walk_no_follow(&priv_dir).unwrap());
            assert_eq!(
                create_private_dir(&priv_dir).unwrap_err().kind(),
                ErrorKind::PermissionDenied
            );
            assert_eq!(
                sd_snapshot(&open_dir_walk_no_follow(&priv_dir).unwrap()),
                before_nonempty
            );
            std::fs::remove_file(&pre_child).unwrap();
        }
        set_dacl(&priv_dir, &format!("P{fa_dir}(A;OICI;FR;;;WD)"));

        // Holding an external `DELETE` handle blocks tightening (`SHARE_NO_DELETE`) without mutating DACL.
        let root_h = open_dir_walk_no_follow(root.path()).unwrap();
        let held_del = open_child_no_follow(
            &root_h,
            OsStr::new("priv"),
            DELETE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        assert_eq!(
            create_private_child_dir(&root_h, OsStr::new("priv"))
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        assert!(open_existing_private_child_dir(&root_h, OsStr::new("priv")).is_err());
        drop(held_del);

        let tightened = create_private_dir(&priv_dir).unwrap();
        assert_eq!(sid_of(&tightened), id1);
        verify_private_handle(&tightened, true, true).unwrap();
        drop(tightened);
        open_existing_private_dir(&priv_dir).unwrap();
        let new_child = priv_dir.join("new.txt");
        std::fs::write(&new_child, b"fresh").unwrap();
        let new_h = fleet_core::win_fs::open_file_walk_no_follow(
            &new_child,
            fleet_core::win_fs::FILE_GENERIC_READ | READ_CONTROL,
            SHARE_ALL,
        )
        .unwrap();
        verify_private_handle(&new_h, false, false).unwrap();
        let (_, _, new_dacl, _ng) = query_security(&new_h).unwrap();
        assert_eq!(acl_ace_count(new_dacl).unwrap(), 1);
        drop(new_h);
        // Existing owner-only directory with state files is accepted.
        assert_eq!(sid_of(&create_private_dir(&priv_dir).unwrap()), id1);
        // Empty plain `mkdir` directory is tightened to an owner-only protected DACL.
        let plain_empty = root.path().join("plain_empty");
        std::fs::create_dir(&plain_empty).unwrap();
        let _ = create_private_dir(&plain_empty).unwrap();
        open_existing_private_dir(&plain_empty).unwrap();

        // Holding a `DELETE` handle on an existing ancestor blocks `create_private_dir` tighten.
        let anc = root.path().join("anc");
        let anc_leaf = anc.join("leaf");
        std::fs::create_dir(&anc).unwrap();
        let _ = create_private_dir(&anc_leaf).unwrap();
        set_dacl(&anc_leaf, &format!("P{fa_dir}(A;OICI;FR;;;WD)"));
        let anc_del = open_child_no_follow(
            &root_h,
            OsStr::new("anc"),
            DELETE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        assert_eq!(
            create_private_dir(&anc_leaf).unwrap_err().raw_os_error(),
            Some(32)
        );
        assert!(open_existing_private_dir(&anc_leaf).is_err());
        drop(anc_del);
        let _ = create_private_dir(&anc_leaf).unwrap();
        open_existing_private_dir(&anc_leaf).unwrap();

        // Intermediate directory creation refuses non-strict `AlreadyExists` without mutating DACL.
        let mid = root.path().join("mid-nonstrict");
        let _ = create_private_dir(&mid).unwrap();
        set_dacl(&mid, &format!("P{fa_dir}(A;OICI;FR;;;WD)"));
        assert_eq!(
            create_private_intermediate_dir(&root_h, OsStr::new("mid-nonstrict"))
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert!(open_existing_private_dir(&mid).is_err());
        create_private_intermediate_dir(&root_h, OsStr::new("priv")).unwrap();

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

        let mut f1 = StagedPrivateFile::create_in(&dir, OsStr::new("tmp-a")).unwrap();
        let id1 = sid_of(&f1.file);
        f1.write_all(b"pay").unwrap();
        f1.write_all(b"load-a").unwrap();
        f1.sync_all().unwrap();
        f1.publish_into(&dir, live, false).unwrap();
        assert_eq!(
            sid_of(&open_child_metadata_allow_reparse(&dir, live).unwrap()),
            id1
        );
        assert!(!dp.join("tmp-a").exists() && std::fs::read(&live_p).unwrap() == b"payload-a");
        let dup = StagedPrivateFile::create_in(&dir, OsStr::new("tmp-dup")).unwrap();
        assert!(dup.publish_into(&dir, live, false).is_err() && !dp.join("tmp-dup").exists());
        let mut f2 = StagedPrivateFile::create_in(&dir, OsStr::new("tmp-b")).unwrap();
        let id2 = sid_of(&f2.file);
        f2.write_all(b"payload-b").unwrap();
        f2.publish_into(&dir, live, true).unwrap();
        assert_eq!(
            sid_of(&open_child_metadata_allow_reparse(&dir, live).unwrap()),
            id2
        );
        assert!(id1 != id2 && std::fs::read(&live_p).unwrap() == b"payload-b");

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
            ChildDisposition::OpenExisting,
            ChildKind::File,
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
        let err = create_private_child_dir_checked(&dir, retry_dir, true, |_| {
            Err(denied("forced dir verify fail"))
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!dp.join("retry-dir").exists());
        let ok_dir = create_private_child_dir(&dir, retry_dir).unwrap();
        verify_private_handle(&ok_dir, true, true).unwrap();
    }

    #[test]
    fn ancestor_pin_single_link_source_check_concurrent_and_rollback() {
        use ErrorKind as K;
        use fleet_core::win_fs::{FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT};
        use std::cell::Cell;
        use std::fs::{self, create_dir};
        use std::os::windows::ffi::OsStrExt as _;
        use std::rc::Rc;
        use std::sync::{Arc, Barrier};
        use wfs::SetFileInformationByHandle as sfi;
        struct HookReset;
        impl Drop for HookReset {
            fn drop(&mut self) {
                RETRY_HOOK.with(|h| *h.borrow_mut() = None);
                FAIL_HANDOFF.with(|f| f.set(false));
                FAIL_STAGE_IO.with(|f| f.set(0));
                MOVE_ORIG_OWNER.with(|o| o.set(null_mut()));
            }
        }
        let (root, outside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let rh = open_dir_walk_no_follow(root.path()).unwrap();
        let oe = ChildDisposition::OpenExisting;
        let (dk, da, os) = (ChildKind::Directory, DIR_READ_ACCESS, OsStr::new);
        let pd = |e: io::Error| assert_eq!(e.kind(), ErrorKind::PermissionDenied);
        let sv = |e: io::Error| assert_eq!(e.raw_os_error(), Some(32));
        let open_d = |p: &File, n: &str, a, s| open_child_no_follow(p, os(n), a, s, oe, dk);
        let (anc, anc_priv) = (root.path().join("anc"), root.path().join("anc/priv"));
        let _ = create_private_dir(&anc_priv).unwrap();
        let adel = open_d(&rh, "anc", DELETE, SHARE_ALL).unwrap();
        sv(create_private_file_new(&anc.join("p.bin")).unwrap_err());
        sv(open_existing_private_dir(&anc_priv).unwrap_err());
        drop(adel);
        open_existing_private_dir(&anc_priv).unwrap();
        drop(create_private_file_new(&anc.join("p.bin")).unwrap());
        let pdir = root.path().join("pdir");
        let pdir_h = create_private_dir(&pdir).unwrap();
        let pf = create_private_file_new_in(&pdir_h, os("sec.bin")).unwrap();
        std::fs::hard_link(pdir.join("sec.bin"), root.path().join("alias.bin")).unwrap();
        pd(verify_private_handle(&pf, false, true).unwrap_err());
        verify_private_handle(&pf, false, false).unwrap();
        drop(pf);
        let ne = create_private_child_dir_checked(&pdir_h, os("ne"), true, |d| {
            let _ = create_private_file_new_in(d, os("c.bin"))?;
            Err(denied("verify fail"))
        })
        .unwrap_err();
        assert!(ne.to_string().contains("rollback delete failed"));
        pd(ne);
        let sh_res = create_private_child_dir_checked(&pdir_h, os("mid_sh"), false, |_| {
            sv(open_d(&pdir_h, "mid_sh", wfs::WRITE_DAC | da, SHARE_ALL).unwrap_err());
            Err(denied("verify fail"))
        });
        pd(sh_res.unwrap_err());
        assert!(!pdir.join("mid_sh").exists());
        FAIL_HANDOFF.with(|f| f.set(true));
        let ho_err = create_private_child_dir(&pdir_h, os("keep_ho")).unwrap_err();
        assert_eq!(ho_err.kind(), K::Other);
        assert!(pdir.join("keep_ho").is_dir());
        open_existing_private_dir(&pdir.join("keep_ho")).unwrap();
        let (live_p, live_f) = (pdir.join("live.bin"), os("live.bin"));
        let mut lf = create_private_file_new_in(&pdir_h, live_f).unwrap();
        lf.write_all(b"keep").unwrap();
        drop(lf);
        drop(create_private_child_dir(&pdir_h, os("sdir")).unwrap());
        let dacc = DELETE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
        let ck = |r: io::Result<()>, k| assert_eq!(r.unwrap_err().kind(), k);
        let mvd = |s, e, d, n| move_private_dir_into(&pdir_h, os(s), e, d, os(n));
        let mvf = |s, e, n| move_private_file_into(&pdir_h, os(s), e, &pdir_h, os(n));
        let of = |n, a| open_child_no_follow(&pdir_h, os(n), a, SHARE_ALL, oe, ChildKind::File);
        let id = sid_of(&open_d(&pdir_h, "sdir", da, SHARE_ALL).unwrap());
        let bi = |x: StableFileId| Some((x.0, x.1 ^ 1));
        ck(mvd("sdir", None, &pdir_h, "live.bin"), K::AlreadyExists);
        ck(mvd("sdir", bi(id), &pdir_h, "sx"), K::ResourceBusy);
        pd(mvd("sdir", Some(id), &rh, "sx").unwrap_err());
        let held = open_d(&pdir_h, "sdir", DELETE, SHARE_ALL).unwrap();
        let held_e = mvd("sdir", Some(id), &pdir_h, "sdir_moved").unwrap_err();
        let held_os = std::error::Error::source(&held_e)
            .and_then(|s| s.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        assert!(held_e.to_string().contains("open source") && held_os == Some(32));
        drop(held);
        mvd("sdir", Some(id), &pdir_h, "sdir_moved").unwrap();
        assert!(pdir.join("sdir_moved").is_dir() && !pdir.join("sdir").exists());
        let fid = sid_of(&create_private_file_new_in(&pdir_h, os("fmove.bin")).unwrap());
        ck(mvd("fmove.bin", None, &pdir_h, "fd"), K::NotADirectory);
        ck(mvf("fmove.bin", bi(fid), "fd"), K::ResourceBusy);
        mvf("fmove.bin", Some(fid), "fmove_dst").unwrap();
        assert!(pdir.join("fmove_dst").is_file() && !pdir.join("fmove.bin").exists());
        let u_sid = current_user_sid().unwrap();
        let dacl_ctrl = |f: &File| -> (u16, io::Result<bool>) {
            let (sd, _, dacl, _g) = query_security(f).unwrap();
            let (mut c, mut r) = (0u16, 0u32);
            // SAFETY: `sd` is valid inside `_g`.
            let ok = unsafe { ws::GetSecurityDescriptorControl(sd, &raw mut c, &raw mut r) };
            assert_ne!(ok, 0);
            (c, verify_safe_to_tighten(dacl, u_sid.psid()))
        };
        drop(create_private_child_dir(&pdir_h, os("pubd")).unwrap());
        let wd_sd = sd_from_sddl("D:P(A;OICI;FA;;;WD)").unwrap();
        let pub_h = open_d(&pdir_h, "pubd", wfs::WRITE_DAC | dacc, SHARE_ALL).unwrap();
        apply_protected_dacl(pub_h.as_handle(), wd_sd.0).unwrap();
        let pubd_before = sd_snapshot(&pub_h);
        drop(pub_h);
        pd(mvd("pubd", None, &pdir_h, "pubd_mv").unwrap_err());
        assert!(pdir.join("pubd").is_dir() && !pdir.join("pubd_mv").exists());
        let pubd_after = open_d(&pdir_h, "pubd", da, SHARE_ALL).unwrap();
        let (pc, ps) = dacl_ctrl(&pubd_after);
        assert_ne!(pc & ws::SE_DACL_PROTECTED, 0);
        pd(ps.unwrap_err());
        assert_eq!(sd_snapshot(&pubd_after), pubd_before);
        drop(pubd_after);
        create_dir(pdir.join("inhd")).unwrap();
        let inhd_h = open_d(&pdir_h, "inhd", da, SHARE_ALL).unwrap();
        assert_eq!(dacl_ctrl(&inhd_h).0 & ws::SE_DACL_PROTECTED, 0);
        let inhd_before = sd_snapshot(&inhd_h);
        drop(inhd_h);
        pd(mvd("inhd", None, &pdir_h, "inhd_mv").unwrap_err());
        assert!(pdir.join("inhd").is_dir() && !pdir.join("inhd_mv").exists());
        let inhd_after = open_d(&pdir_h, "inhd", da, SHARE_ALL).unwrap();
        assert_eq!(dacl_ctrl(&inhd_after).0 & ws::SE_DACL_PROTECTED, 0);
        assert_eq!(sd_snapshot(&inhd_after), inhd_before);
        drop(inhd_after);
        drop(create_private_file_new_in(&pdir_h, os("pubf.bin")).unwrap());
        let pubf_h = of("pubf.bin", wfs::WRITE_DAC | dacc).unwrap();
        apply_protected_dacl(
            pubf_h.as_handle(),
            sd_from_sddl("D:P(A;;FA;;;WD)").unwrap().0,
        )
        .unwrap();
        let pubf_before = sd_snapshot(&pubf_h);
        drop(pubf_h);
        let mut saw_pubf = false;
        let pubf_l = (&pdir_h, os("pubf.bin"), None);
        pd(mfw(
            pubf_l,
            (&pdir_h, os("pubf_mv.bin")),
            |ev| {
                saw_pubf = !ev.is_null();
                Ok(())
            },
            || Ok(()),
        )
        .unwrap_err());
        assert!(saw_pubf && pdir.join("pubf.bin").is_file() && !pdir.join("pubf_mv.bin").exists());
        let pubf_after = of("pubf.bin", dacc).unwrap();
        let (pfc, pfs) = dacl_ctrl(&pubf_after);
        assert_ne!(pfc & ws::SE_DACL_PROTECTED, 0);
        pd(pfs.unwrap_err());
        assert_eq!(sd_snapshot(&pubf_after), pubf_before);
        drop(pubf_after);
        let junc = pdir.join("junc");
        drop(create_private_child_dir(&pdir_h, os("junc")).unwrap());
        let pr = outside.path().canonicalize().unwrap();
        let pr = fleet_core::win_fs::strip_verbatim(&pr.to_string_lossy());
        let sw: Vec<u16> = os(&format!(r"\??\{pr}")).encode_wide().collect();
        let pw: Vec<u16> = os(&pr).encode_wide().collect();
        let u16b = |v: &[u16]| u16::try_from(v.len() * 2).unwrap();
        let (sb, pb) = (u16b(&sw), u16b(&pw));
        let mut rb = 0xA000_0003u32.to_le_bytes().to_vec();
        for w in [8 + sb + 2 + pb + 2, 0, 0, sb, sb + 2, pb] {
            rb.extend_from_slice(&w.to_le_bytes());
        }
        for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
            rb.extend_from_slice(&u.to_le_bytes());
        }
        let set_rp_h = |fh: &File, buf: &[u8]| -> io::Result<()> {
            let (mut ret, rl, z) = (0u32, u32::try_from(buf.len()).unwrap(), null_mut());
            let (h, bp) = (fh.as_raw_handle().cast(), buf.as_ptr().cast());
            // SAFETY: `fh` has `FILE_WRITE_ATTRIBUTES` and `buf` is a valid reparse buffer.
            let ok =
                unsafe { DeviceIoControl(h, 0x0009_00A4, bp, rl, z, 0, &raw mut ret, null_mut()) };
            (ok != 0).then_some(()).ok_or_else(io::Error::last_os_error)
        };
        let open_rp = |p: &Path, acc: u32| -> io::Result<File> {
            let jw = encode_wide_nul(p.as_os_str()).unwrap();
            // SAFETY: `jw` is NUL-terminated UTF-16 (`BACKUP_SEMANTICS | OPEN_REPARSE_POINT`).
            let r = unsafe {
                wfs::CreateFileW(
                    jw.as_ptr(),
                    acc,
                    SHARE_ALL,
                    null_mut(),
                    3,
                    0x0220_0000,
                    null_mut(),
                )
            };
            (r != wf::INVALID_HANDLE_VALUE)
                // SAFETY: `CreateFileW` returned an owned valid handle.
                .then(|| unsafe { File::from_raw_handle(r.cast()) })
                .ok_or_else(io::Error::last_os_error)
        };
        let rp = |p: &Path, b: &[u8]| {
            open_rp(p, wfs::FILE_WRITE_ATTRIBUTES).and_then(|f| set_rp_h(&f, b))
        };
        let jh = open_rp(&junc, wf::GENERIC_WRITE | wfs::WRITE_DAC | dacc).unwrap();
        set_rp_h(&jh, &rb).unwrap();
        apply_protected_dacl(
            jh.as_handle(),
            owner_only_sd(true).unwrap().raw_descriptor(),
        )
        .unwrap();
        assert!(file_identity(&jh).unwrap().is_reparse_point());
        let (jsd, jown, jdacl, jg) = query_security(&jh).unwrap();
        verify_private_secinfo((jsd, jown, jdacl), true, true).unwrap();
        drop(jg);
        let j_before = sd_snapshot(&jh);
        drop(jh);
        let je = mvd("junc", None, &pdir_h, "junc_mv").unwrap_err();
        assert!(
            je.to_string()
                .contains("locked entry failed identity check")
        );
        pd(je);
        assert!(!pdir.join("junc_mv").exists());
        let jh_after = open_rp(&junc, dacc).unwrap();
        assert!(file_identity(&jh_after).unwrap().is_reparse_point());
        assert_eq!(sd_snapshot(&jh_after), j_before);
        drop(jh_after);
        let j_stg = StagedPrivateFile::create_in(&pdir_h, os("junc_stg.bin")).unwrap();
        let j_re = j_stg.publish_into(&pdir_h, os("junc"), true).unwrap_err();
        assert!(
            j_re.to_string()
                .contains("replace target is not a regular file")
        );
        pd(j_re);
        assert!(!pdir.join("junc_stg.bin").exists());
        assert!(
            file_identity(&open_rp(&junc, dacc).unwrap())
                .unwrap()
                .is_reparse_point()
        );
        std::fs::remove_dir(&junc).unwrap();
        let ba_sd = sd_from_sddl("O:BAD:P(A;;FA;;;BA)").unwrap();
        let ba_owner = sd_owner(ba_sd.0);
        let (mut saw_own_f, mut saw_own_d) = (false, false);
        let own_f_before = sd_snapshot(&of("pubf.bin", dacc).unwrap());
        MOVE_ORIG_OWNER.with(|o| o.set(ba_owner));
        let own_fe = mfw(
            (&pdir_h, os("pubf.bin"), None),
            (&pdir_h, os("own_f_mv.bin")),
            |_| {
                saw_own_f = true;
                Ok(())
            },
            || Ok(()),
        )
        .unwrap_err();
        assert!(!own_fe.to_string().contains("oplock release failed"));
        pd(own_fe);
        assert!(
            !saw_own_f && pdir.join("pubf.bin").is_file() && !pdir.join("own_f_mv.bin").exists()
        );
        assert_eq!(sd_snapshot(&of("pubf.bin", dacc).unwrap()), own_f_before);
        let own_d_before = sd_snapshot(&open_d(&pdir_h, "pubd", da, SHARE_ALL).unwrap());
        MOVE_ORIG_OWNER.with(|o| o.set(ba_owner));
        let own_de = move_private_child_into_with(
            (&pdir_h, os("pubd"), None),
            (&pdir_h, os("own_d_mv")),
            true,
            (
                |_| {
                    saw_own_d = true;
                    Ok(())
                },
                || Ok(()),
                file_identity,
                |_: &OsStr| Ok(()),
                default_post_probe,
            ),
        )
        .unwrap_err();
        pd(own_de);
        assert!(!saw_own_d && pdir.join("pubd").is_dir() && !pdir.join("own_d_mv").exists());
        assert_eq!(
            sd_snapshot(&open_d(&pdir_h, "pubd", da, SHARE_ALL).unwrap()),
            own_d_before
        );
        verify_strict_owner_sid(u_sid.psid()).unwrap();
        pd(verify_strict_owner_sid(null_mut()).unwrap_err());
        pd(verify_strict_owner_sid(ba_owner).unwrap_err());
        let np_f = create_private_file_new_in(&rh, os("np_f.bin")).unwrap();
        let np_f_before = sd_snapshot(&np_f);
        drop(np_f);
        let np_d = create_private_child_dir(&rh, os("np_d")).unwrap();
        let np_d_before = sd_snapshot(&np_d);
        drop(np_d);
        pd(
            move_private_file_into(&rh, os("np_f.bin"), None, &pdir_h, os("np_f_mv.bin"))
                .unwrap_err(),
        );
        assert!(root.path().join("np_f.bin").is_file() && !pdir.join("np_f_mv.bin").exists());
        assert_eq!(
            sd_snapshot(
                &open_child_no_follow(&rh, os("np_f.bin"), dacc, SHARE_ALL, oe, ChildKind::File)
                    .unwrap()
            ),
            np_f_before
        );
        pd(move_private_dir_into(&rh, os("np_d"), None, &pdir_h, os("np_d_mv")).unwrap_err());
        assert!(root.path().join("np_d").is_dir() && !pdir.join("np_d_mv").exists());
        assert_eq!(
            sd_snapshot(&open_d(&rh, "np_d", da, SHARE_ALL).unwrap()),
            np_d_before
        );
        let (stg_p, mut fb) = (pdir.join("stg.bin"), [0x42u8; 24]);
        fb[1..8].fill(0);
        let mut stg = StagedPrivateFile::create_in(&pdir_h, os("stg.bin")).unwrap();
        stg.write_all(b"new").unwrap();
        let stg_r = stg.publish_into_with(
            &pdir_h,
            live_f,
            true,
            || {
                assert_eq!(rp(&stg_p, &fb).unwrap_err().raw_os_error(), Some(5));
                pd(of("stg.bin", wfs::WRITE_DAC).unwrap_err());
                Err(denied("abort"))
            },
            |_, _| Ok(()),
        );
        pd(stg_r.unwrap_err());
        assert!(!stg_p.exists() && fs::read(&live_p).unwrap() == b"keep");
        let nt_open_wd = |dir: &File, name: &OsStr| -> io::Result<File> {
            type V = *mut c_void;
            #[repr(C)]
            struct Us(u16, u16, *mut u16);
            #[repr(C)]
            struct Oa(u32, V, *mut Us, u32, V, V);
            #[link(name = "ntdll")]
            unsafe extern "system" {
                fn NtCreateFile(
                    h: *mut V,
                    a: u32,
                    o: *mut Oa,
                    i: *mut [usize; 2],
                    l: *mut i64,
                    t: u32,
                    s: u32,
                    d: u32,
                    p: u32,
                    e: V,
                    n: u32,
                ) -> i32;
            }
            let mut w: Vec<u16> = name.encode_wide().collect();
            let b = u16::try_from(w.len() * 2).unwrap();
            let (mut us, mut h, mut io, z) =
                (Us(b, b, w.as_mut_ptr()), null_mut(), [0; 2], null_mut());
            let mut oa = Oa(
                u32::try_from(size_of::<Oa>()).unwrap(),
                dir.as_raw_handle(),
                &raw mut us,
                0x40,
                z,
                z,
            );
            // SAFETY: `dir`, `oa`, and `us` remain alive across `NtCreateFile(WRITE_DAC)`.
            let st = unsafe {
                NtCreateFile(
                    &raw mut h,
                    wfs::WRITE_DAC,
                    &raw mut oa,
                    &raw mut io,
                    null_mut(),
                    0x80,
                    SHARE_ALL,
                    1,
                    0x0020_0040,
                    z,
                    0,
                )
            };
            if st < 0 {
                return Err(io::Error::other(format!("nt 0x{:08x}", st.cast_unsigned())));
            }
            // SAFETY: `NtCreateFile` returned an owned valid handle.
            Ok(unsafe { File::from_raw_handle(h) })
        };
        let (pdir_pub, mut pub_t) = (pdir_h.try_clone().unwrap(), None);
        let mut pub_wd = StagedPrivateFile::create_in(&pdir_h, os("pub_wd.bin")).unwrap();
        pub_wd.write_all(b"content").unwrap();
        let pub_wde = pub_wd
            .publish_into_with(
                &pdir_h,
                live_f,
                true,
                || Ok(()),
                |_, ev| {
                    pub_t = Some(std::thread::spawn(move || {
                        nt_open_wd(&pdir_pub, os("pub_wd.bin"))
                    }));
                    // SAFETY: `ev` is the armed oplock's manual-reset event handle.
                    let w = unsafe { wth::WaitForSingleObject(ev, 5000) };
                    assert_eq!(w, wf::WAIT_OBJECT_0);
                    Ok(())
                },
            )
            .unwrap_err();
        let _ = pub_t.unwrap().join().unwrap();
        assert!(pub_wde.to_string().contains("oplock broken"));
        pd(pub_wde);
        assert!(!pdir.join("pub_wd.bin").exists() && fs::read(&live_p).unwrap() == b"keep");
        let mut pre_h = None;
        let pre_r = StagedPrivateFile::create_in_with(
            &pdir_h,
            os("pre_wd.bin"),
            |_| {
                pre_h = Some(nt_open_wd(&pdir_h, os("pre_wd.bin"))?);
                Ok(())
            },
            |_| Ok(()),
            apply_protected_dacl,
        );
        let pre_e = pre_r.unwrap_err();
        assert!(pre_e.to_string().contains("oplock arm failed"));
        assert!(pre_h.is_some());
        drop(pre_h);
        assert!(!pdir.join("pre_wd.bin").exists());
        let (pdir_c, mut conc_t) = (pdir_h.try_clone().unwrap(), None);
        let conc_r = StagedPrivateFile::create_in_with(
            &pdir_h,
            os("conc_wd.bin"),
            |_| Ok(()),
            |ev| {
                conc_t = Some(std::thread::spawn(move || {
                    nt_open_wd(&pdir_c, os("conc_wd.bin"))
                }));
                // SAFETY: `ev` is the armed oplock's manual-reset event handle.
                let w = unsafe { wth::WaitForSingleObject(ev, 5000) };
                assert_eq!(w, wf::WAIT_OBJECT_0);
                Ok(())
            },
            apply_protected_dacl,
        );
        let conc_e = conc_r.unwrap_err();
        assert!(conc_e.to_string().contains("oplock broken"));
        pd(conc_e);
        let _ = conc_t.unwrap().join().unwrap();
        assert!(!pdir.join("conc_wd.bin").exists());
        let (pdir_b, ro_b, mut brk_t) = (
            pdir_h.try_clone().unwrap(),
            of("live.bin", READ_CONTROL).unwrap(),
            None,
        );
        let brk_e = StagedPrivateFile::create_in_with(
            &pdir_h,
            os("brk_dacl.bin"),
            |_| Ok(()),
            |ev| {
                brk_t = Some(std::thread::spawn(move || {
                    nt_open_wd(&pdir_b, os("brk_dacl.bin"))
                }));
                // SAFETY: `ev` is the armed oplock's manual-reset event handle.
                let w = unsafe { wth::WaitForSingleObject(ev, 5000) };
                assert_eq!(w, wf::WAIT_OBJECT_0);
                Ok(())
            },
            |_, sd| apply_protected_dacl(ro_b.as_handle(), sd),
        )
        .unwrap_err();
        let _ = brk_t.unwrap().join().unwrap();
        let brk_os = std::error::Error::source(&brk_e)
            .and_then(|s| s.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        assert!(
            brk_e
                .to_string()
                .contains("oplock release failed: oplock broken")
                && brk_os == Some(5)
        );
        pd(brk_e);
        assert!(!pdir.join("brk_dacl.bin").exists());
        let sync_f = create_private_file_new_in(&pdir_h, os("sync_op.bin")).unwrap();
        let sync_e = Oplock::arm(&sync_f).err().unwrap();
        assert_ne!(sync_e.kind(), K::PermissionDenied);
        assert!(sync_e.to_string().contains("oplock arm failed"));
        drop(sync_f);
        let (wt, wo, wf_e, ab) = (
            wf::WAIT_TIMEOUT,
            wf::WAIT_OBJECT_0,
            wf::WAIT_FAILED,
            wf::ERROR_OPERATION_ABORTED,
        );
        let src_os = |e: &io::Error| {
            std::error::Error::source(e)
                .and_then(|s| s.downcast_ref::<io::Error>())
                .and_then(io::Error::raw_os_error)
        };
        let cleanup_os = |e: &io::Error| cleanup_err(e).and_then(io::Error::raw_os_error);
        let mk_oc = OplockCancel;
        check_oplock_cancel(mk_oc(wt, 0, (1, 0), None, wo, 0, 0, ab)).unwrap();
        let fb_ok =
            check_oplock_cancel(mk_oc(wt, 0, (0, 5), Some((1, 0)), wo, 0, 0, ab)).unwrap_err();
        assert!(
            fb_ok.kind() == K::PermissionDenied
                && src_os(&fb_ok) == Some(5)
                && cleanup_err(&fb_ok).is_none()
                && fb_ok.to_string().contains("targeted=")
                && fb_ok.to_string().contains("fallback=ok")
        );
        // Initial-signal (ws == WAIT_OBJECT_0) outcomes with c1=(0, ERROR_NOT_FOUND):
        let nf = wf::ERROR_NOT_FOUND;
        let sig_brk = check_oplock_cancel(mk_oc(wo, 0, (0, nf), None, wo, 0, 1, 0)).unwrap_err();
        assert!(
            sig_brk.kind() == K::PermissionDenied
                && sig_brk.to_string() == "oplock broken"
                && cleanup_err(&sig_brk).is_none()
        );
        let sig_ab = check_oplock_cancel(mk_oc(wo, 0, (0, nf), None, wo, 0, 0, ab)).unwrap_err();
        assert!(
            sig_ab.kind() == os_err(ab).kind()
                && sig_ab.kind() != K::PermissionDenied
                && src_os(&sig_ab) == Some(995)
                && cleanup_err(&sig_ab).is_none()
                && sig_ab.to_string().contains("oplock signaled before abort")
                && !sig_ab.to_string().contains("oplock broken")
                && !sig_ab.to_string().contains("oplock cancel")
        );
        let sig_err = check_oplock_cancel(mk_oc(wo, 0, (0, nf), None, wo, 0, 0, 6)).unwrap_err();
        assert!(
            sig_err.kind() == os_err(6).kind()
                && sig_err.kind() != K::PermissionDenied
                && src_os(&sig_err) == Some(6)
                && cleanup_err(&sig_err).is_none()
                && sig_err
                    .to_string()
                    .contains("oplock overlapped result failed")
                && !sig_err.to_string().contains("oplock broken")
                && !sig_err.to_string().contains("oplock cancel")
        );
        // Targeted cancel failure, fallback outcome, and completion error combinations:
        for (oc, k, p_os, c_os, needle) in [
            (
                mk_oc(wo, 0, (0, nf), None, wt, 0, 0, 0),
                K::TimedOut,
                None,
                Some(None),
                "oplock event signaled; oplock reap timed out",
            ),
            (
                mk_oc(wf_e, 5, (1, 0), None, wo, 0, 0, ab),
                K::PermissionDenied,
                Some(5),
                Some(Some(995)),
                "oplock wait failed",
            ),
            (
                mk_oc(0x80, 0, (1, 0), None, wo, 0, 0, ab),
                K::Other,
                None,
                Some(Some(995)),
                "oplock aborted after wait error",
            ),
            (
                mk_oc(wt, 0, (1, 0), None, wf_e, 5, 0, 0),
                K::PermissionDenied,
                Some(5),
                Some(None),
                "oplock reap wait failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wt, 0, 0, 0),
                K::PermissionDenied,
                Some(5),
                None,
                "fallback=",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((1, 0)), wt, 0, 0, 0),
                os_err(87).kind(),
                Some(87),
                None,
                "oplock reap timed out",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wf_e, 6, 0, 0),
                K::PermissionDenied,
                Some(5),
                None,
                "oplock reap wait failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wo, 0, 0, ab),
                K::PermissionDenied,
                Some(5),
                None,
                "oplock aborted after cancel failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), None, wo, 0, 0, ab),
                os_err(87).kind(),
                Some(87),
                Some(Some(995)),
                "oplock aborted after cancel failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wo, 0, 1, 0),
                K::PermissionDenied,
                Some(5),
                Some(Some(87)),
                "oplock broken",
            ),
            (
                mk_oc(wt, 0, (0, nf), None, wo, 0, 0, ab),
                os_err(ab).kind(),
                Some(995),
                Some(None),
                "oplock aborted before cancel",
            ),
            (
                mk_oc(wt, 0, (0, nf), None, wo, 0, 0, 6),
                os_err(6).kind(),
                Some(6),
                Some(None),
                "oplock overlapped result failed",
            ),
            (
                mk_oc(wt, 0, (0, nf), None, wo, 0, 1, 0),
                K::PermissionDenied,
                None,
                Some(None),
                "oplock broken",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((1, 0)), wo, 0, 0, 5),
                os_err(87).kind(),
                Some(87),
                Some(Some(5)),
                "oplock overlapped result failed",
            ),
            (
                mk_oc(wo, 0, (0, 87), Some((1, 0)), wo, 0, 0, ab),
                os_err(87).kind(),
                Some(87),
                Some(Some(995)),
                "oplock signaled before abort",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((1, 0)), wf_e, 6, 0, 0),
                os_err(87).kind(),
                Some(87),
                Some(Some(6)),
                "oplock reap wait failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, nf)), wo, 0, 0, ab),
                os_err(87).kind(),
                Some(87),
                None,
                "oplock aborted before cancel",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, nf)), wo, 0, 0, 6),
                os_err(87).kind(),
                Some(87),
                None,
                "oplock overlapped result failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, nf)), wo, 0, 1, 0),
                K::PermissionDenied,
                Some(87),
                Some(Some(1168)),
                "oplock broken",
            ),
            (
                mk_oc(wt, 0, (0, 87), None, wo, 0, 0, 5),
                os_err(87).kind(),
                Some(87),
                Some(Some(5)),
                "oplock overlapped result failed",
            ),
            (
                mk_oc(wt, 0, (1, 0), None, wo, 0, 0, 5),
                K::PermissionDenied,
                Some(5),
                Some(None),
                "oplock overlapped result failed",
            ),
        ] {
            let e = check_oplock_cancel(oc).unwrap_err();
            assert_eq!(e.kind(), k, "{e}");
            assert_eq!(src_os(&e), p_os, "{e}");
            match c_os {
                Some(Some(exp_c)) => assert_eq!(cleanup_os(&e), Some(exp_c), "{e}"),
                Some(None) => assert!(cleanup_err(&e).is_none(), "{e}"),
                None => {}
            }
            assert!(e.to_string().contains(needle), "{e}");
            if needle != "oplock broken" {
                assert!(!e.to_string().contains("oplock broken"), "{e}");
            }
        }
        let fb_to =
            check_oplock_cancel(mk_oc(wt, 0, (0, 87), Some((1, 0)), wt, 0, 0, 0)).unwrap_err();
        assert_eq!(src_os(&fb_to), Some(87));
        assert_eq!(cleanup_err(&fb_to).map(io::Error::kind), Some(K::TimedOut));
        for (oc, k, p_os, c1_os, c2_os, needle) in [
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wo, 0, 0, 6),
                K::PermissionDenied,
                5,
                6,
                87,
                "oplock overlapped result failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, 5)), wo, 0, 0, ab),
                K::PermissionDenied,
                5,
                995,
                87,
                "oplock aborted after cancel failed",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, nf)), wo, 0, 0, ab),
                os_err(87).kind(),
                87,
                995,
                1168,
                "oplock aborted before cancel",
            ),
            (
                mk_oc(wt, 0, (0, 87), Some((0, nf)), wo, 0, 0, 6),
                os_err(87).kind(),
                87,
                6,
                1168,
                "oplock overlapped result failed",
            ),
        ] {
            let e = check_oplock_cancel(oc).unwrap_err();
            assert_eq!(e.kind(), k, "{e}");
            assert_eq!(src_os(&e), Some(p_os), "{e}");
            let c = cleanup_err(&e).unwrap();
            assert_eq!(src_os(c), Some(c1_os), "{e}");
            assert_eq!(cleanup_os(c), Some(c2_os), "{e}");
            assert!(e.to_string().contains(needle), "{e}");
        }
        let mut sig_cancel_calls = 0usize;
        let (sig_raw_ab, sig_raw_done) = cancel_reap_raw(
            null_mut(),
            null_mut(),
            ptr::null(),
            |_, _| (wo, 0),
            |_, _| {
                sig_cancel_calls += 1;
                (0, nf)
            },
            |_, _| (0, ab),
        );
        assert!(sig_raw_done && sig_cancel_calls == 1);
        let sig_raw_e = check_oplock_cancel(sig_raw_ab).unwrap_err();
        assert_eq!(src_os(&sig_raw_e), Some(995));
        assert!(cleanup_err(&sig_raw_e).is_none());
        let (mut waits, mut ov_calls) = (Vec::new(), 0usize);
        let (to_res, to_done) = cancel_reap_raw(
            null_mut(),
            null_mut(),
            ptr::null(),
            |_, ms| {
                waits.push(ms);
                (wt, 0)
            },
            |_, _| (1, 0),
            |_, _| {
                ov_calls += 1;
                (0, ab)
            },
        );
        assert!(
            waits == [0, OPLOCK_REAP_TIMEOUT_MS]
                && waits[1] < wth::INFINITE
                && !to_done
                && ov_calls == 0
        );
        let to_err = check_oplock_cancel(to_res).unwrap_err();
        assert!(
            to_err.kind() == K::TimedOut && to_err.to_string().contains("oplock reap timed out")
        );
        let (ok_res, ok_done) = cancel_reap_raw(
            null_mut(),
            null_mut(),
            ptr::null(),
            |_, ms| (if ms == 0 { wt } else { wo }, 0),
            |_, _| (1, 0),
            |_, _| {
                ov_calls += 1;
                (0, ab)
            },
        );
        assert!(ok_done && ov_calls == 1 && check_oplock_cancel(ok_res).is_ok());
        for (oc, parts) in [
            (
                mk_oc(wf_e, 5, (0, 87), Some((0, 1168)), wo, 0, 0, 6),
                [
                    "oplock wait failed",
                    "targeted=",
                    "fallback=",
                    "oplock overlapped result failed",
                ],
            ),
            (
                mk_oc(wf_e, 5, (0, 87), Some((1, 0)), wt, 0, 0, 0),
                [
                    "oplock wait failed",
                    "targeted=",
                    "fallback=ok",
                    "oplock reap timed out",
                ],
            ),
        ] {
            let m = check_oplock_cancel(oc).unwrap_err().to_string();
            assert!(parts.iter().all(|s| m.contains(s)), "{m}");
        }
        pd(StagedPrivateFile::create_in(&rh, os("untrusted.bin")).unwrap_err());
        assert!(!root.path().join("untrusted.bin").exists());
        let mut bad_dst = StagedPrivateFile::create_in(&pdir_h, os("bd.bin")).unwrap();
        bad_dst.write_all(b"x").unwrap();
        pd(bad_dst.publish_into(&rh, live_f, true).unwrap_err());
        assert!(!pdir.join("bd.bin").exists() && !root.path().join("live.bin").exists());
        let dst_f = of("live.bin", dacc).unwrap();
        let stg_df = StagedPrivateFile::create_in(&pdir_h, os("df.bin")).unwrap();
        pd(stg_df.publish_into(&dst_f, os("x.bin"), true).unwrap_err());
        assert!(!pdir.join("df.bin").exists() && fs::read(&live_p).unwrap() == b"keep");
        pd(move_private_file_into(&pdir_h, os("fmove_dst"), None, &dst_f, os("x")).unwrap_err());
        drop(dst_f);
        let nodc = pdir.join("nodc");
        let nodc_h = create_private_child_dir(&pdir_h, os("nodc")).unwrap();
        let mut nk_f = create_private_file_new_in(&nodc_h, live_f).unwrap();
        nk_f.write_all(b"keep").unwrap();
        drop(nk_f);
        let us = current_user_sid_string().unwrap();
        let nodc_sd = sd_from_sddl(&format!("O:{us}D:P(A;OICI;0x001F01BF;;;{us})")).unwrap();
        let nodc_w = open_d(&pdir_h, "nodc", wfs::WRITE_DAC | dacc, SHARE_ALL).unwrap();
        apply_protected_dacl(nodc_w.as_handle(), nodc_sd.0).unwrap();
        pd(StagedPrivateFile::create_in(&nodc_h, os("ndc2.bin")).unwrap_err());
        assert!(!nodc.join("ndc2.bin").exists());
        let stg_ndc = StagedPrivateFile::create_in(&pdir_h, os("ndc.bin")).unwrap();
        pd(stg_ndc.publish_into(&nodc_h, live_f, true).unwrap_err());
        assert!(
            !pdir.join("ndc.bin").exists() && fs::read(nodc.join("live.bin")).unwrap() == b"keep"
        );
        let sd_d = owner_only_sd(true).unwrap();
        apply_protected_dacl(nodc_w.as_handle(), sd_d.raw_descriptor()).unwrap();
        drop((nodc_w, nodc_h));
        let ow = OwnerOnlySd::from_dacl_body("(A;;FR;;;OW)").unwrap();
        let mk_stg = |file| StagedPrivateFile {
            file,
            offset: 0,
            published: false,
            failed: None,
            synced: true,
            temp_source: None,
        };
        let us_f = mk_stg(create_private_file_new_in(&pdir_h, os("u.bin")).unwrap());
        pd(us_f.publish_into(&pdir_h, live_f, true).unwrap_err());
        assert!(!pdir.join("u.bin").exists() && fs::read(&live_p).unwrap() == b"keep");
        let rp_f = create_private_file_new_in(&pdir_h, os("rp_ow.bin")).unwrap();
        rp(&pdir.join("rp_ow.bin"), &fb).unwrap();
        let rp_w = nt_open_wd(&pdir_h, os("rp_ow.bin")).unwrap();
        apply_protected_dacl(rp_w.as_handle(), ow.raw_descriptor()).unwrap();
        drop(rp_w);
        assert!(file_identity(&rp_f).unwrap().is_reparse_point());
        pd(mk_stg(rp_f)
            .publish_into(&pdir_h, live_f, true)
            .unwrap_err());
        assert!(!pdir.join("rp_ow.bin").exists() && fs::read(&live_p).unwrap() == b"keep");
        let rp_tgt_p = pdir.join("rp_tgt.bin");
        drop(create_private_file_new_in(&pdir_h, os("rp_tgt.bin")).unwrap());
        rp(&rp_tgt_p, &fb).unwrap();
        let rp_rep = StagedPrivateFile::create_in(&pdir_h, os("rp_rep.bin")).unwrap();
        let rp_re = rp_rep
            .publish_into(&pdir_h, os("rp_tgt.bin"), true)
            .unwrap_err();
        assert!(
            rp_re.kind() == K::PermissionDenied
                && rp_re
                    .to_string()
                    .contains("replace target is not a regular file")
        );
        assert!(!pdir.join("rp_rep.bin").exists());
        let rp_chk = open_rp(&rp_tgt_p, dacc).unwrap();
        assert!(file_identity(&rp_chk).unwrap().is_reparse_point());
        delete_handle(&rp_chk).unwrap();
        drop(rp_chk);
        let rp_rechk_p = pdir.join("rp_rechk.bin");
        let mut rp_rechk_f = create_private_file_new_in(&pdir_h, os("rp_rechk.bin")).unwrap();
        rp_rechk_f.write_all(b"orig-rp").unwrap();
        let rp_rechk_id = sid_of(&rp_rechk_f);
        drop(rp_rechk_f);
        let mut rp_rechk_stg = StagedPrivateFile::create_in(&pdir_h, os("rp_rechk_s.bin")).unwrap();
        rp_rechk_stg.write_all(b"new-rp").unwrap();
        let rp_rechk_e = rp_rechk_stg
            .publish_into_with(
                &pdir_h,
                os("rp_rechk.bin"),
                true,
                || rp(&rp_rechk_p, &fb),
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(
            rp_rechk_e.kind() == K::PermissionDenied
                && rp_rechk_e
                    .to_string()
                    .contains("replace target is not a regular file")
        );
        assert!(!pdir.join("rp_rechk_s.bin").exists());
        let mut rp_rechk_chk = open_rp(&rp_rechk_p, FILE_GENERIC_READ | dacc).unwrap();
        let mut rp_rechk_buf = Vec::new();
        std::io::Read::read_to_end(&mut rp_rechk_chk, &mut rp_rechk_buf).unwrap();
        assert!(
            file_identity(&rp_rechk_chk).unwrap().is_reparse_point()
                && sid_of(&rp_rechk_chk) == rp_rechk_id
                && rp_rechk_buf == b"orig-rp"
        );
        delete_handle(&rp_rechk_chk).unwrap();
        drop(rp_rechk_chk);
        StagedPrivateFile::create_in(&pdir_h, os("ab_ok.bin"))
            .unwrap()
            .abort()
            .unwrap();
        assert!(!pdir.join("ab_ok.bin").exists());
        let mut ab_fail = StagedPrivateFile::create_in(&pdir_h, os("ab_fail.bin")).unwrap();
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        assert_eq!(ab_fail.sync_all().unwrap_err().raw_os_error(), Some(112));
        ab_fail.abort().unwrap();
        assert!(!pdir.join("ab_fail.bin").exists());
        let mut p7 = StagedPrivateFile::create_in(&pdir_h, os("p7.bin")).unwrap();
        p7.published = true;
        drop(p7);
        let p7_ro = || of("p7.bin", READ_CONTROL | FILE_READ_ATTRIBUTES | SYNCHRONIZE).unwrap();
        pd(mk_stg(p7_ro()).abort().unwrap_err());
        assert!(pdir.join("p7.bin").exists());
        let mut p7_io = mk_stg(p7_ro());
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        assert_eq!(p7_io.sync_all().unwrap_err().raw_os_error(), Some(112));
        let p7_ae = p7_io.abort().unwrap_err();
        let p7_ac = p7_ae
            .get_ref()
            .and_then(|e| e.downcast_ref::<ChainedError>())
            .unwrap();
        assert!(
            p7_ae.kind() == os_err(112).kind()
                && p7_ae
                    .to_string()
                    .contains("staged file write or sync failed")
                && p7_ae.to_string().contains("abort delete failed")
                && src_os(p7_ac.primary()) == Some(112)
                && p7_ac.cleanup().and_then(io::Error::raw_os_error) == Some(5)
                && pdir.join("p7.bin").exists()
        );
        let p7_de = mk_stg(p7_ro())
            .publish_into(&rh, os("x"), false)
            .unwrap_err();
        assert!(p7_de.to_string().contains("rollback delete failed"));
        pd(p7_de);
        // SAFETY: `null_mut()` uses default security descriptor when opening an existing file.
        let p7_async = unsafe {
            open_child_no_follow_sd_async(
                &pdir_h,
                os("p7.bin"),
                (dacc, SHARE_ALL, oe, ChildKind::File),
                null_mut(),
            )
        }
        .unwrap();
        let p7_e = mk_stg(p7_async)
            .publish_into(&pdir_h, os("p7_live.bin"), false)
            .unwrap_err();
        assert!(p7_e.to_string().contains("restore staged dacl"));
        pd(p7_e);
        assert!(!pdir.join("p7.bin").exists() && !pdir.join("p7_live.bin").exists());
        let lw = of("live.bin", wfs::WRITE_DAC).unwrap();
        apply_protected_dacl(lw.as_handle(), ow.raw_descriptor()).unwrap();
        drop(lw);
        let mut hf = StagedPrivateFile::create_in(&pdir_h, os("again.bin")).unwrap();
        hf.write_all(b"again").unwrap();
        hf.publish_into(&pdir_h, live_f, true).unwrap();
        let lm = open_child_metadata_allow_reparse(&pdir_h, live_f).unwrap();
        verify_private_handle(&lm, false, true).unwrap();
        assert_eq!(file_identity(&lm).unwrap().links, 1);
        assert_eq!(fs::read(&live_p).unwrap(), b"again");
        let locked_d = create_private_child_dir(&pdir_h, os("locked_d")).unwrap();
        drop(create_private_file_new_in(&locked_d, os("c.bin")).unwrap());
        drop(locked_d);
        let cw = open_d(&pdir_h, "locked_d", wfs::WRITE_DAC | dacc, SHARE_ALL).unwrap();
        apply_protected_dacl(cw.as_handle(), ow.raw_descriptor()).unwrap();
        drop(cw);
        fs::remove_dir_all(pdir.join("locked_d")).unwrap();
        assert!(!pdir.join("locked_d").exists());
        let sent = outside.path().join("sent.txt");
        std::fs::write(&sent, b"safe").unwrap();
        let nd = |e: io::Result<fs::DirEntry>| e.unwrap().file_name().as_encoded_bytes()[0] != 46;
        let no_stg = || fs::read_dir(&pdir).unwrap().all(nd);
        let d5 = |p: &Path, a: u32| assert_eq!(open_rp(p, a).unwrap_err().raw_os_error(), Some(5));
        drop(create_private_file_new_in(&pdir_h, os("mf.bin")).unwrap());
        let mf_wd = nt_open_wd(&pdir_h, os("mf.bin")).unwrap();
        let mf_e = mvf("mf.bin", None, "mf_d.bin").unwrap_err();
        assert!(mf_e.to_string().contains("oplock arm failed"));
        drop(mf_wd);
        verify_private_handle(&of("mf.bin", dacc).unwrap(), false, true).unwrap();
        let (pc2, mut mt, mut lk) = (pdir_h.try_clone().unwrap(), None, false);
        let (fl, fd) = ((&pdir_h, os("mf.bin"), None), (&pdir_h, os("mf_d.bin")));
        let bl = |ev| {
            mt = Some(std::thread::spawn(move || nt_open_wd(&pc2, os("mf.bin"))));
            // SAFETY: `ev` is the armed oplock's manual-reset event handle.
            assert_eq!(unsafe { wth::WaitForSingleObject(ev, 5000) }, wo);
            Ok(())
        };
        pd(mfw(fl, fd, bl, || Ok(())).unwrap_err());
        let _ = mt.unwrap().join().unwrap();
        let (pc3, mut mt3) = (pdir_h.try_clone().unwrap(), None);
        let bl_err = |ev| {
            mt3 = Some(std::thread::spawn(move || nt_open_wd(&pc3, os("mf.bin"))));
            // SAFETY: `ev` is the armed oplock's manual-reset event handle.
            assert_eq!(unsafe { wth::WaitForSingleObject(ev, 5000) }, wo);
            Err(io::Error::other("lock fail"))
        };
        let mf_oe = mfw(fl, fd, bl_err, || Ok(())).unwrap_err();
        let _ = mt3.unwrap().join().unwrap();
        assert_eq!(mf_oe.kind(), K::Other);
        assert!(mf_oe.to_string().contains("oplock release failed"));
        let mf_h = of("mf.bin", dacc).unwrap();
        verify_private_handle(&mf_h, false, true).unwrap();
        let fl_bad = (&pdir_h, os("mf.bin"), bi(sid_of(&mf_h)));
        drop(mf_h);
        let bl2 = |_| {
            lk = true;
            Ok(())
        };
        ck(mfw(fl_bad, fd, bl2, || Ok(())), K::ResourceBusy);
        assert!(lk);
        verify_private_handle(&of("mf.bin", dacc).unwrap(), false, true).unwrap();
        let bs = || {
            d5(&pdir.join("mf.bin"), wfs::FILE_WRITE_ATTRIBUTES);
            Ok(())
        };
        mfw(fl, fd, |_| Ok(()), bs).unwrap();
        for (m, sn) in "m_err m_id m_nd m_zid m_jmis m_nf m_ok m_rp m_stg m_dup m_sid"
            .split(' ')
            .enumerate()
        {
            let dn = format!("{sn}_dst");
            drop(create_private_child_dir(&pdir_h, os(sn)).unwrap());
            let pre_fwa = matches!(m, 7 | 8)
                .then(|| open_rp(&pdir.join(sn), wfs::FILE_WRITE_ATTRIBUTES).unwrap());
            let b_stg = || {
                d5(&pdir.join(sn), wfs::FILE_WRITE_ATTRIBUTES);
                d5(&pdir.join(sn), wfs::WRITE_DAC);
                if m == 8 {
                    set_rp_h(pre_fwa.as_ref().unwrap(), &rb)?;
                }
                Ok(())
            };
            let sid_hook = |f: &File| {
                let mut id = file_identity(f)?;
                if m == 10 {
                    id.file_id ^= 1;
                }
                Ok(id)
            };
            let md = || create_private_child_dir(&pdir_h, os(&dn)).map(|_| ());
            let b_pub = |stg_n: &OsStr| {
                assert!(m != 8 && m != 10);
                let sp = pdir.join(stg_n);
                d5(&sp, wfs::FILE_WRITE_ATTRIBUTES);
                d5(&sp, wfs::WRITE_DAC);
                (m == 9).then(md).transpose().map(|_| ())
            };
            let post = |d: &File, n: &OsStr| {
                let dp = pdir.join(&dn);
                sv(fs::rename(&dp, pdir.join("esc_mv")).unwrap_err());
                d5(&dp, wfs::FILE_WRITE_ATTRIBUTES);
                d5(&dp, wfs::WRITE_DAC);
                if m == 0 {
                    return Err(io::Error::other("query failed"));
                }
                (m != 5).then_some(()).ok_or(K::NotFound)?;
                if let Some(fh) = pre_fwa.as_ref() {
                    set_rp_h(fh, &rb)?;
                }
                let (f, mut id) = default_post_probe(d, n)?;
                match m {
                    1 => id.file_id ^= 1,
                    2 => id.attributes &= !FILE_ATTRIBUTE_DIRECTORY,
                    3 => id.file_id = 0,
                    4 => {
                        id.file_id ^= 1;
                        id.attributes |= FILE_ATTRIBUTE_REPARSE_POINT;
                    }
                    _ => {}
                }
                Ok((f, id))
            };
            let (s_loc, d_loc) = ((&pdir_h, os(sn), None), (&pdir_h, os(&dn)));
            let res = move_private_child_into_with(
                s_loc,
                d_loc,
                true,
                (|_| Ok(()), b_stg, sid_hook, b_pub, post),
            );
            drop(pre_fwa);
            let (pk, nk, ak, ok) = (K::PermissionDenied, K::NotFound, K::AlreadyExists, K::Other);
            let want = (m != 6).then_some([ok, pk, pk, pk, pk, nk, ok, pk, pk, ak, pk][m]);
            let res_err = res.err();
            if m == 9 {
                assert!(
                    res_err
                        .as_ref()
                        .unwrap()
                        .to_string()
                        .contains("publish rename")
                );
            }
            assert_eq!(res_err.map(|e| e.kind()), want);
            assert!(no_stg() && pdir.join(&dn).exists() == matches!(m, 6 | 9));
            assert_eq!(pdir.join(sn).exists(), m != 6);
            if matches!(m, 7 | 8) {
                let rh_rp = open_child_metadata_allow_reparse(&pdir_h, os(sn)).unwrap();
                let rid = file_identity(&rh_rp).unwrap();
                assert!(rid.is_dir() && rid.is_reparse_point());
                drop(rh_rp);
                fs::remove_dir(pdir.join(sn)).unwrap();
            } else {
                let target = if m == 6 { dn.as_str() } else { sn };
                let th = open_child_metadata_allow_reparse(&pdir_h, os(target)).unwrap();
                let tid = file_identity(&th).unwrap();
                assert!(tid.is_dir() && !tid.is_reparse_point());
                verify_private_handle(&th, true, true).unwrap();
            }
        }
        for (at_dst, sn) in [(false, "blk_s"), (true, "blk_d")] {
            let (dn, mut stg_n) = (format!("{sn}_dst"), String::new());
            let pre = sid_of(&create_private_child_dir(&pdir_h, os(sn)).unwrap());
            let bp = |s: &OsStr| {
                stg_n = s.to_string_lossy().into_owned();
                if at_dst {
                    return Ok(());
                }
                drop(create_private_child_dir(&pdir_h, os(sn))?);
                Err(denied("blk"))
            };
            let pp = |_: &File, _: &OsStr| {
                drop(create_private_child_dir(&pdir_h, os(sn))?);
                Err(io::Error::other("blk2"))
            };
            let h = (|_| Ok(()), || Ok(()), file_identity, bp, pp);
            let (sl, dl) = ((&pdir_h, os(sn), Some(pre)), (&pdir_h, os(&dn)));
            let msg = move_private_child_into_with(sl, dl, true, h)
                .unwrap_err()
                .to_string();
            let wn = if at_dst { dn.as_str() } else { stg_n.as_str() };
            assert!(msg.contains(wn) && msg.contains(&format!("{pre:?}")));
            let sh = open_child_metadata_allow_reparse(&pdir_h, os(wn)).unwrap();
            verify_ow_locked_handle(&sh, true, FILE_GENERIC_READ).unwrap();
        }
        let (sd0, sd1) = (owner_only_sd(false).unwrap(), owner_only_sd(true).unwrap());
        let de = restore_dacl_err(
            &of("live.bin", READ_CONTROL).unwrap(),
            sd0.raw_descriptor(),
            os("live.bin"),
            None,
            denied("x"),
        );
        let dm_s = de.to_string();
        assert!(
            dm_s.contains("dacl restore failed")
                && dm_s.contains("live.bin")
                && dm_s.contains("id=unavailable")
        );
        pd(de);
        let d_no = open_d(&pdir_h, "sdir_moved", DELETE | SYNCHRONIZE, SHARE_ALL).unwrap();
        let rl = (&pdir_h, os("sdir_back"), os("sdir_moved"), sid_of(&d_no));
        let re = restore_moved_child(&d_no, rl, sd1.raw_descriptor(), denied("y"));
        let rem = re.to_string();
        assert!(
            rem.contains("dacl restore failed")
                && rem.contains("sdir_back")
                && rem.contains(&format!("{:?}", rl.3))
        );
        pd(re);
        assert_eq!(std::fs::read(&sent).unwrap(), b"safe");
        let mh = create_private_intermediate_dir(&rh, os("mid9")).unwrap();
        let mco = open_d(&rh, "mid9", da, SHARE_NO_DELETE).unwrap();
        sv(std::fs::rename(root.path().join("mid9"), root.path().join("mid9_mv")).unwrap_err());
        drop((mco, mh));
        let (retries, _hr) = (Rc::new(Cell::new(0usize)), HookReset);
        let set_hook = |f| RETRY_HOOK.with(|h| *h.borrow_mut() = f);
        let rcases = [
            ("mid9", false, 0usize),
            ("mid9", false, 2),
            ("fmid_err", true, 0),
            ("fmid_ok", true, 2),
        ];
        for (nm, fresh, drop_at) in rcases {
            let (rh2, r) = (rh.try_clone().unwrap(), Rc::clone(&retries));
            let mut del_h = (!fresh).then(|| open_d(&rh, nm, DELETE, SHARE_ALL).unwrap());
            retries.set(0);
            set_hook(Some(Box::new(move |n| {
                if n == 0 && r.get() == 0 && del_h.is_none() {
                    let h = open_child_no_follow(&rh2, os(nm), DELETE, SHARE_ALL, oe, dk).unwrap();
                    del_h = Some(h);
                } else if n > 0 {
                    r.set(n);
                    if drop_at > 0 && n == drop_at {
                        del_h.take();
                    }
                }
            })));
            let sub = root.path().join(nm).join("sub");
            let res = create_private_dir(&sub);
            set_hook(None);
            if drop_at == 0 {
                sv(res.unwrap_err());
                assert_eq!(retries.get(), 4);
            } else {
                drop(res.unwrap());
                assert!(retries.get() >= 2 && sub.is_dir());
            }
        }
        for (m, nm) in [(0u8, "h_d"), (1, "h_p"), (2, "h_r")] {
            let (tp, mv) = (root.path().join(nm), root.path().join(format!("{nm}2")));
            let (rh2, tp2, mv2, mut go) = (rh.try_clone().unwrap(), tp.clone(), mv.clone(), false);
            set_hook(Some(Box::new(move |n| {
                if n == 0 && !std::mem::replace(&mut go, true) {
                    let mk = || fleet_core::win_ipc_acl::ensure_private_dir(&tp2).unwrap();
                    let op = || open_child_no_follow(&rh2, os(nm), DELETE, SHARE_ALL, oe, dk);
                    let dl = |f: File| delete_handle(&f).unwrap();
                    match m {
                        0 => {
                            let pb = std::ptr::from_ref(&1u8).cast();
                            // SAFETY: handle has `DELETE`; `pb` is 1-byte `FILE_DISPOSITION_INFO`.
                            assert_ne!(unsafe { sfi(op().unwrap().as_raw_handle(), 4, pb, 1) }, 0);
                            assert_eq!(create_dir(&tp2).unwrap_err().raw_os_error(), Some(5));
                        }
                        1 => (dl(op().unwrap()), mk()).0,
                        _ => (fs::rename(&tp2, &mv2).unwrap(), mk()).0,
                    }
                }
            })));
            pd(create_private_dir(&tp.join("sub")).unwrap_err());
            set_hook(None);
            assert!(!tp.join("sub").exists() && !mv.join("sub").exists());
        }
        let (sh, b1) = (root.path().join("par/mid"), Arc::new(Barrier::new(2)));
        let (pa, pb, b2) = (sh.join("a"), sh.join("b"), Arc::clone(&b1));
        let t1 = std::thread::spawn(move || (b1.wait(), create_private_dir(&pa)).1);
        let t2 = std::thread::spawn(move || (b2.wait(), create_private_dir(&pb)).1);
        t1.join().unwrap().unwrap();
        t2.join().unwrap().unwrap();
        let keep = root.path().join("keep10");
        std::fs::create_dir(&keep).unwrap();
        let bad = create_private_dir(&keep.join("a/b/CON")).unwrap_err();
        assert!(bad.kind() == ErrorKind::InvalidInput && !keep.join("a").exists());
        let (shared, mut second) = (keep.join("c1/c2"), None);
        let b1 = create_private_dir_with(&shared.join("leaf"), |_, _| {
            second = Some(create_private_dir(&shared)?);
            Err(denied("boom"))
        });
        pd(b1.unwrap_err());
        let s1 = sid_of(&open_existing_private_dir(&shared).unwrap());
        assert!(shared.is_dir() && s1 == sid_of(second.as_ref().unwrap()));
        drop(second);
        let u = current_user_sid().unwrap();
        let sc = CallerToken {
            user: u.psid(),
            owner: u.psid(),
            is_elevated: false,
        };
        for sddl in [
            "O:BAD:P(A;;FA;;;BA)",
            "O:S-1-5-21-0-0-0-1001D:P(A;;FA;;;BA)",
        ] {
            pd(verify_owner_sid(sd_owner(sd_from_sddl(sddl).unwrap().0), sc, true).unwrap_err());
        }
    }

    #[test]
    fn staging_move_and_prefix_behavior() {
        use ErrorKind as K;
        let (os, oe, dk) = (
            OsStr::new,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        );
        let root = tempfile::tempdir().unwrap();
        let rh = open_dir_walk_no_follow(root.path()).unwrap();
        let (pdir, dst_p) = (root.path().join("p"), root.path().join("d"));
        let (ph, dh) = (
            create_private_dir(&pdir).unwrap(),
            create_private_dir(&dst_p).unwrap(),
        );
        let (live_p, live_f) = (pdir.join("live.bin"), os("live.bin"));
        let mut lf = create_private_file_new_in(&ph, live_f).unwrap();
        lf.write_all(b"keep").unwrap();
        drop(lf);

        // After a write or sync error, flush and publish_into fail with the first I/O error,
        // delete the staged file, and leave live unchanged.
        let src_os = |e: &io::Error| {
            std::error::Error::source(e)
                .and_then(|s| s.downcast_ref::<io::Error>())
                .and_then(io::Error::raw_os_error)
        };
        let mut sw = StagedPrivateFile::create_in(&ph, os("wfail.bin")).unwrap();
        sw.write_all(b"part").unwrap();
        sw.offset = u64::MAX;
        assert!(
            sw.write_all(b"rest")
                .unwrap_err()
                .to_string()
                .contains("offset overflow")
        );
        assert!(
            sw.flush()
                .unwrap_err()
                .to_string()
                .contains("offset overflow")
        );
        assert!(
            sw.publish_into(&ph, live_f, true)
                .unwrap_err()
                .to_string()
                .contains("offset overflow")
        );
        assert!(!pdir.join("wfail.bin").exists() && std::fs::read(&live_p).unwrap() == b"keep");

        let mut ss = StagedPrivateFile::create_in(&ph, os("sfail.bin")).unwrap();
        ss.write_all(b"part2").unwrap();
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        assert_eq!(ss.sync_all().unwrap_err().raw_os_error(), Some(112));
        assert_eq!(src_os(&ss.flush().unwrap_err()), Some(112));
        assert_eq!(
            src_os(&ss.publish_into(&ph, live_f, true).unwrap_err()),
            Some(112)
        );
        assert!(!pdir.join("sfail.bin").exists() && std::fs::read(&live_p).unwrap() == b"keep");

        let mut si = StagedPrivateFile::create_in(&ph, os("sintr.bin")).unwrap();
        si.failed = Some(StagedIoError::from_io(&io::Error::new(
            K::Interrupted,
            "intr",
        )));
        assert_eq!(si.prior_io_err().unwrap().kind(), K::Other);
        assert_eq!(si.write_all(b"x").unwrap_err().kind(), K::Other);
        assert_eq!(si.flush().unwrap_err().kind(), K::Other);
        assert_eq!(si.sync_all().unwrap_err().kind(), K::Other);
        assert_eq!(
            si.publish_into(&ph, live_f, true).unwrap_err().kind(),
            K::Other
        );
        assert!(!pdir.join("sintr.bin").exists() && std::fs::read(&live_p).unwrap() == b"keep");

        let mut ss_both = StagedPrivateFile::create_in(&ph, os("sfail_both.bin")).unwrap();
        ss_both.write_all(b"part3").unwrap();
        ss_both.published = true;
        drop(ss_both);
        let ss_both_ro = open_child_no_follow(
            &ph,
            os("sfail_both.bin"),
            READ_CONTROL | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            oe,
            ChildKind::File,
        )
        .unwrap();
        let mut ss_both_stg = StagedPrivateFile {
            file: ss_both_ro,
            offset: 0,
            published: false,
            failed: None,
            synced: false,
            temp_source: None,
        };
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        assert_eq!(
            ss_both_stg.sync_all().unwrap_err().raw_os_error(),
            Some(112)
        );
        assert_eq!(src_os(&ss_both_stg.flush().unwrap_err()), Some(112));
        let ss_both_e = ss_both_stg.publish_into(&ph, live_f, true).unwrap_err();
        let ss_both_c = ss_both_e
            .get_ref()
            .and_then(|e| e.downcast_ref::<ChainedError>())
            .unwrap();
        assert!(
            ss_both_e
                .to_string()
                .contains("staged file write or sync failed")
                && ss_both_e.to_string().contains("rollback delete failed")
                && src_os(ss_both_c.primary()) == Some(112)
                && ss_both_c.cleanup().and_then(io::Error::raw_os_error) == Some(5)
                && std::fs::read(&live_p).unwrap() == b"keep"
        );
        let ss_both_del = open_child_no_follow(
            &ph,
            os("sfail_both.bin"),
            DELETE | SYNCHRONIZE,
            SHARE_ALL,
            oe,
            ChildKind::File,
        )
        .unwrap();
        delete_handle(&ss_both_del).unwrap();
        drop(ss_both_del);

        // Unpublished StagedPrivateFile is deleted on drop; step context kept on publish collision.
        let dm = StagedPrivateFile::create_in(&ph, os("drop_me.bin")).unwrap();
        assert!(pdir.join("drop_me.bin").exists());
        drop(dm);
        assert!(!pdir.join("drop_me.bin").exists());
        let dup_e = StagedPrivateFile::create_in(&ph, os("dup_s.bin"))
            .unwrap()
            .publish_into(&ph, live_f, false)
            .unwrap_err();
        assert!(dup_e.kind() == K::AlreadyExists && dup_e.to_string().contains("publish rename"));

        // Rollback after staging keeps the non-canonical strict DACL and the original filename casing.
        let open_wd = |p: &File, n: &str| {
            open_child_no_follow(
                p,
                os(n),
                wfs::WRITE_DAC | DIR_READ_ACCESS,
                SHARE_ALL,
                oe,
                dk,
            )
            .unwrap()
        };
        let us = current_user_sid_string().unwrap();
        let nc = sd_from_sddl(&format!("O:{us}D:P(A;;FA;;;{us})(A;OICIIO;FA;;;{us})")).unwrap();
        drop(create_private_child_dir(&ph, os("CaseDir")).unwrap());
        let w = open_wd(&ph, "CaseDir");
        apply_protected_dacl(w.as_handle(), nc.0).unwrap();
        verify_private_handle(&w, true, true).unwrap();
        let nc_before = sd_snapshot(&w);
        drop(w);
        let bp_dir = |_: &OsStr| create_private_child_dir(&ph, os("cd_dst")).map(|_| ());
        let err = move_private_child_into_with(
            (&ph, os("CASEDIR"), None),
            (&ph, os("cd_dst")),
            true,
            (
                |_| Ok(()),
                || Ok(()),
                file_identity,
                bp_dir,
                default_post_probe,
            ),
        )
        .unwrap_err();
        assert!(err.kind() == K::AlreadyExists && err.to_string().contains("publish rename"));
        let after_d = open_existing_private_child_dir(&ph, os("CaseDir")).unwrap();
        assert_eq!(sd_snapshot(&after_d), nc_before);
        drop(create_private_file_new_in(&ph, os("CaseFile.txt")).unwrap());
        let bp_file = |_: &OsStr| create_private_file_new_in(&ph, os("cf_dst")).map(|_| ());
        let fe = move_private_child_into_with(
            (&ph, os("CASEFILE.TXT"), None),
            (&ph, os("cf_dst")),
            false,
            (
                |_| Ok(()),
                || Ok(()),
                file_identity,
                bp_file,
                default_post_probe,
            ),
        )
        .unwrap_err();
        assert_eq!(fe.kind(), K::AlreadyExists);
        let names: Vec<_> = std::fs::read_dir(&pdir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert!(
            names.iter().any(|n| n == os("CaseDir"))
                && names.iter().any(|n| n == os("CaseFile.txt"))
        );

        // Post-publish dst DACL change fails closed for staged publish and private move.
        let wd = sd_from_sddl("D:P(A;OICI;FA;;;WD)").unwrap();
        let sd_ok = owner_only_sd(true).unwrap();
        let w_dst = open_wd(&rh, "d");
        let mut ms = StagedPrivateFile::create_in(&ph, os("ms.bin")).unwrap();
        ms.write_all(b"sec").unwrap();
        let mse = ms
            .publish_into_with(
                &dh,
                os("x.bin"),
                true,
                || apply_protected_dacl(w_dst.as_handle(), wd.0),
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(
            mse.kind() == K::PermissionDenied && mse.to_string().contains("pre-rename dst verify")
        );
        assert!(!pdir.join("ms.bin").exists() && !dst_p.join("x.bin").exists());
        apply_protected_dacl(w_dst.as_handle(), sd_ok.raw_descriptor()).unwrap();

        for (is_dir, nm) in [(true, "md2"), (false, "mf2.bin")] {
            if is_dir {
                drop(create_private_child_dir(&ph, os(nm)).unwrap());
            } else {
                drop(create_private_file_new_in(&ph, os(nm)).unwrap());
            }
            let e = move_private_child_into_with(
                (&ph, os(nm), None),
                (&dh, os("mv_x")),
                is_dir,
                (
                    |_| Ok(()),
                    || Ok(()),
                    file_identity,
                    |_| apply_protected_dacl(w_dst.as_handle(), wd.0),
                    default_post_probe,
                ),
            )
            .unwrap_err();
            assert!(
                e.kind() == K::PermissionDenied
                    && e.to_string().contains("post-publish dst verify")
            );
            assert!(pdir.join(nm).exists() && !dst_p.join("mv_x").exists());
            let h = open_child_metadata_allow_reparse(&ph, os(nm)).unwrap();
            verify_private_handle(&h, is_dir, true).unwrap();
            apply_protected_dacl(w_dst.as_handle(), sd_ok.raw_descriptor()).unwrap();
        }

        // Mutating src_parent DACL before rollback keeps OW(FR) lock and reports name + StableFileId.
        let ms_p = root.path().join("msrc");
        let ms_h = create_private_dir(&ms_p).unwrap();
        let w_src = open_wd(&rh, "msrc");
        let pre = sid_of(&create_private_child_dir(&ms_h, os("keep_ow")).unwrap());
        let mut stg_seen = String::new();
        let rbe = move_private_child_into_with(
            (&ms_h, os("keep_ow"), Some(pre)),
            (&dh, os("ow_dst")),
            true,
            (
                |_| Ok(()),
                || Ok(()),
                file_identity,
                |s| {
                    stg_seen = s.to_string_lossy().into_owned();
                    apply_protected_dacl(w_src.as_handle(), wd.0)?;
                    Err(io::Error::other("abort"))
                },
                default_post_probe,
            ),
        )
        .unwrap_err();
        let rbm = rbe.to_string();
        assert!(
            rbm.contains("src_parent not private")
                && rbm.contains(&stg_seen)
                && rbm.contains(&format!("{pre:?}"))
        );
        verify_ow_locked_handle(
            &open_child_metadata_allow_reparse(&dh, os(&stg_seen)).unwrap(),
            true,
            FILE_GENERIC_READ,
        )
        .unwrap();
        apply_protected_dacl(w_src.as_handle(), sd_ok.raw_descriptor()).unwrap();

        // Pre-stage rollback DACL error reports leaf name and StableFileId; post-rename-back
        // src_parent check keeps OW(FR) when src_parent DACL changes after rename-back.
        let pf_id = sid_of(&create_private_file_new_in(&ms_h, os("PreFail.txt")).unwrap());
        FAIL_RESTORE_DACL.with(|f| f.set(true));
        let pfe = move_private_child_into_with(
            (&ms_h, os("PREFAIL.TXT"), None),
            (&dh, os("pf_dst.txt")),
            false,
            (
                |_| Ok(()),
                || Err(os_err(32)),
                file_identity,
                |_| Ok(()),
                default_post_probe,
            ),
        )
        .unwrap_err();
        let pfm = pfe.to_string();
        let pf_os = std::error::Error::source(&pfe)
            .and_then(|s| s.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        assert!(
            pfm.contains("dacl restore failed")
                && pfm.contains("PreFail.txt")
                && pfm.contains(&format!("{pf_id:?}"))
                && pf_os == Some(32)
        );
        // Pre-stage security failure after identity lookup reports the validated StableFileId.
        let sf_id = sid_of(&create_private_file_new_in(&ms_h, os("SecFail.txt")).unwrap());
        FAIL_OW_LOCKED_SEC.with(|f| f.set(true));
        FAIL_RESTORE_DACL.with(|f| f.set(true));
        let sfe = move_private_child_into_with(
            (&ms_h, os("SecFail.txt"), None),
            (&dh, os("sf_dst.txt")),
            false,
            (
                |_| Ok(()),
                || Ok(()),
                file_identity,
                |_| Ok(()),
                default_post_probe,
            ),
        )
        .unwrap_err();
        let sfm = sfe.to_string();
        assert!(
            sfe.kind() == K::PermissionDenied
                && sfm.contains("injected locked security failure")
                && sfm.contains("dacl restore failed")
                && sfm.contains("SecFail.txt")
                && sfm.contains(&format!("{sf_id:?}"))
                && !sfm.contains("id=unavailable")
                && !dst_p.join("sf_dst.txt").exists()
        );
        let rb2_id = sid_of(&create_private_child_dir(&ms_h, os("rb2")).unwrap());
        let w_src_c = w_src.try_clone().unwrap();
        let wd2 = sd_from_sddl("D:P(A;OICI;FA;;;WD)").unwrap();
        POST_RENAME_BACK.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                let _ = apply_protected_dacl(w_src_c.as_handle(), wd2.0);
            }));
        });
        let rb2_e = move_private_child_into_with(
            (&ms_h, os("rb2"), Some(rb2_id)),
            (&dh, os("rb2_dst")),
            true,
            (
                |_| Ok(()),
                || Ok(()),
                file_identity,
                |_| Err(os_err(5)),
                default_post_probe,
            ),
        )
        .unwrap_err();
        let rb2_m = rb2_e.to_string();
        let rb2_os = std::error::Error::source(&rb2_e)
            .and_then(|s| s.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        assert!(
            rb2_m.contains("restore dacl skipped, src_parent not private")
                && rb2_m.contains("rb2")
                && rb2_m.contains(&format!("{rb2_id:?}"))
                && rb2_os == Some(5)
        );
        verify_ow_locked_handle(
            &open_child_metadata_allow_reparse(&ms_h, os("rb2")).unwrap(),
            true,
            FILE_GENERIC_READ,
        )
        .unwrap();
        apply_protected_dacl(w_src.as_handle(), sd_ok.raw_descriptor()).unwrap();

        // Reserved prefixes are rejected case-insensitively across creation, publish, and moves.
        for bad in [".FLEET-STAGE-x", ".Fleet-Move-x"] {
            let s = StagedPrivateFile::create_in(&ph, os("stg_res.bin")).unwrap();
            for e in [
                create_private_file_new_in(&ph, os(bad)).unwrap_err(),
                create_private_file_new(&pdir.join(bad)).unwrap_err(),
                create_private_child_dir(&ph, os(bad)).unwrap_err(),
                create_private_dir(&pdir.join(bad)).unwrap_err(),
                StagedPrivateFile::create_in(&ph, os(bad)).unwrap_err(),
                s.publish_into(&ph, os(bad), false).unwrap_err(),
                move_private_file_into(&ph, live_f, None, &ph, os(bad)).unwrap_err(),
                move_private_dir_into(&ph, os("CaseDir"), None, &ph, os(bad)).unwrap_err(),
            ] {
                assert_eq!(e.kind(), K::InvalidInput);
            }
            assert!(!pdir.join("stg_res.bin").exists());
        }
        let mut tmp_s = StagedPrivateFile::create_temp_in(&ph).unwrap();
        tmp_s.write_all(b"temp-ok").unwrap();
        tmp_s.publish_into(&dh, os("from_temp.bin"), false).unwrap();
        assert_eq!(
            std::fs::read(dst_p.join("from_temp.bin")).unwrap(),
            b"temp-ok"
        );

        // A replacing publish keeps the original bytes of the destination when the pre-rename check
        // does not pass, flushes unsynced data, replaces a regular file, and rejects directories.
        let mk_s = |n, b: &[u8]| {
            let mut s = StagedPrivateFile::create_in(&ph, os(n)).unwrap();
            s.write_all(b).unwrap();
            s
        };
        let rd = |n| std::fs::read(dst_p.join(n)).unwrap();
        let wr_d = |n, b: &[u8]| create_private_file_new_in(&dh, os(n))?.write_all(b);
        wr_d("exist.bin", b"orig-live").unwrap();
        let ok = || Ok(());
        let ok2 = |_: &File, _: wf::HANDLE| Ok(());
        let mut ps = mk_s("stg_sync.bin", b"first");
        ps.sync_all().unwrap();
        ps.write_all(b"-more").unwrap();
        let mut saw_before_rename = false;
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        let pse = ps
            .publish_into_with(
                &ph,
                os("CaseDir"),
                true,
                || {
                    saw_before_rename = true;
                    Ok(())
                },
                ok2,
            )
            .unwrap_err();
        assert!(
            pse.to_string().contains("sync staged file")
                && src_os(&pse) == Some(112)
                && !saw_before_rename
                && !pdir.join("stg_sync.bin").exists()
                && pdir.join("CaseDir").is_dir()
        );
        // When both staged sync and rollback delete fail, both OS error codes are retained.
        let mut s_both = mk_s("stg_both.bin", b"unsynced");
        s_both.published = true;
        drop(s_both);
        let s_both_ro = open_child_no_follow(
            &ph,
            os("stg_both.bin"),
            READ_CONTROL | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            oe,
            ChildKind::File,
        )
        .unwrap();
        let s_both_stg = StagedPrivateFile {
            file: s_both_ro,
            offset: 0,
            published: false,
            failed: None,
            synced: false,
            temp_source: None,
        };
        FAIL_STAGE_IO.with(|f| f.set(wf::ERROR_DISK_FULL));
        let both_e = s_both_stg
            .publish_into(&dh, os("exist.bin"), true)
            .unwrap_err();
        let both_c = both_e
            .get_ref()
            .and_then(|e| e.downcast_ref::<ChainedError>())
            .unwrap();
        let both_sync_os = std::error::Error::source(both_c.primary())
            .and_then(|e| e.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        let both_del_os = both_c.cleanup().and_then(io::Error::raw_os_error);
        assert!(
            both_e.to_string().contains("sync staged file")
                && both_e.to_string().contains("rollback delete failed")
                && both_sync_os == Some(112)
                && both_del_os == Some(5)
                && rd("exist.bin") == b"orig-live"
        );
        let s_both_del = open_child_no_follow(
            &ph,
            os("stg_both.bin"),
            DELETE | SYNCHRONIZE,
            SHARE_ALL,
            oe,
            ChildKind::File,
        )
        .unwrap();
        delete_handle(&s_both_del).unwrap();
        drop(s_both_del);
        // A replacement target whose ACL denies READ_CONTROL fails closed at target pin.
        wr_d("no_rc.bin", b"orig-no-rc").unwrap();
        let no_rc_w = open_child_no_follow(
            &dh,
            os("no_rc.bin"),
            wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            oe,
            ChildKind::File,
        )
        .unwrap();
        let no_rc_sd = OwnerOnlySd::from_dacl_body("(A;;0x00110080;;;OW)").unwrap();
        apply_protected_dacl(no_rc_w.as_handle(), no_rc_sd.raw_descriptor()).unwrap();
        drop(no_rc_w);
        assert_eq!(
            open_child_metadata_allow_reparse(&dh, os("no_rc.bin"))
                .unwrap_err()
                .kind(),
            K::PermissionDenied
        );
        assert_eq!(
            mk_s("stg_no_rc.bin", b"replaced-no-rc")
                .publish_into(&dh, os("no_rc.bin"), true)
                .unwrap_err()
                .kind(),
            K::PermissionDenied
        );
        assert!(!pdir.join("stg_no_rc.bin").exists());
        let mut ps2 = mk_s("stg_sync2.bin", b"first");
        ps2.sync_all().unwrap();
        ps2.write_all(b"-more").unwrap();
        ps2.publish_into(&dh, os("was_synced.bin"), false).unwrap();
        assert!(!pdir.join("stg_sync2.bin").exists() && rd("was_synced.bin") == b"first-more");
        let rse = mk_s("stg_rs.bin", b"new-sec")
            .publish_into_with(
                &dh,
                os("exist.bin"),
                true,
                || apply_protected_dacl(w_dst.as_handle(), wd.0),
                ok2,
            )
            .unwrap_err();
        assert!(
            rse.kind() == K::PermissionDenied && rse.to_string().contains("pre-rename dst verify")
        );
        apply_protected_dacl(w_dst.as_handle(), sd_ok.raw_descriptor()).unwrap();
        assert!(!pdir.join("stg_rs.bin").exists() && rd("exist.bin") == b"orig-live");
        let are = mk_s("stg_ar.bin", b"new-ar")
            .publish_into_with(&dh, os("exist.bin"), true, ok, |f, _| {
                apply_protected_dacl(f.as_handle(), wd.0)
            })
            .unwrap_err();
        assert!(
            are.kind() == K::PermissionDenied
                && are.to_string().contains("post-restore staged verify")
                && !pdir.join("stg_ar.bin").exists()
                && rd("exist.bin") == b"orig-live"
        );
        let ins_e = mk_s("stg_ins.bin", b"staged-ins")
            .publish_into_with(
                &dh,
                os("ins_after.bin"),
                true,
                || wr_d("ins_after.bin", b"inserted"),
                ok2,
            )
            .unwrap_err();
        assert!(
            ins_e.kind() == K::AlreadyExists
                && ins_e.to_string().contains("publish rename")
                && !pdir.join("stg_ins.bin").exists()
                && rd("ins_after.bin") == b"inserted"
        );
        wr_d("swap_after.bin", b"first").unwrap();
        let sw_orig =
            sid_of(&open_child_metadata_allow_reparse(&dh, os("swap_after.bin")).unwrap());
        let sw_e = mk_s("stg_swp.bin", b"staged-swp")
            .publish_into_with(&dh, os("swap_after.bin"), true, ok, |_, _| {
                std::fs::rename(dst_p.join("swap_after.bin"), dst_p.join("swap_aside.bin"))?;
                wr_d("swap_after.bin", b"swapped")?;
                let w = open_child_no_follow(
                    &dh,
                    os("swap_after.bin"),
                    wfs::WRITE_DAC,
                    SHARE_ALL,
                    oe,
                    ChildKind::File,
                )?;
                apply_protected_dacl(w.as_handle(), wd.0)
            })
            .unwrap_err();
        let sw_new = sid_of(&open_child_metadata_allow_reparse(&dh, os("swap_after.bin")).unwrap());
        assert!(
            sw_e.kind() == K::PermissionDenied
                && sw_e.to_string().contains("replace target id mismatch")
                && sw_new != sw_orig
                && !pdir.join("stg_swp.bin").exists()
                && rd("swap_after.bin") == b"swapped"
        );
        // Marking delete-pending before target pin fails closed with OS error 5.
        let mark_del_pending = |name: &OsStr| -> io::Result<()> {
            let del_h = open_child_no_follow(
                &dh,
                name,
                DELETE | SYNCHRONIZE,
                SHARE_ALL,
                oe,
                ChildKind::File,
            )?;
            let pb = std::ptr::from_ref(&1u8).cast();
            // SAFETY: `del_h` has `DELETE`; `pb` is a 1-byte `FILE_DISPOSITION_INFO`.
            let del_ok =
                unsafe { wfs::SetFileInformationByHandle(del_h.as_raw_handle(), 4, pb, 1) };
            assert_ne!(del_ok, 0);
            drop(del_h);
            Ok(())
        };
        wr_d("pin_del.bin", b"orig-del").unwrap();
        let pin_del_hold = open_child_attrs_allow_reparse(&dh, os("pin_del.bin")).unwrap();
        let pin_del_e = mk_s("stg_pin_del.bin", b"new-del")
            .publish_into_with(
                &dh,
                os("pin_del.bin"),
                true,
                || mark_del_pending(os("pin_del.bin")),
                ok2,
            )
            .unwrap_err();
        drop(pin_del_hold);
        assert!(
            pin_del_e.kind() == K::PermissionDenied
                && pin_del_e.to_string().contains("pin existing target")
                && src_os(&pin_del_e) == Some(5)
                && !pdir.join("stg_pin_del.bin").exists()
                && !dst_p.join("pin_del.bin").exists()
        );
        wr_d("rb_keep.bin", b"keep-orig").unwrap();
        let rb_id = sid_of(&open_child_metadata_allow_reparse(&dh, os("rb_keep.bin")).unwrap());
        wr_d("stg_nodel.bin", b"new").unwrap();
        let sp = (
            FILE_GENERIC_READ | wfs::WRITE_DAC | READ_CONTROL | SYNCHRONIZE,
            0,
            oe,
            ChildKind::File,
        );
        // SAFETY: Null security descriptor is valid for `OpenExisting`.
        let ro_f =
            unsafe { open_child_no_follow_sd_async(&dh, os("stg_nodel.bin"), sp, null_mut()) }
                .unwrap();
        let ow_sd = OwnerOnlySd::from_dacl_body("(A;;FR;;;OW)").unwrap();
        apply_protected_dacl(ro_f.as_handle(), ow_sd.raw_descriptor()).unwrap();
        let stg_rb = StagedPrivateFile {
            file: ro_f,
            offset: 0,
            published: false,
            failed: None,
            synced: true,
            temp_source: None,
        };
        let rb_err = stg_rb
            .publish_into(&dh, os("rb_keep.bin"), true)
            .unwrap_err();
        let rb_after = open_child_metadata_allow_reparse(&dh, os("rb_keep.bin")).unwrap();
        let no_tmp = enumerate_dir_children(&dh)
            .unwrap()
            .iter()
            .all(|(n, _)| !n.to_string_lossy().starts_with(".fleet-move-old-"));
        assert!(
            rb_err.to_string().contains("publish rename")
                && sid_of(&rb_after) == rb_id
                && rd("rb_keep.bin") == b"keep-orig"
                && no_tmp
        );
        mk_s("stg_ok.bin", b"updated")
            .publish_into(&dh, os("exist.bin"), true)
            .unwrap();
        assert!(!pdir.join("stg_ok.bin").exists() && rd("exist.bin") == b"updated");
        let dir_err = StagedPrivateFile::create_in(&ph, os("stg_dir.bin"))
            .unwrap()
            .publish_into(&ph, os("CaseDir"), true)
            .unwrap_err();
        assert!(
            dir_err.kind() == K::PermissionDenied
                && dir_err
                    .to_string()
                    .contains("replace target is not a regular file")
                && !pdir.join("stg_dir.bin").exists()
                && pdir.join("CaseDir").is_dir()
        );

        // handle_leaf_name reads FileNameInfo for files, dirs, long paths, and rejects roots.
        let cf_h = open_child_metadata_allow_reparse(&ph, os("CaseFile.txt")).unwrap();
        assert_eq!(handle_leaf_name(&after_d).unwrap(), os("CaseDir"));
        assert_eq!(handle_leaf_name(&cf_h).unwrap(), os("CaseFile.txt"));
        let (mut deep_h, seg) = (
            open_existing_private_child_dir(&ph, os("CaseDir")).unwrap(),
            "a".repeat(80),
        );
        for _ in 0..7 {
            deep_h = create_private_child_dir(&deep_h, os(&seg)).unwrap();
        }
        let deep_f = create_private_file_new_in(&deep_h, os("DeepLeaf.txt")).unwrap();
        let vol_root = open_dir_walk_no_follow(root.path().ancestors().last().unwrap()).unwrap();
        assert!(
            handle_leaf_name(&deep_f).unwrap() == os("DeepLeaf.txt")
                && handle_leaf_name(&vol_root).is_err()
        );
    }

    #[test]
    fn sweep_private_staging_leftovers_cleans_and_refuses_unsafe_entries() {
        use std::os::windows::ffi::OsStrExt as _;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let keep_out = outside.path().join("precious.txt");
        std::fs::write(&keep_out, b"do-not-delete").unwrap();

        // Missing directory is a clean no-op; plain non-private directory fails closed.
        sweep_private_staging_leftovers(&root.path().join("missing")).unwrap();
        assert_eq!(
            sweep_private_staging_leftovers(root.path())
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );

        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();
        std::fs::write(pdir.join("live.bin"), b"live").unwrap();
        std::fs::write(pdir.join(".staged.lock"), b"lock").unwrap();
        std::fs::create_dir(pdir.join("live_sub")).unwrap();
        std::fs::write(pdir.join("live_sub/a.txt"), b"ok").unwrap();

        // Leftover `.fleet-stage-*` (including OW-locked) and `.fleet-move-*` files & nested dirs.
        std::fs::write(pdir.join(".fleet-stage-1"), b"s1").unwrap();
        std::fs::write(pdir.join(".FLEET-STAGE-UPPER"), b"s2").unwrap();
        std::fs::write(pdir.join(".fleet-move-file"), b"m1").unwrap();
        let ow = OwnerOnlySd::from_dacl_body("(A;;FR;;;OW)").unwrap();
        let stage_locked = pdir.join(".fleet-stage-locked");
        std::fs::write(&stage_locked, b"locked-file").unwrap();
        let ow_f = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-stage-locked"),
            wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        apply_protected_dacl(ow_f.as_handle(), ow.raw_descriptor()).unwrap();
        drop(ow_f);

        let mv_dir = pdir.join(".fleet-move-dir");
        std::fs::create_dir_all(mv_dir.join("nested/inner")).unwrap();
        std::fs::write(mv_dir.join("nested/inner/leaf.bin"), b"leaf").unwrap();
        let ow_d = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-move-dir"),
            wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        apply_protected_dacl(ow_d.as_handle(), ow.raw_descriptor()).unwrap();
        drop(ow_d);

        // Leftovers that carry the empty protected DACL (`O:{sid}D:P`) are also swept.
        let empty_sd = OwnerOnlySd::from_dacl_body("").unwrap();
        let stage_empty = pdir.join(".fleet-stage-empty-dacl");
        std::fs::write(&stage_empty, b"empty-dacl-file").unwrap();
        let ef = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-stage-empty-dacl"),
            wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        apply_protected_dacl(ef.as_handle(), empty_sd.raw_descriptor()).unwrap();
        drop(ef);

        let mv_empty_dir = pdir.join(".fleet-move-empty-dacl-dir");
        std::fs::create_dir(&mv_empty_dir).unwrap();
        std::fs::write(mv_empty_dir.join("inside.bin"), b"inner").unwrap();
        let ed = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-move-empty-dacl-dir"),
            wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        apply_protected_dacl(ed.as_handle(), empty_sd.raw_descriptor()).unwrap();
        drop(ed);

        sweep_private_staging_leftovers(&pdir).unwrap();
        assert!(!pdir.join(".fleet-stage-1").exists());
        assert!(!pdir.join(".FLEET-STAGE-UPPER").exists());
        assert!(!stage_locked.exists());
        assert!(!stage_empty.exists());
        assert!(!pdir.join(".fleet-move-file").exists());
        assert!(!mv_dir.exists());
        assert!(!mv_empty_dir.exists());
        assert_eq!(std::fs::read(pdir.join("live.bin")).unwrap(), b"live");
        assert_eq!(std::fs::read(pdir.join(".staged.lock")).unwrap(), b"lock");
        assert_eq!(std::fs::read(pdir.join("live_sub/a.txt")).unwrap(), b"ok");

        // Hard-linked leftover regular file is refused without unlinking either link.
        let hl_leftover = pdir.join(".fleet-stage-hardlink");
        let hl_peer = pdir.join("hardlink-peer.bin");
        std::fs::write(&hl_leftover, b"shared-bytes").unwrap();
        std::fs::hard_link(&hl_leftover, &hl_peer).unwrap();
        let hl_err = sweep_private_staging_leftovers(&pdir).unwrap_err();
        assert_eq!(hl_err.kind(), ErrorKind::PermissionDenied);
        assert!(hl_err.to_string().contains("hard-linked"), "{hl_err}");
        assert_eq!(std::fs::read(&hl_leftover).unwrap(), b"shared-bytes");
        assert_eq!(std::fs::read(&hl_peer).unwrap(), b"shared-bytes");
        std::fs::remove_file(&hl_peer).unwrap();
        sweep_private_staging_leftovers(&pdir).unwrap();
        assert!(!hl_leftover.exists());

        // Hard-linked empty-DACL leftover is refused BEFORE mutating its DACL.
        let hl_empty = pdir.join(".fleet-stage-empty-hl");
        let hl_empty_peer = pdir.join("empty-hl-peer.bin");
        std::fs::write(&hl_empty, b"empty-shared").unwrap();
        std::fs::hard_link(&hl_empty, &hl_empty_peer).unwrap();
        let he_w = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-stage-empty-hl"),
            READ_CONTROL | wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        apply_protected_dacl(he_w.as_handle(), empty_sd.raw_descriptor()).unwrap();
        let empty_hl_before = sd_snapshot(&he_w);
        drop(he_w);
        let he_err = sweep_private_staging_leftovers(&pdir).unwrap_err();
        assert_eq!(he_err.kind(), ErrorKind::PermissionDenied);
        assert!(he_err.to_string().contains("hard-linked"), "{he_err}");
        let he_chk =
            open_child_owner_dac_no_follow(&ph, OsStr::new(".fleet-stage-empty-hl"), false)
                .unwrap();
        assert_eq!(sd_snapshot(&he_chk), empty_hl_before);
        apply_protected_dacl(
            he_chk.as_handle(),
            owner_only_sd(false).unwrap().raw_descriptor(),
        )
        .unwrap();
        drop(he_chk);
        assert_eq!(std::fs::read(&hl_empty_peer).unwrap(), b"empty-shared");
        std::fs::remove_file(&hl_empty_peer).unwrap();
        sweep_private_staging_leftovers(&pdir).unwrap();
        assert!(!hl_empty.exists());

        // Empty-DACL recovery failures with other I/O errors return a chained error.
        let rec_file = pdir.join(".fleet-stage-rec-err");
        std::fs::write(&rec_file, b"empty").unwrap();
        let rf_w = open_child_no_follow(
            &ph,
            OsStr::new(".fleet-stage-rec-err"),
            READ_CONTROL | wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        apply_protected_dacl(rf_w.as_handle(), empty_sd.raw_descriptor()).unwrap();
        drop(rf_w);
        let rec_err =
            sweep_entry_recursive_with(&ph, OsStr::new(".fleet-stage-rec-err"), 0, 0, |_, _, _| {
                Err(io::Error::from_raw_os_error(32))
            })
            .unwrap_err();
        assert_eq!(rec_err.kind(), ErrorKind::PermissionDenied);
        let chained = rec_err
            .get_ref()
            .and_then(|r| r.downcast_ref::<ChainedError>())
            .expect("chained recovery error");
        assert_eq!(
            chained.cleanup().and_then(io::Error::raw_os_error),
            Some(32),
            "{rec_err}"
        );
        sweep_private_staging_leftovers(&pdir).unwrap();
        assert!(!rec_file.exists());

        let make_junction = |junc: &Path, target: &Path| {
            std::fs::create_dir(junc).unwrap();
            let pr = target.canonicalize().unwrap();
            let pr = fleet_core::win_fs::strip_verbatim(&pr.to_string_lossy());
            let sw: Vec<u16> = OsStr::new(&format!(r"\??\{pr}")).encode_wide().collect();
            let pw: Vec<u16> = OsStr::new(&pr).encode_wide().collect();
            let (sb, pb) = (
                u16::try_from(sw.len() * 2).unwrap(),
                u16::try_from(pw.len() * 2).unwrap(),
            );
            let mut rb = 0xA000_0003u32.to_le_bytes().to_vec();
            for w in [8 + sb + 2 + pb + 2, 0, 0, sb, sb + 2, pb] {
                rb.extend_from_slice(&w.to_le_bytes());
            }
            for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
                rb.extend_from_slice(&u.to_le_bytes());
            }
            let jw = encode_wide_nul(junc.as_os_str()).unwrap();
            let mut ret = 0u32;
            // SAFETY: `jw` is NUL-terminated UTF-16 and `rb` is a valid NTFS mount-point reparse buffer.
            unsafe {
                let raw = wfs::CreateFileW(
                    jw.as_ptr(),
                    wf::GENERIC_WRITE,
                    SHARE_ALL,
                    null_mut(),
                    3,
                    0x0220_0000,
                    null_mut(),
                );
                assert_ne!(raw, wf::INVALID_HANDLE_VALUE);
                let h = OwnedHandle::from_raw_handle(raw.cast());
                let ok = DeviceIoControl(
                    h.as_raw_handle().cast(),
                    0x0009_00A4,
                    rb.as_ptr().cast(),
                    u32::try_from(rb.len()).unwrap(),
                    null_mut(),
                    0,
                    &raw mut ret,
                    null_mut(),
                );
                assert_ne!(ok, 0);
            }
        };

        // Top-level leftover junction is refused without touching target.
        let top_junc = pdir.join(".fleet-move-junc");
        make_junction(&top_junc, outside.path());
        assert_eq!(
            sweep_private_staging_leftovers(&pdir).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(std::fs::read(&keep_out).unwrap(), b"do-not-delete");
        std::fs::remove_dir(&top_junc).unwrap();

        // Empty-DACL NTFS junction is refused by recovery without mutating its DACL.
        let empty_junc = pdir.join(".fleet-move-empty-junc");
        make_junction(&empty_junc, outside.path());
        let ej_w = open_child_no_follow_raw(
            &ph,
            OsStr::new(".fleet-move-empty-junc"),
            (
                READ_CONTROL | wfs::WRITE_DAC | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                SHARE_ALL,
                ChildDisposition::OpenExisting,
                ChildKind::Directory,
            ),
        )
        .unwrap();
        apply_protected_dacl(ej_w.as_handle(), empty_sd.raw_descriptor()).unwrap();
        let empty_junc_before = sd_snapshot(&ej_w);
        drop(ej_w);
        assert_eq!(
            recover_empty_dacl_leftover(&ph, OsStr::new(".fleet-move-empty-junc"), true)
                .unwrap_err()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            sweep_private_staging_leftovers(&pdir).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        let ej_chk =
            open_child_owner_dac_no_follow(&ph, OsStr::new(".fleet-move-empty-junc"), true)
                .unwrap();
        assert_eq!(sd_snapshot(&ej_chk), empty_junc_before);
        apply_protected_dacl(
            ej_chk.as_handle(),
            owner_only_sd(true).unwrap().raw_descriptor(),
        )
        .unwrap();
        drop(ej_chk);
        assert_eq!(std::fs::read(&keep_out).unwrap(), b"do-not-delete");
        std::fs::remove_dir(&empty_junc).unwrap();

        // Junction nested inside a leftover dir is refused without touching target.
        let nested_dir = pdir.join(".fleet-move-nested");
        std::fs::create_dir(&nested_dir).unwrap();
        let inner_junc = nested_dir.join("inner-junc");
        make_junction(&inner_junc, outside.path());
        assert_eq!(
            sweep_private_staging_leftovers(&pdir).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(std::fs::read(&keep_out).unwrap(), b"do-not-delete");
        std::fs::remove_dir(&inner_junc).unwrap();
        sweep_private_staging_leftovers(&pdir).unwrap();
        assert!(!nested_dir.exists());

        // `create_private_dir_no_tighten` creates a private leaf, refuses missing parents,
        // accepts an existing private dir, and fails closed without mutating an insecure dir.
        let nt_new = root.path().join("nt_new");
        let _ = create_private_dir_no_tighten(&nt_new).unwrap();
        let _ = create_private_dir_no_tighten(&nt_new).unwrap();
        assert_eq!(
            create_private_dir_no_tighten(&root.path().join("no_parent/leaf"))
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
        let nt_bad = root.path().join("nt_bad");
        std::fs::create_dir(&nt_bad).unwrap();
        let bad_h = open_dir_walk_no_follow(&nt_bad).unwrap();
        let before_sd = sd_snapshot(&bad_h);
        assert_eq!(
            create_private_dir_no_tighten(&nt_bad).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(sd_snapshot(&bad_h), before_sd);
    }

    #[test]
    fn publish_rename_retries_transient_delete_block_and_exhausts_persistent_hold() {
        use std::io::Write as _;
        use std::os::windows::fs::OpenOptionsExt as _;

        let root = crate::test_tempdir::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();
        let target_name = OsStr::new("target.json");
        let target_path = pdir.join(target_name);
        let mut init = StagedPrivateFile::create_temp_in(&ph).unwrap();
        init.write_all(b"initial").unwrap();
        init.sync_all().unwrap();
        init.publish_into(&ph, target_name, true).unwrap();

        let open_no_del = || {
            std::fs::OpenOptions::new()
                .read(true)
                .share_mode(wfs::FILE_SHARE_READ | wfs::FILE_SHARE_WRITE)
                .open(&target_path)
                .unwrap()
        };
        let held = std::rc::Rc::new(std::cell::RefCell::new(Some(open_no_del())));
        let (held_h, seen) = (
            std::rc::Rc::clone(&held),
            std::rc::Rc::new(std::cell::Cell::new(0usize)),
        );
        let seen_h = std::rc::Rc::clone(&seen);
        RETRY_HOOK.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |n| {
                seen_h.set(n + 1);
                if n == 1 {
                    let _ = held_h.borrow_mut().take();
                }
            }));
        });
        let mut s1 = StagedPrivateFile::create_temp_in(&ph).unwrap();
        s1.write_all(b"updated").unwrap();
        s1.sync_all().unwrap();
        let pub_res = s1.publish_into(&ph, target_name, true);
        RETRY_HOOK.with(|h| *h.borrow_mut() = None);
        drop(held.borrow_mut().take());
        pub_res.unwrap();
        assert_eq!(seen.get(), 2);
        assert_eq!(std::fs::read(&target_path).unwrap(), b"updated");

        let held = open_no_del();
        seen.set(0);
        let seen_h = std::rc::Rc::clone(&seen);
        RETRY_HOOK.with(|h| *h.borrow_mut() = Some(Box::new(move |n| seen_h.set(n + 1))));
        let mut s2 = StagedPrivateFile::create_temp_in(&ph).unwrap();
        s2.write_all(b"never-published").unwrap();
        s2.sync_all().unwrap();
        let err = s2.publish_into(&ph, target_name, true).unwrap_err();
        RETRY_HOOK.with(|h| *h.borrow_mut() = None);
        drop(held);
        assert_eq!(seen.get(), 10);
        assert_eq!(
            err.to_string(),
            "pin existing target: target busy after retries"
        );
        let raw = std::error::Error::source(&err)
            .and_then(|s| s.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        assert!(matches!(raw, Some(5 | 32)), "{err} (raw={raw:?})");
        assert_eq!(std::fs::read(&target_path).unwrap(), b"updated");
        let no_leftovers = || {
            enumerate_dir_children(&ph)
                .unwrap()
                .iter()
                .all(|(n, _)| !is_reserved_prefix(n))
        };
        assert!(no_leftovers());
        let retry_pub = |body: &[u8], mut cb: Box<dyn FnMut()>| {
            let held = std::rc::Rc::new(std::cell::RefCell::new(Some(open_no_del())));
            let (hh, sh) = (std::rc::Rc::clone(&held), std::rc::Rc::clone(&seen));
            seen.set(0);
            RETRY_HOOK.with(|h| {
                *h.borrow_mut() = Some(Box::new(move |n| {
                    sh.set(n + 1);
                    if n == 1 {
                        let _ = hh.borrow_mut().take();
                        cb();
                    }
                }));
            });
            let mut s = StagedPrivateFile::create_temp_in(&ph).unwrap();
            s.write_all(body).and_then(|()| s.sync_all()).unwrap();
            let err = s.publish_into(&ph, target_name, true).unwrap_err();
            RETRY_HOOK.with(|h| *h.borrow_mut() = None);
            drop(held.borrow_mut().take());
            err
        };
        let check = |e: io::Error, pat: &str| {
            assert!(
                seen.get() == 2
                    && e.kind() == ErrorKind::PermissionDenied
                    && e.to_string().contains(pat)
                    && std::fs::read(&target_path).unwrap() == b"swapped-at-retry"
                    && no_leftovers(),
                "{e}"
            );
        };
        let (tp, pd, ph2) = (target_path.clone(), pdir.clone(), ph.try_clone().unwrap());
        let sw_err = retry_pub(
            b"old-writer",
            Box::new(move || {
                let (aside, mut fl) = (pd.join("swapped-aside.bin"), 1u8);
                std::fs::rename(&tp, &aside).unwrap();
                let (oe, cf) = (ChildDisposition::OpenExisting, ChildKind::File);
                let d = open_child_no_follow(
                    &ph2,
                    OsStr::new("swapped-aside.bin"),
                    DELETE | SYNCHRONIZE,
                    SHARE_ALL,
                    oe,
                    cf,
                )
                .unwrap();
                // SAFETY: `d` is valid and `fl` matches `FILE_DISPOSITION_INFO`.
                let ok = unsafe {
                    wfs::SetFileInformationByHandle(d.as_raw_handle(), 4, (&raw mut fl).cast(), 1)
                };
                drop(d);
                assert!(
                    ok != 0
                        && File::open(&aside).unwrap_err().kind() == ErrorKind::PermissionDenied
                );
                create_private_file_new_in(&ph2, OsStr::new("target.json"))
                    .unwrap()
                    .write_all(b"swapped-at-retry")
                    .unwrap();
            }),
        );
        check(sw_err, "replace target id mismatch");
        assert!(!pdir.join("swapped-aside.bin").exists());
        let us = current_user_sid_string().unwrap();
        let weak = sd_from_sddl(&format!("D:P(A;OICI;FA;;;{us})(A;OICI;FR;;;WD)")).unwrap();
        let rw =
            reopen_dir_handle_no_follow(&ph, wfs::WRITE_DAC | READ_CONTROL, SHARE_ALL).unwrap();
        let (orig_sd, _, _, orig_guard) = query_security(&rw).unwrap();
        let rw_h = rw.try_clone().unwrap();
        let dst_err = retry_pub(
            b"dst-weakened",
            Box::new(move || apply_protected_dacl(rw_h.as_handle(), weak.0).unwrap()),
        );
        apply_protected_dacl(rw.as_handle(), orig_sd).unwrap();
        drop(orig_guard);
        check(dst_err, "retry dst verify");
    }

    #[test]
    fn tighten_reverts_dacl_when_child_appears_during_update() {
        let root = tempfile::tempdir().unwrap();
        let (us, dp) = (current_user_sid_string().unwrap(), root.path().join("d"));
        let (h, pd) = (
            create_private_dir(&dp).unwrap(),
            ErrorKind::PermissionDenied,
        );
        let sd = sd_from_sddl(&format!("D:P(A;OICI;FA;;;{us})(A;OICI;FR;;;WD)")).unwrap();
        let rw = reopen_dir_handle_no_follow(&h, wfs::WRITE_DAC | READ_CONTROL, SHARE_ALL).unwrap();
        apply_protected_dacl(rw.as_handle(), sd.0).unwrap();
        let (before, child) = (sd_snapshot(&h), dp.join("child.txt"));
        drop((rw, h));
        let hook = Box::new(move || std::fs::write(&child, b"x").unwrap());
        AFTER_TIGHTEN_DACL.with(|s| *s.borrow_mut() = Some(hook));
        assert!(matches!(create_private_dir(&dp), Err(e) if e.kind() == pd));
        assert!(matches!(create_private_dir(&dp), Err(e) if e.kind() == pd));
        assert_eq!(sd_snapshot(&open_dir_walk_no_follow(&dp).unwrap()), before);
    }

    fn foreign_empty_dir() -> (tempfile::TempDir, PathBuf, String) {
        let root = tempfile::tempdir().unwrap();
        let (us, dp) = (current_user_sid_string().unwrap(), root.path().join("d"));
        let h = create_private_dir(&dp).unwrap();
        let sd = sd_from_sddl(&format!("D:P(A;OICI;FA;;;{us})(A;OICI;FR;;;WD)")).unwrap();
        let rw = reopen_dir_handle_no_follow(&h, wfs::WRITE_DAC | READ_CONTROL, SHARE_ALL).unwrap();
        apply_protected_dacl(rw.as_handle(), sd.0).unwrap();
        let before = sd_snapshot(&h);
        (root, dp, before)
    }

    #[test]
    fn tighten_reverts_on_post_update_error() {
        let (_root, dp, before) = foreign_empty_dir();
        FAIL_HANDOFF.with(|f| f.set(true));
        let err = create_private_dir(&dp).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Other, "{err:?}");
        assert_eq!(sd_snapshot(&open_dir_walk_no_follow(&dp).unwrap()), before);

        let (_r2, dp2, b2) = foreign_empty_dir();
        AFTER_TIGHTEN_DACL.with(|s| *s.borrow_mut() = Some(Box::new(|| panic!("unwind"))));
        let u = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| create_private_dir(&dp2)));
        assert!(u.is_err() && sd_snapshot(&open_dir_walk_no_follow(&dp2).unwrap()) == b2);
    }

    #[test]
    fn tighten_blocks_concurrent_open_during_update() {
        let (_root, dp, _) = foreign_empty_dir();
        let code = std::sync::Arc::new(std::sync::atomic::AtomicI32::new(0));
        let (dp_chk, code_c) = (dp.clone(), std::sync::Arc::clone(&code));
        let hook = Box::new(move || {
            let e = open_existing_private_dir(&dp_chk)
                .unwrap_err()
                .raw_os_error();
            code_c.store(e.unwrap_or(-1), std::sync::atomic::Ordering::SeqCst);
        });
        AFTER_TIGHTEN_DACL.with(|s| *s.borrow_mut() = Some(hook));
        let _ = create_private_dir(&dp).unwrap();
        assert_eq!(code.load(std::sync::atomic::Ordering::SeqCst), 32);
    }

    #[test]
    fn dacl_rollback_guard_logs_unwind_error_and_chains_explicit_error() {
        let root = tempfile::tempdir().unwrap();
        let dp = root.path().join("d");
        let ro = create_private_dir(&dp).unwrap();
        let sd = owner_only_sd(true).unwrap();
        let log_path = root.path().join("unwind.log");
        let sub = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&log_path).unwrap())
            .with_ansi(false)
            .finish();
        let guard = DaclRollbackGuard(&ro, sd.raw_descriptor(), true);
        tracing::subscriber::with_default(sub, || drop(guard));
        let log = std::fs::read_to_string(&log_path).unwrap();
        assert!(
            log.contains("failed to restore directory DACL during rollback"),
            "{log}"
        );
        let err = DaclRollbackGuard(&ro, sd.raw_descriptor(), true)
            .rollback_with(denied("post-update failed"));
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert_eq!(
            cleanup_err(&err).map(io::Error::kind),
            Some(ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn rename_handle_to_reports_access_denied_code() {
        let root = crate::test_tempdir::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();
        let (name, path) = (OsStr::new("t.json"), pdir.join("t.json"));
        StagedPrivateFile::create_temp_in(&ph)
            .unwrap()
            .publish_into(&ph, name, true)
            .unwrap();
        let orig = std::fs::metadata(&path).unwrap().permissions();
        let mut ro = orig.clone();
        ro.set_readonly(true);
        std::fs::set_permissions(&path, ro).unwrap();
        let s = StagedPrivateFile::create_temp_in(&ph).unwrap();
        let err = rename_handle_to(&s.file, &ph, name, true).unwrap_err();
        std::fs::set_permissions(&path, orig).unwrap();
        assert_eq!(err.raw_os_error(), Some(5), "{err}");
        let mut calls = 0usize;
        retry_publish_rename(|n| {
            calls = n + 1;
            [5, 32]
                .get(n)
                .map_or(Ok(()), |&c| Err(io::Error::from_raw_os_error(c)))
        })
        .unwrap();
        assert_eq!(calls, 3);
        let (f, w, k) = (retryable_publish_os_error, with_step, ErrorKind::Other);
        let ce = chain_err(k, "move-back".into(), os_err(32), Some(os_err(5)));
        assert!(f(&os_err(32)) == Some(32) && f(&w("pin existing target", os_err(32))) == Some(32));
        assert!(f(&w("move existing target", os_err(5))) == Some(5) && f(&ce).is_none());
        assert!(f(&w("retry dst verify", os_err(32))).is_none());
    }

    #[test]
    fn check_existing_leaf_rejects_alias_and_allows_case_match() {
        let os = OsStr::new;
        check_existing_leaf(os("notes~1.txt"), os("NOTES~1.TXT")).unwrap();
        for (req, act) in [
            ("FLEETS~1", ".fleet-stage-1"),
            ("NOTES~1.TXT", "notes-long.txt"),
            (".fleet-stage-1", ".fleet-stage-1"),
        ] {
            assert_eq!(
                check_existing_leaf(os(req), os(act)).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
    }

    #[test]
    fn empty_dacl_recovery_open_uses_owner_rights_only() {
        let root = tempfile::tempdir().unwrap();
        let (us, pdir) = (current_user_sid_string().unwrap(), root.path().join("p"));
        let name = OsStr::new(".fleet-stage-e");
        let ph = create_private_dir(&pdir).unwrap();
        std::fs::write(pdir.join(name), b"x").unwrap();
        let (d, k) = (ChildDisposition::OpenExisting, ChildKind::File);
        let fh = open_child_no_follow(&ph, name, wfs::WRITE_DAC, SHARE_ALL, d, k).unwrap();
        let set = |f: &File, sd| apply_protected_dacl(f.as_handle(), sd).unwrap();
        let ro = |a| reopen_dir_handle_no_follow(&ph, a, SHARE_ALL).unwrap();
        let (empty, prw) = (OwnerOnlySd::from_dacl_body("").unwrap(), ro(wfs::WRITE_DAC));
        let tr = sd_from_sddl(&format!("D:P(A;;0x00100020;;;{us})")).unwrap();
        set(&fh, empty.raw_descriptor());
        set(&prw, tr.0);
        let p_tr = ro(fleet_core::win_fs::FILE_TRAVERSE | SYNCHRONIZE);
        let res = open_child_owner_dac_no_follow(&p_tr, name, false);
        set(&prw, owner_only_sd(true).unwrap().raw_descriptor());
        set(&fh, owner_only_sd(false).unwrap().raw_descriptor());
        assert!(res.is_ok(), "{res:?}");
    }

    #[test]
    fn tighten_sharing_error_names_dir_and_returned_handle_lists() {
        let (_root, dp, _) = foreign_empty_dir();
        let renamed = dp.with_file_name("busy-home");
        std::fs::rename(&dp, &renamed).unwrap();
        let busy = open_dir_walk_no_follow(&renamed).unwrap();
        let err = create_private_dir(&renamed).unwrap_err();
        assert!(err.to_string().contains("busy-home"), "{err}");
        drop(busy);
        let h = create_private_dir(&renamed).unwrap();
        assert!(dir_is_empty(&h).unwrap());
    }

    #[test]
    fn sweep_refuses_swapped_entry_after_empty_dacl_recovery() {
        let root = tempfile::tempdir().unwrap();
        let (pdir, name) = (root.path().join("p"), OsStr::new(".fleet-stage-swap"));
        let (ph, target) = (create_private_dir(&pdir).unwrap(), pdir.join(name));
        let (oe, fk) = (ChildDisposition::OpenExisting, ChildKind::File);
        std::fs::write(&target, b"orig").unwrap();
        let w = open_child_no_follow(&ph, name, wfs::WRITE_DAC | READ_CONTROL, SHARE_ALL, oe, fk)
            .unwrap();
        let empty = OwnerOnlySd::from_dacl_body("").unwrap();
        apply_protected_dacl(w.as_handle(), empty.raw_descriptor()).unwrap();
        drop(w);
        let err = sweep_entry_recursive_with(&ph, name, 0, 0, |p, leaf, is_dir| {
            let (oe, cr, fk) = (
                ChildDisposition::OpenExisting,
                ChildDisposition::CreateNew,
                ChildKind::File,
            );
            let id = recover_empty_dacl_leftover(p, leaf, is_dir)?;
            let orig = open_child_no_follow(p, leaf, DELETE | SYNCHRONIZE, SHARE_ALL, oe, fk)?;
            rename_handle_to(&orig, p, OsStr::new("moved-aside.bin"), false)?;
            let wa = wf::GENERIC_WRITE | DELETE | SYNCHRONIZE;
            let mut rep = open_child_no_follow(p, leaf, wa, SHARE_ALL, cr, fk)?;
            std::io::Write::write_all(&mut rep, b"swapped")?;
            Ok(id)
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert_eq!(std::fs::read(&target).unwrap(), b"swapped");
    }

    #[test]
    fn restore_interrupted_move_dacl_recovers_step1_entries_and_skips_reparse_and_weak() {
        let root = tempfile::tempdir().unwrap();
        let pdir = root.path().join("p");
        let ph = create_private_dir(&pdir).unwrap();
        let outside = tempfile::tempdir().unwrap();

        std::fs::write(pdir.join("file.bin"), b"payload").unwrap();
        let locked_dir = create_private_intermediate_dir(&ph, OsStr::new("sub")).unwrap();
        let mut inner = create_private_file_new_in(&locked_dir, OsStr::new("inner.txt")).unwrap();
        std::io::Write::write_all(&mut inner, b"kept").unwrap();
        drop((inner, locked_dir));
        let ok_file = create_private_file_new_in(&ph, OsStr::new("ok.bin")).unwrap();
        let weak_file = create_private_file_new_in(&ph, OsStr::new("weak.bin")).unwrap();
        drop((ok_file, weak_file));

        test_apply_sddl(&pdir.join("file.bin"), "D:P(A;;FR;;;OW)", false);
        test_apply_sddl(&pdir.join("sub"), "D:P(A;;FR;;;OW)", true);

        let weak_path = pdir.join("weak.bin");
        test_apply_sddl(&weak_path, "D:P(A;;FA;;;WD)", false);
        let weak_before = test_sd_snapshot(&std::fs::File::open(&weak_path).unwrap());
        let junc_path = pdir.join("junc");
        create_test_junction(&junc_path, outside.path());

        let (oe, fk, dk, acc) = (
            ChildDisposition::OpenExisting,
            ChildKind::File,
            ChildKind::Directory,
            FILE_READ_ATTRIBUTES | READ_CONTROL,
        );
        let check_file =
            open_child_no_follow(&ph, OsStr::new("file.bin"), acc, SHARE_ALL, oe, fk).unwrap();
        assert!(verify_private_handle(&check_file, false, true).is_err());
        drop(check_file);
        let check_dir =
            open_child_no_follow(&ph, OsStr::new("sub"), acc, SHARE_ALL, oe, dk).unwrap();
        assert!(verify_private_handle(&check_dir, true, true).is_err());
        drop(check_dir);

        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 2);
        let rec_file =
            open_child_no_follow(&ph, OsStr::new("file.bin"), acc, SHARE_ALL, oe, fk).unwrap();
        verify_private_handle(&rec_file, false, true).unwrap();
        assert_eq!(std::fs::read(pdir.join("file.bin")).unwrap(), b"payload");
        let rec_dir = open_child_no_follow(&ph, OsStr::new("sub"), acc, SHARE_ALL, oe, dk).unwrap();
        verify_private_handle(&rec_dir, true, true).unwrap();
        assert_eq!(
            std::fs::read(pdir.join("sub").join("inner.txt")).unwrap(),
            b"kept"
        );
        let weak_after = test_sd_snapshot(&std::fs::File::open(&weak_path).unwrap());
        assert_eq!(weak_after, weak_before);
        assert!(junc_path.exists());
        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 0);

        let bad_dir = create_private_intermediate_dir(&ph, OsStr::new("bad_sub")).unwrap();
        let mut a_keep = create_private_file_new_in(&bad_dir, OsStr::new("a_keep.txt")).unwrap();
        std::io::Write::write_all(&mut a_keep, b"intact").unwrap();
        let z_weak = create_private_file_new_in(&bad_dir, OsStr::new("z_weak.txt")).unwrap();
        drop((a_keep, z_weak, bad_dir));
        test_apply_sddl(
            &pdir.join("bad_sub").join("z_weak.txt"),
            "D:P(A;;FA;;;WD)",
            false,
        );
        test_apply_sddl(&pdir.join("bad_sub"), "D:P(A;;FR;;;OW)", true);

        let err = restore_interrupted_move_dacl_in(&ph).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let _ = sweep_private_staging_leftovers_in(&ph).unwrap();
        assert_eq!(
            std::fs::read(pdir.join("bad_sub").join("a_keep.txt")).unwrap(),
            b"intact"
        );
        assert!(
            !enumerate_dir_children(&ph)
                .unwrap()
                .iter()
                .any(|(n, _)| is_reserved_prefix(n))
        );
    }

    #[test]
    fn dir_recovery_survives_crash_between_backup_and_publish() {
        let root = tempfile::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();
        let sub = create_private_intermediate_dir(&ph, OsStr::new("entry")).unwrap();
        let mut f = create_private_file_new_in(&sub, OsStr::new("inner.txt")).unwrap();
        std::io::Write::write_all(&mut f, b"keep-me").unwrap();
        drop((f, sub));
        test_apply_sddl(&pdir.join("entry"), "D:P(A;;FR;;;OW)", true);

        let enum_id = enumerate_dir_children_ids(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _, _)| n == OsStr::new("entry"))
            .unwrap()
            .2;
        let crash = recover_ow_locked_dir_with_hook(&ph, OsStr::new("entry"), enum_id, || {
            Err(io::Error::other("simulated crash"))
        });
        assert!(crash.is_err());
        assert!(!pdir.join("entry").exists());
        // Generic sweep fails closed before recovery reconciliation runs.
        assert_eq!(
            sweep_private_staging_leftovers_in(&ph).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );

        // Restart recovery reconciles the record before generic staging sweep.
        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 1);
        let _ = sweep_private_staging_leftovers_in(&ph).unwrap();
        assert_eq!(
            std::fs::read(pdir.join("entry").join("inner.txt")).unwrap(),
            b"keep-me"
        );
        let rec = open_child_no_follow(
            &ph,
            OsStr::new("entry"),
            FILE_READ_ATTRIBUTES | READ_CONTROL,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        verify_private_handle(&rec, true, true).unwrap();
        drop(rec);
        assert!(
            !enumerate_dir_children(&ph)
                .unwrap()
                .iter()
                .any(|(n, _)| is_reserved_prefix(n))
        );

        // If replacement was lost after moving original aside, reconciliation moves backup back and recovers it.
        let sub2 = create_private_intermediate_dir(&ph, OsStr::new("entry2")).unwrap();
        let mut f2 = create_private_file_new_in(&sub2, OsStr::new("data.txt")).unwrap();
        std::io::Write::write_all(&mut f2, b"from-backup").unwrap();
        drop((f2, sub2));
        test_apply_sddl(&pdir.join("entry2"), "D:P(A;;FR;;;OW)", true);
        let enum_id2 = enumerate_dir_children_ids(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _, _)| n == OsStr::new("entry2"))
            .unwrap()
            .2;
        assert!(
            recover_ow_locked_dir_with_hook(&ph, OsStr::new("entry2"), enum_id2, || {
                Err(io::Error::other("simulated crash"))
            })
            .is_err()
        );
        let stage_dir = enumerate_dir_children(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _)| {
                n.as_encoded_bytes()
                    .get(..13)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b".fleet-stage-"))
            })
            .unwrap()
            .0;
        sweep_entry_recursive(&ph, &stage_dir, FILE_ATTRIBUTE_DIRECTORY, 0).unwrap();
        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 1);
        let _ = sweep_private_staging_leftovers_in(&ph).unwrap();
        assert_eq!(
            std::fs::read(pdir.join("entry2").join("data.txt")).unwrap(),
            b"from-backup"
        );
        let rec2 = open_child_no_follow(
            &ph,
            OsStr::new("entry2"),
            FILE_READ_ATTRIBUTES | READ_CONTROL,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        verify_private_handle(&rec2, true, true).unwrap();
        assert!(
            !enumerate_dir_children(&ph)
                .unwrap()
                .iter()
                .any(|(n, _)| is_reserved_prefix(n))
        );
    }

    #[test]
    fn file_recovery_survives_interrupted_replace_and_rejects_forged_record() {
        let root = tempfile::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();
        let acc = FILE_READ_ATTRIBUTES | READ_CONTROL;

        // 1. OW-locked file interrupted after move-aside: roll-forward publishes fresh replacement.
        std::fs::write(pdir.join("file.bin"), b"keep-file").unwrap();
        test_apply_sddl(&pdir.join("file.bin"), "D:P(A;;FR;;;OW)", false);
        let enum_id = enumerate_dir_children_ids(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _, _)| n == OsStr::new("file.bin"))
            .unwrap()
            .2;
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(true));
        let intr = recover_ow_locked_file(&ph, OsStr::new("file.bin"), enum_id);
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(false));
        assert!(intr.is_err());
        assert!(!pdir.join("file.bin").exists());
        assert_eq!(
            sweep_private_staging_leftovers_in(&ph).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 1);
        assert_eq!(std::fs::read(pdir.join("file.bin")).unwrap(), b"keep-file");
        let rec = open_child_no_follow(
            &ph,
            OsStr::new("file.bin"),
            acc,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        verify_private_handle(&rec, false, true).unwrap();
        drop(rec);
        assert!(
            !enumerate_dir_children(&ph)
                .unwrap()
                .iter()
                .any(|(n, _)| is_reserved_prefix(n))
        );

        // 2. OW-locked file interrupted with replacement missing: roll-back returns original and recovers it.
        std::fs::write(pdir.join("file2.bin"), b"from-file-backup").unwrap();
        test_apply_sddl(&pdir.join("file2.bin"), "D:P(A;;FR;;;OW)", false);
        let enum_id2 = enumerate_dir_children_ids(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _, _)| n == OsStr::new("file2.bin"))
            .unwrap()
            .2;
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(true));
        let intr2 = recover_ow_locked_file(&ph, OsStr::new("file2.bin"), enum_id2);
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(false));
        assert!(intr2.is_err());
        let stage_file = enumerate_dir_children(&ph)
            .unwrap()
            .into_iter()
            .find(|(n, _)| {
                n.as_encoded_bytes()
                    .get(..13)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b".fleet-stage-"))
            })
            .unwrap()
            .0;
        sweep_entry_recursive(&ph, &stage_file, 0, 0).unwrap();
        assert_eq!(restore_interrupted_move_dacl_in(&ph).unwrap(), 1);
        assert_eq!(
            std::fs::read(pdir.join("file2.bin")).unwrap(),
            b"from-file-backup"
        );
        let rec2 = open_child_no_follow(
            &ph,
            OsStr::new("file2.bin"),
            acc,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        verify_private_handle(&rec2, false, true).unwrap();
        drop(rec2);

        // 3. Runtime ReplaceMode::Any overwrite interrupted after move-aside reconciles cleanly.
        let mut init = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut init, b"old-runtime").unwrap();
        init.publish_into(&ph, OsStr::new("live.json"), true)
            .unwrap();
        let mut next = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut next, b"new-runtime").unwrap();
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(true));
        let intr3 = next.publish_into(&ph, OsStr::new("live.json"), true);
        FAIL_AFTER_FILE_ASIDE.with(|f| f.set(false));
        assert!(intr3.is_err());
        assert!(!pdir.join("live.json").exists());
        assert_eq!(
            sweep_private_staging_leftovers_in(&ph).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(reconcile_move_recover_records_in(&ph).unwrap(), 1);
        let _ = sweep_private_staging_leftovers_in(&ph).unwrap();
        assert_eq!(
            std::fs::read(pdir.join("live.json")).unwrap(),
            b"new-runtime"
        );

        // 4. Failed backup unlink after publish still unlinks the recovery record so later overwrites
        //    do not fail startup reconciliation.
        let ro_path = pdir.join("readonly-live.json");
        let mut ro1 = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut ro1, b"v1").unwrap();
        ro1.publish_into(&ph, OsStr::new("readonly-live.json"), true)
            .unwrap();
        let writable_perms = std::fs::metadata(&ro_path).unwrap().permissions();
        let mut perms = writable_perms.clone();
        perms.set_readonly(true);
        std::fs::set_permissions(&ro_path, perms).unwrap();

        let mut ro2 = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut ro2, b"v2").unwrap();
        ro2.publish_into(&ph, OsStr::new("readonly-live.json"), true)
            .unwrap();
        let rec_prefix = MOVE_RECOVER_REC_PREFIX.as_bytes();
        let mut saw_backup = false;
        for (name, _) in enumerate_dir_children(&ph).unwrap() {
            assert!(
                !name
                    .as_encoded_bytes()
                    .get(..rec_prefix.len())
                    .is_some_and(|p| p.eq_ignore_ascii_case(rec_prefix)),
                "recovery record remained after publish: {}",
                name.to_string_lossy()
            );
            if name
                .as_encoded_bytes()
                .get(..16)
                .is_some_and(|p| p.eq_ignore_ascii_case(b".fleet-move-old-"))
            {
                saw_backup = true;
            }
        }
        assert!(saw_backup, "expected read-only moved target to remain");
        let mut ro3 = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut ro3, b"v3").unwrap();
        ro3.publish_into(&ph, OsStr::new("readonly-live.json"), true)
            .unwrap();
        for (name, _) in enumerate_dir_children(&ph).unwrap() {
            if name
                .as_encoded_bytes()
                .get(..16)
                .is_some_and(|p| p.eq_ignore_ascii_case(b".fleet-move-old-"))
            {
                let old_path = pdir.join(&name);
                std::fs::set_permissions(&old_path, writable_perms.clone()).unwrap();
            }
        }
        assert_eq!(reconcile_move_recover_records_in(&ph).unwrap(), 0);
        let _ = sweep_private_staging_leftovers_in(&ph).unwrap();
        assert_eq!(std::fs::read(&ro_path).unwrap(), b"v3");

        // 5. Forged record referencing a foreign volume fails closed in reconciliation and sweep.
        let dir_vol = file_identity(&ph).unwrap().volume_serial;
        let forged = MoveRecoverRecord {
            kind: MoveKind::File,
            live_name_w: std::os::windows::ffi::OsStrExt::encode_wide(OsStr::new("forged.bin"))
                .collect(),
            backup_name: format!(".fleet-move-old-{:032x}", 1u128),
            backup_vol: dir_vol.wrapping_add(1),
            backup_id: 1,
            fresh_name: format!(".fleet-stage-{:032x}", 2u128),
            fresh_vol: dir_vol,
            fresh_id: 2,
        };
        let _ = write_move_recover_record(&ph, &forged).unwrap();
        assert_eq!(
            reconcile_move_recover_records_in(&ph).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            sweep_private_staging_leftovers_in(&ph).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn startup_recovery_keeps_unrecorded_leftovers_and_recovers_ow_locked_target() {
        let root = tempfile::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();

        let (abandoned_name, abandoned_dir) = create_private_temp_dir_in(&ph).unwrap();
        let mut abandoned =
            create_private_file_new_in(&abandoned_dir, OsStr::new("abandoned.bin")).unwrap();
        std::io::Write::write_all(&mut abandoned, b"abandoned-bytes").unwrap();
        drop((abandoned, abandoned_dir));

        let unrecorded_move = pdir.join(format!(".fleet-move-old-{:032x}", 0xabu128));
        std::fs::write(&unrecorded_move, b"keep-unrecorded-move").unwrap();

        let sub = create_private_intermediate_dir(&ph, OsStr::new("target")).unwrap();
        let mut f = create_private_file_new_in(&sub, OsStr::new("data.txt")).unwrap();
        std::io::Write::write_all(&mut f, b"kept-data").unwrap();
        drop((f, sub));
        test_apply_sddl(&pdir.join("target"), "D:P(A;;FR;;;OW)", true);

        let mut called = false;
        let mut abandoned_seen_before_copy = false;
        let recovered = restore_interrupted_move_dacl_in_with_hook(&ph, |dir| {
            called = true;
            abandoned_seen_before_copy |= enumerate_dir_children(dir)?
                .iter()
                .any(|(n, _)| n == &abandoned_name);
            Ok(())
        })
        .unwrap();
        assert!(called);
        assert!(
            abandoned_seen_before_copy,
            "unrecorded staging directory stays on disk during startup recovery"
        );
        assert_eq!(recovered, 1);
        assert_eq!(
            std::fs::read(pdir.join(&abandoned_name).join("abandoned.bin")).unwrap(),
            b"abandoned-bytes"
        );
        assert_eq!(
            std::fs::read(&unrecorded_move).unwrap(),
            b"keep-unrecorded-move"
        );
        assert_eq!(
            std::fs::read(pdir.join("target").join("data.txt")).unwrap(),
            b"kept-data"
        );
        let rec = open_child_no_follow(
            &ph,
            OsStr::new("target"),
            FILE_READ_ATTRIBUTES | READ_CONTROL,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        verify_private_handle(&rec, true, true).unwrap();
    }

    #[test]
    fn reconcile_move_recover_record_deletes_readonly_ntfs_backup() {
        let root = tempfile::tempdir().unwrap();
        let pdir = root.path().join("priv");
        let ph = create_private_dir(&pdir).unwrap();

        let backup_name = format!(".fleet-move-old-{:032x}", 0x11u128);
        let fresh_name = format!(".fleet-stage-{:032x}", 0x22u128);
        let backup_path = pdir.join(&backup_name);
        let live_path = pdir.join("committed.json");

        let mut backup = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut backup, b"old-readonly").unwrap();
        let (backup_vol, backup_id) = backup.stable_id().unwrap();
        backup
            .publish_reserved_create_only(&ph, OsStr::new(&backup_name))
            .unwrap();
        let mut perms = std::fs::metadata(&backup_path).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&backup_path, perms).unwrap();

        let mut live = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut live, b"committed-replacement").unwrap();
        let (fresh_vol, fresh_id) = live.stable_id().unwrap();
        live.publish_into(&ph, OsStr::new("committed.json"), true)
            .unwrap();

        let rec = MoveRecoverRecord {
            kind: MoveKind::File,
            live_name_w: std::os::windows::ffi::OsStrExt::encode_wide(OsStr::new("committed.json"))
                .collect(),
            backup_name: backup_name.clone(),
            backup_vol,
            backup_id,
            fresh_name,
            fresh_vol,
            fresh_id,
        };
        let (rec_name, _) = write_move_recover_record(&ph, &rec).unwrap();
        assert!(backup_path.exists());
        assert!(pdir.join(&rec_name).exists());

        assert_eq!(reconcile_move_recover_records_in(&ph).unwrap(), 1);
        assert!(!backup_path.exists());
        assert!(!pdir.join(&rec_name).exists());
        assert_eq!(std::fs::read(&live_path).unwrap(), b"committed-replacement");

        let fb_name = OsStr::new("readonly-fallback.bin");
        let fb_path = pdir.join(fb_name);
        let mut fb = StagedPrivateFile::create_temp_in(&ph).unwrap();
        std::io::Write::write_all(&mut fb, b"fallback-readonly").unwrap();
        fb.publish_into(&ph, fb_name, true).unwrap();
        let mut perms = std::fs::metadata(&fb_path).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&fb_path, perms).unwrap();
        let fh = open_child_no_follow(
            &ph,
            fb_name,
            FILE_READ_ATTRIBUTES | READ_CONTROL | DELETE | SYNCHRONIZE,
            SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .unwrap();
        let attrs = file_identity(&fh).unwrap().attributes;
        clear_readonly_and_delete(&fh, attrs).unwrap();
        drop(fh);
        assert!(!fb_path.exists());
    }
}
