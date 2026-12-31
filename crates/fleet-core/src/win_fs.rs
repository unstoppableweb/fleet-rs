//! Handle-based Windows filesystem identity, no-reparse traversal, atomic handle
//! rename/delete, path utilities, and process/pipe helpers.
//!
//! In bounded Windows probe lanes, each native `GetFullPathNameW` normalization
//! attempt and each path open checks the deadline or stop callback before
//! running, and path opens pass validated verbatim (`\\?\`) paths.
#![expect(
    unsafe_code,
    reason = "isolated Win32/NT FFI for handle-relative opens, 128-bit file IDs, and handle rename/delete"
)]

use std::ffi::{OsStr, OsString, c_void};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::mem::{MaybeUninit, align_of, offset_of, size_of};
use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::windows::fs::FileExt as _;
use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr::{self, null_mut};

/// Stable 128-bit file identity `(volume_serial_number, file_id)` from `FileIdInfo`.
pub type StableFileId = (u64, u128);

pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
pub const FILE_LIST_DIRECTORY: u32 = 0x0001;
pub const FILE_READ_DATA: u32 = FILE_LIST_DIRECTORY;
pub const FILE_WRITE_DATA: u32 = 0x0002;
pub const FILE_APPEND_DATA: u32 = 0x0004;
pub const FILE_TRAVERSE: u32 = 0x0020;
pub const FILE_READ_ATTRIBUTES: u32 = 0x0080;
pub const DELETE: u32 = 0x0001_0000;
pub const READ_CONTROL: u32 = 0x0002_0000;
pub const SYNCHRONIZE: u32 = 0x0010_0000;
pub const FILE_GENERIC_READ: u32 = 0x0012_0089;
pub const DIR_READ_ACCESS: u32 =
    FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
pub const SHARE_READ: u32 = 0x0001;
pub const SHARE_WRITE: u32 = 0x0002;
pub const SHARE_NO_DELETE: u32 = SHARE_READ | SHARE_WRITE;
pub const SHARE_ALL: u32 = 0x0007;
pub const DRIVE_REMOVABLE: u32 = 2;
pub const DRIVE_FIXED: u32 = 3;
pub const DRIVE_REMOTE: u32 = 4;
pub const DRIVE_RAMDISK: u32 = 6;
pub const FILE_DEVICE_DISK: u32 = 0x0000_0007;
pub const FILE_REMOTE_DEVICE: u32 = 0x0000_0010;
const FILE_OPEN: u32 = 1;
const FILE_CREATE: u32 = 2;
const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
const FILE_NON_DIRECTORY_FILE: u32 = 0x0000_0040;
const FILE_CREATED: usize = 2;
const INVALID_H: *mut c_void = (-1isize) as *mut c_void;

/// Allowed `NtCreateFile` dispositions for handle-relative child opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ChildDisposition {
    OpenExisting = FILE_OPEN,
    CreateNew = FILE_CREATE,
}

/// Allowed file-type filters for handle-relative child opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum ChildKind {
    Any = 0,
    Directory = FILE_DIRECTORY_FILE,
    File = FILE_NON_DIRECTORY_FILE,
}

type H = *mut c_void;
type Iosb = [usize; 2];

#[repr(C)]
struct SecurityAttributes {
    n_length: u32,
    lp_security_descriptor: H,
    b_inherit_handle: i32,
}
#[repr(C)]
struct FileIdInfo {
    volume_serial_number: u64,
    file_id: [u8; 16],
}
#[repr(C)]
struct UnicodeString {
    length: u16,
    maximum_length: u16,
    buffer: *mut u16,
}
#[repr(C)]
struct ObjectAttributes {
    length: u32,
    root_directory: H,
    object_name: *mut UnicodeString,
    attributes: u32,
    security_descriptor: H,
    security_quality_of_service: H,
}
#[repr(C)]
struct FileRenameInfoHead {
    flags: u32,
    root_directory: H,
    file_name_length: u32,
    file_name: [u16; 1],
}
#[repr(C)]
struct FileFullDirInfo {
    next_entry_offset: u32,
    file_index: u32,
    creation_time: i64,
    last_access_time: i64,
    last_write_time: i64,
    change_time: i64,
    end_of_file: i64,
    allocation_size: i64,
    file_attributes: u32,
    file_name_length: u32,
    ea_size: u32,
    file_name: [u16; 1],
}
#[repr(C)]
struct FileFsDeviceInfo {
    device_type: u32,
    characteristics: u32,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CompareStringOrdinal(s1: *const u16, n1: i32, s2: *const u16, n2: i32, ic: i32) -> i32;
    fn CreateFileW(
        n: *const u16,
        a: u32,
        s: u32,
        sa: *const SecurityAttributes,
        d: u32,
        f: u32,
        t: H,
    ) -> H;
    fn DeviceIoControl(
        h: H,
        code: u32,
        ib: *const u8,
        il: u32,
        ob: H,
        ol: u32,
        br: *mut u32,
        ov: H,
    ) -> i32;
    fn GetDriveTypeW(root: *const u16) -> u32;
    fn GetFileInformationByHandle(f: H, i: *mut [u32; 13]) -> i32;
    fn GetFileInformationByHandleEx(f: H, class: i32, buf: H, len: u32) -> i32;
    fn GetFinalPathNameByHandleW(f: H, s: *mut u16, cap: u32, flags: u32) -> u32;
    fn GetFullPathNameW(name: *const u16, cap: u32, buf: *mut u16, file_part: *mut *mut u16)
    -> u32;
    fn GetLogicalDrives() -> u32;
    fn GetNamedPipeServerProcessId(p: H, pid: *mut u32) -> i32;
    fn GetShortPathNameW(long: *const u16, short: *mut u16, cap: u32) -> u32;
    fn GetSystemDirectoryW(s: *mut u16, cap: u32) -> u32;
    fn GetVolumeInformationByHandleW(
        f: H,
        vn: *mut u16,
        vl: u32,
        sn: *mut u32,
        mc: *mut u32,
        fl: *mut u32,
        fnm: *mut u16,
        fln: u32,
    ) -> i32;
    fn GetVolumeNameForVolumeMountPointW(mount: *const u16, name: *mut u16, len: u32) -> i32;
    fn LCMapStringEx(
        locale: *const u16,
        flags: u32,
        src: *const u16,
        src_len: i32,
        dst: *mut u16,
        dst_len: i32,
        ver: H,
        res: H,
        sort: usize,
    ) -> i32;
    fn OpenProcess(a: u32, inh: i32, pid: u32) -> H;
    fn QueryFullProcessImageNameW(p: H, f: u32, s: *mut u16, n: *mut u32) -> i32;
    fn ReOpenFile(h: H, a: u32, s: u32, f: u32) -> H;
    fn SetFileInformationByHandle(f: H, class: i32, buf: H, len: u32) -> i32;
}
#[link(name = "ntdll")]
unsafe extern "system" {
    fn NtCreateFile(
        h: *mut H,
        acc: u32,
        oa: *mut ObjectAttributes,
        io: *mut Iosb,
        al: *mut i64,
        at: u32,
        sh: u32,
        dp: u32,
        op: u32,
        ea: H,
        el: u32,
    ) -> i32;
    fn NtQueryVolumeInformationFile(h: H, io: *mut Iosb, info: H, len: u32, cls: u32) -> i32;
    fn NtSetInformationFile(h: H, io: *mut Iosb, info: H, len: u32, cls: u32) -> i32;
    fn RtlNtStatusToDosError(status: i32) -> u32;
}

fn err_k(kind: ErrorKind, msg: &'static str) -> io::Error {
    io::Error::new(kind, msg)
}

/// Returns whether a Win32 `GetDriveTypeW` value identifies a local disk drive.
#[must_use]
pub const fn is_local_drive_type(drive_type: u32) -> bool {
    matches!(drive_type, DRIVE_REMOVABLE | DRIVE_FIXED | DRIVE_RAMDISK)
}

/// Returns whether `FileFsDeviceInformation` fields describe a local disk device.
#[must_use]
pub const fn is_local_disk_device_info(device_type: u32, characteristics: u32) -> bool {
    device_type == FILE_DEVICE_DISK && (characteristics & FILE_REMOTE_DEVICE) == 0
}

/// Checks `drive` via `GetDriveTypeW` and rejects non-local drive letters before open.
pub fn ensure_local_drive_letter(drive: u8) -> io::Result<()> {
    if !drive.is_ascii_alphabetic() {
        return Err(err_k(ErrorKind::InvalidInput, "invalid drive letter"));
    }
    let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
    // SAFETY: `root` is a NUL-terminated UTF-16 drive root path.
    let kind = unsafe { GetDriveTypeW(root.as_ptr()) };
    if is_local_drive_type(kind) {
        Ok(())
    } else if kind == 1 {
        Err(err_k(ErrorKind::PermissionDenied, "drive not mounted"))
    } else {
        Err(err_k(ErrorKind::PermissionDenied, "non-local drive"))
    }
}

/// Computes a deterministic fingerprint of available local disk drives and their
/// mounted volume identities without following reparse points or probing remote
/// drives.
///
/// Returns `None` if Windows cannot enumerate logical drives.
#[must_use]
pub fn local_drives_stamp() -> Option<u64> {
    // SAFETY: `GetLogicalDrives` takes no arguments and returns `0` on error.
    let logical = unsafe { GetLogicalDrives() };
    local_drives_stamp_with(
        logical,
        |drive| {
            let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
            // SAFETY: `root` is a NUL-terminated UTF-16 drive root path.
            unsafe { GetDriveTypeW(root.as_ptr()) }
        },
        |drive| {
            let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
            let mut vol = [0u16; 64];
            let cap = u32::try_from(vol.len()).unwrap_or(0);
            // SAFETY: `root` is NUL-terminated and `vol` holds `cap` writable UTF-16 units.
            let ok =
                unsafe { GetVolumeNameForVolumeMountPointW(root.as_ptr(), vol.as_mut_ptr(), cap) };
            if ok == 0 {
                return None;
            }
            let len = vol.iter().position(|&u| u == 0).unwrap_or(vol.len());
            Some(vol[..len].to_vec())
        },
    )
}

fn local_drives_stamp_with(
    logical_mask: u32,
    mut drive_type_of: impl FnMut(u8) -> u32,
    mut volume_name_of: impl FnMut(u8) -> Option<Vec<u16>>,
) -> Option<u64> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash as _, Hasher as _};

    if logical_mask == 0 {
        return None;
    }
    let mut hasher = DefaultHasher::new();
    for idx in 0..26u8 {
        if (logical_mask & (1u32 << idx)) == 0 {
            continue;
        }
        let drive = b'A' + idx;
        let drive_type = drive_type_of(drive);
        if !is_local_drive_type(drive_type) {
            continue;
        }
        drive.hash(&mut hasher);
        drive_type.hash(&mut hasher);
        if let Some(vol) = volume_name_of(drive) {
            true.hash(&mut hasher);
            vol.hash(&mut hasher);
        } else {
            false.hash(&mut hasher);
        }
    }
    Some(hasher.finish())
}

/// Queries `FileFsDeviceInformation` on `file` and rejects remote or non-disk volumes.
pub fn ensure_handle_on_local_disk(file: &File) -> io::Result<()> {
    ensure_handle_on_local_disk_checked(file, NOOP)
}

pub(crate) fn ensure_handle_on_local_disk_checked(file: &File, chk: Step<'_>) -> io::Result<()> {
    let mut iosb: Iosb = [0; 2];
    let mut info = FileFsDeviceInfo {
        device_type: 0,
        characteristics: 0,
    };
    let len = u32::try_from(size_of::<FileFsDeviceInfo>()).unwrap_or(0);
    let h = file.as_raw_handle();
    chk()?;
    // SAFETY: `file` owns a valid handle and `info` matches `FILE_FS_DEVICE_INFORMATION`.
    let st =
        unsafe { NtQueryVolumeInformationFile(h, &raw mut iosb, (&raw mut info).cast(), len, 4) };
    if st < 0 {
        return Err(ntstatus_to_io_error(st));
    }
    if is_local_disk_device_info(info.device_type, info.characteristics) {
        Ok(())
    } else {
        Err(err_k(ErrorKind::PermissionDenied, "non-local volume"))
    }
}

/// Returns the Windows system directory path via `GetSystemDirectoryW`.
///
/// # Errors
/// Fails if `GetSystemDirectoryW` returns an error or a non-absolute path.
pub fn system_directory() -> io::Result<PathBuf> {
    let mut cap = 260usize;
    for _ in 0..4 {
        let mut buf = vec![0u16; cap.max(1)];
        let size = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `buf` holds `size` writable UTF-16 code units.
        let len = unsafe { GetSystemDirectoryW(buf.as_mut_ptr(), size) };
        match usize::try_from(len).unwrap_or(usize::MAX) {
            0 => return Err(io::Error::last_os_error()),
            n if n < buf.len() => {
                let path = PathBuf::from(OsString::from_wide(&buf[..n]));
                if path.as_os_str().is_empty() || !path.is_absolute() {
                    return Err(io::Error::other("system directory is not absolute"));
                }
                return Ok(path);
            }
            n => cap = n.saturating_add(16),
        }
    }
    Err(io::Error::other("system directory path grew"))
}

/// Resolves a single executable filename under the Windows system directory.
///
/// # Errors
/// Fails if `name` is not a single filename component or if [`system_directory`] fails.
pub fn system_executable(name: &str) -> io::Result<PathBuf> {
    use std::path::Component;

    if name.is_empty() || name.contains(['\0', '\\', '/', ':']) {
        return Err(err_k(
            ErrorKind::InvalidInput,
            "invalid system executable name",
        ));
    }
    let mut comps = Path::new(name).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => {}
        _ => {
            return Err(err_k(
                ErrorKind::InvalidInput,
                "invalid system executable name",
            ));
        }
    }
    let path = system_directory()?.join(name);
    if !path.is_absolute() {
        return Err(io::Error::other(
            "resolved system executable is not absolute",
        ));
    }
    Ok(path)
}

/// Handle-level identity backed by 128-bit `FileIdInfo` and `BY_HANDLE_FILE_INFORMATION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    pub volume_serial: u64,
    pub file_id: u128,
    pub links: u32,
    pub attributes: u32,
    pub size: u64,
}

impl FileIdentity {
    /// Returns `(volume_serial, file_id)` or fails closed when either is zero.
    ///
    /// # Errors
    /// Returns `PermissionDenied` if the volume serial number or 128-bit file ID is zero.
    pub fn stable_id(&self) -> io::Result<StableFileId> {
        (self.volume_serial != 0 && self.file_id != 0)
            .then_some((self.volume_serial, self.file_id))
            .ok_or_else(|| err_k(ErrorKind::PermissionDenied, "missing file id"))
    }

    #[must_use]
    pub const fn is_reparse_point(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }

    #[must_use]
    pub const fn is_dir(&self) -> bool {
        (self.attributes & FILE_ATTRIBUTE_DIRECTORY) != 0
    }
}

/// Queries 128-bit `FileIdInfo` and basic attributes for an open handle.
///
/// # Errors
/// Fails closed if `GetFileInformationByHandleEx(FileIdInfo)` or basic info query fails.
pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    file_identity_checked(file, &|| Ok(()))
}
pub(crate) fn file_identity_checked(file: &File, chk: Step<'_>) -> io::Result<FileIdentity> {
    let h = file.as_raw_handle();
    let mut id_info = MaybeUninit::<FileIdInfo>::zeroed();
    let mut b = [0u32; 13];
    let id_len = u32::try_from(size_of::<FileIdInfo>()).unwrap_or(0);
    let ip = id_info.as_mut_ptr().cast();
    chk()?;
    // SAFETY: `file` owns a valid handle and `id_info` is aligned writable storage.
    if unsafe { GetFileInformationByHandleEx(h, 18, ip, id_len) } == 0 {
        let err = io::Error::last_os_error();
        let raw = err.raw_os_error().map(i32::cast_unsigned);
        if matches!(raw, Some(1 | 50 | 87)) {
            return Err(err_k(ErrorKind::Unsupported, "FileIdInfo unavailable"));
        }
        return Err(err);
    }
    chk()?;
    // SAFETY: `file` owns a valid handle and `b` matches `BY_HANDLE_FILE_INFORMATION` (13 `u32`s).
    if unsafe { GetFileInformationByHandle(h, &raw mut b) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetFileInformationByHandleEx(FileIdInfo)` succeeded and initialized `id_info`.
    let id = unsafe { id_info.assume_init() };
    Ok(FileIdentity {
        volume_serial: id.volume_serial_number,
        file_id: u128::from_le_bytes(id.file_id),
        links: b[10],
        attributes: b[0],
        size: (u64::from(b[8]) << 32) | u64::from(b[9]),
    })
}

fn ntstatus_to_io_error(status: i32) -> io::Error {
    match status.cast_unsigned() {
        0xC000_0034 | 0xC000_003A => io::Error::from(ErrorKind::NotFound),
        0xC000_0035 => io::Error::from(ErrorKind::AlreadyExists),
        0xC000_0022 => io::Error::from_raw_os_error(5),
        0xC000_0103 => io::Error::from(ErrorKind::NotADirectory),
        0xC000_00BA => io::Error::from(ErrorKind::IsADirectory),
        0xC000_0033 | 0xC000_000D => io::Error::from(ErrorKind::InvalidInput),
        _ => {
            // SAFETY: `RtlNtStatusToDosError` is a pure status mapping call.
            let dos = unsafe { RtlNtStatusToDosError(status) };
            if dos == 317 {
                io::Error::other(format!("NTSTATUS 0x{:08x}", status.cast_unsigned()))
            } else {
                io::Error::from_raw_os_error(i32::try_from(dos).unwrap_or(0))
            }
        }
    }
}

fn validate_component(name: &OsStr) -> io::Result<Vec<u16>> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    if name.is_empty() {
        return Err(inv("empty component"));
    }
    let w: Vec<u16> = name.encode_wide().collect();
    if w.len() * 2 > usize::from(u16::MAX) - 2 {
        return Err(inv("component too long"));
    }
    if w == [u16::from(b'.')] || w == [u16::from(b'.'), u16::from(b'.')] {
        return Err(inv("traversal component"));
    }
    if w.iter().any(|&u| matches!(u, 0 | 0x2F | 0x3A | 0x5C)) {
        return Err(inv("invalid component char"));
    }
    if crate::file_uri::is_invalid_windows_component(&name.to_string_lossy()) {
        return Err(inv("invalid component"));
    }
    Ok(w)
}

fn validate_opened_identity(id: FileIdentity, kind: ChildKind) -> io::Result<StableFileId> {
    if id.is_reparse_point() {
        return Err(err_k(ErrorKind::PermissionDenied, "reparse point"));
    }
    let sid = id.stable_id()?;
    match kind {
        ChildKind::Directory if !id.is_dir() => Err(io::Error::from(ErrorKind::NotADirectory)),
        ChildKind::File if id.is_dir() => Err(io::Error::from(ErrorKind::IsADirectory)),
        ChildKind::Any | ChildKind::Directory | ChildKind::File => Ok(sid),
    }
}

/// Error payload holding a primary `io::Error` and an optional secondary `io::Error`.
#[derive(Debug)]
pub struct ChainedError {
    message: String,
    primary: io::Error,
    cleanup: Option<io::Error>,
}

impl ChainedError {
    /// Wraps `primary` and an optional `cleanup` error in an `io::Error` with `kind` and `message`.
    #[must_use]
    pub fn into_io_error(
        kind: ErrorKind,
        message: String,
        primary: io::Error,
        cleanup: Option<io::Error>,
    ) -> io::Error {
        io::Error::new(
            kind,
            Self {
                message,
                primary,
                cleanup,
            },
        )
    }

    /// Returns the primary `io::Error`.
    #[must_use]
    pub const fn primary(&self) -> &io::Error {
        &self.primary
    }

    /// Returns the secondary or cleanup `io::Error`, if present.
    #[must_use]
    pub const fn cleanup(&self) -> Option<&io::Error> {
        self.cleanup.as_ref()
    }
}

impl std::fmt::Display for ChainedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ChainedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.primary)
    }
}

/// Deletes an open handle after an error, retaining `err` and any cleanup error.
#[must_use]
pub fn delete_handle_on_error(file: &File, err: io::Error) -> io::Error {
    match delete_handle(file) {
        Ok(()) => err,
        Err(e) => {
            let msg = format!("{err} (rollback delete failed: {e})");
            ChainedError::into_io_error(err.kind(), msg, err, Some(e))
        }
    }
}

const OBJ_CASE_INSENSITIVE: u32 = 0x0000_0040;

unsafe fn open_rel_raw_checked(
    dir: &File,
    name: Option<&OsStr>,
    (access, share, disp, kind, obj_attrs): (u32, u32, ChildDisposition, ChildKind, u32),
    sd: *mut c_void,
    sync: bool,
    chk: Step<'_>,
    validate: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<File> {
    if (share & !SHARE_ALL) != 0 || (disp == ChildDisposition::CreateNew && kind == ChildKind::Any)
    {
        return Err(err_k(ErrorKind::InvalidInput, "invalid share or kind"));
    }
    if disp == ChildDisposition::CreateNew && (access & DELETE) == 0 {
        return Err(err_k(
            ErrorKind::InvalidInput,
            "CreateNew requires DELETE access",
        ));
    }
    let mut name_w = name.map(validate_component).transpose()?;
    let (n, buf) = match name_w.as_mut() {
        Some(w) => (
            u16::try_from(w.len() * 2).map_err(|_| err_k(ErrorKind::InvalidInput, "name long"))?,
            w.as_mut_ptr(),
        ),
        None => (0, null_mut()),
    };
    let mut us = UnicodeString {
        length: n,
        maximum_length: n,
        buffer: buf,
    };
    let mut oa = ObjectAttributes {
        length: u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
        root_directory: dir.as_raw_handle(),
        object_name: &raw mut us,
        attributes: obj_attrs,
        security_descriptor: sd,
        security_quality_of_service: null_mut(),
    };
    let (mut iosb, mut h, n0): (Iosb, H, H) = ([0; 2], null_mut(), null_mut());
    let acc = access | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let opt = (kind as u32) | 0x0020_0000 | if sync { 0x20 } else { 0 }; // FILE_OPEN_REPARSE_POINT [| FILE_SYNCHRONOUS_IO_NONALERT]
    let is_dir = kind == ChildKind::Directory;
    let a = if is_dir { 0x10 } else { 0x80 };
    let (hp, oap, ip, dp) = (&raw mut h, &raw mut oa, &raw mut iosb, disp as u32);
    chk()?;
    #[cfg(test)]
    NATIVE_OPEN_COUNT.with(|c| c.set(c.get() + 1));
    // SAFETY: `dir`, `oa`, `us`, and caller-supplied `sd` remain valid across the call.
    let st = unsafe { NtCreateFile(hp, acc, oap, ip, null_mut(), a, share, dp, opt, n0, 0) };
    if st < 0 {
        return Err(ntstatus_to_io_error(st));
    }
    if h.is_null() || h == INVALID_H {
        return Err(io::Error::other("NtCreateFile returned invalid handle"));
    }
    // SAFETY: `NtCreateFile` succeeded and returned an owned handle.
    let file = unsafe { File::from_raw_handle(h) };
    match validate(&file) {
        Ok(()) => Ok(file),
        Err(err) if iosb[1] == FILE_CREATED => Err(delete_handle_on_error(&file, err)),
        Err(err) => Err(err),
    }
}

pub(crate) type Step<'a> = &'a dyn Fn() -> io::Result<()>;
const NOOP: Step<'static> = &|| Ok(());
#[cfg(test)]
thread_local! {
    static NATIVE_OPEN_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FULL_PATH_CALL_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LAST_ROOT_OPEN_PATH: std::cell::RefCell<Vec<u16>> = const { std::cell::RefCell::new(Vec::new()) };
    static ON_FOLLOW_PATH_NORM: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
pub(crate) fn reset_native_open_count() {
    NATIVE_OPEN_COUNT.with(|c| c.set(0));
}
#[cfg(test)]
pub(crate) fn native_open_count() -> usize {
    NATIVE_OPEN_COUNT.with(std::cell::Cell::get)
}
#[cfg(test)]
pub(crate) fn reset_full_path_call_count() {
    FULL_PATH_CALL_COUNT.with(|c| c.set(0));
}
#[cfg(test)]
pub(crate) fn full_path_call_count() -> usize {
    FULL_PATH_CALL_COUNT.with(std::cell::Cell::get)
}
#[cfg(test)]
pub(crate) struct FollowNormHookGuard;
#[cfg(test)]
impl Drop for FollowNormHookGuard {
    fn drop(&mut self) {
        ON_FOLLOW_PATH_NORM.with(|slot| *slot.borrow_mut() = None);
    }
}
#[cfg(test)]
pub(crate) fn set_follow_path_norm_hook(hook: impl FnMut() + 'static) -> FollowNormHookGuard {
    ON_FOLLOW_PATH_NORM.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    FollowNormHookGuard
}
pub(crate) fn open_rel_checked(
    dir: &File,
    name: Option<&OsStr>,
    (acc, share, kind, ci): (u32, u32, ChildKind, bool),
    chk: Step<'_>,
) -> io::Result<File> {
    let oa = u32::from(ci) * OBJ_CASE_INSENSITIVE;
    let sp = (acc, share, ChildDisposition::OpenExisting, kind, oa);
    // SAFETY: Null security descriptor is always valid for `open_rel_raw_checked`.
    unsafe {
        open_rel_raw_checked(dir, name, sp, null_mut(), true, chk, |f| {
            validate_opened_identity(file_identity_checked(f, chk)?, kind).map(|_| ())
        })
    }
}

unsafe fn open_rel_raw(
    dir: &File,
    name: Option<&OsStr>,
    spec: (u32, u32, ChildDisposition, ChildKind, u32),
    sd: *mut c_void,
) -> io::Result<File> {
    let check = |f: &File| file_identity(f).and_then(|id| validate_opened_identity(id, spec.3));
    // SAFETY: Caller guarantees `sd` is null or points to a valid security descriptor.
    unsafe { open_rel_raw_checked(dir, name, spec, sd, true, NOOP, |f| check(f).map(|_| ())) }
}

unsafe fn open_child_raw(
    dir: &File,
    name: &OsStr,
    spec: (u32, u32, ChildDisposition, ChildKind, u32),
    sd: *mut c_void,
) -> io::Result<File> {
    // SAFETY: Caller guarantees `sd` is null or points to a valid security descriptor.
    unsafe { open_rel_raw(dir, Some(name), spec, sd) }
}

/// Reopens an existing directory handle via `NtCreateFile` (empty relative name) without following
/// reparse points, validating `StableFileId` and directory type.
pub fn reopen_dir_handle_no_follow(dir: &File, access: u32, share: u32) -> io::Result<File> {
    reopen_dir_handle_no_follow_checked(dir, access, share, NOOP)
}

pub(crate) fn reopen_dir_handle_no_follow_checked(
    dir: &File,
    access: u32,
    share: u32,
    chk: Step<'_>,
) -> io::Result<File> {
    open_rel_checked(dir, None, (access, share, ChildKind::Directory, false), chk)
}

/// Reports whether the volume backing `handle` advertises `FILE_NAMED_STREAMS`.
///
/// # Errors
/// Fails if `GetVolumeInformationByHandleW` fails on `handle`.
pub fn volume_supports_named_streams(handle: &File) -> io::Result<bool> {
    let (mut flags, n16, n32) = (0u32, null_mut(), null_mut());
    // SAFETY: `handle` owns a valid file or directory handle and `flags` is writable.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle.as_raw_handle(),
            n16,
            0,
            n32,
            n32,
            &raw mut flags,
            n16,
            0,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((flags & 0x0004_0000) != 0) // FILE_NAMED_STREAMS
}

/// Reports whether the volume backing `handle` uses `ReFS`.
pub fn volume_is_refs(handle: &File) -> io::Result<bool> {
    let (mut fs_name, n16, n32) = ([0u16; 64], null_mut(), null_mut());
    // SAFETY: `handle` owns a valid file/dir handle and `fs_name` is writable for `fs_name.len()`.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle.as_raw_handle(),
            n16,
            0,
            n32,
            n32,
            n32,
            fs_name.as_mut_ptr(),
            u32::try_from(fs_name.len()).unwrap_or(0),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let len = fs_name
        .iter()
        .position(|&c| c == 0)
        .unwrap_or(fs_name.len());
    Ok(String::from_utf16_lossy(&fs_name[..len]).eq_ignore_ascii_case("ReFS"))
}

/// Opens or creates NTFS alternate data stream `:{stream}:$DATA` bound directly to `handle`.
///
/// # Errors
/// Rejects invalid stream names (`InvalidInput`), maps unsupported stream operations to
/// `Unsupported`, and propagates `NotFound` / `AlreadyExists` / OS errors.
pub fn open_handle_ads(
    handle: &File,
    stream: &str,
    access: u32,
    share: u32,
    create_new: bool,
) -> io::Result<File> {
    let valid_b = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.');
    if stream.is_empty() || !stream.bytes().all(valid_b) || (share & !SHARE_ALL) != 0 {
        return Err(err_k(ErrorKind::InvalidInput, "invalid stream or share"));
    }
    let mut w: Vec<u16> = format!(":{stream}:$DATA").encode_utf16().collect();
    let n = u16::try_from(w.len() * 2).map_err(|_| err_k(ErrorKind::InvalidInput, "long"))?;
    let mut us = UnicodeString {
        length: n,
        maximum_length: n,
        buffer: w.as_mut_ptr(),
    };
    let mut oa = ObjectAttributes {
        length: u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
        root_directory: handle.as_raw_handle(),
        object_name: &raw mut us,
        attributes: OBJ_CASE_INSENSITIVE,
        security_descriptor: null_mut(),
        security_quality_of_service: null_mut(),
    };
    let (mut iosb, mut h, n0): (Iosb, H, H) = ([0; 2], null_mut(), null_mut());
    let acc = access | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let disp = if create_new { FILE_CREATE } else { FILE_OPEN };
    let opt = FILE_NON_DIRECTORY_FILE | 0x0000_0020; // FILE_SYNCHRONOUS_IO_NONALERT
    // SAFETY: `handle`, `oa`, and `us` stay valid across `NtCreateFile`.
    let st = unsafe {
        NtCreateFile(
            &raw mut h,
            acc,
            &raw mut oa,
            &raw mut iosb,
            null_mut(),
            0x80,
            share,
            disp,
            opt,
            n0,
            0,
        )
    };
    if st < 0 {
        if matches!(
            st.cast_unsigned(),
            0xC000_00BB | 0xC000_0010 | 0xC000_0033 | 0xC000_004F | 0xC000_000D
        ) {
            return Err(err_k(ErrorKind::Unsupported, "named streams unsupported"));
        }
        return Err(ntstatus_to_io_error(st));
    }
    if h.is_null() || h == INVALID_H {
        return Err(io::Error::other("invalid stream handle"));
    }
    // SAFETY: `NtCreateFile` succeeded and returned an owned handle.
    Ok(unsafe { File::from_raw_handle(h) })
}

/// Opens or creates a single child relative to `dir` via `NtCreateFile` without following reparse points.
///
/// # Safety
/// `sd` must be null or point to a valid Win32 `SECURITY_DESCRIPTOR` alive for the call.
///
/// # Errors
/// Rejects invalid component names, reparse points (`PermissionDenied`), and NT/OS errors.
pub unsafe fn open_child_no_follow_sd(
    dir: &File,
    name: &OsStr,
    access: u32,
    share: u32,
    disp: ChildDisposition,
    kind: ChildKind,
    sd: *mut c_void,
) -> io::Result<File> {
    // SAFETY: Caller guarantees `sd` is null or points to a valid security descriptor.
    unsafe {
        open_child_raw(
            dir,
            name,
            (access, share, disp, kind, OBJ_CASE_INSENSITIVE),
            sd,
        )
    }
}

/// Opens or creates a single child relative to `dir` without following reparse points.
///
/// # Errors
/// Rejects invalid component names, reparse points (`PermissionDenied`), and NT/OS errors.
pub fn open_child_no_follow(
    dir: &File,
    name: &OsStr,
    access: u32,
    share: u32,
    disp: ChildDisposition,
    kind: ChildKind,
) -> io::Result<File> {
    // SAFETY: Null security descriptor is always valid for `open_child_no_follow_sd`.
    unsafe { open_child_no_follow_sd(dir, name, access, share, disp, kind, null_mut()) }
}

/// Opens or creates a child without following reparse points or post-open identity checks.
pub fn open_child_no_follow_raw(
    dir: &File,
    name: &OsStr,
    (a, s, d, k): (u32, u32, ChildDisposition, ChildKind),
) -> io::Result<File> {
    let sp = (a, s, d, k, OBJ_CASE_INSENSITIVE);
    // SAFETY: Null security descriptor is valid for `open_rel_raw_checked`.
    unsafe { open_rel_raw_checked(dir, Some(name), sp, null_mut(), true, NOOP, |_| Ok(())) }
}

/// Opens or creates a child for overlapped I/O without following reparse points or identity checks.
///
/// # Safety
/// `sd` must be null or point to a valid Win32 `SECURITY_DESCRIPTOR` alive for the call.
pub unsafe fn open_child_no_follow_sd_async(
    dir: &File,
    name: &OsStr,
    (a, s, d, k): (u32, u32, ChildDisposition, ChildKind),
    sd: *mut c_void,
) -> io::Result<File> {
    let sp = (a, s, d, k, OBJ_CASE_INSENSITIVE);
    // SAFETY: Caller guarantees `sd` is null or points to a valid security descriptor.
    unsafe { open_rel_raw_checked(dir, Some(name), sp, sd, false, NOOP, |_| Ok(())) }
}

/// Opens a child for metadata and security queries without following reparse points.
pub fn open_child_metadata_allow_reparse(dir: &File, name: &OsStr) -> io::Result<File> {
    open_child_metadata_allow_reparse_checked(dir, name, NOOP)
}

pub(crate) fn open_child_metadata_allow_reparse_checked(
    dir: &File,
    name: &OsStr,
    chk: Step<'_>,
) -> io::Result<File> {
    let a = FILE_READ_ATTRIBUTES | READ_CONTROL | SYNCHRONIZE;
    let sp = (
        a,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::Any,
        OBJ_CASE_INSENSITIVE,
    );
    // SAFETY: Null security descriptor is valid for `open_rel_raw_checked`.
    unsafe { open_rel_raw_checked(dir, Some(name), sp, null_mut(), true, chk, |_| Ok(())) }
}

fn is_sep(u: u16) -> bool {
    u == u16::from(b'\\') || u == u16::from(b'/')
}

fn eq_ascii_w(a: &[u16], b: &[u8]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(&x, &y)| u8::try_from(x).is_ok_and(|c| c.eq_ignore_ascii_case(&y)))
}

fn parse_walk_prefix(raw: &[u16]) -> io::Result<(Vec<u16>, usize, bool)> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    if raw.is_empty() || raw.contains(&0) {
        return Err(inv("empty or NUL path"));
    }
    let verbatim = raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\");
    if verbatim && raw.contains(&u16::from(b'/')) {
        return Err(inv("forward slash in verbatim path"));
    }
    let is_drv = |s: &[u16]| {
        s.len() >= 3
            && u8::try_from(s[0]).is_ok_and(|c| c.is_ascii_alphabetic())
            && s[1] == u16::from(b':')
            && is_sep(s[2])
    };
    let (root_w, tail) = if raw.len() >= 8 && eq_ascii_w(&raw[..8], br"\\?\UNC\") {
        parse_unc_walk(&raw[8..])?
    } else if verbatim {
        let rest = &raw[4..];
        if !is_drv(rest) {
            return Err(inv("unsupported verbatim namespace"));
        }
        (vec![rest[0], b':'.into(), b'\\'.into(), 0], &rest[3..])
    } else if raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\.\") {
        return Err(inv("device namespace refused"));
    } else if raw.len() >= 2 && is_sep(raw[0]) && is_sep(raw[1]) {
        parse_unc_walk(&raw[2..])?
    } else if is_drv(raw) {
        (
            vec![raw[0], u16::from(b':'), u16::from(b'\\'), 0],
            &raw[3..],
        )
    } else {
        return Err(inv("path must be absolute drive or UNC"));
    };
    let tail_start = raw.len() - tail.len();
    Ok((root_w, tail_start, verbatim))
}

fn parse_walk_path(path: &Path) -> io::Result<(Vec<u16>, Vec<OsString>)> {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    let (root_w, tail_start, _) = parse_walk_prefix(&raw)?;
    let mut parts = Vec::new();
    for seg in raw[tail_start..]
        .split(|&u| is_sep(u))
        .filter(|s| !s.is_empty())
    {
        let os = OsString::from_wide(seg);
        let _ = validate_component(&os)?;
        parts.push(os);
    }
    Ok((root_w, parts))
}

/// Returns `true` when a validated Windows path names a root or ends with a path separator.
pub(crate) fn is_directory_spelling(path: &Path) -> io::Result<bool> {
    let (_, parts) = parse_walk_path(path)?;
    let trailing = path.as_os_str().encode_wide().last().is_some_and(is_sep);
    Ok(parts.is_empty() || trailing)
}

/// Parses an absolute Windows local-drive path with the same validation and
/// separator handling used by [`open_dir_walk_no_follow`], returning the
/// uppercase ASCII drive letter and validated path components.
///
/// # Errors
/// Fails on relative, UNC, device, invalid-component, or non-local drive paths.
pub fn parse_local_drive_path(path: &Path) -> io::Result<(u8, Vec<OsString>)> {
    let (root_w, parts) = parse_walk_path(path)?;
    if root_w.len() != 4
        || root_w[1] != u16::from(b':')
        || root_w[2] != u16::from(b'\\')
        || root_w[3] != 0
    {
        return Err(err_k(
            ErrorKind::InvalidInput,
            "path must be an absolute local drive path",
        ));
    }
    let drive = u8::try_from(root_w[0])
        .map_err(|_| err_k(ErrorKind::InvalidInput, "invalid drive letter"))?;
    ensure_local_drive_letter(drive)?;
    Ok((drive.to_ascii_uppercase(), parts))
}

fn parse_unc_walk(rest: &[u16]) -> io::Result<(Vec<u16>, &[u16])> {
    let bad = || err_k(ErrorKind::InvalidInput, "invalid UNC root");
    let sep = rest.iter().position(|&u| is_sep(u)).ok_or_else(bad)?;
    let (host, after) = (&rest[..sep], &rest[sep + 1..]);
    let (share, tail) = after
        .iter()
        .position(|&u| is_sep(u))
        .map_or((after, &[][..]), |j| (&after[..j], &after[j + 1..]));
    let (d, q, c) = (u16::from(b'.'), u16::from(b'?'), u16::from(b':'));
    let dot = |s: &[u16]| s.is_empty() || s == [d] || s == [d, d];
    if dot(host)
        || host == [q]
        || host.iter().any(|&u| u == c || u <= 0x20)
        || dot(share)
        || share.iter().any(|&u| u == c || u < 0x20)
    {
        return Err(bad());
    }
    let mut r = Vec::with_capacity(host.len() + share.len() + 5);
    r.extend_from_slice(&[u16::from(b'\\'), u16::from(b'\\')]);
    r.extend_from_slice(host);
    r.push(u16::from(b'\\'));
    r.extend_from_slice(share);
    r.extend_from_slice(&[u16::from(b'\\'), 0]);
    Ok((r, tail))
}

fn prepare_verbatim_root(root_w: &[u16]) -> io::Result<Vec<u16>> {
    let bad = || err_k(ErrorKind::InvalidInput, "invalid walk root");
    let body = root_w.strip_suffix(&[0]).ok_or_else(bad)?;
    if body.contains(&0) {
        return Err(bad());
    }
    if body.len() >= 4 && eq_ascii_w(&body[..4], br"\\?\") {
        return Ok(root_w.to_vec());
    }
    if is_local_drive_root(root_w) {
        let mut out: Vec<u16> = br"\\?\".iter().map(|&b| u16::from(b)).collect();
        out.extend_from_slice(root_w);
        return Ok(out);
    }
    let sep = u16::from(b'\\');
    if body.len() >= 5 && body[0] == sep && body[1] == sep && body.last() == Some(&sep) {
        let mut out: Vec<u16> = br"\\?\UNC\".iter().map(|&b| u16::from(b)).collect();
        out.extend_from_slice(&root_w[2..]);
        return Ok(out);
    }
    Err(bad())
}

fn open_root_create_file_w(open_w: &[u16], acc: u32, share: u32, fl: u32) -> H {
    #[cfg(test)]
    {
        NATIVE_OPEN_COUNT.with(|c| c.set(c.get() + 1));
        LAST_ROOT_OPEN_PATH.with(|s| *s.borrow_mut() = open_w.to_vec());
    }
    // SAFETY: `open_w` is NUL-terminated UTF-16.
    unsafe { CreateFileW(open_w.as_ptr(), acc, share, ptr::null(), 3, fl, null_mut()) }
}

fn open_root_no_follow(root_w: &[u16], acc: u32, share: u32, chk: Step<'_>) -> io::Result<File> {
    let verbatim = prepare_verbatim_root(root_w)?;
    chk()?;
    // BACKUP_SEMANTICS | OPEN_REPARSE_POINT
    let raw = open_root_create_file_w(&verbatim, acc, share, 0x0220_0000);
    if raw == INVALID_H {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned handle.
    let file = unsafe { File::from_raw_handle(raw) };
    let _ = validate_opened_identity(file_identity_checked(&file, chk)?, ChildKind::Directory)?;
    Ok(file)
}

/// Directory handle kept pinned alongside every walked ancestor (`SHARE_NO_DELETE`).
#[derive(Debug)]
pub struct PinnedParent {
    ancestors: Vec<File>,
}

impl PinnedParent {
    /// Returns the deepest opened directory handle.
    #[must_use]
    pub fn dir(&self) -> &File {
        &self.ancestors[self.ancestors.len() - 1]
    }

    /// Returns all pinned ancestor directory handles from root to leaf.
    #[must_use]
    pub fn ancestors(&self) -> &[File] {
        &self.ancestors
    }
}

impl AsRef<File> for PinnedParent {
    fn as_ref(&self) -> &File {
        self.dir()
    }
}

fn check_component_long_name_checked(
    file: &File,
    req: &OsStr,
    ci: bool,
    chk: Step<'_>,
) -> io::Result<()> {
    let fp = handle_final_path_checked(file, chk)?;
    let leaf = fp
        .file_name()
        .ok_or_else(|| io::Error::other("missing final leaf"))?;
    let ok = if ci {
        let (na, nb) = (
            norm_sep_wide(Path::new(req)),
            norm_sep_wide(Path::new(leaf)),
        );
        eq_wide_ci_checked(trim_norm_wide(&na), trim_norm_wide(&nb), chk)?
    } else {
        req == leaf
    };
    ok.then_some(())
        .ok_or_else(|| err_k(ErrorKind::InvalidInput, "short filename alias"))
}

fn walk_dirs_pinned(
    rw: &[u16],
    ds: &[OsString],
    a: u32,
    s: u32,
    oa: u32,
    reject_short_alias: bool,
) -> io::Result<Vec<File>> {
    walk_dirs_chk(rw, ds, a, s, oa, reject_short_alias, NOOP)
}
fn walk_dirs_chk(
    root_w: &[u16],
    dirs: &[OsString],
    leaf_acc: u32,
    leaf_share: u32,
    oa: u32,
    reject_short_alias: bool,
    chk: Step<'_>,
) -> io::Result<Vec<File>> {
    walk_dirs_chk_counted(
        root_w,
        dirs,
        leaf_acc,
        leaf_share,
        oa,
        reject_short_alias,
        chk,
        || {},
    )
}
#[expect(
    clippy::too_many_arguments,
    reason = "internal directory walk helper shared by checked and counted callers"
)]
fn walk_dirs_chk_counted(
    root_w: &[u16],
    dirs: &[OsString],
    leaf_acc: u32,
    leaf_share: u32,
    oa: u32,
    reject_short_alias: bool,
    chk: Step<'_>,
    mut on_open_attempt: impl FnMut(),
) -> io::Result<Vec<File>> {
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let (ra, rs) = if dirs.is_empty() {
        (leaf_acc, leaf_share)
    } else {
        (mid, SHARE_NO_DELETE)
    };
    let mut pinned = Vec::with_capacity(dirs.len() + 1);
    chk()?;
    on_open_attempt();
    pinned.push(open_root_no_follow(root_w, ra, rs, chk)?);
    let (last, dk) = (dirs.len().saturating_sub(1), ChildKind::Directory);
    let ci = (oa & OBJ_CASE_INSENSITIVE) != 0;
    for (i, comp) in dirs.iter().enumerate() {
        let (acc, share) = if i == last {
            (leaf_acc, leaf_share)
        } else {
            (mid, SHARE_NO_DELETE)
        };
        let cur = pinned.last().ok_or_else(|| io::Error::other("no root"))?;
        chk()?;
        on_open_attempt();
        let next = open_rel_checked(cur, Some(comp), (acc, share, dk, ci), chk)?;
        if reject_short_alias {
            check_component_long_name_checked(&next, comp, ci, chk)?;
        }
        pinned.push(next);
    }
    Ok(pinned)
}

/// Opens a directory by walking every component from root without following reparse points.
///
/// # Errors
/// Fails on invalid/relative/device paths, any reparse point, non-directories, or OS errors.
pub fn open_dir_walk_no_follow(path: &Path) -> io::Result<File> {
    open_dir_walk_no_follow_checked(path, &|| Ok(()))
}

pub(crate) fn open_dir_walk_no_follow_checked(path: &Path, chk: Step<'_>) -> io::Result<File> {
    let (root_w, parts) = parse_walk_path(path)?;
    let (a, s, oa) = (DIR_READ_ACCESS, SHARE_ALL, OBJ_CASE_INSENSITIVE);
    walk_dirs_chk(&root_w, &parts, a, s, oa, true, chk)?
        .pop()
        .ok_or_else(|| io::Error::other("no root"))
}

/// Opens a directory and pins every walked ancestor and the leaf (`SHARE_NO_DELETE`).
pub fn open_dir_walk_pinned_no_follow(path: &Path) -> io::Result<PinnedParent> {
    let (root_w, parts) = parse_walk_path(path)?;
    let (a, s, oa) = (DIR_READ_ACCESS, SHARE_NO_DELETE, OBJ_CASE_INSENSITIVE);
    Ok(PinnedParent {
        ancestors: walk_dirs_pinned(&root_w, &parts, a, s, oa, true)?,
    })
}

/// Opens a directory for traverse and attribute checks without requiring list or DACL read access,
/// pinning every walked ancestor and the leaf (`SHARE_NO_DELETE`).
pub(crate) fn open_dir_walk_pinned_traverse_no_follow_checked(
    path: &Path,
    reject_short_alias: bool,
    chk: Step<'_>,
) -> io::Result<PinnedParent> {
    let (root_w, parts) = parse_walk_path(path)?;
    let acc = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    Ok(PinnedParent {
        ancestors: walk_dirs_chk(
            &root_w,
            &parts,
            acc,
            SHARE_NO_DELETE,
            OBJ_CASE_INSENSITIVE,
            reject_short_alias,
            chk,
        )?,
    })
}

/// Result of walking a Windows path relative to pinned handles without following reparse points.
pub(crate) enum WalkProbe {
    Entry(File),
    ReparseEntry(File),
    IntermediateReparse,
    AbsentOrdinary,
    BlockedByRegularFile(File),
}

/// Inspects a Windows path component by component without following reparse points, separating
/// missing entries, reparse components, blocking regular files, and OS/access errors.
#[cfg(test)]
pub(crate) fn inspect_walk_no_follow(path: &Path) -> io::Result<WalkProbe> {
    inspect_walk_no_follow_checked(path, NOOP)
}

pub(crate) fn inspect_walk_no_follow_checked(path: &Path, chk: Step<'_>) -> io::Result<WalkProbe> {
    let (root_w, parts) = parse_walk_path(path)?;
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let root = match open_root_no_follow(&root_w, mid, SHARE_NO_DELETE, chk) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound && !matches!(e.raw_os_error(), Some(53 | 67)) => {
            return Ok(WalkProbe::AbsentOrdinary);
        }
        Err(e) => return Err(e),
    };
    if parts.is_empty() {
        return Ok(WalkProbe::Entry(root));
    }
    let mut pinned = vec![root];
    let (last, oe) = (parts.len() - 1, ChildDisposition::OpenExisting);
    let probe_spec = (
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        SHARE_ALL,
        oe,
        ChildKind::Any,
        OBJ_CASE_INSENSITIVE,
    );
    for (i, comp) in parts.iter().enumerate() {
        let parent = pinned.last().ok_or_else(|| io::Error::other("no root"))?;
        // SAFETY: Null security descriptor is valid for `open_rel_raw_checked`.
        let child = match unsafe {
            open_rel_raw_checked(
                parent,
                Some(comp),
                probe_spec,
                null_mut(),
                true,
                chk,
                |_| Ok(()),
            )
        } {
            Ok(f) => f,
            Err(e)
                if e.kind() == ErrorKind::NotFound
                    && !matches!(e.raw_os_error(), Some(53 | 67)) =>
            {
                return Ok(WalkProbe::AbsentOrdinary);
            }
            Err(e) => return Err(e),
        };
        let id = file_identity_checked(&child, chk)?;
        if id.is_reparse_point() {
            return Ok(if i == last {
                WalkProbe::ReparseEntry(child)
            } else {
                WalkProbe::IntermediateReparse
            });
        }
        if i == last {
            return Ok(WalkProbe::Entry(child));
        }
        let sid = id.stable_id()?;
        if !id.is_dir() {
            chk()?;
            return if child.metadata()?.is_file() {
                Ok(WalkProbe::BlockedByRegularFile(child))
            } else {
                Err(err_k(ErrorKind::PermissionDenied, "non-dir intermediate"))
            };
        }
        let dir = open_rel_checked(
            parent,
            Some(comp),
            (mid, SHARE_NO_DELETE, ChildKind::Directory, true),
            chk,
        )?;
        if file_identity_checked(&dir, chk)?.stable_id()? != sid {
            return Err(err_k(ErrorKind::PermissionDenied, "directory changed"));
        }
        pinned.push(dir);
    }
    Err(io::Error::other("empty walk"))
}

/// Opens a file or directory by walking every component without following reparse points,
/// pinning intermediate directories (`SHARE_NO_DELETE`).
///
/// When `allow_leaf_reparse` is `true`, the leaf entry is opened without traversing reparse
/// points so callers can inspect reparse identity; intermediate reparse points are always refused.
#[cfg(test)]
pub(crate) fn open_entry_walk_pinned_no_follow(
    path: &Path,
    allow_leaf_reparse: bool,
) -> io::Result<(Option<PinnedParent>, File)> {
    open_entry_walk_pinned_no_follow_checked(path, allow_leaf_reparse, NOOP)
}

pub(crate) fn open_entry_walk_pinned_no_follow_checked(
    path: &Path,
    allow_leaf_reparse: bool,
    chk: Step<'_>,
) -> io::Result<(Option<PinnedParent>, File)> {
    open_entry_walk_pinned_no_follow_inner(path, allow_leaf_reparse, chk, || {})
}

#[cfg(test)]
pub(crate) fn open_entry_walk_pinned_no_follow_counted_checked(
    path: &Path,
    allow_leaf_reparse: bool,
    chk: Step<'_>,
    on_open_attempt: impl FnMut(),
) -> io::Result<(Option<PinnedParent>, File)> {
    open_entry_walk_pinned_no_follow_inner(path, allow_leaf_reparse, chk, on_open_attempt)
}

fn open_entry_walk_pinned_no_follow_inner(
    path: &Path,
    allow_leaf_reparse: bool,
    chk: Step<'_>,
    mut on_open_attempt: impl FnMut(),
) -> io::Result<(Option<PinnedParent>, File)> {
    let (root_w, mut parts) = parse_walk_path(path)?;
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let Some(leaf) = parts.pop() else {
        chk()?;
        on_open_attempt();
        let root = open_root_no_follow(&root_w, mid, SHARE_ALL, chk)?;
        return Ok((None, root));
    };
    let ancestors = walk_dirs_chk_counted(
        &root_w,
        &parts,
        mid,
        SHARE_NO_DELETE,
        OBJ_CASE_INSENSITIVE,
        false,
        chk,
        &mut on_open_attempt,
    )?;
    let parent = PinnedParent { ancestors };
    chk()?;
    on_open_attempt();
    let entry = if allow_leaf_reparse {
        open_child_metadata_allow_reparse_checked(parent.dir(), &leaf, chk)?
    } else {
        open_rel_checked(
            parent.dir(),
            Some(&leaf),
            (
                FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                SHARE_ALL,
                ChildKind::Any,
                true,
            ),
            chk,
        )?
    };
    Ok((Some(parent), entry))
}

const MAX_SOURCE_WALK_COMPONENTS: usize = 256;

/// Opens a source path without following reparse points, resolving NTFS 8.3 short aliases and
/// non-verbatim `.`/`..` segments across verified ordinary directories and retaining unique
/// handles to intermediate directories popped by `..`.
#[cfg(test)]
pub(crate) fn open_source_walk_pinned_no_follow(
    path: &Path,
) -> io::Result<(Option<PinnedParent>, File, Vec<File>)> {
    open_source_walk_pinned_no_follow_checked(path, NOOP)
}

pub(crate) fn open_source_walk_pinned_no_follow_checked(
    path: &Path,
    chk: Step<'_>,
) -> io::Result<(Option<PinnedParent>, File, Vec<File>)> {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    let (root_w, tail_start, verbatim) = parse_walk_prefix(&raw)?;
    let dot = [u16::from(b'.')];
    let dotdot = [u16::from(b'.'), u16::from(b'.')];
    let mut segs = Vec::new();
    let mut non_empty = 0usize;
    for seg in raw[tail_start..]
        .split(|&u| is_sep(u))
        .filter(|s| !s.is_empty())
    {
        non_empty += 1;
        if non_empty > MAX_SOURCE_WALK_COMPONENTS {
            return Err(err_k(ErrorKind::InvalidInput, "too many path components"));
        }
        if verbatim || seg != dot {
            segs.push(seg);
        }
    }
    if verbatim {
        let (parent, entry) = open_entry_walk_pinned_no_follow_checked(path, false, chk)?;
        return Ok((parent, entry, Vec::new()));
    }
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    if segs.is_empty() {
        let root = open_root_no_follow(&root_w, mid, SHARE_ALL, chk)?;
        return Ok((None, root, Vec::new()));
    }
    let mut pinned = vec![open_root_no_follow(&root_w, mid, SHARE_NO_DELETE, chk)?];
    let mut popped_dirs = Vec::new();
    let mut popped_ids = Vec::new();
    for (i, seg) in segs.iter().enumerate() {
        let is_last = i + 1 == segs.len();
        if *seg == dotdot {
            if pinned.len() > 1
                && let Some(popped) = pinned.pop()
            {
                let id = file_identity_checked(&popped, chk)?;
                if id.is_reparse_point() {
                    return Err(err_k(ErrorKind::PermissionDenied, "reparse point"));
                }
                let sid = id.stable_id()?;
                if !popped_ids.contains(&sid) {
                    popped_ids.push(sid);
                    popped_dirs.push(popped);
                }
            }
            continue;
        }
        let comp = OsString::from_wide(seg);
        let _ = validate_component(&comp)?;
        let cur = pinned.last().ok_or_else(|| io::Error::other("no root"))?;
        if is_last {
            let entry = open_rel_checked(
                cur,
                Some(&comp),
                (
                    FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                    SHARE_ALL,
                    ChildKind::Any,
                    true,
                ),
                chk,
            )?;
            return Ok((Some(PinnedParent { ancestors: pinned }), entry, popped_dirs));
        }
        let next = open_rel_checked(
            cur,
            Some(&comp),
            (mid, SHARE_NO_DELETE, ChildKind::Directory, true),
            chk,
        )?;
        pinned.push(next);
    }
    let dir = pinned.pop().ok_or_else(|| io::Error::other("no root"))?;
    let parent = (!pinned.is_empty()).then_some(PinnedParent { ancestors: pinned });
    Ok((parent, dir, popped_dirs))
}

/// Walks every parent component without following reparse points, returning `(parent, leaf)`.
///
/// # Errors
/// Fails on root-only/relative/device paths, trailing separators, intermediate reparse points, or OS errors.
pub fn open_parent_and_leaf_no_follow(path: &Path) -> io::Result<(PinnedParent, OsString)> {
    open_parent_chk(path, NOOP)
}
pub(crate) fn open_parent_chk(path: &Path, chk: Step<'_>) -> io::Result<(PinnedParent, OsString)> {
    open_parent_inner(path, true, chk)
}
pub(crate) fn open_parent_and_leaf_traverse_no_follow_checked(
    path: &Path,
    chk: Step<'_>,
) -> io::Result<(PinnedParent, OsString)> {
    open_parent_inner(path, false, chk)
}
fn open_parent_inner(
    path: &Path,
    reject_short_alias: bool,
    chk: Step<'_>,
) -> io::Result<(PinnedParent, OsString)> {
    if path.as_os_str().encode_wide().last().is_some_and(is_sep) {
        return Err(err_k(
            ErrorKind::InvalidInput,
            "file path has trailing separator",
        ));
    }
    let (root_w, mut parts) = parse_walk_path(path)?;
    let leaf = parts
        .pop()
        .ok_or_else(|| err_k(ErrorKind::InvalidInput, "path has no leaf"))?;
    let trav = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let (s, oa) = (SHARE_NO_DELETE, OBJ_CASE_INSENSITIVE);
    let ancestors = walk_dirs_chk(&root_w, &parts, trav, s, oa, reject_short_alias, chk)?;
    Ok((PinnedParent { ancestors }, leaf))
}

/// Retries an operation on Windows `ERROR_SHARING_VIOLATION` (32) with short backoff.
pub fn retry_sharing_with<T>(
    op: impl FnMut() -> io::Result<T>,
    on_retry: impl FnMut(usize),
) -> io::Result<T> {
    retry_sharing_checked(NOOP, op, on_retry)
}

fn retry_sharing_checked<T>(
    chk: Step<'_>,
    mut op: impl FnMut() -> io::Result<T>,
    mut on_retry: impl FnMut(usize),
) -> io::Result<T> {
    for (i, ms) in [0u64, 1, 2, 4].into_iter().enumerate() {
        chk()?;
        match op() {
            Err(e) if e.raw_os_error() == Some(32) => {
                chk()?;
                on_retry(i + 1);
                match ms {
                    0 => std::thread::yield_now(),
                    _ => std::thread::sleep(std::time::Duration::from_millis(ms)),
                }
            }
            res => return res,
        }
    }
    chk()?;
    op()
}

/// Retries an operation on Windows `ERROR_SHARING_VIOLATION` (32) until `deadline`.
pub fn retry_sharing_until<T>(
    deadline: std::time::Instant,
    mut op: impl FnMut() -> io::Result<T>,
    mut on_retry: impl FnMut(usize),
) -> io::Result<T> {
    let mut step = 0usize;
    loop {
        match op() {
            Err(e) if e.raw_os_error() == Some(32) => {
                let now = std::time::Instant::now();
                if now >= deadline {
                    return Err(e);
                }
                step += 1;
                on_retry(step);
                let d = std::time::Duration::from_millis((1u64 << step.min(4)).min(16));
                std::thread::sleep(d.min(deadline - now));
            }
            res => return res,
        }
    }
}

/// Walks existing parent components from root without following reparse points, pinning every
/// opened ancestor handle with `SHARE_NO_DELETE`, and returning `(pinned_ancestors, tail)`.
///
/// # Errors
/// Fails on root-only/relative/device paths, any reparse point (`PermissionDenied`),
/// non-directory ancestors (`NotADirectory`), sharing violations, or OS errors.
pub fn walk_existing_prefix_pinned_no_follow(
    path: &Path,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_no_follow_with(path, |_| {})
}

/// Like [`walk_existing_prefix_pinned_no_follow`], calling `on_retry` on sharing retries.
pub fn walk_existing_prefix_pinned_no_follow_with(
    path: &Path,
    on_retry: impl FnMut(usize),
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_inner(path, true, true, on_retry, || {}, NOOP)
}

/// Like [`walk_existing_prefix_pinned_no_follow`], allowing 8.3 short aliases in existing ancestors.
pub(crate) fn walk_existing_prefix_pinned_no_follow_short_checked(
    path: &Path,
    chk: Step<'_>,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_inner(path, true, false, |_| {}, || {}, chk)
}

/// Like [`walk_existing_prefix_pinned_no_follow`], with one attempt per component.
///
/// # Errors
/// Fails on root-only/relative/device paths, any reparse point (`PermissionDenied`),
/// non-directory ancestors (`NotADirectory`), sharing violations, or OS errors.
pub fn walk_existing_prefix_pinned_no_follow_no_retry(
    path: &Path,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_no_follow_no_retry_checked(path, NOOP)
}

pub(crate) fn walk_existing_prefix_pinned_no_follow_no_retry_checked(
    path: &Path,
    chk: Step<'_>,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_inner(path, false, true, |_| {}, || {}, chk)
}

pub(crate) fn walk_existing_prefix_pinned_no_follow_no_retry_allow_short_checked(
    path: &Path,
    chk: Step<'_>,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_inner(path, false, false, |_| {}, || {}, chk)
}

pub(crate) fn walk_existing_prefix_pinned_no_follow_no_retry_allow_short_counted_checked(
    path: &Path,
    on_open_attempt: impl FnMut(),
    chk: Step<'_>,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    walk_existing_prefix_pinned_inner(path, false, false, |_| {}, on_open_attempt, chk)
}

fn walk_existing_prefix_pinned_inner(
    path: &Path,
    retry: bool,
    reject_short_alias: bool,
    mut on_retry: impl FnMut(usize),
    mut on_open_attempt: impl FnMut(),
    chk: Step<'_>,
) -> io::Result<(Vec<File>, Vec<OsString>)> {
    let (root_w, mut parts) = parse_walk_path(path)?;
    if parts.is_empty() {
        return Err(err_k(ErrorKind::InvalidInput, "path has no leaf"));
    }
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let sh = SHARE_NO_DELETE;
    chk()?;
    on_open_attempt();
    let mut pinned = vec![open_root_no_follow(&root_w, mid, sh, chk)?];
    let (parent_count, dk) = (parts.len() - 1, ChildKind::Directory);
    for i in 0..parent_count {
        let cur = pinned.last().ok_or_else(|| io::Error::other("no root"))?;
        let mut open = || {
            chk()?;
            on_open_attempt();
            open_rel_checked(cur, Some(&parts[i]), (mid, SHARE_NO_DELETE, dk, true), chk)
        };
        let res = if retry {
            retry_sharing_checked(chk, &mut open, &mut on_retry)
        } else {
            open()
        };
        match res {
            Ok(next) => {
                if reject_short_alias {
                    check_component_long_name_checked(&next, &parts[i], true, chk)?;
                }
                pinned.push(next);
            }
            Err(e)
                if e.kind() == ErrorKind::NotFound
                    && !matches!(e.raw_os_error(), Some(53 | 67)) =>
            {
                let tail = parts.split_off(i);
                return Ok((pinned, tail));
            }
            Err(e) => return Err(e),
        }
    }
    let tail = parts.split_off(parent_count);
    Ok((pinned, tail))
}

/// Opens a regular file by walking parent directories and opening the leaf without following reparse points.
///
/// # Errors
/// Fails on invalid paths, any reparse point (`PermissionDenied`), directories (`IsADirectory`), or OS errors.
pub fn open_file_walk_no_follow(path: &Path, access: u32, share: u32) -> io::Result<File> {
    open_file_walk_no_follow_checked(path, access, share, NOOP)
}

pub(crate) fn open_file_walk_no_follow_checked(
    path: &Path,
    access: u32,
    share: u32,
    chk: Step<'_>,
) -> io::Result<File> {
    let (parent, leaf) = open_parent_chk(path, chk)?;
    let file = open_rel_checked(
        parent.dir(),
        Some(&leaf),
        (access, share, ChildKind::Any, true),
        chk,
    )?;
    if file_identity_checked(&file, chk)?.is_dir() {
        return Err(io::Error::from(ErrorKind::IsADirectory));
    }
    drop(parent);
    Ok(file)
}

/// Returns the normalized DOS final path for an opened file or directory handle.
///
/// # Errors
/// Returns an OS error if `GetFinalPathNameByHandleW` fails or the path keeps growing.
pub fn handle_final_path(file: &File) -> io::Result<PathBuf> {
    handle_final_path_cap(file, 260, &|| Ok(()))
}
pub(crate) fn handle_final_path_checked(file: &File, chk: Step<'_>) -> io::Result<PathBuf> {
    handle_final_path_cap(file, 260, chk)
}
fn full_path_name_checked_wide(
    path: &Path,
    chk: &mut dyn FnMut() -> io::Result<()>,
) -> io::Result<Vec<u16>> {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    if raw.is_empty() || raw.contains(&0) {
        return Err(err_k(ErrorKind::InvalidInput, "empty or NUL path"));
    }
    let mut input = Vec::with_capacity(raw.len() + 1);
    input.extend_from_slice(&raw);
    input.push(0);
    let mut cap = 260usize;
    for _ in 0..4 {
        let mut buf = vec![0u16; cap];
        let c = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        chk()?;
        #[cfg(test)]
        FULL_PATH_CALL_COUNT.with(|n| n.set(n.get() + 1));
        // SAFETY: `input` is NUL-terminated UTF-16 and `buf` holds `c` writable `u16` units.
        let len = unsafe { GetFullPathNameW(input.as_ptr(), c, buf.as_mut_ptr(), null_mut()) };
        #[cfg(test)]
        ON_FOLLOW_PATH_NORM.with(|slot| {
            if let Some(cb) = slot.borrow_mut().as_mut() {
                cb();
            }
        });
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let n = usize::try_from(len).unwrap_or(usize::MAX);
        if n < buf.len() {
            buf.truncate(n);
            return Ok(buf);
        }
        cap = n.saturating_add(1);
    }
    Err(io::Error::other("full path grew"))
}

pub(crate) fn full_path_checked(
    path: &Path,
    chk: &mut dyn FnMut() -> io::Result<()>,
) -> io::Result<PathBuf> {
    let wide = full_path_name_checked_wide(path, chk)?;
    Ok(PathBuf::from(OsString::from_wide(&wide)))
}

fn prepare_open_follow_wide_checked(path: &Path, chk: Step<'_>) -> io::Result<Vec<u16>> {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    if raw.is_empty() || raw.contains(&0) {
        return Err(err_k(ErrorKind::InvalidInput, "empty or NUL path"));
    }
    if raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\") {
        let mut out = Vec::with_capacity(raw.len() + 1);
        out.extend_from_slice(&raw);
        out.push(0);
        return Ok(out);
    }
    let abs_w = full_path_name_checked_wide(path, &mut || chk())?;
    let mut out = if abs_w.len() >= 4 && eq_ascii_w(&abs_w[..4], br"\\?\") {
        abs_w
    } else if abs_w.len() >= 4 && eq_ascii_w(&abs_w[..4], br"\\.\") {
        let mut v: Vec<u16> = br"\\?\".iter().map(|&b| u16::from(b)).collect();
        v.extend_from_slice(&abs_w[4..]);
        v
    } else if abs_w.len() >= 2 && abs_w[0] == u16::from(b'\\') && abs_w[1] == u16::from(b'\\') {
        let mut v: Vec<u16> = br"\\?\UNC\".iter().map(|&b| u16::from(b)).collect();
        v.extend_from_slice(&abs_w[2..]);
        v
    } else if abs_w.len() >= 3 && is_drive_prefix(&abs_w) && abs_w[2] == u16::from(b'\\') {
        let mut v: Vec<u16> = br"\\?\".iter().map(|&b| u16::from(b)).collect();
        v.extend_from_slice(&abs_w);
        v
    } else {
        abs_w
    };
    out.push(0);
    Ok(out)
}

pub(crate) fn prepare_open_follow_path_checked(path: &Path, chk: Step<'_>) -> io::Result<PathBuf> {
    let mut wide = prepare_open_follow_wide_checked(path, chk)?;
    wide.pop();
    Ok(PathBuf::from(OsString::from_wide(&wide)))
}

fn nt_open_follow_sync_only(open_w: &[u16], chk: Step<'_>) -> io::Result<File> {
    let body = open_w
        .strip_suffix(&[0])
        .ok_or_else(|| err_k(ErrorKind::InvalidInput, "unterminated path"))?;
    if body.len() < 4 || !eq_ascii_w(&body[..4], br"\\?\") {
        return Err(err_k(ErrorKind::InvalidInput, "non-verbatim path"));
    }
    let mut nt_w = Vec::with_capacity(body.len());
    nt_w.extend_from_slice(&[
        u16::from(b'\\'),
        u16::from(b'?'),
        u16::from(b'?'),
        u16::from(b'\\'),
    ]);
    nt_w.extend_from_slice(&body[4..]);
    let bytes = u16::try_from(nt_w.len().saturating_mul(2))
        .map_err(|_| err_k(ErrorKind::InvalidInput, "path too long"))?;
    let mut us = UnicodeString {
        length: bytes,
        maximum_length: bytes,
        buffer: nt_w.as_mut_ptr(),
    };
    let mut oa = ObjectAttributes {
        length: u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
        root_directory: null_mut(),
        object_name: &raw mut us,
        attributes: OBJ_CASE_INSENSITIVE,
        security_descriptor: null_mut(),
        security_quality_of_service: null_mut(),
    };
    let (mut iosb, mut h, n0): (Iosb, H, H) = ([0; 2], null_mut(), null_mut());
    // FILE_OPEN_FOR_BACKUP_INTENT | FILE_SYNCHRONOUS_IO_NONALERT (follows reparse points).
    let opt = 0x4020u32;
    chk()?;
    #[cfg(test)]
    NATIVE_OPEN_COUNT.with(|c| c.set(c.get() + 1));
    // SAFETY: `oa` and `us` point to live `nt_w` for the duration of `NtCreateFile`.
    let st = unsafe {
        NtCreateFile(
            &raw mut h,
            SYNCHRONIZE,
            &raw mut oa,
            &raw mut iosb,
            null_mut(),
            0,
            SHARE_ALL,
            FILE_OPEN,
            opt,
            n0,
            0,
        )
    };
    if st < 0 {
        return Err(ntstatus_to_io_error(st));
    }
    if h.is_null() || h == INVALID_H {
        return Err(io::Error::other("NtCreateFile returned invalid handle"));
    }
    // SAFETY: `NtCreateFile` succeeded and returned an owned handle.
    Ok(unsafe { File::from_raw_handle(h) })
}

pub(crate) fn open_existing_follow_checked(path: &Path, chk: Step<'_>) -> io::Result<File> {
    let open_w = prepare_open_follow_wide_checked(path, chk)?;
    chk()?;
    #[cfg(test)]
    NATIVE_OPEN_COUNT.with(|c| c.set(c.get() + 1));
    // Zero desired access matches std canonicalize; FILE_FLAG_BACKUP_SEMANTICS opens directories too.
    // SAFETY: `open_w` is NUL-terminated UTF-16.
    let raw = unsafe {
        CreateFileW(
            open_w.as_ptr(),
            0,
            SHARE_ALL,
            ptr::null(),
            3,
            0x0200_0000,
            null_mut(),
        )
    };
    if raw == INVALID_H {
        let err = io::Error::last_os_error();
        if err.kind() == ErrorKind::PermissionDenied {
            match nt_open_follow_sync_only(&open_w, chk) {
                Ok(file) => return Ok(file),
                Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::Interrupted) => {
                    return Err(e);
                }
                Err(_) => {}
            }
        }
        return Err(err);
    }
    // SAFETY: `CreateFileW` succeeded and returned an owned handle.
    Ok(unsafe { File::from_raw_handle(raw) })
}
pub(crate) fn canonicalize_checked(path: &Path, chk: Step<'_>) -> io::Result<PathBuf> {
    handle_final_path_checked(&open_existing_follow_checked(path, chk)?, chk)
}
fn handle_final_path_cap(file: &File, mut cap: usize, chk: Step<'_>) -> io::Result<PathBuf> {
    let h = file.as_raw_handle();
    for _ in 0..4 {
        let mut buf = vec![0u16; cap];
        let c = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        chk()?;
        // SAFETY: `buf` holds `c` UTF-16 code units (`FILE_NAME_NORMALIZED | VOLUME_NAME_DOS`).
        let len = unsafe { GetFinalPathNameByHandleW(h, buf.as_mut_ptr(), c, 0) };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let n = usize::try_from(len).unwrap_or(usize::MAX);
        if n < buf.len() {
            return Ok(PathBuf::from(OsString::from_wide(&buf[..n])));
        }
        cap = n.saturating_add(16);
    }
    Err(io::Error::other("final handle path grew"))
}

type SameAuthorityParts = (Vec<u16>, Vec<OsString>, Vec<OsString>);

fn is_local_drive_root(root_w: &[u16]) -> bool {
    root_w.len() == 4 && is_drive_prefix(root_w) && root_w[2] == u16::from(b'\\') && root_w[3] == 0
}

fn parse_same_authority(tp: &Path, rp: &Path) -> io::Result<Option<SameAuthorityParts>> {
    parse_same_authority_checked(tp, rp, NOOP)
}

fn parse_same_authority_checked(
    tp: &Path,
    rp: &Path,
    chk: Step<'_>,
) -> io::Result<Option<SameAuthorityParts>> {
    let (t_root, t_parts) = parse_walk_path(tp)?;
    let (r_root, r_parts) = parse_walk_path(rp)?;
    Ok(eq_wide_ci_checked(&t_root, &r_root, chk)?.then_some((t_root, t_parts, r_parts)))
}

/// Reports whether a Windows path uses a drive-letter authority (`X:\` or `\\?\X:\`).
pub(crate) fn is_local_drive_path(path: &Path) -> bool {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    matches!(parse_walk_prefix(&raw), Ok((root_w, _, _)) if is_local_drive_root(&root_w))
}

/// Reports whether two Windows paths share the same drive letter or UNC server/share authority.
pub(crate) fn same_authority(a: &Path, b: &Path) -> bool {
    let raw_a: Vec<u16> = a.as_os_str().encode_wide().collect();
    let raw_b: Vec<u16> = b.as_os_str().encode_wide().collect();
    matches!(
        (parse_walk_prefix(&raw_a), parse_walk_prefix(&raw_b)),
        (Ok((ra, _, _)), Ok((rb, _, _))) if eq_wide_ci(&ra, &rb)
    )
}

#[cfg(test)]
fn distinct_authority_volumes(
    tid_vol: u64,
    rid_vol: u64,
    t_root: &[u16],
    r_root: &[u16],
    both_local_disk: impl FnOnce() -> bool,
) -> io::Result<bool> {
    distinct_authority_volumes_checked(tid_vol, rid_vol, t_root, r_root, || Ok(both_local_disk()))
}

fn distinct_authority_volumes_checked(
    tid_vol: u64,
    rid_vol: u64,
    t_root: &[u16],
    r_root: &[u16],
    both_local_disk: impl FnOnce() -> io::Result<bool>,
) -> io::Result<bool> {
    if tid_vol != rid_vol
        && is_local_drive_root(t_root)
        && is_local_drive_root(r_root)
        && both_local_disk()?
    {
        return Ok(true);
    }
    Err(err_k(ErrorKind::PermissionDenied, "cross-authority alias"))
}

/// Pinned containment proof keeping the boundary-to-leaf handle chain open with `SHARE_NO_DELETE`.
#[derive(Debug)]
pub struct ContainedGuard {
    _held: Vec<File>,
    _reached: File,
}

/// Reports `Ok(true)` only when `target` is proven distinct from non-directory handle `root`,
/// failing closed on cross-authority aliases that cannot be proven to be separate local disks.
pub(crate) fn is_proven_distinct_file_handle_checked(
    target: &File,
    root: &File,
    chk: Step<'_>,
) -> io::Result<bool> {
    is_proven_outside_handle_checked(target, root, false, chk)
}

/// Reports `Ok(true)` only when `target` is proven outside directory `root` without following
/// reparse points; access, sharing, reparse, cross-authority, or path-change failures return `Err`.
#[cfg(test)]
pub(crate) fn is_proven_outside_dir_handle(target: &File, root: &File) -> io::Result<bool> {
    is_proven_outside_dir_handle_checked(target, root, NOOP)
}

pub(crate) fn is_proven_outside_dir_handle_checked(
    target: &File,
    root: &File,
    chk: Step<'_>,
) -> io::Result<bool> {
    is_proven_outside_handle_checked(target, root, true, chk)
}

fn is_proven_outside_handle_checked(
    target: &File,
    root: &File,
    require_dir: bool,
    chk: Step<'_>,
) -> io::Result<bool> {
    let (tinfo, rinfo) = (
        file_identity_checked(target, chk)?,
        file_identity_checked(root, chk)?,
    );
    if tinfo.is_reparse_point() || rinfo.is_reparse_point() || (require_dir && !rinfo.is_dir()) {
        return Err(err_k(
            ErrorKind::PermissionDenied,
            "invalid containment handle",
        ));
    }
    let (tid, rid) = (tinfo.stable_id()?, rinfo.stable_id()?);
    if tid == rid {
        return Ok(false);
    }
    let (tp, rp) = (
        handle_final_path_checked(target, chk)?,
        handle_final_path_checked(root, chk)?,
    );
    let ((t_root, t_parts), (r_root, r_parts)) = (parse_walk_path(&tp)?, parse_walk_path(&rp)?);
    if !eq_wide_ci_checked(&t_root, &r_root, chk)? {
        return distinct_authority_volumes_checked(tid.0, rid.0, &t_root, &r_root, || {
            let local_disk = |file: &File| match ensure_handle_on_local_disk_checked(file, chk) {
                Ok(()) => Ok(true),
                Err(err) if err.kind() == ErrorKind::TimedOut => Err(err),
                Err(_) => Ok(false),
            };
            Ok(local_disk(target)? && local_disk(root)?)
        });
    }
    if !require_dir || tid.0 != rid.0 {
        return Ok(true);
    }
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let stable = || -> io::Result<bool> {
        Ok(handle_final_path_checked(target, chk)? == tp
            && handle_final_path_checked(root, chk)? == rp)
    };
    if t_parts.len() <= r_parts.len() {
        let parent_len = t_parts.len().saturating_sub(1);
        let _pinned = walk_dirs_chk(
            &t_root,
            &t_parts[..parent_len],
            mid,
            SHARE_NO_DELETE,
            0,
            true,
            chk,
        )?;
        let _root_pin = reopen_dir_handle_no_follow_checked(root, mid, SHARE_NO_DELETE, chk)?;
        if !stable()? {
            return Err(io::Error::other("containment path changed"));
        }
        return Ok(true);
    }
    let prefix = walk_dirs_chk(
        &t_root,
        &t_parts[..r_parts.len()],
        mid,
        SHARE_NO_DELETE,
        0,
        true,
        chk,
    )?;
    let boundary = prefix
        .last()
        .ok_or_else(|| io::Error::other("no boundary"))?;
    let boundary_id = file_identity_checked(boundary, chk)?.stable_id()?;
    if !stable()? {
        return Err(io::Error::other("containment path changed"));
    }
    Ok(boundary_id != rid)
}

/// Reports a point-in-time observation of whether `target` resides inside `root`.
/// Callers that act on `target` after checking containment must hold [`pin_within_dir_handle`].
///
/// # Errors
/// Fails if either handle lacks a valid `StableFileId`, `root` is not a directory, or path query fails.
pub fn is_within_dir_handle(target: &File, root: &File) -> io::Result<bool> {
    Ok(pin_within_dir_handle(target, root)?.is_some())
}

/// Verifies `target` resides inside `root` without following reparse points and returns a
/// [`ContainedGuard`] holding the boundary-to-leaf chain (`SHARE_NO_DELETE`) while alive.
///
/// # Errors
/// Fails if either handle lacks a valid `StableFileId`, `root` is not a directory, or path query fails.
pub fn pin_within_dir_handle(target: &File, root: &File) -> io::Result<Option<ContainedGuard>> {
    let (tinfo, rinfo) = (file_identity(target)?, file_identity(root)?);
    if rinfo.is_reparse_point() || !rinfo.is_dir() {
        return Err(err_k(ErrorKind::PermissionDenied, "root not a directory"));
    }
    let (tid, rid) = (tinfo.stable_id()?, rinfo.stable_id()?);
    if tinfo.is_reparse_point() || tid.0 != rid.0 {
        return Ok(None);
    }
    let tp = match handle_final_path(target) {
        Ok(p) => p,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let rp = handle_final_path(root)?;
    let Some((t_root, t_parts, r_parts)) = parse_same_authority(&tp, &rp)? else {
        return Ok(None);
    };
    let is_containment_miss = |e: &io::Error| {
        matches!(
            e.kind(),
            ErrorKind::NotFound | ErrorKind::PermissionDenied | ErrorKind::NotADirectory
        ) || e.raw_os_error() == Some(32)
    };
    let mid = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let (oe, dk, ak) = (
        ChildDisposition::OpenExisting,
        ChildKind::Directory,
        ChildKind::Any,
    );
    let check_stable = || match handle_final_path(target) {
        Ok(tp2) => Ok(tp2 == tp && handle_final_path(root)? == rp),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    };
    let guard = |h, r| {
        Ok(check_stable()?.then_some(ContainedGuard {
            _held: h,
            _reached: r,
        }))
    };
    if tid == rid {
        return match reopen_dir_handle_no_follow(root, mid, SHARE_NO_DELETE) {
            Ok(d) if file_identity(&d)?.stable_id()? == rid => guard(Vec::new(), d),
            Ok(_) => Ok(None),
            Err(e) if is_containment_miss(&e) => Ok(None),
            Err(e) => Err(e),
        };
    }
    if t_parts.len() <= r_parts.len() {
        return Ok(None);
    }
    let mut prefix = match walk_dirs_pinned(
        &t_root,
        &t_parts[..r_parts.len()],
        mid,
        SHARE_NO_DELETE,
        0,
        true,
    ) {
        Ok(p) => p,
        Err(e) if is_containment_miss(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    let boundary = prefix
        .pop()
        .ok_or_else(|| io::Error::other("no boundary"))?;
    drop(prefix);
    if file_identity(&boundary)?.stable_id()? != rid {
        return Ok(None);
    }
    let suffix = &t_parts[r_parts.len()..];
    let mut held = Vec::with_capacity(suffix.len());
    held.push(boundary);
    for comp in &suffix[..suffix.len() - 1] {
        let spec = (mid, SHARE_NO_DELETE, oe, dk, 0);
        // SAFETY: Null security descriptor is always valid for `open_child_raw`.
        let next =
            match unsafe { open_child_raw(held.last().unwrap_or(root), comp, spec, null_mut()) } {
                Ok(d) => d,
                Err(e) if is_containment_miss(&e) => return Ok(None),
                Err(e) => return Err(e),
            };
        held.push(next);
    }
    let leaf = &suffix[suffix.len() - 1];
    // Request `FILE_TRAVERSE` for directories and `FILE_LIST_DIRECTORY` (`FILE_READ_DATA`) for
    // files so NT enforces `SHARE_NO_DELETE` in `IoCheckShareAccess` without requiring list
    // permission on traverse-only directories.
    let leaf_acc = if tinfo.is_dir() {
        FILE_TRAVERSE | FILE_READ_ATTRIBUTES
    } else {
        FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES
    };
    let leaf_spec = (leaf_acc, SHARE_NO_DELETE, oe, ak, 0);
    // SAFETY: Null security descriptor is always valid for `open_child_raw`.
    let reached =
        match unsafe { open_child_raw(held.last().unwrap_or(root), leaf, leaf_spec, null_mut()) } {
            Ok(f) => f,
            Err(e) if is_containment_miss(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
    if file_identity(&reached)?.stable_id()? != tid {
        return Ok(None);
    }
    guard(held, reached)
}

/// Reopens `file` as an independent read-only handle (`FILE_GENERIC_READ`, `SHARE_ALL`) and
/// checks its 128-bit `StableFileId` matches the source handle.
pub(crate) fn reopen_read_handle_checked(file: &File, chk: Step<'_>) -> io::Result<File> {
    let expected = file_identity_checked(file, chk)?.stable_id()?;
    chk()?;
    // SAFETY: `file` owns a valid handle; `ReOpenFile` returns an independent handle or invalid.
    let reopened = unsafe {
        let raw = ReOpenFile(file.as_raw_handle(), FILE_GENERIC_READ, SHARE_ALL, 0);
        if raw == INVALID_H {
            return Err(io::Error::last_os_error());
        }
        File::from_raw_handle(raw)
    };
    if file_identity_checked(&reopened, chk)?.stable_id()? != expected {
        return Err(err_k(ErrorKind::PermissionDenied, "reopened id mismatch"));
    }
    Ok(reopened)
}

/// Reads `buf.len()` bytes at `offset` via `ReOpenFile` with 128-bit `StableFileId` check,
/// leaving `file`'s cursor unchanged.
///
/// # Errors
/// Returns `PermissionDenied` on identity mismatch, `UnexpectedEof` on short read, or OS error.
pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    read_exact_at_checked(file, buf, offset, NOOP)
}

pub(crate) fn read_exact_at_checked(
    file: &File,
    mut buf: &mut [u8],
    mut offset: u64,
    chk: Step<'_>,
) -> io::Result<()> {
    let _ = file_identity_checked(file, chk)?.stable_id()?;
    if buf.is_empty() {
        return Ok(());
    }
    let reopened = reopen_read_handle_checked(file, chk)?;
    while !buf.is_empty() {
        chk()?;
        let n = reopened.seek_read(buf, offset)?;
        if n == 0 {
            return Err(err_k(ErrorKind::UnexpectedEof, "short read"));
        }
        buf = &mut buf[n..];
        offset = offset
            .checked_add(n as u64)
            .ok_or_else(|| err_k(ErrorKind::InvalidInput, "offset overflow"))?;
    }
    Ok(())
}

/// Renames an open handle (`DELETE`) into `dst_dir` under `dst_name` via
/// `NtSetInformationFile(FileRenameInformationEx)` with `FileRenameInformation` fallback.
///
/// # Errors
/// Fails on invalid single-component `dst_name` or NT/OS rename errors.
pub fn rename_handle_to(f: &File, dir: &File, name: &OsStr, replace: bool) -> io::Result<()> {
    let w = validate_component(name)?;
    let nb = u32::try_from(w.len() * 2).map_err(|_| err_k(ErrorKind::InvalidInput, "long"))?;
    let tot = (offset_of!(FileRenameInfoHead, file_name) + w.len() * 2)
        .max(size_of::<FileRenameInfoHead>());
    let tot_u32 = u32::try_from(tot).map_err(|_| err_k(ErrorKind::InvalidInput, "overflow"))?;
    let mut buf = vec![0usize; tot.div_ceil(size_of::<usize>())];
    let mut iosb: Iosb = [0; 2];
    let head = buf.as_mut_ptr().cast::<FileRenameInfoHead>();
    let h = f.as_raw_handle();
    // SAFETY: `buf` is aligned to `usize` (>= `FileRenameInfoHead`) and holds `tot` bytes.
    let st = unsafe {
        (*head).flags = if replace { 3 } else { 0 }; // REPLACE_IF_EXISTS | POSIX_SEMANTICS
        (*head).root_directory = dir.as_raw_handle();
        (*head).file_name_length = nb;
        let dst = (&raw mut (*head).file_name).cast::<u16>();
        ptr::copy_nonoverlapping(w.as_ptr(), dst, w.len());
        NtSetInformationFile(h, &raw mut iosb, head.cast(), tot_u32, 65)
    };
    if st >= 0 {
        return Ok(());
    }
    let rename_err = |c: i32| {
        if c.cast_unsigned() == 0xC000_0022 {
            io::Error::from_raw_os_error(5)
        } else {
            ntstatus_to_io_error(c)
        }
    };
    let u = st.cast_unsigned();
    if !matches!(u, 0xC000_0002 | 0xC000_0003 | 0xC000_000D | 0xC000_00BB) {
        return Err(rename_err(st));
    }
    // SAFETY: `head` stays valid; set leading `BOOLEAN ReplaceIfExists` for legacy rename.
    let fb = unsafe {
        (*head).flags = u32::from(replace);
        NtSetInformationFile(h, &raw mut iosb, head.cast(), tot_u32, 10)
    };
    if fb >= 0 { Ok(()) } else { Err(rename_err(fb)) }
}

/// Unlinks an open handle (`DELETE`) via `FileDispositionInfoEx` with `FileDispositionInfo` fallback.
///
/// # Errors
/// Returns `DirectoryNotEmpty` or OS errors if disposition cannot be set.
pub fn delete_handle(file: &File) -> io::Result<()> {
    let (h, ex, leg) = (file.as_raw_handle(), 3u32, 1u8); // DELETE | POSIX_SEMANTICS
    let ep = ptr::from_ref(&ex).cast_mut().cast();
    // SAFETY: `file` is valid and `ex` matches `FILE_DISPOSITION_INFO_EX` (`u32` flags).
    if unsafe { SetFileInformationByHandle(h, 21, ep, 4) } != 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !matches!(
        err.raw_os_error().map(i32::cast_unsigned),
        Some(1 | 50 | 87)
    ) {
        return Err(err);
    }
    let lp = ptr::from_ref(&leg).cast_mut().cast();
    // SAFETY: `file` is valid and `leg` matches `FILE_DISPOSITION_INFO` (`BOOLEAN DeleteFile`).
    if unsafe { SetFileInformationByHandle(h, 4, lp, 1) } != 0 {
        return Ok(());
    }
    Err(io::Error::last_os_error())
}

/// Strips a Windows verbatim prefix (`\\?\` or `\\?\UNC\`).
#[must_use]
pub fn strip_verbatim(path: &str) -> String {
    if path
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case(r"\\?\UNC\"))
    {
        format!(r"\\{}", &path[8..])
    } else {
        path.strip_prefix(r"\\?\").unwrap_or(path).to_owned()
    }
}

fn compare_wide_ordinal_ci(a: &[u16], b: &[u16]) -> i32 {
    let (Ok(la), Ok(lb)) = (i32::try_from(a.len()), i32::try_from(b.len())) else {
        return 0;
    };
    // SAFETY: `a` and `b` hold `la` and `lb` valid UTF-16 code units; `CompareStringOrdinal`
    // returns `1` (`CSTR_LESS_THAN`), `2` (`CSTR_EQUAL`), or `3` (`CSTR_GREATER_THAN`).
    unsafe { CompareStringOrdinal(a.as_ptr(), la, b.as_ptr(), lb, 1) }
}

fn cmp_wide_ci_with(
    a: &[u16],
    b: &[u16],
    max_len: usize,
    compare: impl FnOnce(&[u16], &[u16]) -> i32,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if a.is_empty() || b.is_empty() {
        return a.len().cmp(&b.len());
    }
    if a.len() > max_len || b.len() > max_len {
        return a.cmp(b);
    }
    match compare(a, b) {
        1 => Ordering::Less,
        2 => Ordering::Equal,
        3 => Ordering::Greater,
        _ => a.cmp(b),
    }
}

fn eq_wide_ci_with(
    a: &[u16],
    b: &[u16],
    max_len: usize,
    compare: impl FnOnce(&[u16], &[u16]) -> i32,
) -> bool {
    a.len() == b.len() && cmp_wide_ci_with(a, b, max_len, compare).is_eq()
}

pub(crate) fn eq_wide_ci(a: &[u16], b: &[u16]) -> bool {
    let limit = usize::try_from(i32::MAX).unwrap_or(usize::MAX);
    eq_wide_ci_with(a, b, limit, compare_wide_ordinal_ci)
}
fn eq_wide_ci_checked(a: &[u16], b: &[u16], chk: Step<'_>) -> io::Result<bool> {
    if a.len() == b.len() && !a.is_empty() && i32::try_from(a.len()).is_ok() {
        chk()?;
    }
    Ok(eq_wide_ci(a, b))
}

fn norm_sep_wide(path: &Path) -> Vec<u16> {
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    if raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\") {
        if raw.contains(&u16::from(b'/')) {
            return raw;
        }
        if raw.len() >= 8 && eq_ascii_w(&raw[..8], br"\\?\UNC\") {
            return [&[92u16, 92][..], &raw[8..]].concat();
        }
        return raw[4..].to_vec();
    }
    let mut out = raw;
    for u in &mut out {
        if *u == u16::from(b'/') {
            *u = u16::from(b'\\');
        }
    }
    out
}

fn is_drive_prefix(s: &[u16]) -> bool {
    s.len() >= 2
        && u8::try_from(s[0]).is_ok_and(|c| c.is_ascii_alphabetic())
        && s[1] == u16::from(b':')
}

fn trim_norm_wide(s: &[u16]) -> &[u16] {
    let sep = u16::from(b'\\');
    let mut end = s.len();
    while end > 0 && s[end - 1] == sep {
        end -= 1;
    }
    let t = &s[..end];
    if t.is_empty() && s.first() == Some(&sep) {
        return &s[..1];
    }
    let drv = t.len() == 2 && is_drive_prefix(t);
    if drv && s.len() > 2 { &s[..3] } else { t }
}

/// Case-insensitive, separator- and verbatim-normalized path equality over native UTF-16 units.
#[must_use]
pub fn path_eq_ci(a: &Path, b: &Path) -> bool {
    let (na, nb) = (norm_sep_wide(a), norm_sep_wide(b));
    eq_wide_ci(trim_norm_wide(&na), trim_norm_wide(&nb))
}

fn has_dot_segment(s: &[u16]) -> bool {
    let (sep, dot) = (u16::from(b'\\'), u16::from(b'.'));
    let tail = if is_drive_prefix(s) { &s[2..] } else { s };
    tail.split(|&u| u == sep)
        .any(|seg| seg == [dot] || seg == [dot, dot])
}

/// Lexical-only case-insensitive, component-boundary prefix check over native UTF-16 units;
/// rejects `.` and `..` segments. For filesystem containment, use [`pin_within_dir_handle`].
#[must_use]
pub fn strip_prefix_ci(path: &Path, root: &Path) -> Option<PathBuf> {
    let sep = u16::from(b'\\');
    let (p_raw, r_raw) = (norm_sep_wide(path), norm_sep_wide(root));
    if has_dot_segment(&p_raw) || has_dot_segment(&r_raw) {
        return None;
    }
    let (p, r) = (trim_norm_wide(&p_raw), trim_norm_wide(&r_raw));
    if r.is_empty() || p.len() < r.len() || !eq_wide_ci(&p[..r.len()], r) {
        return None;
    }
    if r == [sep] && p.starts_with(&[sep, sep]) {
        return None;
    }
    let trim_lead = |mut s: &[u16]| {
        while let Some(rest) = s.strip_prefix(&[sep]) {
            s = rest;
        }
        PathBuf::from(OsString::from_wide(s))
    };
    let tail = &p[r.len()..];
    if tail.is_empty() {
        Some(PathBuf::new())
    } else if r.last() == Some(&sep) {
        Some(trim_lead(tail))
    } else if r.last() == Some(&u16::from(b':')) {
        None
    } else {
        tail.strip_prefix(&[sep]).map(trim_lead)
    }
}

/// Lexical-only prefix predicate backed by [`strip_prefix_ci`]; rejects `.` and `..` segments.
/// For filesystem containment, use [`pin_within_dir_handle`].
#[must_use]
pub fn path_starts_with_ci(path: &Path, root: &Path) -> bool {
    strip_prefix_ci(path, root).is_some()
}

/// Reports whether a path component is a Windows reserved DOS device name or ends with `.`/`' '`.
#[must_use]
pub fn is_reserved_device_name(name: &str) -> bool {
    if name.is_empty() || name.ends_with(['.', ' ']) {
        return true;
    }
    let s = name.split('.').next().unwrap_or("").trim_end_matches(' ');
    if ["con", "prn", "aux", "nul", "conin$", "conout$"]
        .iter()
        .any(|k| s.eq_ignore_ascii_case(k))
    {
        return true;
    }
    if s.len() >= 4 && s.is_char_boundary(3) {
        let mut chars = s[3..].chars();
        if let (Some(ch), None) = (chars.next(), chars.next()) {
            let sup = matches!(ch, '\u{00B9}' | '\u{00B2}' | '\u{00B3}');
            if s[..3].eq_ignore_ascii_case("com") {
                return matches!(ch, '1'..='9') || sup;
            }
            if s[..3].eq_ignore_ascii_case("lpt") {
                return ch.is_ascii_digit() || sup;
            }
        }
    }
    false
}

/// Validates Windows path components before path normalization.
pub fn check_plain_path_components(path: &Path) -> io::Result<()> {
    check_local_path_windows(path, false, false)
}

pub(crate) fn check_local_path_windows(p: &Path, abs: bool, fixed: bool) -> io::Result<()> {
    use std::path::{Component as C, Prefix as P};
    let bad = |s: &'static str| io::Error::new(ErrorKind::InvalidInput, s);
    let m = "expected a local Windows path, not a URL";
    let raw = p.to_string_lossy();
    if raw.as_bytes().first().is_some_and(u8::is_ascii_alphabetic) && raw.get(1..4) == Some("://") {
        return Err(bad(
            "Windows drive path has a doubled separator after the drive letter",
        ));
    }
    if raw.contains("://") {
        return Err(bad(m));
    }
    let (mut comps, mut drive, mut verb) = (p.components(), None, false);
    let rest_start = match comps.next() {
        Some(C::Prefix(pr)) => {
            match pr.kind() {
                P::Disk(d) => drive = Some(d),
                P::VerbatimDisk(d) => (drive = Some(d), verb = true).0,
                P::UNC(..) | P::VerbatimUNC(..) => {
                    return Err(bad("Windows UNC network path is not allowed"));
                }
                P::DeviceNS(_) | P::Verbatim(_) => {
                    return Err(bad("Windows device or volume path is not allowed"));
                }
            }
            if !matches!(comps.next(), Some(C::RootDir)) {
                return Err(bad("Windows drive-relative path is not allowed"));
            }
            None
        }
        other => {
            if matches!(raw.as_bytes(), [b'/' | b'\\', b'/' | b'\\', ..]) {
                return Err(bad("Windows UNC network path is not allowed"));
            }
            if abs {
                return Err(bad("path must be an absolute local Windows drive path"));
            }
            other
        }
    };
    for comp in rest_start.into_iter().chain(comps) {
        let why = match comp {
            C::CurDir | C::ParentDir if verb => "Windows verbatim path contains relative segment",
            C::Normal(seg) => match seg.to_string_lossy().as_ref() {
                s if s.split_once(':').is_some_and(|(h, _)| h.contains('@')) => return Err(bad(m)),
                s if s.bytes().any(|b| b < 0x20 || b"<>|?*\"".contains(&b)) => {
                    "Windows path component contains an invalid character"
                }
                s if s.contains(':') => "Windows path component contains a colon",
                s if s.ends_with(['.', ' ']) => "Windows path component ends with a dot or space",
                s if is_reserved_device_name(s) => "Windows path contains a reserved device name",
                _ => continue,
            },
            _ => continue,
        };
        return Err(bad(why));
    }
    if fixed && let Some(d) = drive {
        ensure_fixed_local_drive_letter(d)?;
    }
    Ok(())
}

fn open_proc_query(pid: u32) -> io::Result<OwnedHandle> {
    // SAFETY: `OpenProcess` returns null or an owned handle with `PROCESS_QUERY_LIMITED_INFORMATION`.
    let raw = unsafe { OpenProcess(0x1000, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a fresh non-null process handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// Returns the full Win32 executable image path for process `pid`.
///
/// # Errors
/// Returns an OS error if `pid` cannot be opened or `QueryFullProcessImageNameW` fails.
pub fn process_image_path(pid: u32) -> io::Result<PathBuf> {
    let proc = open_proc_query(pid)?;
    let (h, mut cap) = (proc.as_raw_handle(), 1024usize);
    for _ in 0..4 {
        let mut buf = vec![0u16; cap];
        let mut len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        // SAFETY: `h` has query access and `buf` holds `len` u16 elements.
        if unsafe { QueryFullProcessImageNameW(h, 0, buf.as_mut_ptr(), &raw mut len) } != 0 {
            let n = usize::try_from(len).unwrap_or(0).min(buf.len());
            return Ok(PathBuf::from(OsString::from_wide(&buf[..n])));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(122) {
            cap = cap.saturating_mul(2);
            continue;
        }
        return Err(err);
    }
    Err(io::Error::other("process image path grew"))
}

/// Queries the server PID of a local Windows named pipe (`\\.\pipe\...`).
#[must_use]
pub fn named_pipe_server_pid(pipe: &Path) -> Option<u32> {
    let t = pipe.to_str().filter(|t| {
        t.len() > 9
            && t.get(..9)
                .is_some_and(|p| p.eq_ignore_ascii_case(r"\\.\pipe\"))
            && !t.contains('\0')
    })?;
    let w: Vec<u16> = OsStr::new(t).encode_wide().chain(Some(0)).collect();
    let mut pid = 0u32;
    // SAFETY: `w` is NUL-terminated UTF-16; `FILE_READ_ATTRIBUTES` + identification SQOS.
    let ok = unsafe {
        let r = CreateFileW(w.as_ptr(), 0x80, 0, ptr::null(), 3, 0x0011_0000, null_mut());
        if r == INVALID_H {
            return None;
        }
        let h = OwnedHandle::from_raw_handle(r);
        GetNamedPipeServerProcessId(h.as_raw_handle(), &raw mut pid)
    };
    (ok != 0 && pid > 0).then_some(pid)
}

/// Canonicalizes `path`, or canonicalizes its deepest existing ancestor and re-appends the tail.
#[must_use]
pub fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    if let Ok(canon) = std::fs::canonicalize(&abs) {
        return canon;
    }
    let mut tail = Vec::new();
    let mut current = abs.as_path();
    while let Some(name) = current.file_name() {
        tail.push(name.to_os_string());
        let Some(parent) = current.parent() else {
            break;
        };
        if !parent.as_os_str().is_empty()
            && let Ok(mut base) = std::fs::canonicalize(parent)
        {
            for part in tail.into_iter().rev() {
                base.push(part);
            }
            return base;
        }
        current = parent;
    }
    abs
}

/// Visits direct child entries of open directory handle `dir` (excluding `.` and `..`),
/// yielding `(name, file_attributes)` until `visit` returns `false`.
///
/// # Errors
/// Fails if querying directory entries on `dir` via `FileFullDirectoryRestartInfo` fails.
pub fn visit_dir_entries(
    dir: &File,
    mut visit: impl FnMut(OsString, u32) -> bool,
) -> io::Result<()> {
    let (head, entry_min, align) = (
        offset_of!(FileFullDirInfo, file_name),
        size_of::<FileFullDirInfo>(),
        align_of::<FileFullDirInfo>().max(8),
    );
    let (h, mut buf, mut class) = (dir.as_raw_handle(), vec![0u64; 512], 15i32);
    loop {
        let bytes = buf.len() * size_of::<u64>();
        let cap = u32::try_from(bytes).unwrap_or(u32::MAX);
        // SAFETY: `dir` is valid; `buf` is 8-byte aligned and writable for `cap` bytes.
        if unsafe { GetFileInformationByHandleEx(h, class, buf.as_mut_ptr().cast(), cap) } == 0 {
            let err = io::Error::last_os_error();
            match err.raw_os_error().map(i32::cast_unsigned) {
                Some(2 | 18) => return Ok(()),
                Some(122 | 234) if buf.len() < 65_536 => {
                    buf.resize(buf.len().saturating_mul(2), 0);
                    continue;
                }
                _ => return Err(err),
            }
        }
        class = 14;
        let mut off = 0usize;
        loop {
            if off.saturating_add(entry_min) > bytes || !off.is_multiple_of(align) {
                return Err(io::Error::other("invalid directory entry alignment"));
            }
            // SAFETY: `off` is 8-byte aligned and `off + size_of::<FileFullDirInfo>() <= bytes`.
            let (next, attrs, nlen) = unsafe {
                let e = &*buf.as_ptr().add(off / 8).cast::<FileFullDirInfo>();
                (
                    usize::try_from(e.next_entry_offset).unwrap_or(usize::MAX),
                    e.file_attributes,
                    usize::try_from(e.file_name_length).unwrap_or(usize::MAX),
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
            if wide != [u16::from(b'.')]
                && wide != [u16::from(b'.'), u16::from(b'.')]
                && !visit(OsString::from_wide(wide), attrs)
            {
                return Ok(());
            }
            if next == 0 {
                break;
            }
            off = off
                .checked_add(next)
                .filter(|&n| n > off && n < bytes)
                .ok_or_else(|| io::Error::other("invalid directory entry offset"))?;
        }
    }
}

/// Reports whether open directory handle `dir` contains zero child entries (excluding `.` and `..`).
///
/// # Errors
/// Fails if querying directory entries on `dir` via `FileFullDirectoryRestartInfo` fails.
pub fn dir_is_empty(dir: &File) -> io::Result<bool> {
    let mut empty = true;
    visit_dir_entries(dir, |_, _| {
        empty = false;
        false
    })?;
    Ok(empty)
}

/// Case-insensitive, separator- and verbatim-normalized total ordering over native UTF-16 units.
///
/// Consistent with [`path_eq_ci`]: `path_cmp_ci(a, b) == Ordering::Equal` iff `path_eq_ci(a, b)`.
#[must_use]
pub fn path_cmp_ci(a: &Path, b: &Path) -> std::cmp::Ordering {
    let (na, nb) = (norm_sep_wide(a), norm_sep_wide(b));
    cmp_wide_ci(trim_norm_wide(&na), trim_norm_wide(&nb))
}

fn cmp_wide_ci(a: &[u16], b: &[u16]) -> std::cmp::Ordering {
    let limit = usize::try_from(i32::MAX).unwrap_or(usize::MAX);
    cmp_wide_ci_with(a, b, limit, compare_wide_ordinal_ci)
}

/// Returns whether a Win32 `GetDriveTypeW` value is `DRIVE_FIXED` or `DRIVE_RAMDISK`.
#[must_use]
pub const fn is_fixed_local_drive_type(drive_type: u32) -> bool {
    matches!(drive_type, DRIVE_FIXED | DRIVE_RAMDISK)
}

/// Checks `drive` via `GetDriveTypeW` and rejects removable, remote, unmounted, or non-disk drives.
///
/// # Errors
/// Returns `InvalidInput` for a non-ASCII drive letter or `PermissionDenied` when `GetDriveTypeW`
/// does not report `DRIVE_FIXED` or `DRIVE_RAMDISK`.
pub fn ensure_fixed_local_drive_letter(drive: u8) -> io::Result<()> {
    if !drive.is_ascii_alphabetic() {
        return Err(err_k(ErrorKind::InvalidInput, "invalid drive letter"));
    }
    let root = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
    // SAFETY: `root` is a NUL-terminated UTF-16 drive root path.
    let kind = unsafe { GetDriveTypeW(root.as_ptr()) };
    if is_fixed_local_drive_type(kind) {
        Ok(())
    } else {
        Err(err_k(
            ErrorKind::PermissionDenied,
            "non-removable local drive required",
        ))
    }
}

/// Result of inspecting a Windows reparse point handle without traversing it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReparseTarget {
    /// Entry is not a redirecting reparse point.
    None,
    /// Relative symlink target resolved against the parent directory.
    Relative(PathBuf),
    /// Absolute local-drive target parsed from a symlink or mount-point substitute name.
    Absolute(PathBuf),
    /// Non-local, volume-GUID, device, or unrecognized name-surrogate reparse target.
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum WalkStep {
    Root,
    Parent,
    Name(OsString),
}

const FSCTL_GET_REPARSE_POINT: u32 = 0x0009_00A8;
const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;
const REPARSE_TAG_NAME_SURROGATE: u32 = 0x2000_0000;
const SYMLINK_FLAG_RELATIVE: u32 = 0x0000_0001;
const MAX_REPARSE_BUFFER_LEN: usize = 16 * 1024;
const MAX_REPARSE_HOPS: usize = 32;

fn is_ascii_drive_root_prefix(units: &[u16]) -> bool {
    units.len() >= 3
        && u8::try_from(units[0]).is_ok_and(|c| c.is_ascii_alphabetic())
        && units[1] == u16::from(b':')
        && is_sep(units[2])
}

fn parse_nt_substitute_name(units: &[u16]) -> ReparseTarget {
    if units.is_empty() || units.contains(&0) {
        return ReparseTarget::Unsupported;
    }
    let stripped = if (units.len() >= 4 && eq_ascii_w(&units[..4], br"\??\"))
        || (units.len() >= 4 && eq_ascii_w(&units[..4], br"\\?\"))
    {
        &units[4..]
    } else {
        units
    };
    if is_ascii_drive_root_prefix(stripped) {
        ReparseTarget::Absolute(PathBuf::from(OsString::from_wide(stripped)))
    } else if stripped.len() == 2
        && u8::try_from(stripped[0]).is_ok_and(|c| c.is_ascii_alphabetic())
        && stripped[1] == u16::from(b':')
    {
        let root = [stripped[0], u16::from(b':'), u16::from(b'\\')];
        ReparseTarget::Absolute(PathBuf::from(OsString::from_wide(&root)))
    } else {
        ReparseTarget::Unsupported
    }
}

fn extract_reparse_wide(
    data: &[u8],
    base: usize,
    offset: u16,
    length: u16,
) -> io::Result<Vec<u16>> {
    let bad = || err_k(ErrorKind::InvalidData, "malformed reparse buffer");
    if !usize::from(length).is_multiple_of(2) {
        return Err(bad());
    }
    let start = base.checked_add(usize::from(offset)).ok_or_else(bad)?;
    let end = start.checked_add(usize::from(length)).ok_or_else(bad)?;
    let slice = data.get(start..end).ok_or_else(bad)?;
    Ok(slice
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&b| u16::from_le_bytes(b))
        .collect())
}

/// Parses a raw Win32 `REPARSE_DATA_BUFFER` into a [`ReparseTarget`].
///
/// # Errors
/// Returns `InvalidData` when the buffer header or embedded target offsets are truncated or invalid.
pub fn parse_reparse_data_buffer(buf: &[u8]) -> io::Result<ReparseTarget> {
    let bad = || err_k(ErrorKind::InvalidData, "malformed reparse buffer");
    if buf.len() < 8 {
        return Err(bad());
    }
    let tag = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let data_len = usize::from(u16::from_le_bytes([buf[4], buf[5]]));
    let end = 8usize.checked_add(data_len).ok_or_else(bad)?;
    let data = buf.get(..end).ok_or_else(bad)?;
    if tag == IO_REPARSE_TAG_SYMLINK {
        if data.len() < 20 {
            return Err(bad());
        }
        let sub_off = u16::from_le_bytes([data[8], data[9]]);
        let sub_len = u16::from_le_bytes([data[10], data[11]]);
        let flags = u32::from_le_bytes([data[16], data[17], data[18], data[19]]);
        let units = extract_reparse_wide(data, 20, sub_off, sub_len)?;
        if (flags & SYMLINK_FLAG_RELATIVE) != 0 {
            if units.is_empty() || units.contains(&0) {
                return Ok(ReparseTarget::Unsupported);
            }
            return Ok(ReparseTarget::Relative(PathBuf::from(OsString::from_wide(
                &units,
            ))));
        }
        Ok(parse_nt_substitute_name(&units))
    } else if tag == IO_REPARSE_TAG_MOUNT_POINT {
        if data.len() < 16 {
            return Err(bad());
        }
        let sub_off = u16::from_le_bytes([data[8], data[9]]);
        let sub_len = u16::from_le_bytes([data[10], data[11]]);
        let units = extract_reparse_wide(data, 16, sub_off, sub_len)?;
        Ok(parse_nt_substitute_name(&units))
    } else if (tag & REPARSE_TAG_NAME_SURROGATE) != 0 {
        Ok(ReparseTarget::Unsupported)
    } else {
        Ok(ReparseTarget::None)
    }
}

fn read_reparse_target(file: &File) -> io::Result<ReparseTarget> {
    if !file_identity(file)?.is_reparse_point() {
        return Ok(ReparseTarget::None);
    }
    let mut buf = vec![0u8; MAX_REPARSE_BUFFER_LEN];
    let mut returned = 0u32;
    let buf_len = u32::try_from(buf.len()).unwrap_or(0);
    // SAFETY: `file` owns a valid handle and `buf` holds `buf_len` writable bytes for `FSCTL_GET_REPARSE_POINT`.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_GET_REPARSE_POINT,
            ptr::null(),
            0,
            buf.as_mut_ptr().cast(),
            buf_len,
            &raw mut returned,
            null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let used = usize::try_from(returned).unwrap_or(0).min(buf.len());
    parse_reparse_data_buffer(&buf[..used])
}

fn split_verbatim_drive_steps(raw: &[u16]) -> io::Result<(u8, Vec<WalkStep>)> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    if raw.is_empty() || raw.contains(&0) {
        return Err(inv("empty or NUL path"));
    }
    if raw.contains(&u16::from(b'/')) {
        return Err(inv("forward slash in verbatim path"));
    }
    if !is_ascii_drive_root_prefix(raw) || raw[2] != u16::from(b'\\') {
        return Err(inv("path must be on a local drive"));
    }
    let drive = u8::try_from(raw[0]).map_err(|_| inv("invalid drive letter"))?;
    let mut steps = Vec::new();
    for seg in raw[3..]
        .split(|&u| u == u16::from(b'\\'))
        .filter(|s| !s.is_empty())
    {
        if seg == [u16::from(b'.')]
            || seg == [u16::from(b'.'), u16::from(b'.')]
            || seg.contains(&u16::from(b':'))
        {
            return Err(inv("invalid verbatim path component"));
        }
        steps.push(WalkStep::Name(OsString::from_wide(seg)));
    }
    Ok((drive, steps))
}

const LCMAP_UPPERCASE: u32 = 0x0000_0200;

/// Folds UTF-16 code units with Windows ordinal 1:1 uppercase mapping.
///
/// ASCII letters fold directly, non-surrogate BMP code units fold through
/// `LCMapStringEx(LOCALE_NAME_INVARIANT, LCMAP_UPPERCASE)`, and UTF-16 surrogates remain
/// unchanged so lone surrogates stay lossless.
#[must_use]
pub fn fold_utf16_ordinal(units: &[u16]) -> Vec<u16> {
    const INVARIANT: [u16; 1] = [0];
    let mut folded = Vec::with_capacity(units.len());
    for &u in units {
        if u < 0x80 {
            folded.push(if (0x61..=0x7A).contains(&u) {
                u - 32
            } else {
                u
            });
        } else if (0xD800..=0xDFFF).contains(&u) {
            folded.push(u);
        } else {
            let mut out = 0u16;
            // SAFETY: `INVARIANT` is NUL-terminated; `&raw const u` and `&raw mut out` each point
            // to one valid `u16` code unit for `LCMapStringEx`.
            let n = unsafe {
                LCMapStringEx(
                    INVARIANT.as_ptr(),
                    LCMAP_UPPERCASE,
                    &raw const u,
                    1,
                    &raw mut out,
                    1,
                    null_mut(),
                    null_mut(),
                    0,
                )
            };
            folded.push(if n == 1 { out } else { u });
        }
    }
    folded
}

fn full_win32_path_wide(raw: &[u16]) -> io::Result<Vec<u16>> {
    let mut input = Vec::with_capacity(raw.len() + 1);
    input.extend_from_slice(raw);
    input.push(0);
    let mut buf = vec![0u16; input.len().max(260)];
    loop {
        let cap = u32::try_from(buf.len())
            .map_err(|_| err_k(ErrorKind::InvalidInput, "path too long"))?;
        // SAFETY: `input` is NUL-terminated UTF-16 and `buf` holds `cap` writable `u16` units.
        let n = unsafe { GetFullPathNameW(input.as_ptr(), cap, buf.as_mut_ptr(), null_mut()) };
        if n == 0 {
            return Err(io::Error::last_os_error());
        }
        let len = usize::try_from(n).unwrap_or(0);
        if len < buf.len() {
            buf.truncate(len);
            return Ok(buf);
        }
        buf.resize(len + 1, 0);
    }
}

/// Queries the Windows 8.3 short path form for an existing local path, stripping `\\?\`.
pub(crate) fn short_path_name(path: &Path) -> Option<PathBuf> {
    let mut input: Vec<u16> = path.as_os_str().encode_wide().collect();
    if input.is_empty() || input.contains(&0) {
        return None;
    }
    input.push(0);
    let mut buf = vec![0u16; input.len().max(260)];
    for _ in 0..4 {
        let cap = u32::try_from(buf.len()).ok()?;
        // SAFETY: `input` is NUL-terminated UTF-16 and `buf` holds `cap` writable `u16` units.
        let n = unsafe { GetShortPathNameW(input.as_ptr(), buf.as_mut_ptr(), cap) };
        let len = usize::try_from(n).ok().filter(|&l| l > 0)?;
        if len < buf.len() {
            buf.truncate(len);
            let s = String::from_utf16(&buf).ok()?;
            return Some(PathBuf::from(strip_verbatim(&s)));
        }
        buf.resize(len + 1, 0);
    }
    None
}

fn split_local_drive_steps(path: &Path) -> io::Result<(u8, Vec<WalkStep>, bool)> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    if raw.is_empty() || raw.contains(&0) {
        return Err(inv("empty or NUL path"));
    }
    if raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\") {
        let want_dir = raw.last() == Some(&u16::from(b'\\'));
        let (drive, steps) = split_verbatim_drive_steps(&raw[4..])?;
        return Ok((drive, steps, want_dir));
    }
    if !is_ascii_drive_root_prefix(&raw) {
        return Err(inv("path must be on a local drive"));
    }
    let normalized = full_win32_path_wide(&raw)?;
    let want_dir = normalized.last() == Some(&u16::from(b'\\'));
    let (drive, steps) = split_verbatim_drive_steps(&normalized)?;
    Ok((drive, steps, want_dir))
}

fn parse_relative_reparse_steps(target: &Path) -> io::Result<Vec<WalkStep>> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    let raw: Vec<u16> = target.as_os_str().encode_wide().collect();
    if raw.is_empty() || raw.contains(&0) {
        return Err(inv("empty relative reparse target"));
    }
    if raw.contains(&u16::from(b'/')) {
        return Err(inv("forward slash in relative reparse target"));
    }
    if (raw.len() >= 2 && raw[0] == u16::from(b'\\') && raw[1] == u16::from(b'\\'))
        || (raw.len() >= 2
            && u8::try_from(raw[0]).is_ok_and(|c| c.is_ascii_alphabetic())
            && raw[1] == u16::from(b':'))
    {
        return Err(inv("unexpected prefix in relative reparse target"));
    }
    let mut steps = Vec::new();
    let tail = if raw[0] == u16::from(b'\\') {
        steps.push(WalkStep::Root);
        &raw[1..]
    } else {
        &raw[..]
    };
    for seg in tail
        .split(|&u| u == u16::from(b'\\'))
        .filter(|s| !s.is_empty())
    {
        if seg == [u16::from(b'.')] {
            continue;
        }
        if seg == [u16::from(b'.'), u16::from(b'.')] {
            steps.push(WalkStep::Parent);
            continue;
        }
        if seg.contains(&u16::from(b':')) {
            return Err(inv("invalid relative reparse component"));
        }
        steps.push(WalkStep::Name(OsString::from_wide(seg)));
    }
    Ok(steps)
}

fn open_child_reparse_inspect(dir: &File, name: &OsStr) -> io::Result<File> {
    let inv = |m| err_k(ErrorKind::InvalidInput, m);
    let mut w: Vec<u16> = name.encode_wide().collect();
    if w.is_empty()
        || w.len() * 2 > usize::from(u16::MAX) - 2
        || w == [u16::from(b'.')]
        || w == [u16::from(b'.'), u16::from(b'.')]
        || w.iter().any(|&u| matches!(u, 0 | 0x2F | 0x3A | 0x5C))
    {
        return Err(inv("invalid path component"));
    }
    let n = u16::try_from(w.len() * 2).map_err(|_| inv("name long"))?;
    let mut us = UnicodeString {
        length: n,
        maximum_length: n,
        buffer: w.as_mut_ptr(),
    };
    let mut oa = ObjectAttributes {
        length: u32::try_from(size_of::<ObjectAttributes>()).unwrap_or(0),
        root_directory: dir.as_raw_handle(),
        object_name: &raw mut us,
        attributes: OBJ_CASE_INSENSITIVE,
        security_descriptor: null_mut(),
        security_quality_of_service: null_mut(),
    };
    let (mut iosb, mut h, n0): (Iosb, H, H) = ([0; 2], null_mut(), null_mut());
    let acc = FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let opt = 0x0020_0000 | 0x20; // FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT
    // SAFETY: `dir`, `oa`, and `us` remain valid across the `NtCreateFile` call.
    let st = unsafe {
        NtCreateFile(
            &raw mut h,
            acc,
            &raw mut oa,
            &raw mut iosb,
            null_mut(),
            0x80,
            SHARE_ALL,
            ChildDisposition::OpenExisting as u32,
            opt,
            n0,
            0,
        )
    };
    if st < 0 {
        return Err(ntstatus_to_io_error(st));
    }
    if h.is_null() || h == INVALID_H {
        return Err(io::Error::other("NtCreateFile returned invalid handle"));
    }
    // SAFETY: `NtCreateFile` succeeded and returned an owned handle.
    Ok(unsafe { File::from_raw_handle(h) })
}

/// Walks `path` component by component without following reparse points, verifying that every
/// encountered symlink or mount point stays on drives accepted by `is_local_drive`, and returns
/// the opened handle to the final entry.
///
/// # Errors
/// Returns `InvalidInput` when any component or reparse target leaves accepted local drives or
/// exceeds the hop bound, `NotFound` or `NotADirectory` when traversal cannot continue, or the
/// underlying OS error.
pub fn resolve_local_reparse_handle_with(
    path: &Path,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> io::Result<File> {
    use std::collections::VecDeque;

    let (drive, initial_steps, want_dir) = split_local_drive_steps(path)?;
    if !is_local_drive(drive) {
        return Err(err_k(
            ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    }
    let root_w = [u16::from(drive), u16::from(b':'), u16::from(b'\\'), 0];
    let mut stack = vec![open_root_no_follow(
        &root_w,
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        SHARE_ALL,
        NOOP,
    )?];
    let mut pending: VecDeque<WalkStep> = initial_steps.into();
    let mut hops = 0usize;
    while let Some(step) = pending.pop_front() {
        match step {
            WalkStep::Root => stack.truncate(1),
            WalkStep::Parent => {
                if stack.len() > 1 {
                    stack.pop();
                }
            }
            WalkStep::Name(name) => {
                let cur = stack.last().ok_or_else(|| io::Error::other("no root"))?;
                let child = open_child_reparse_inspect(cur, &name)?;
                match read_reparse_target(&child)? {
                    ReparseTarget::None => {
                        if pending.is_empty() {
                            if want_dir && !file_identity(&child)?.is_dir() {
                                return Err(io::Error::from(ErrorKind::NotADirectory));
                            }
                            return Ok(child);
                        }
                        if !file_identity(&child)?.is_dir() {
                            return Err(io::Error::from(ErrorKind::NotADirectory));
                        }
                        stack.push(child);
                    }
                    ReparseTarget::Unsupported => {
                        return Err(err_k(
                            ErrorKind::InvalidInput,
                            "reparse target must be on a local drive",
                        ));
                    }
                    ReparseTarget::Relative(rel) => {
                        hops += 1;
                        if hops > MAX_REPARSE_HOPS {
                            return Err(err_k(ErrorKind::InvalidInput, "too many reparse hops"));
                        }
                        for next in parse_relative_reparse_steps(&rel)?.into_iter().rev() {
                            pending.push_front(next);
                        }
                    }
                    ReparseTarget::Absolute(abs) => {
                        hops += 1;
                        if hops > MAX_REPARSE_HOPS {
                            return Err(err_k(ErrorKind::InvalidInput, "too many reparse hops"));
                        }
                        let raw_abs: Vec<u16> = abs.as_os_str().encode_wide().collect();
                        let (next_drive, next_steps) = split_verbatim_drive_steps(&raw_abs)?;
                        if !is_local_drive(next_drive) {
                            return Err(err_k(
                                ErrorKind::InvalidInput,
                                "reparse target must be on a local drive",
                            ));
                        }
                        let next_root =
                            [u16::from(next_drive), u16::from(b':'), u16::from(b'\\'), 0];
                        stack.clear();
                        stack.push(open_root_no_follow(
                            &next_root,
                            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                            SHARE_ALL,
                            NOOP,
                        )?);
                        for next in next_steps.into_iter().rev() {
                            pending.push_front(next);
                        }
                    }
                }
            }
        }
    }
    stack.pop().ok_or_else(|| io::Error::other("no root"))
}

/// Walks `path` component by component without following reparse points and verifies that every
/// encountered symlink or mount point stays on drives accepted by `is_local_drive`.
///
/// # Errors
/// Returns `InvalidInput` when any component or reparse target leaves accepted local drives or
/// exceeds the hop bound, `NotFound` or `NotADirectory` when traversal cannot continue, or the
/// underlying OS error.
pub fn verify_local_reparse_chain_with(
    path: &Path,
    is_local_drive: &mut dyn FnMut(u8) -> bool,
) -> io::Result<()> {
    resolve_local_reparse_handle_with(path, is_local_drive).map(|_| ())
}

#[doc(hidden)]
pub fn create_ntfs_junction(junction: &Path, target: &Path) -> io::Result<()> {
    std::fs::create_dir(junction)?;
    let print = strip_verbatim(&target.canonicalize()?.to_string_lossy());
    let (sw, pw): (Vec<u16>, Vec<u16>) = (
        OsStr::new(&format!(r"\??\{print}")).encode_wide().collect(),
        OsStr::new(&print).encode_wide().collect(),
    );
    let long = || err_k(ErrorKind::InvalidInput, "junction path too long");
    let sb = u16::try_from(sw.len() * 2).map_err(|_| long())?;
    let pb = u16::try_from(pw.len() * 2).map_err(|_| long())?;
    let dlen = 12u16
        .checked_add(sb)
        .and_then(|v| v.checked_add(pb))
        .ok_or_else(long)?;
    let mut buf = Vec::with_capacity(8 + usize::from(dlen));
    buf.extend_from_slice(&0xA000_0003u32.to_le_bytes());
    for w in [dlen, 0, 0, sb, sb + 2, pb] {
        buf.extend_from_slice(&w.to_le_bytes());
    }
    for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
        buf.extend_from_slice(&u.to_le_bytes());
    }
    let jw: Vec<u16> = junction.as_os_str().encode_wide().chain(Some(0)).collect();
    let (len, mut ret, n0) = (
        u32::try_from(buf.len()).map_err(|_| long())?,
        0u32,
        null_mut(),
    );
    // SAFETY: `jw` is NUL-terminated UTF-16; `FSCTL_SET_REPARSE_POINT` receives valid `buf`.
    unsafe {
        let raw = CreateFileW(
            jw.as_ptr(),
            0x4000_0000,
            SHARE_ALL,
            ptr::null(),
            3,
            0x0220_0000,
            n0,
        );
        if raw == INVALID_H {
            return Err(io::Error::last_os_error());
        }
        let h = OwnedHandle::from_raw_handle(raw);
        let ok = DeviceIoControl(
            h.as_raw_handle(),
            0x0009_00A4,
            buf.as_ptr(),
            len,
            n0,
            0,
            &raw mut ret,
            n0,
        );
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use std::fs::OpenOptions;
    use std::io::{Read as _, Seek as _, SeekFrom};
    use std::os::windows::fs::OpenOptionsExt as _;

    use super::*;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn LocalFree(mem: H) -> H;
        fn GetCurrentProcess() -> H;
        fn GetProcessMitigationPolicy(h: H, policy: i32, buf: *mut c_void, len: usize) -> i32;
        fn SetProcessMitigationPolicy(policy: i32, buf: *const c_void, len: usize) -> i32;
    }

    const PROCESS_REDIRECTION_TRUST_POLICY: i32 = 16;
    const ERROR_UNTRUSTED_MOUNT_POINT: i32 = 448;

    pub(crate) fn redirection_trust_enforced() -> bool {
        let mut flags = 0u32;
        // SAFETY: `GetCurrentProcess` returns the current pseudo-handle; `flags` is 4 bytes.
        let ok = unsafe {
            GetProcessMitigationPolicy(
                GetCurrentProcess(),
                PROCESS_REDIRECTION_TRUST_POLICY,
                (&raw mut flags).cast(),
                size_of::<u32>(),
            )
        };
        ok != 0 && (flags & 1) != 0
    }

    pub(crate) fn junction_follow_blocked_by_redirection_trust(junc: &Path) -> bool {
        redirection_trust_enforced()
            && std::fs::canonicalize(junc)
                .is_err_and(|e| e.raw_os_error() == Some(ERROR_UNTRUSTED_MOUNT_POINT))
    }
    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            s: *const u16,
            r: u32,
            sd: *mut H,
            n: *mut u32,
        ) -> i32;
        fn SetKernelObjectSecurity(h: H, info: u32, sd: H) -> i32;
    }

    pub(crate) use super::create_ntfs_junction;

    fn assert_denied<T: std::fmt::Debug>(res: io::Result<T>) {
        assert_eq!(res.unwrap_err().kind(), ErrorKind::PermissionDenied);
    }

    #[test]
    fn ntfs_junction_walk_rejects_intermediate_and_leaf_reparse_points() {
        let (dir, outside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let secret = outside.path().join("target.txt");
        std::fs::write(&secret, b"outside").unwrap();
        let junc = dir.path().join("linkdir");
        create_ntfs_junction(&junc, outside.path()).unwrap();
        let (through, r, s) = (junc.join("target.txt"), FILE_GENERIC_READ, SHARE_ALL);
        assert_denied(open_dir_walk_no_follow(&junc));
        assert_denied(open_file_walk_no_follow(&junc, r, s));
        assert_denied(open_file_walk_no_follow(&through, r, s));
        assert_denied(open_parent_and_leaf_no_follow(&through));
        assert_denied(open_dir_walk_no_follow(&junc.join("sub")));
        assert_denied(walk_existing_prefix_pinned_no_follow(
            &junc.join("new/leaf"),
        ));
        assert!(!outside.path().join("new").exists());
        assert_eq!(
            walk_existing_prefix_pinned_no_follow(Path::new(r"C:\"))
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        let dir_h = open_dir_walk_no_follow(dir.path()).unwrap();
        let junc_w: Vec<u16> = junc.as_os_str().encode_wide().chain(Some(0)).collect();
        // SAFETY: `junc_w` is NUL-terminated; opens the reparse point itself without following.
        let raw = unsafe {
            CreateFileW(
                junc_w.as_ptr(),
                FILE_READ_ATTRIBUTES,
                SHARE_ALL,
                ptr::null(),
                3,
                0x0220_0000,
                null_mut(),
            )
        };
        assert_ne!(raw, INVALID_H);
        // SAFETY: `CreateFileW` succeeded with an owned handle.
        let junc_h = unsafe { File::from_raw_handle(raw) };
        assert!(!is_within_dir_handle(&junc_h, &dir_h).unwrap());
        drop(junc_h);
        let (existing_p, tail) =
            walk_existing_prefix_pinned_no_follow(&dir.path().join("a/b/c")).unwrap();
        assert_eq!(
            file_identity(existing_p.last().unwrap())
                .unwrap()
                .stable_id()
                .unwrap(),
            file_identity(&dir_h).unwrap().stable_id().unwrap()
        );
        assert_eq!(
            tail,
            vec![
                OsString::from("a"),
                OsString::from("b"),
                OsString::from("c")
            ]
        );
        assert!(!dir.path().join("a").exists());
        assert!(!dir_is_empty(&dir_h).unwrap());
        let empty_dir = dir.path().join("empty-check");
        std::fs::create_dir(&empty_dir).unwrap();
        let empty_h = open_dir_walk_no_follow(&empty_dir).unwrap();
        assert!(dir_is_empty(&empty_h).unwrap());
        std::fs::write(empty_dir.join("child"), b"x").unwrap();
        assert!(!dir_is_empty(&empty_h).unwrap());
        drop(empty_h);
        std::fs::remove_dir(&junc).unwrap();
        assert!(secret.exists());
    }

    #[test]
    fn file_id_128_reopen_cursor_free_read_containment_and_reserved_names() {
        for (v, i) in [(0, 0), (0, 1), (1, 0)] {
            let fi = FileIdentity {
                volume_serial: v,
                file_id: i,
                links: 1,
                attributes: 0,
                size: 0,
            };
            assert_denied(fi.stable_id());
        }
        let (root, sibling) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let sub = root.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        let (a, b, out) = (
            sub.join("a.txt"),
            sub.join("b.txt"),
            sibling.path().join("o.txt"),
        );
        std::fs::write(&a, b"hello world").unwrap();
        std::fs::hard_link(&a, &b).unwrap();
        std::fs::write(&out, b"other").unwrap();

        let (r, s) = (FILE_GENERIC_READ, SHARE_ALL);
        let mut fa = open_file_walk_no_follow(&a, r, s).unwrap();
        let fb = open_file_walk_no_follow(&b, r, s).unwrap();
        let (ia, ib) = (file_identity(&fa).unwrap(), file_identity(&fb).unwrap());
        assert_eq!(ia.stable_id().unwrap(), ib.stable_id().unwrap());
        assert_eq!(
            (ia.links, ia.size, ia.is_reparse_point(), ia.is_dir()),
            (2, 11, false, false)
        );

        fa.seek(SeekFrom::Start(2)).unwrap();
        let (mut head, mut next, mut ro_buf) = ([0u8; 5], [0u8; 1], [0u8; 5]);
        read_exact_at(&fa, &mut head, 6).unwrap();
        assert_eq!((&head, fa.stream_position().unwrap()), (b"world", 2));
        fa.read_exact(&mut next).unwrap();
        assert_eq!(&next, b"l");

        let ro = OpenOptions::new()
            .read(true)
            .share_mode(SHARE_READ)
            .open(&a)
            .unwrap();
        read_exact_at(&ro, &mut ro_buf, 0).unwrap();
        assert_eq!(&ro_buf, b"hello");

        let root_h = open_dir_walk_no_follow(root.path()).unwrap();
        let out_h = open_file_walk_no_follow(&out, r, s).unwrap();
        assert!(is_within_dir_handle(&fa, &root_h).unwrap());
        assert!(!is_within_dir_handle(&out_h, &root_h).unwrap());
        assert!(is_within_dir_handle(&root_h, &root_h).unwrap());
        assert!(open_file_walk_no_follow(&sub, r, s).is_err());
        let stripped = strip_prefix_ci(Path::new(r"C:\Root\MyFile.Txt"), Path::new(r"c:\root"));
        assert_eq!(stripped, Some(PathBuf::from("MyFile.Txt")));
        assert!(!path_eq_ci(Path::new(r"C:\"), Path::new("C:")));
        assert!(path_eq_ci(Path::new(r"C:\"), Path::new(r"c:\")));
        assert_eq!(strip_prefix_ci(Path::new("C:"), Path::new(r"C:\")), None);
        assert_eq!(strip_prefix_ci(Path::new(r"C:\"), Path::new("C:")), None);
        assert_eq!(
            strip_prefix_ci(Path::new(r"C:\sub"), Path::new(r"C:\")),
            Some(PathBuf::from("sub"))
        );
        assert_eq!(
            strip_prefix_ci(Path::new(r"C:\"), Path::new(r"c:\")),
            Some(PathBuf::new())
        );
        assert!(!path_eq_ci(Path::new(r"\\srv\sh"), Path::new(r"\\srv\sh2")));
        assert_eq!(
            strip_prefix_ci(Path::new(r"\\srv\sh2"), Path::new(r"\\srv\sh")),
            None
        );
        assert!(!path_eq_ci(Path::new(r"\"), Path::new("")));
        assert!(path_eq_ci(Path::new(r"\"), Path::new(r"\")));
        assert!(path_starts_with_ci(Path::new(r"\work\a"), Path::new(r"\")));
        assert_eq!(
            strip_prefix_ci(Path::new(r"\work\a"), Path::new(r"\")),
            Some(PathBuf::from(r"work\a"))
        );
        assert_eq!(
            strip_prefix_ci(Path::new(r"\"), Path::new(r"\")),
            Some(PathBuf::new())
        );
        assert_eq!(
            strip_prefix_ci(Path::new(r"C:\work"), Path::new(r"\")),
            None
        );
        assert_eq!(
            strip_prefix_ci(Path::new(r"\\srv\sh"), Path::new(r"\")),
            None
        );
        assert!(
            parse_same_authority(
                Path::new(r"\\server-a\share\dir\f.txt"),
                Path::new(r"\\server-b\share\dir")
            )
            .unwrap()
            .is_none()
        );
        assert!(
            parse_same_authority(
                Path::new(r"\\server-a\share1\f.txt"),
                Path::new(r"\\server-a\share2\f.txt")
            )
            .unwrap()
            .is_none()
        );
        assert!(
            parse_same_authority(
                Path::new(r"\\?\UNC\SERVER-A\Share\f.txt"),
                Path::new(r"\\server-a\share")
            )
            .unwrap()
            .is_some()
        );
        assert!(
            parse_same_authority(Path::new(r"C:\a\b"), Path::new(r"D:\a"))
                .unwrap()
                .is_none()
        );
        assert!(path_eq_ci(
            Path::new(r"C:\Équipe\ÜBER"),
            Path::new(r"c:\équipe\über")
        ));
        assert!(path_starts_with_ci(
            Path::new(r"C:\Équipe\ÜBER\Sub\File.Txt"),
            Path::new(r"c:\équipe\über")
        ));
        assert_eq!(
            strip_prefix_ci(
                Path::new(r"C:\Équipe\ÜBER\Sub\File.Txt"),
                Path::new(r"c:\équipe\über")
            ),
            Some(PathBuf::from(r"Sub\File.Txt"))
        );

        let wp = |pre: &str, code: u16, tail: &str| {
            let units: Vec<u16> = OsStr::new(pre)
                .encode_wide()
                .chain(Some(code))
                .chain(OsStr::new(tail).encode_wide())
                .collect();
            PathBuf::from(OsString::from_wide(&units))
        };
        let (sr, rr) = (wp(r"C:\Root\", 0xD800, ""), wp(r"C:\Root\", 0xFFFD, ""));
        let (sc, rc) = (
            wp(r"c:\root\", 0xD800, r"\Leaf"),
            wp(r"c:\root\", 0xFFFD, r"\Leaf"),
        );
        assert!(!path_eq_ci(&sr, &rr) && path_eq_ci(&sr, &wp(r"C:\Root\", 0xD800, "")));
        assert_eq!(strip_prefix_ci(&rc, &sr), None);
        assert_eq!(strip_prefix_ci(&sc, &rr), None);
        assert_eq!(strip_prefix_ci(&sc, &sr), Some(PathBuf::from("Leaf")));
        assert_eq!(
            strip_prefix_ci(&sc, Path::new(r"C:\Root")),
            Some(wp("", 0xD800, r"\Leaf"))
        );

        let sub2 = root.path().join("sub2");
        std::fs::create_dir(&sub2).unwrap();
        let sub2_f = sub2.join("f.txt");
        std::fs::write(&sub2_f, b"x").unwrap();
        let sub_h = open_dir_walk_no_follow(&sub).unwrap();
        assert!(is_within_dir_handle(&sub_h, &root_h).unwrap());
        let drv_root = root.path().ancestors().last().unwrap();
        let drv_h = open_dir_walk_no_follow(drv_root).unwrap();
        assert!(is_within_dir_handle(&fa, &drv_h).unwrap());
        assert!(is_within_dir_handle(&sub_h, &drv_h).unwrap());

        // Slash-form UNC parsing and negative namespace rejections.
        let (unc_r, unc_p) = parse_walk_path(Path::new("//server/share/dir/file")).unwrap();
        assert_eq!(
            OsString::from_wide(&unc_r[..unc_r.len() - 1]),
            r"\\server\share\"
        );
        assert_eq!(unc_p, vec![OsString::from("dir"), OsString::from("file")]);
        let (mix_r, mix_p) = parse_walk_path(Path::new(r"/\server/share/a")).unwrap();
        assert_eq!(
            OsString::from_wide(&mix_r[..mix_r.len() - 1]),
            r"\\server\share\"
        );
        assert_eq!(mix_p, vec![OsString::from("a")]);
        for bad_unc in ["//./pipe/x", "//?/C:/x", "///x", "//server/"] {
            assert_eq!(
                parse_walk_path(Path::new(bad_unc)).unwrap_err().kind(),
                ErrorKind::InvalidInput,
                "{bad_unc}"
            );
        }

        // Trailing separators are rejected for file opens and accepted for directory opens.
        let trail_bs = PathBuf::from(format!(r"{}\", sub.display()));
        let trail_fs = PathBuf::from(format!("{}/", sub.display()));
        for tp in [&trail_bs, &trail_fs] {
            assert_eq!(
                open_parent_and_leaf_no_follow(tp).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            assert_eq!(
                open_file_walk_no_follow(tp, r, s).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            open_dir_walk_no_follow(tp).unwrap();
        }

        // Traverse-only directory (no `FILE_LIST_DIRECTORY` or `READ_CONTROL`) still passes
        // containment checks and allows relative file opens by name.
        let trav = root.path().join("trav_only");
        std::fs::create_dir(&trav).unwrap();
        let trav_child = trav.join("known.txt");
        std::fs::write(&trav_child, b"ok").unwrap();
        let sid = crate::win_ipc_acl::current_user_sid_string().unwrap();
        let sddl = format!("O:{sid}D:P(A;;0x001000A0;;;{sid})");
        let sw = crate::win_ipc_acl::encode_wide_nul(OsStr::new(&sddl)).unwrap();
        let tw = crate::win_ipc_acl::encode_wide_nul(trav.as_os_str()).unwrap();
        let full_sd = crate::win_ipc_acl::OwnerOnlySd::for_user_ace("A;OICI;FA").unwrap();
        // SAFETY: `tw` and `sw` are NUL-terminated UTF-16; DACL is restored before tempdir drop.
        let trav_h = unsafe {
            let mut raw_sd: H = null_mut();
            assert_ne!(
                ConvertStringSecurityDescriptorToSecurityDescriptorW(
                    sw.as_ptr(),
                    1,
                    &raw mut raw_sd,
                    null_mut()
                ),
                0
            );
            let rw = CreateFileW(
                tw.as_ptr(),
                0x0004_0000,
                SHARE_ALL,
                ptr::null(),
                3,
                0x0220_0000,
                null_mut(),
            );
            assert_ne!(rw, INVALID_H);
            let rw_h = OwnedHandle::from_raw_handle(rw);
            assert_ne!(SetKernelObjectSecurity(rw_h.as_raw_handle(), 4, raw_sd), 0);
            LocalFree(raw_sd);
            let rd_res = std::fs::read_dir(&trav);
            let child_res = open_file_walk_no_follow(&trav_child, r, s).and_then(|ch| {
                let mut buf = [0u8; 2];
                read_exact_at(&ch, &mut buf, 0)?;
                Ok(buf)
            });
            let ro = CreateFileW(
                tw.as_ptr(),
                FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                SHARE_ALL,
                ptr::null(),
                3,
                0x0220_0000,
                null_mut(),
            );
            let (ro_f, check_res) = if ro == INVALID_H {
                (None, None)
            } else {
                let file = File::from_raw_handle(ro);
                let res = is_within_dir_handle(&file, &root_h);
                (Some(file), Some(res))
            };
            let restored =
                SetKernelObjectSecurity(rw_h.as_raw_handle(), 4, full_sd.raw_descriptor());
            assert_ne!(restored, 0);
            assert_eq!(rd_res.unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(child_res.unwrap(), *b"ok");
            assert!(check_res.unwrap().unwrap());
            ro_f.unwrap()
        };
        drop(trav_h);

        assert!(
            !is_within_dir_handle(&open_file_walk_no_follow(&sub2_f, r, s).unwrap(), &sub_h)
                .unwrap()
        );

        // Moving a file or subdir out of `root` and replacing it with a decoy returns `false`.
        let mv_dir = sub.join("movable");
        std::fs::create_dir(&mv_dir).unwrap();
        let mv_file = mv_dir.join("note.txt");
        std::fs::write(&mv_file, b"orig").unwrap();
        let mv_dir_h = open_dir_walk_no_follow(&mv_dir).unwrap();
        let mv_file_h = open_file_walk_no_follow(&mv_file, r, s).unwrap();
        assert!(is_within_dir_handle(&mv_dir_h, &root_h).unwrap());
        assert!(is_within_dir_handle(&mv_file_h, &root_h).unwrap());
        let escaped_file = sibling.path().join("escaped.txt");
        std::fs::rename(&mv_file, &escaped_file).unwrap();
        std::fs::write(&mv_file, b"decoy").unwrap();
        assert!(!is_within_dir_handle(&mv_file_h, &root_h).unwrap());
        drop(mv_file_h);
        std::fs::remove_file(&mv_file).unwrap();
        let escaped_dir = sibling.path().join("escaped_dir");
        std::fs::rename(&mv_dir, &escaped_dir).unwrap();
        std::fs::create_dir(&mv_dir).unwrap();
        assert!(!is_within_dir_handle(&mv_dir_h, &root_h).unwrap());
        drop(mv_dir_h);

        for bad in [
            "CON",
            "NUL.txt",
            "CONIN$",
            "conout$.log",
            "com1",
            "com\u{00B2}",
            "aux ",
            "lpt0",
            "lpt9.log",
            "lpt\u{00B3}",
            "trail.",
            "trail ",
            "",
        ] {
            assert!(is_reserved_device_name(bad), "{bad}");
        }
        for ok in ["console", "null", "com0", "com10", "lpt10", "normal.txt"] {
            assert!(!is_reserved_device_name(ok), "{ok}");
        }
        let pid = std::process::id();
        assert!(process_image_path(pid).unwrap().is_absolute());
    }

    #[test]
    fn is_within_dir_handle_excludes_concurrent_rename_and_fails_closed_on_delete_handle() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, mpsc};
        use std::time::{Duration, Instant};

        let (root, outside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let sub = root.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        let file_in = sub.join("item.txt");
        let dir_in = sub.join("nested");
        std::fs::write(&file_in, b"data").unwrap();
        std::fs::create_dir(&dir_in).unwrap();

        let root_h = open_dir_walk_no_follow(root.path()).unwrap();
        let file_ro = open_file_walk_no_follow(&file_in, FILE_GENERIC_READ, SHARE_ALL).unwrap();
        let dir_ro = open_dir_walk_no_follow(&dir_in).unwrap();

        // Deterministic pinned-handle contention check on leaf file, leaf dir, intermediate subdir, and root==target.
        let mut contention = 0usize;
        let file_out = outside.path().join("item.txt");
        let dir_out = outside.path().join("nested");
        let sub_out = outside.path().join("sub");
        let g_file = pin_within_dir_handle(&file_ro, &root_h).unwrap().unwrap();
        assert_eq!(
            std::fs::rename(&file_in, &file_out)
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        contention += 1;
        assert_eq!(
            std::fs::rename(&sub, &sub_out).unwrap_err().raw_os_error(),
            Some(32)
        );
        contention += 1;
        drop(g_file);
        let g_dir = pin_within_dir_handle(&dir_ro, &root_h).unwrap().unwrap();
        assert_eq!(
            std::fs::rename(&dir_in, &dir_out)
                .unwrap_err()
                .raw_os_error(),
            Some(32)
        );
        contention += 1;
        drop(g_dir);
        let sub_h = open_dir_walk_no_follow(&sub).unwrap();
        let g_self = pin_within_dir_handle(&sub_h, &sub_h).unwrap().unwrap();
        assert_eq!(
            std::fs::rename(&sub, &sub_out).unwrap_err().raw_os_error(),
            Some(32)
        );
        drop(g_self);
        assert_eq!(contention, 3);

        // Holding a `DELETE` handle on the target, an intermediate dir, or self-root fails closed.
        let del_h = open_file_walk_no_follow(&file_in, DELETE, SHARE_ALL).unwrap();
        assert!(!is_within_dir_handle(&file_ro, &root_h).unwrap());
        drop(del_h);
        let sub_del = open_child_no_follow(
            &root_h,
            OsStr::new("sub"),
            DELETE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )
        .unwrap();
        assert!(!is_within_dir_handle(&file_ro, &root_h).unwrap());
        assert!(pin_within_dir_handle(&sub_h, &sub_h).unwrap().is_none());
        drop(sub_del);
        assert!(is_within_dir_handle(&file_ro, &root_h).unwrap());
        drop(sub_h);

        // Bounded channel handshakes guarantee deterministic outside/inside checks without hangs.
        let (done_tx, done_rx) = mpsc::channel::<io::Result<()>>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let stop = Arc::new(AtomicBool::new(false));
        let phase = Arc::new(AtomicUsize::new(0));
        let (stop_m, phase_m) = (Arc::clone(&stop), Arc::clone(&phase));
        let (fi_m, fo_m, di_m, do_m) = (
            file_in.clone(),
            file_out.clone(),
            dir_in.clone(),
            dir_out.clone(),
        );
        let timeout = Duration::from_secs(10);
        let mover = std::thread::spawn(move || -> io::Result<()> {
            let try_move = |src: &Path, dst: &Path| match std::fs::rename(src, dst) {
                Ok(()) => Ok(true),
                Err(e) if matches!(e.raw_os_error(), Some(5 | 32)) => Ok(false),
                Err(e) => Err(e),
            };
            let restore = |src: &Path, dst: &Path, st: &AtomicBool| -> io::Result<()> {
                let deadline = Instant::now() + Duration::from_secs(5);
                for n in 0..200u32 {
                    if try_move(src, dst)? {
                        return Ok(());
                    }
                    if st.load(Ordering::Acquire) || Instant::now() >= deadline {
                        break;
                    }
                    if n < 32 {
                        std::thread::yield_now();
                    } else {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                std::fs::rename(src, dst)
            };
            let r1 = std::fs::rename(&fi_m, &fo_m).and_then(|()| std::fs::rename(&di_m, &do_m));
            let ok1 = r1.is_ok();
            let _ = done_tx.send(r1);
            if !ok1 || go_rx.recv_timeout(timeout).is_err() {
                return Ok(());
            }
            let r2 = std::fs::rename(&fo_m, &fi_m).and_then(|()| std::fs::rename(&do_m, &di_m));
            let ok2 = r2.is_ok();
            let _ = done_tx.send(r2);
            if !ok2 || go_rx.recv_timeout(timeout).is_err() {
                return Ok(());
            }
            for iter in 0..40usize {
                if stop_m.load(Ordering::Acquire) {
                    break;
                }
                let base = iter * 4;
                phase_m.store(base + 1, Ordering::Release);
                let moved_f = try_move(&fi_m, &fo_m)?;
                let moved_d = try_move(&di_m, &do_m)?;
                if moved_f && moved_d {
                    phase_m.store(base + 2, Ordering::Release);
                    std::thread::yield_now();
                }
                phase_m.store(base + 3, Ordering::Release);
                if moved_f {
                    restore(&fo_m, &fi_m, &stop_m)?;
                }
                if moved_d {
                    restore(&do_m, &di_m, &stop_m)?;
                }
                phase_m.store(base + 4, Ordering::Release);
            }
            Ok(())
        });

        let (mut saw_outside, mut saw_inside) = (0usize, 0usize);
        let mut mover = Some(mover);
        let mut go_tx = Some(go_tx);
        let wait_step =
            |rx: &mpsc::Receiver<io::Result<()>>,
             gt: &mut Option<mpsc::Sender<()>>,
             mv: &mut Option<std::thread::JoinHandle<io::Result<()>>>| {
                let res = rx.recv_timeout(timeout).map_err(io::Error::other).flatten();
                if let Err(err) = res {
                    stop.store(true, Ordering::Release);
                    let _ = gt.take();
                    if let Some(h) = mv.take() {
                        let _ = h.join();
                    }
                    panic!("mover handshake failed: {err}");
                }
            };
        wait_step(&done_rx, &mut go_tx, &mut mover);
        assert!(!is_within_dir_handle(&file_ro, &root_h).unwrap());
        assert!(!is_within_dir_handle(&dir_ro, &root_h).unwrap());
        saw_outside += 1;
        go_tx.as_ref().unwrap().send(()).unwrap();
        wait_step(&done_rx, &mut go_tx, &mut mover);
        assert!(is_within_dir_handle(&file_ro, &root_h).unwrap());
        assert!(is_within_dir_handle(&dir_ro, &root_h).unwrap());
        saw_inside += 1;
        go_tx.as_ref().unwrap().send(()).unwrap();

        for _ in 0..100 {
            let before = phase.load(Ordering::Acquire);
            let f_in = is_within_dir_handle(&file_ro, &root_h).unwrap();
            let d_in = is_within_dir_handle(&dir_ro, &root_h).unwrap();
            let after = phase.load(Ordering::Acquire);
            if before == after && before % 4 == 2 {
                assert!(!f_in && !d_in, "false positive containment while outside");
            }
            if mover
                .as_ref()
                .is_some_and(std::thread::JoinHandle::is_finished)
            {
                break;
            }
        }
        stop.store(true, Ordering::Release);
        drop(go_tx);
        mover.take().unwrap().join().unwrap().unwrap();
        assert!(contention >= 3 && saw_outside >= 1 && saw_inside >= 1);
        assert!(is_within_dir_handle(&file_ro, &root_h).unwrap());
        assert!(is_within_dir_handle(&dir_ro, &root_h).unwrap());
    }

    #[test]
    fn handle_rename_and_delete_contract() {
        let root = tempfile::tempdir().unwrap();
        let dst_p = root.path().join("dst");
        std::fs::create_dir(&dst_p).unwrap();
        let (src_p, existing) = (root.path().join("src.txt"), dst_p.join("taken.txt"));
        std::fs::write(&src_p, b"new-data").unwrap();
        std::fs::write(&existing, b"old-data").unwrap();

        let dst_dir = open_dir_walk_no_follow(&dst_p).unwrap();
        let acc = FILE_GENERIC_READ | DELETE;
        let src = open_file_walk_no_follow(&src_p, acc, SHARE_ALL).unwrap();
        let orig_id = file_identity(&src).unwrap().stable_id().unwrap();
        let taken = OsStr::new("taken.txt");

        let cr = open_child_no_follow(
            &dst_dir,
            OsStr::new("CON"),
            acc,
            SHARE_ALL,
            ChildDisposition::CreateNew,
            ChildKind::File,
        );
        assert_eq!(cr.unwrap_err().kind(), ErrorKind::InvalidInput);
        let rn = rename_handle_to(&src, &dst_dir, OsStr::new("NUL.txt"), true);
        assert_eq!(rn.unwrap_err().kind(), ErrorKind::InvalidInput);

        assert!(rename_handle_to(&src, &dst_dir, taken, false).is_err());
        assert_eq!(std::fs::read(&existing).unwrap(), b"old-data");

        rename_handle_to(&src, &dst_dir, taken, true).unwrap();
        drop(src);
        assert!(!src_p.exists());
        assert_eq!(std::fs::read(&existing).unwrap(), b"new-data");

        let moved = open_file_walk_no_follow(&existing, acc, SHARE_ALL).unwrap();
        assert_eq!(file_identity(&moved).unwrap().stable_id().unwrap(), orig_id);

        delete_handle(&moved).unwrap();
        drop(moved);
        assert!(!existing.exists());
    }

    pub(crate) fn enable_case_sensitive_dir(dir: &Path) -> io::Result<()> {
        let cs_w: Vec<u16> = dir.as_os_str().encode_wide().chain(Some(0)).collect();
        let (cs_f, n0) = (1u32, null_mut());
        // SAFETY: `cs_w` is NUL-terminated; `FileCaseSensitiveInfo` (class 23) takes a `u32` flag.
        let (ok, err) = unsafe {
            let raw = CreateFileW(
                cs_w.as_ptr(),
                0x0010_0100,
                SHARE_ALL,
                ptr::null(),
                3,
                0x0200_0000,
                n0,
            );
            if raw == INVALID_H {
                return Err(io::Error::last_os_error());
            }
            let dh = OwnedHandle::from_raw_handle(raw);
            let fp = ptr::from_ref(&cs_f).cast_mut().cast();
            let ok = SetFileInformationByHandle(dh.as_raw_handle(), 23, fp, 4);
            (ok, io::Error::last_os_error())
        };
        if ok == 0 {
            return Err(err);
        }
        Ok(())
    }

    #[test]
    fn case_sensitive_sibling_containment_contract() {
        let cs = tempfile::tempdir().unwrap();
        enable_case_sensitive_dir(cs.path()).unwrap();
        let (lo, hi) = (cs.path().join("dir"), cs.path().join("Dir"));
        std::fs::create_dir(&lo).unwrap();
        std::fs::create_dir(&hi).unwrap();
        let (in_lo, in_hi) = (lo.join("in.txt"), hi.join("out.txt"));
        std::fs::write(&in_lo, b"1").unwrap();
        std::fs::write(&in_hi, b"2").unwrap();
        let lo_h = open_dir_walk_no_follow(&lo).unwrap();
        let fl = open_file_walk_no_follow(&in_lo, FILE_GENERIC_READ, SHARE_ALL).unwrap();
        let fh = open_file_walk_no_follow(&in_hi, FILE_GENERIC_READ, SHARE_ALL).unwrap();
        assert!(is_within_dir_handle(&fl, &lo_h).unwrap());
        assert!(!is_within_dir_handle(&fh, &lo_h).unwrap());
    }

    #[test]
    fn pin_open_rollback_reserved_identity_and_lexical_contracts() {
        let (root, out) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let grand = root.path().join("grand");
        let (anc, leaf) = (grand.join("anc"), grand.join("anc/f.txt"));
        std::fs::create_dir_all(&anc).unwrap();
        std::fs::write(&leaf, b"hi").unwrap();
        let rh = open_dir_walk_no_follow(root.path()).unwrap();
        let (r, s, oe, cr) = (
            FILE_GENERIC_READ,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildDisposition::CreateNew,
        );
        let (fk, dk, ak) = (ChildKind::File, ChildKind::Directory, ChildKind::Any);
        let (os, sv, inv) = (
            OsStr::new,
            |e: io::Error| assert_eq!(e.raw_os_error(), Some(32)),
            |e: io::Error| assert_eq!(e.kind(), ErrorKind::InvalidInput),
        );
        let gdel = open_child_no_follow(&rh, os("grand"), DELETE, s, oe, dk).unwrap();
        sv(open_file_walk_no_follow(&leaf, r, s).unwrap_err());
        sv(open_dir_walk_no_follow(&anc).unwrap_err());
        sv(open_dir_walk_pinned_no_follow(&anc).unwrap_err());
        sv(open_parent_and_leaf_no_follow(&leaf).unwrap_err());
        drop(gdel);
        let (pp, lname) = open_parent_and_leaf_no_follow(&leaf).unwrap();
        assert_eq!(lname, os("f.txt"));
        sv(std::fs::rename(&grand, out.path().join("g")).unwrap_err());
        drop(pp);
        let pd = open_dir_walk_pinned_no_follow(&anc).unwrap();
        sv(std::fs::rename(&grand, out.path().join("g")).unwrap_err());
        drop(pd);
        for (nm, a, sh, k) in [
            ("bad-sh.txt", r | DELETE, s | 8, fk),
            ("bad-k.txt", r | DELETE, s, ak),
            ("no-del.txt", r, s, fk),
        ] {
            inv(open_child_no_follow(&rh, os(nm), a, sh, cr, k).unwrap_err());
            assert!(!root.path().join(nm).exists());
        }
        let fail = |_: &File| Err(io::Error::from(ErrorKind::NotADirectory));
        let nad = |e: io::Error| assert_eq!(e.kind(), ErrorKind::NotADirectory);
        let try_raw = |nm: &str, acc: u32, d: ChildDisposition| {
            // SAFETY: Null security descriptor is valid for `open_rel_raw_checked`.
            unsafe {
                open_rel_raw_checked(
                    &rh,
                    Some(os(nm)),
                    (acc, s, d, fk, 0),
                    null_mut(),
                    true,
                    &|| Ok(()),
                    fail,
                )
            }
        };
        nad(try_raw("rb.txt", r | DELETE, cr).unwrap_err());
        assert!(!root.path().join("rb.txt").exists());
        let kp = root.path().join("keep.txt");
        std::fs::write(&kp, b"stay").unwrap();
        nad(try_raw("keep.txt", r | DELETE, oe).unwrap_err());
        assert_eq!(std::fs::read(&kp).unwrap(), b"stay");
        let rok = open_file_walk_no_follow(&kp, r, s).unwrap();
        let rbe = delete_handle_on_error(&rok, io::Error::from_raw_os_error(112));
        assert!(rbe.to_string().contains("rollback delete failed"));
        assert_eq!(rbe.kind(), io::Error::from_raw_os_error(112).kind());
        let src_os = std::error::Error::source(&rbe)
            .and_then(|e| e.downcast_ref::<io::Error>())
            .and_then(io::Error::raw_os_error);
        let chained = rbe
            .get_ref()
            .and_then(|e| e.downcast_ref::<ChainedError>())
            .unwrap();
        assert_eq!(src_os, Some(112));
        assert_eq!(chained.primary().raw_os_error(), Some(112));
        assert_eq!(chained.cleanup().and_then(io::Error::raw_os_error), Some(5));
        drop(rok);
        let vw: Vec<u16> = os(&format!(r"\\?\{}\trail.", root.path().display()))
            .encode_wide()
            .chain(Some(0))
            .collect();
        let acc = r | 0x4000_0000 | DELETE;
        // SAFETY: `vw` is NUL-terminated UTF-16; deleted via its handle before tempdir drop.
        let rd = unsafe { CreateFileW(vw.as_ptr(), acc, s, ptr::null(), 2, 0x80, null_mut()) };
        assert_ne!(rd, INVALID_H);
        // SAFETY: `CreateFileW` succeeded with an owned handle.
        let dh = unsafe { File::from_raw_handle(rd) };
        for bad in ["CON", "trail."] {
            inv(open_child_no_follow(&rh, os(bad), r, s, oe, ak).unwrap_err());
            inv(open_file_walk_no_follow(&root.path().join(bad), r, s).unwrap_err());
            inv(parse_walk_path(&root.path().join(bad).join("leaf")).unwrap_err());
        }
        delete_handle(&dh).unwrap();
        drop(dh);
        for (v, i) in [(0, 0), (0, 1), (1, 0)] {
            let id = FileIdentity {
                volume_serial: v,
                file_id: i,
                links: 1,
                attributes: FILE_ATTRIBUTE_DIRECTORY,
                size: 0,
            };
            assert_denied(validate_opened_identity(id, dk));
        }
        for (p, rt) in [
            (r"C:\root\..\Windows\x", r"C:\root"),
            (r"C:\root/./a", r"C:\root"),
            (r"C:\root\.", r"C:\root"),
            (r"C:\a\b", r"C:\a\..\a"),
            (r"C:..\work\file.txt", r"C:..\work"),
            (r"C:.\child", r"C:."),
            (r"C:.", r"C:."),
            (r"C:..", r"C:.."),
            (r"\\?\C:..\x", r"C:.."),
        ] {
            assert_eq!(strip_prefix_ci(Path::new(p), Path::new(rt)), None);
            assert!(!path_starts_with_ci(Path::new(p), Path::new(rt)));
        }
    }

    #[test]
    fn local_drive_and_volume_device_checks() {
        for (drive_type, expected) in [
            (0, false),
            (1, false),
            (DRIVE_REMOVABLE, true),
            (DRIVE_FIXED, true),
            (DRIVE_REMOTE, false),
            (5, false),
            (DRIVE_RAMDISK, true),
        ] {
            assert_eq!(is_local_drive_type(drive_type), expected, "{drive_type}");
        }
        for (drive_type, expected) in [
            (0, false),
            (1, false),
            (DRIVE_REMOVABLE, false),
            (DRIVE_FIXED, true),
            (DRIVE_REMOTE, false),
            (5, false),
            (DRIVE_RAMDISK, true),
        ] {
            assert_eq!(
                is_fixed_local_drive_type(drive_type),
                expected,
                "{drive_type}"
            );
        }
        assert_eq!(
            ensure_fixed_local_drive_letter(b'!').unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert!(is_local_disk_device_info(FILE_DEVICE_DISK, 0));
        assert!(!is_local_disk_device_info(
            FILE_DEVICE_DISK,
            FILE_REMOTE_DEVICE
        ));
        assert!(!is_local_disk_device_info(0x14, 0));
        assert!(!is_local_disk_device_info(0x14, FILE_REMOTE_DEVICE));

        let root = tempfile::tempdir().unwrap();
        let file_path = root.path().join("local.txt");
        std::fs::write(&file_path, b"ok").unwrap();
        let drive = match std::path::absolute(&file_path).unwrap().components().next() {
            Some(std::path::Component::Prefix(p)) => match p.kind() {
                std::path::Prefix::Disk(d) | std::path::Prefix::VerbatimDisk(d) => d,
                other => panic!("unexpected prefix: {other:?}"),
            },
            other => panic!("unexpected component: {other:?}"),
        };
        ensure_local_drive_letter(drive).unwrap();
        assert_eq!(
            ensure_local_drive_letter(b'1').unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let f = File::open(&file_path).unwrap();
        ensure_handle_on_local_disk(&f).unwrap();
    }

    pub(crate) fn create_raw_junction(junction: &Path, sub: &str, print: &str) -> io::Result<()> {
        std::fs::create_dir(junction)?;
        let sw: Vec<u16> = OsStr::new(sub).encode_wide().collect();
        let pw: Vec<u16> = OsStr::new(print).encode_wide().collect();
        let sb = u16::try_from(sw.len() * 2).unwrap();
        let pb = u16::try_from(pw.len() * 2).unwrap();
        let dlen = 8u16 + sb + 2 + pb + 2;
        let mut buf = Vec::with_capacity(8 + usize::from(dlen));
        buf.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
        for w in [dlen, 0, 0, sb, sb + 2, pb] {
            buf.extend_from_slice(&w.to_le_bytes());
        }
        for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
            buf.extend_from_slice(&u.to_le_bytes());
        }
        let jw: Vec<u16> = junction.as_os_str().encode_wide().chain(Some(0)).collect();
        let (jp, bp, len) = (jw.as_ptr(), buf.as_ptr(), u32::try_from(buf.len()).unwrap());
        let (mut ret, n0) = (0u32, null_mut());
        // SAFETY: `jw` is NUL-terminated UTF-16; `FSCTL_SET_REPARSE_POINT` receives valid `buf`.
        unsafe {
            let raw = CreateFileW(jp, 0x4000_0000, SHARE_ALL, ptr::null(), 3, 0x0220_0000, n0);
            if raw == INVALID_H {
                return Err(io::Error::last_os_error());
            }
            let h = OwnedHandle::from_raw_handle(raw);
            let ok = DeviceIoControl(
                h.as_raw_handle(),
                0x0009_00A4,
                bp,
                len,
                n0,
                0,
                &raw mut ret,
                n0,
            );
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }

    #[test]
    fn reparse_buffer_parser_and_local_reparse_chain_checks() {
        struct RemoveVerbatimDir(PathBuf);
        impl Drop for RemoveVerbatimDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir(&self.0);
            }
        }

        let mk_mp = |sub: &str| {
            let sw: Vec<u16> = OsStr::new(sub).encode_wide().collect();
            let sb = u16::try_from(sw.len() * 2).unwrap();
            let dlen = 8u16 + sb + 2;
            let mut b = Vec::new();
            b.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
            for w in [dlen, 0, 0, sb, sb, 0] {
                b.extend_from_slice(&w.to_le_bytes());
            }
            for u in sw.into_iter().chain(Some(0)) {
                b.extend_from_slice(&u.to_le_bytes());
            }
            b
        };
        let mk_sym = |sub: &str, flags: u32| {
            let sw: Vec<u16> = OsStr::new(sub).encode_wide().collect();
            let sb = u16::try_from(sw.len() * 2).unwrap();
            let dlen = 12u16 + sb + 2;
            let mut b = Vec::new();
            b.extend_from_slice(&IO_REPARSE_TAG_SYMLINK.to_le_bytes());
            for w in [dlen, 0, 0, sb, sb, 0] {
                b.extend_from_slice(&w.to_le_bytes());
            }
            b.extend_from_slice(&flags.to_le_bytes());
            for u in sw.into_iter().chain(Some(0)) {
                b.extend_from_slice(&u.to_le_bytes());
            }
            b
        };
        assert_eq!(
            parse_reparse_data_buffer(&mk_mp(r"\??\C:\repos\demo")).unwrap(),
            ReparseTarget::Absolute(PathBuf::from(r"C:\repos\demo"))
        );
        assert_eq!(
            parse_reparse_data_buffer(&mk_mp(r"\??\UNC\192.0.2.1\share\repo")).unwrap(),
            ReparseTarget::Unsupported
        );
        assert_eq!(
            parse_reparse_data_buffer(&mk_mp(r"\??\Volume{00000000-0000-0000-0000-000000000000}\"))
                .unwrap(),
            ReparseTarget::Unsupported
        );
        assert_eq!(
            parse_reparse_data_buffer(&mk_sym(r"..\real", SYMLINK_FLAG_RELATIVE)).unwrap(),
            ReparseTarget::Relative(PathBuf::from(r"..\real"))
        );
        assert_eq!(
            parse_reparse_data_buffer(&mk_sym(r"\??\UNC\srv\sh\r", 0)).unwrap(),
            ReparseTarget::Unsupported
        );
        assert_eq!(
            parse_reparse_data_buffer(&[0x1D, 0x00, 0x00, 0xA0, 0, 0, 0, 0]).unwrap(),
            ReparseTarget::Unsupported
        );
        assert_eq!(
            parse_reparse_data_buffer(&[0x17, 0x00, 0x00, 0x80, 0, 0, 0, 0]).unwrap(),
            ReparseTarget::None
        );
        assert_eq!(
            parse_reparse_data_buffer(&[0; 4]).unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let root = tempfile::tempdir().unwrap();
        let canon_root = std::fs::canonicalize(root.path()).unwrap();
        let in_drive = split_local_drive_steps(root.path()).unwrap().0;
        let canon_drive = split_local_drive_steps(&canon_root).unwrap().0;
        let rejected_drive = (b'A'..=b'Z')
            .rev()
            .find(|&d| !d.eq_ignore_ascii_case(&in_drive) && !d.eq_ignore_ascii_case(&canon_drive))
            .unwrap();
        let rem_letter = char::from(rejected_drive);
        let target = root.path().join("real");
        std::fs::create_dir_all(target.join("sub")).unwrap();
        let ok_junc = root.path().join("ok_junc");
        create_ntfs_junction(&ok_junc, &target).unwrap();
        let unc_junc = root.path().join("unc_junc");
        create_raw_junction(
            &unc_junc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let rem_junc = root.path().join("rem_junc");
        create_raw_junction(
            &rem_junc,
            &format!(r"\??\{rem_letter}:\repo"),
            &format!(r"{rem_letter}:\repo"),
        )
        .unwrap();
        let plain_file = root.path().join("repo.bundle");
        std::fs::write(&plain_file, b"bundle").unwrap();

        let mut allow_fixed = |d: u8| !d.eq_ignore_ascii_case(&rejected_drive);
        assert!(allow_fixed(in_drive) && allow_fixed(canon_drive) && !allow_fixed(rejected_drive));
        verify_local_reparse_chain_with(&ok_junc.join("sub"), &mut allow_fixed).unwrap();
        assert_eq!(
            verify_local_reparse_chain_with(&ok_junc.join("missing"), &mut allow_fixed)
                .unwrap_err()
                .kind(),
            ErrorKind::NotFound
        );
        assert_eq!(
            verify_local_reparse_chain_with(&plain_file.join(".git"), &mut allow_fixed)
                .unwrap_err()
                .kind(),
            ErrorKind::NotADirectory
        );
        for bad in [
            unc_junc.clone(),
            unc_junc.join("sub"),
            PathBuf::from(format!("{}.\\sub", unc_junc.display())),
            rem_junc.join("sub"),
        ] {
            assert_eq!(
                verify_local_reparse_chain_with(&bad, &mut allow_fixed)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidInput,
                "{}",
                bad.display()
            );
        }

        // Non-verbatim `..` collapses lexically before walking, matching Win32 path normalization.
        let dir = root.path().join("dir");
        let other_sub = root.path().join("other").join("sub");
        let benign_sibling = root.path().join("other").join("unc_junc");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&other_sub).unwrap();
        std::fs::create_dir_all(&benign_sibling).unwrap();
        let dir_ok = dir.join("ok_junc");
        create_ntfs_junction(&dir_ok, &other_sub).unwrap();
        let dir_unc = dir.join("unc_junc");
        create_raw_junction(
            &dir_unc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let dotdot_after_junc = dir_ok.join("..").join("unc_junc");
        assert_eq!(
            verify_local_reparse_chain_with(&dotdot_after_junc, &mut allow_fixed)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );

        // NT-verbatim reparse targets preserve trailing dots without Win32 segment trimming.
        let plain_root = strip_verbatim(&canon_root.to_string_lossy());
        std::fs::create_dir_all(root.path().join("junc")).unwrap();
        let junc_dot = PathBuf::from(format!(r"{}\junc.", canon_root.display()));
        create_raw_junction(
            &junc_dot,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let _cleanup_junc_dot = RemoveVerbatimDir(junc_dot);
        let entry = root.path().join("entry");
        let sub_dot = format!(r"\??\{plain_root}\junc.");
        let print_dot = format!(r"{plain_root}\junc.");
        create_raw_junction(&entry, &sub_dot, &print_dot).unwrap();
        assert_eq!(
            verify_local_reparse_chain_with(&entry, &mut allow_fixed)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );

        // Interior trailing space stays distinct from the trimmed sibling under Win32 rules.
        std::fs::create_dir_all(root.path().join("spdir").join("unc_junc")).unwrap();
        let spdir_space = PathBuf::from(format!(r"{}\spdir ", canon_root.display()));
        std::fs::create_dir(&spdir_space).unwrap();
        let _cleanup_spdir_space = RemoveVerbatimDir(spdir_space.clone());
        let spdir_space_unc = spdir_space.join("unc_junc");
        create_raw_junction(
            &spdir_space_unc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let _cleanup_spdir_space_unc = RemoveVerbatimDir(spdir_space_unc);
        let non_verbatim_space = PathBuf::from(format!(r"{plain_root}\spdir \unc_junc"));
        assert_eq!(
            resolve_local_reparse_handle_with(&non_verbatim_space, &mut allow_fixed)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );

        // Verified leaf handle resolves to the same final path as canonicalize.
        let ok_handle =
            resolve_local_reparse_handle_with(&ok_junc.join("sub"), &mut allow_fixed).unwrap();
        assert_eq!(
            handle_final_path(&ok_handle).unwrap(),
            std::fs::canonicalize(target.join("sub")).unwrap()
        );

        // Ordinal UTF-16 case folding keeps sharp-s distinct from SS and folds BMP case pairs.
        let fold = |s: &str| fold_utf16_ordinal(&s.encode_utf16().collect::<Vec<_>>());
        assert_eq!(fold("Foo"), fold("FOO"));
        assert_ne!(fold("Stra\u{00DF}e"), fold("Strasse"));
        assert_eq!(fold("\u{1F80}"), fold("\u{1F88}"));
        assert_eq!(fold_utf16_ordinal(&[0xD800, 0x0061]), vec![0xD800, 0x0041]);
    }

    #[test]
    fn identity_and_final_path_check_cancellation_per_call() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        fn step(stop: usize, c: &AtomicUsize) -> impl Fn() -> io::Result<()> + '_ {
            move || {
                (c.fetch_add(1, Relaxed) < stop)
                    .then_some(())
                    .ok_or_else(|| io::Error::from(ErrorKind::TimedOut))
            }
        }
        let root = tempfile::tempdir().unwrap();
        let file_path = root.path().join("check.txt");
        std::fs::write(&file_path, b"ok").unwrap();
        let f = File::open(&file_path).unwrap();
        for stop in 0..2 {
            let c = AtomicUsize::new(0);
            let k = file_identity_checked(&f, &step(stop, &c))
                .unwrap_err()
                .kind();
            assert!(k == ErrorKind::TimedOut && c.load(Relaxed) == stop + 1);
            let c = AtomicUsize::new(0);
            let k = handle_final_path_cap(&f, 4, &step(stop, &c))
                .unwrap_err()
                .kind();
            assert!(k == ErrorKind::TimedOut && c.load(Relaxed) == stop + 1);
        }
        let (c1, c2) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let _ = file_identity_checked(&f, &step(2, &c1)).unwrap();
        let _ = handle_final_path_cap(&f, 4, &step(2, &c2)).unwrap();
        assert_eq!((c1.load(Relaxed), c2.load(Relaxed)), (2, 2));
        let dh = open_dir_walk_no_follow(root.path()).unwrap();
        let sp = (FILE_GENERIC_READ, SHARE_ALL, ChildKind::File, true);
        let c = AtomicUsize::new(0);
        let bad = open_rel_checked(&dh, Some(OsStr::new(r"a\b")), sp, &step(0, &c));
        assert!(bad.unwrap_err().kind() == ErrorKind::InvalidInput && c.load(Relaxed) == 0);
        for stop in 0..3 {
            let c = AtomicUsize::new(0);
            let e = open_rel_checked(&dh, Some(OsStr::new("check.txt")), sp, &step(stop, &c));
            assert!(e.unwrap_err().kind() == ErrorKind::TimedOut && c.load(Relaxed) == stop + 1);
        }
        let c = AtomicUsize::new(0);
        let e = check_component_long_name_checked(&f, OsStr::new("check.txt"), true, &step(1, &c));
        assert!(e.unwrap_err().kind() == ErrorKind::TimedOut && c.load(Relaxed) == 2);
        let c = AtomicUsize::new(0);
        check_component_long_name_checked(&f, OsStr::new("check.txt"), true, &step(2, &c)).unwrap();
        assert_eq!(c.load(Relaxed), 2);
    }

    #[test]
    fn path_cmp_ci_is_total_order_and_matches_path_eq_ci() {
        use std::cmp::Ordering;

        let surrogate_a = PathBuf::from(OsString::from_wide(&[
            u16::from(b'C'),
            u16::from(b':'),
            u16::from(b'\\'),
            0xD800,
        ]));
        let surrogate_b = PathBuf::from(OsString::from_wide(&[
            u16::from(b'C'),
            u16::from(b':'),
            u16::from(b'\\'),
            0xD801,
        ]));
        let samples = vec![
            PathBuf::new(),
            PathBuf::from(r"C:\"),
            PathBuf::from("c:/"),
            PathBuf::from(r"\\?\C:\wt"),
            PathBuf::from(r"c:\WT\"),
            PathBuf::from("C:\\wt\\caf\u{00E9}"),
            PathBuf::from("c:/WT/CAF\u{00C9}"),
            PathBuf::from("C:\\wt\\\u{00DF}"),
            PathBuf::from(r"C:\wt\ss"),
            PathBuf::from("C:\\wt\\\u{0130}"),
            PathBuf::from("C:\\wt\\i\u{0307}"),
            PathBuf::from("C:\\wt\\\u{212A}"),
            PathBuf::from(r"C:\wt\k"),
            surrogate_a,
            surrogate_b,
        ];
        for a in &samples {
            assert_eq!(path_cmp_ci(a, a), Ordering::Equal);
            for b in &samples {
                let ab = path_cmp_ci(a, b);
                let ba = path_cmp_ci(b, a);
                assert_eq!(ab, ba.reverse(), "antisymmetry: {a:?} vs {b:?}");
                assert_eq!(
                    ab == Ordering::Equal,
                    path_eq_ci(a, b),
                    "eq agreement: {a:?} vs {b:?}"
                );
                for c in &samples {
                    let bc = path_cmp_ci(b, c);
                    let ac = path_cmp_ci(a, c);
                    if ab == Ordering::Less && bc == Ordering::Less {
                        assert_eq!(ac, Ordering::Less, "transitivity: {a:?} < {b:?} < {c:?}");
                    }
                    if ab == Ordering::Equal && bc == Ordering::Equal {
                        assert_eq!(
                            ac,
                            Ordering::Equal,
                            "eq transitivity: {a:?} == {b:?} == {c:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn visit_dir_entries_uses_opened_handle_and_supports_early_stop() {
        let root = tempfile::tempdir().unwrap();
        let orig = root.path().join("orig");
        let moved = root.path().join("moved");
        std::fs::create_dir(&orig).unwrap();
        std::fs::write(orig.join("alpha.txt"), b"a").unwrap();
        std::fs::create_dir(orig.join("sub")).unwrap();

        let dir_h = open_dir_walk_no_follow(&orig).unwrap();
        std::fs::rename(&orig, &moved).unwrap();
        std::fs::create_dir(&orig).unwrap();
        std::fs::write(orig.join("replacement.txt"), b"b").unwrap();

        let mut seen = Vec::new();
        visit_dir_entries(&dir_h, |name, attrs| {
            seen.push((
                name.to_string_lossy().into_owned(),
                (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0,
            ));
            true
        })
        .unwrap();
        seen.sort();
        assert_eq!(
            seen,
            vec![("alpha.txt".to_owned(), false), ("sub".to_owned(), true)]
        );

        let mut stopped = 0usize;
        visit_dir_entries(&dir_h, |_, _| {
            stopped += 1;
            false
        })
        .unwrap();
        assert_eq!(stopped, 1);
    }

    #[test]
    fn redirection_trust_enforced_child_exercises_junction_guards() {
        use std::os::windows::process::CommandExt as _;
        const ENV: &str = "FLEET_TEST_REDIRECTION_TRUST_CHILD";
        if std::env::var_os(ENV).is_some() {
            if !redirection_trust_enforced() {
                let flags = 1u32;
                // SAFETY: `flags` is a valid 4-byte redirection-trust policy mask.
                let ok = unsafe {
                    SetProcessMitigationPolicy(
                        PROCESS_REDIRECTION_TRUST_POLICY,
                        (&raw const flags).cast(),
                        size_of::<u32>(),
                    )
                };
                assert_ne!(ok, 0, "{}", io::Error::last_os_error());
            }
            assert!(redirection_trust_enforced());
            let (dir, tgt) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let junc = dir.path().join("junc");
            create_ntfs_junction(&junc, tgt.path()).unwrap();
            assert_eq!(
                std::fs::canonicalize(&junc).unwrap_err().raw_os_error(),
                Some(ERROR_UNTRUSTED_MOUNT_POINT)
            );
            assert!(junction_follow_blocked_by_redirection_trust(&junc));
            std::fs::remove_dir(&junc).unwrap();
            ntfs_junction_walk_rejects_intermediate_and_leaf_reparse_points();
            crate::session_credential::tests::same_dir_matches_identical_and_missing_paths_and_rejects_distinct();
            crate::session_credential::tests::same_dir_windows_falls_back_on_identity_errors();
            return;
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "win_fs::tests::redirection_trust_enforced_child_exercises_junction_guards",
            ])
            .env(ENV, "1")
            .creation_flags(0x0800_0000)
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[test]
    fn eq_wide_ci_agrees_with_cmp_wide_ci_on_fallback() {
        use std::cmp::Ordering;

        let empty: &[u16] = &[];
        let upper = [u16::from(b'A'), u16::from(b'b'), u16::from(b'c')];
        let lower = [u16::from(b'a'), u16::from(b'b'), u16::from(b'c')];
        let short = [u16::from(b'A'), u16::from(b'b')];
        let samples: [&[u16]; 4] = [empty, &short, &upper, &lower];

        // Compare error (`0`) and unexpected codes fall back to exact code-unit order for both.
        for code in [0i32, 99] {
            for a in samples {
                for b in samples {
                    let ord = cmp_wide_ci_with(a, b, 16, |_, _| code);
                    let eq = eq_wide_ci_with(a, b, 16, |_, _| code);
                    assert_eq!(ord, a.cmp(b));
                    assert_eq!(eq, ord == Ordering::Equal);
                }
            }
        }
        assert!(eq_wide_ci_with(&upper, &upper, 16, |_, _| 0));
        assert!(!eq_wide_ci_with(&upper, &lower, 16, |_, _| 0));

        // Length above the ordinal compare limit falls back without invoking the OS comparator.
        let never = |_: &[u16], _: &[u16]| -> i32 { panic!("comparator must not run above limit") };
        assert_eq!(cmp_wide_ci_with(&upper, &upper, 2, never), Ordering::Equal);
        assert!(eq_wide_ci_with(&upper, &upper, 2, never));
        assert_eq!(cmp_wide_ci_with(&upper, &lower, 2, never), Ordering::Less);
        assert!(!eq_wide_ci_with(&upper, &lower, 2, never));
        assert_eq!(cmp_wide_ci_with(&short, &upper, 2, never), Ordering::Less);
        assert!(!eq_wide_ci_with(&short, &upper, 2, never));

        // Differing lengths short-circuit equality without calling the comparator.
        assert!(!eq_wide_ci_with(&short, &upper, 16, never));
    }

    #[test]
    fn ntstatus_access_denied_keeps_native_win32_code() {
        let err = ntstatus_to_io_error(0xC000_0022_u32.cast_signed());
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert_eq!(err.raw_os_error(), Some(5));
    }

    #[test]
    fn walk_probe_and_cross_authority_volume_checks() {
        let (dir, tgt) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let root = dir.path().canonicalize().unwrap();
        let (file, junc, locked) = (
            root.join("regular.txt"),
            root.join("junc"),
            root.join("locked"),
        );
        std::fs::write(&file, b"ok").unwrap();
        std::fs::create_dir(&locked).unwrap();
        create_ntfs_junction(&junc, tgt.path()).unwrap();
        let probe = |p: &Path| inspect_walk_no_follow(p).unwrap();
        assert!(matches!(probe(&file), WalkProbe::Entry(_)));
        assert!(matches!(probe(&junc), WalkProbe::ReparseEntry(_)));
        assert!(matches!(
            probe(&junc.join("c")),
            WalkProbe::IntermediateReparse
        ));
        assert!(matches!(
            probe(&root.join("m/l")),
            WalkProbe::AbsentOrdinary
        ));
        assert!(matches!(
            probe(&file.join("c")),
            WalkProbe::BlockedByRegularFile(_)
        ));
        let del = OpenOptions::new()
            .access_mode(DELETE)
            .share_mode(SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&locked)
            .unwrap();
        assert_eq!(
            inspect_walk_no_follow(&locked.join("c"))
                .err()
                .unwrap()
                .raw_os_error(),
            Some(32)
        );
        drop(del);
        std::fs::remove_dir(&junc).unwrap();
        assert!(same_authority(Path::new(r"\\?\C:\a"), Path::new(r"c:\b")));
        for other in [r"\\localhost\C$\a", r"\\?\Z:\a"] {
            assert!(!same_authority(Path::new(r"\\?\C:\a"), Path::new(other)));
        }
        let wide = |s: &str| -> Vec<u16> { OsStr::new(s).encode_wide().chain(Some(0)).collect() };
        let (cr, zr, ur) = (wide(r"C:\"), wide(r"Z:\"), wide(r"\\localhost\C$\"));
        assert_denied(distinct_authority_volumes(42, 42, &zr, &cr, || true));
        assert_denied(distinct_authority_volumes(99, 42, &ur, &cr, || true));
        assert_denied(distinct_authority_volumes(99, 42, &zr, &cr, || false));
        assert!(distinct_authority_volumes(99, 42, &zr, &cr, || true).unwrap());
    }

    #[test]
    fn source_walk_bounds_components_and_deduplicates_popped_handles() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let work = root.join("work");
        let locked = root.join("locked");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&locked).unwrap();
        let note = work.join("note.txt");
        std::fs::write(&note, b"ok").unwrap();
        let plain_root = PathBuf::from(strip_verbatim(&root.to_string_lossy()));

        let mut repeated = plain_root.clone();
        for _ in 0..10 {
            repeated.push("work");
            repeated.push("..");
        }
        repeated.push("work");
        repeated.push("note.txt");
        let (_parent, _file, popped) = open_source_walk_pinned_no_follow(&repeated).unwrap();
        assert_eq!(popped.len(), 1);

        let _del = OpenOptions::new()
            .access_mode(DELETE)
            .share_mode(SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&locked)
            .unwrap();
        let mut over_budget = plain_root;
        for _ in 0..130 {
            over_budget.push("locked");
            over_budget.push("..");
        }
        over_budget.push("work");
        over_budget.push("note.txt");
        let err = open_source_walk_pinned_no_follow(&over_budget).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn system_executable_resolves_under_system_directory_and_rejects_paths() {
        let sys_dir = system_directory().unwrap();
        assert!(sys_dir.is_absolute());
        assert!(sys_dir.is_dir());

        for name in ["sort.exe", "findstr.exe"] {
            let exe = system_executable(name).unwrap();
            assert!(exe.is_absolute());
            assert_eq!(exe.parent(), Some(sys_dir.as_path()));
            assert_eq!(exe.file_name(), Some(OsStr::new(name)));
            assert!(exe.is_file());
        }

        for invalid in [
            "",
            ".",
            "..",
            r"sub\sort.exe",
            "sub/sort.exe",
            r"C:\Windows\System32\sort.exe",
            "C:sort.exe",
            "sort.exe\0",
        ] {
            let err = system_executable(invalid).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "case {invalid:?}");
        }
    }

    #[test]
    fn parse_local_drive_path_normalizes_separators_and_rejects_non_local() {
        let tmp = tempfile::tempdir().unwrap();
        let abs = std::path::absolute(tmp.path()).unwrap();
        let drive = match abs.components().next() {
            Some(std::path::Component::Prefix(prefix)) => match prefix.kind() {
                std::path::Prefix::Disk(letter) | std::path::Prefix::VerbatimDisk(letter) => {
                    letter.to_ascii_uppercase()
                }
                other => panic!("unexpected prefix {other:?}"),
            },
            other => panic!("unexpected root component {other:?}"),
        };
        let drv_upper = char::from(drive);
        let drv_lower = drv_upper.to_ascii_lowercase();
        let expected = (
            drive,
            vec![
                OsString::from("canopy"),
                OsString::from("workspaces"),
                OsString::from("alpha"),
            ],
        );
        for raw in [
            format!(r"{drv_upper}:\canopy\workspaces\alpha"),
            format!(r"{drv_lower}:/canopy//workspaces\\alpha/"),
            format!(r"\\?\{drv_upper}:\canopy\\workspaces\alpha"),
            format!(r"\\?\{drv_upper}:\\canopy\workspaces\alpha"),
        ] {
            assert_eq!(parse_local_drive_path(Path::new(&raw)).unwrap(), expected);
        }
        for bad in [
            r"\\server\share\alpha".to_owned(),
            r"\\?\UNC\server\share\alpha".to_owned(),
            format!(r"\\.\{drv_upper}:\canopy"),
            format!(r"\\?\{drv_upper}:\canopy/workspaces"),
            format!(r"\\?\{drv_upper}:\canopy\..\workspaces"),
            r"relative\path".to_owned(),
        ] {
            assert!(parse_local_drive_path(Path::new(&bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn local_drives_stamp_tracks_local_drive_and_volume_changes() {
        let live = local_drives_stamp().unwrap();
        assert_eq!(local_drives_stamp(), Some(live));
        assert_eq!(local_drives_stamp_with(0, |_| DRIVE_FIXED, |_| None), None);

        let mask_c = 1u32 << (b'C' - b'A');
        let mask_ce = mask_c | (1u32 << (b'E' - b'A'));
        let mask_cez = mask_ce | (1u32 << (b'Z' - b'A'));

        let s_c = local_drives_stamp_with(
            mask_c,
            |d| if d == b'C' { DRIVE_FIXED } else { 1 },
            |d| (d == b'C').then(|| vec![u16::from(b'1')]),
        )
        .unwrap();
        let s_ce = local_drives_stamp_with(
            mask_ce,
            |d| match d {
                b'C' => DRIVE_FIXED,
                b'E' => DRIVE_REMOVABLE,
                _ => 1,
            },
            |d| match d {
                b'C' => Some(vec![u16::from(b'1')]),
                b'E' => Some(vec![u16::from(b'2')]),
                _ => None,
            },
        )
        .unwrap();
        assert_ne!(s_c, s_ce);

        // Adding a remote drive does not alter the local drive stamp.
        let s_cez_remote = local_drives_stamp_with(
            mask_cez,
            |d| match d {
                b'C' => DRIVE_FIXED,
                b'E' => DRIVE_REMOVABLE,
                b'Z' => DRIVE_REMOTE,
                _ => 1,
            },
            |d| match d {
                b'C' => Some(vec![u16::from(b'1')]),
                b'E' => Some(vec![u16::from(b'2')]),
                _ => panic!("remote drives are not queried for volume names"),
            },
        )
        .unwrap();
        assert_eq!(s_ce, s_cez_remote);

        // Swapping the volume identity on an existing local drive letter moves the stamp.
        let s_ce_swapped = local_drives_stamp_with(
            mask_ce,
            |d| match d {
                b'C' => DRIVE_FIXED,
                b'E' => DRIVE_REMOVABLE,
                _ => 1,
            },
            |d| match d {
                b'C' => Some(vec![u16::from(b'1')]),
                b'E' => Some(vec![u16::from(b'3')]),
                _ => None,
            },
        )
        .unwrap();
        assert_ne!(s_ce, s_ce_swapped);
    }

    #[test]
    fn handle_ads_open_create_exclusive_and_stream_capability() {
        use std::io::{Read as _, Write as _};
        let temp = tempfile::tempdir().unwrap();
        let dir = open_dir_walk_no_follow(temp.path()).unwrap();
        assert!(volume_supports_named_streams(&dir).unwrap());
        assert!(!volume_is_refs(&dir).unwrap());
        for bad in ["", "a:b", r"a\b", "a/b", "bad\0name"] {
            let err = open_handle_ads(&dir, bad, FILE_READ_DATA, SHARE_ALL, false).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput);
        }
        let fp = temp.path().join("item.dat");
        std::fs::write(&fp, b"body").unwrap();
        let acc = FILE_READ_ATTRIBUTES | SYNCHRONIZE;
        let file = open_file_walk_no_follow(&fp, acc, SHARE_ALL).unwrap();
        for base in [&dir, &file] {
            let e =
                open_handle_ads(base, "fleet-gen", FILE_READ_DATA, SHARE_ALL, false).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::NotFound);
            let mut s =
                open_handle_ads(base, "fleet-gen", FILE_WRITE_DATA, SHARE_ALL, true).unwrap();
            s.write_all(b"v2-token").unwrap();
            s.sync_all().unwrap();
            drop(s);
            let e2 =
                open_handle_ads(base, "fleet-gen", FILE_WRITE_DATA, SHARE_ALL, true).unwrap_err();
            assert_eq!(e2.kind(), ErrorKind::AlreadyExists);
            let mut r =
                open_handle_ads(base, "fleet-gen", FILE_READ_DATA, SHARE_ALL, false).unwrap();
            let mut buf = Vec::new();
            r.read_to_end(&mut buf).unwrap();
            assert_eq!(buf, b"v2-token");
        }
    }

    #[test]
    fn canonicalize_checked_succeeds_when_read_attributes_is_denied() {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        struct DenyGuard(Vec<PathBuf>);
        impl Drop for DenyGuard {
            fn drop(&mut self) {
                for p in &self.0 {
                    let _ = std::process::Command::new("icacls.exe")
                        .arg(p)
                        .args(["/remove:d", "*S-1-1-0"])
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .creation_flags(CREATE_NO_WINDOW)
                        .status();
                }
            }
        }
        let run_icacls = |path: &Path, args: &[&str]| {
            let status = std::process::Command::new("icacls.exe")
                .arg(path)
                .args(args)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()
                .expect("spawn icacls");
            assert!(status.success(), "icacls {args:?} failed: {status}");
        };
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("parent");
        let root = parent.join("no-read-attrs");
        std::fs::create_dir_all(&root).unwrap();
        let expected = std::fs::canonicalize(&root).unwrap();
        let _guard = DenyGuard(vec![parent.clone(), root.clone()]);
        // NTFS grants implicit FILE_READ_ATTRIBUTES when parent allows list (RD);
        // denying RD on parent plus RA on root enforces FILE_READ_ATTRIBUTES denial.
        run_icacls(&root, &["/deny", "*S-1-1-0:(RA)"]);
        run_icacls(&parent, &["/deny", "*S-1-1-0:(RD)"]);

        let got = canonicalize_checked(&root, &|| Ok(())).unwrap();
        assert_eq!(got, expected);
    }

    #[test]
    fn long_path_normalization_stops_before_second_full_path_call_and_prepares_verbatim_root() {
        let mut long_path = PathBuf::from(r"C:\fleet_long_path_probe");
        while long_path.as_os_str().encode_wide().count() <= 270 {
            long_path.push("segment_1234567890_abcdefghij");
        }
        reset_full_path_call_count();
        let _ = canonicalize_checked(&long_path, &|| Ok(()));
        assert_eq!(full_path_call_count(), 2);

        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_flag = std::sync::Arc::clone(&cancelled);
        let _guard = set_follow_path_norm_hook(move || {
            hook_flag.store(true, std::sync::atomic::Ordering::Release);
        });
        reset_full_path_call_count();
        reset_native_open_count();
        let err = canonicalize_checked(&long_path, &|| {
            if cancelled.load(std::sync::atomic::Ordering::Acquire) {
                Err(io::Error::from(ErrorKind::TimedOut))
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(full_path_call_count(), 1);
        assert_eq!(native_open_count(), 0);

        let to_w = |s: &str| {
            let mut v: Vec<u16> = OsStr::new(s).encode_wide().collect();
            v.push(0);
            v
        };
        assert_eq!(
            prepare_verbatim_root(&to_w(r"C:\")).unwrap(),
            to_w(r"\\?\C:\")
        );
        assert_eq!(
            prepare_verbatim_root(&to_w(r"\\srv\sh\")).unwrap(),
            to_w(r"\\?\UNC\srv\sh\")
        );
        assert_eq!(
            prepare_verbatim_root(&to_w(r"\\?\C:\")).unwrap(),
            to_w(r"\\?\C:\")
        );
        assert!(prepare_verbatim_root(&to_w("relative")).is_err());
        let tmp = tempfile::tempdir().unwrap();
        let prefix = match tmp.path().components().next() {
            Some(std::path::Component::Prefix(p)) => p.as_os_str().to_string_lossy().into_owned(),
            other => panic!("unexpected root {other:?}"),
        };
        LAST_ROOT_OPEN_PATH.with(|s| s.borrow_mut().clear());
        assert!(open_dir_walk_no_follow(tmp.path()).is_ok());
        let opened = LAST_ROOT_OPEN_PATH.with(|s| s.borrow().clone());
        let expected_root = to_w(&format!(
            r"\\?\{}\",
            prefix.strip_prefix(r"\\?\").unwrap_or(&prefix)
        ));
        assert_eq!(opened, expected_root);
        let bads =
            r"C:\w\repo.|C:\w\repo |C:\w\a:b|C:\w\CON|C:\w\nul.txt\x|\\?\C:\w\.\x|\\?\C:\w\..\x";
        for b in bads.split('|') {
            let e = check_plain_path_components(Path::new(b)).unwrap_err();
            assert!(e.kind() == ErrorKind::InvalidInput && !e.to_string().contains(b));
        }
        let urls = "file://token@host/share/repo?secret=1|https://user:pass@host/repo?k=v|git@host:org/repo";
        let um = "expected a local Windows path, not a URL";
        for u in urls.split('|') {
            let e = check_plain_path_components(Path::new(u)).unwrap_err();
            assert!(e.kind() == ErrorKind::InvalidInput && e.to_string() == um);
        }
        let oks = r"C:\w\repo|..\repo|.\repo|\\?\C:\w\repo|C:\work\a@b|work\a@b";
        for ok in oks.split('|') {
            assert!(check_plain_path_components(Path::new(ok)).is_ok(), "{ok}");
        }
    }
}
