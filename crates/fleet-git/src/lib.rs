//! Budgeted git execution, bare mirrors, worktree lifecycle and status tracking.
//!
//! Every git invocation in fleet goes through [`GitRunner`]: a global
//! concurrency budget with priority classes, a per-mirror lock for mutating
//! operations, a fixed non-interactive environment and per-call timeouts.
//! On top of it sit pure [`parse`]rs, [`mirror`] and [`worktree`] operations,
//! a crash-resumable [`reaper`] for removed checkouts, one [`watch`]er per
//! mirror, and a single-flight [`status::StatusScheduler`].

pub mod attach;
pub mod diffstat;
pub mod error;
pub mod mirror;
pub mod parse;
pub mod reaper;
pub mod reuse;
pub mod runner;
pub mod seed;
mod sem;
pub mod source;
pub mod status;
mod untracked;
pub mod watch;
#[cfg(windows)]
mod win_job;
pub mod worktree;

#[cfg(windows)]
pub(crate) mod win_path {
    use std::ffi::{OsStr, OsString, c_void};
    use std::fs::File;
    use std::io;
    use std::mem::size_of;
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::os::windows::io::AsRawHandle as _;
    use std::path::{Path, PathBuf};

    const FILE_CASE_SENSITIVE_INFO_CLASS: i32 = 23;
    const FILE_CS_FLAG_CASE_SENSITIVE_DIR: u32 = 0x0000_0001;

    #[expect(
        unsafe_code,
        reason = "Win32 ordinal uppercase mapping matching CompareStringOrdinal"
    )]
    pub(crate) fn fold_ordinal_unit(unit: u16) -> u16 {
        #[link(name = "ntdll")]
        unsafe extern "system" {
            fn RtlUpcaseUnicodeChar(source_character: u16) -> u16;
        }
        // SAFETY: `RtlUpcaseUnicodeChar` is a total, pure UTF-16 code-unit map.
        unsafe { RtlUpcaseUnicodeChar(unit) }
    }

    pub(crate) fn fold_ordinal_wide(s: &OsStr) -> Vec<u16> {
        s.encode_wide().map(fold_ordinal_unit).collect()
    }

    /// Queries whether an open directory handle has NTFS per-directory case sensitivity enabled.
    #[expect(
        unsafe_code,
        reason = "Win32 GetFileInformationByHandleEx(FileCaseSensitiveInfo) query"
    )]
    pub(crate) fn dir_is_case_sensitive(dir: &File) -> io::Result<bool> {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetFileInformationByHandleEx(
                h_file: *mut c_void,
                file_information_class: i32,
                lp_file_information: *mut c_void,
                dw_buffer_size: u32,
            ) -> i32;
        }
        let mut flags = 0u32;
        let len = u32::try_from(size_of::<u32>()).unwrap_or(4);
        // SAFETY: `dir` owns a valid handle and `flags` matches `FILE_CASE_SENSITIVE_INFO` (4 bytes).
        let ok = unsafe {
            GetFileInformationByHandleEx(
                dir.as_raw_handle(),
                FILE_CASE_SENSITIVE_INFO_CLASS,
                (&raw mut flags).cast(),
                len,
            )
        };
        if ok != 0 {
            return Ok((flags & FILE_CS_FLAG_CASE_SENSITIVE_DIR) != 0);
        }
        let err = io::Error::last_os_error();
        if matches!(
            err.raw_os_error().map(i32::cast_unsigned),
            Some(1 | 50 | 87)
        ) {
            return Ok(false);
        }
        Err(err)
    }

    fn eq_ascii_w(a: &[u16], b: &[u8]) -> bool {
        a.len() == b.len()
            && a.iter()
                .zip(b)
                .all(|(&x, &y)| u8::try_from(x).is_ok_and(|c| c.eq_ignore_ascii_case(&y)))
    }

    fn is_drive_prefix(s: &[u16]) -> bool {
        s.len() >= 2
            && u8::try_from(s[0]).is_ok_and(|c| c.is_ascii_alphabetic())
            && s[1] == u16::from(b':')
    }

    fn is_valid_unc_tail(rest: &[u16]) -> bool {
        let sep = u16::from(b'\\');
        let Some(pos) = rest.iter().position(|&u| u == sep) else {
            return false;
        };
        let host = &rest[..pos];
        let after = &rest[pos + 1..];
        let share = after
            .iter()
            .position(|&u| u == sep)
            .map_or(after, |j| &after[..j]);
        let (dot, q, colon) = (u16::from(b'.'), u16::from(b'?'), u16::from(b':'));
        let is_dots = |s: &[u16]| s.is_empty() || s == [dot] || s == [dot, dot];
        !is_dots(host)
            && host != [q]
            && !host.iter().any(|&u| u == colon || u <= 0x20)
            && !is_dots(share)
            && !share.iter().any(|&u| u == colon || u < 0x20)
    }

    /// Strips `\\?\` for drive paths (`\\?\C:\...`) and `\\?\UNC\` for valid UNC paths
    /// losslessly in UTF-16. Leaves volume-GUID, device, and unsupported verbatim paths intact.
    pub(crate) fn strip_verbatim_wide(raw: &[u16]) -> Option<Vec<u16>> {
        if raw.len() < 4 || !eq_ascii_w(&raw[..4], br"\\?\") || raw.contains(&u16::from(b'/')) {
            return None;
        }
        if raw.len() > 8 && eq_ascii_w(&raw[..8], br"\\?\UNC\") && is_valid_unc_tail(&raw[8..]) {
            let mut out = Vec::with_capacity(raw.len() - 6);
            out.extend_from_slice(&[u16::from(b'\\'), u16::from(b'\\')]);
            out.extend_from_slice(&raw[8..]);
            return Some(out);
        }
        let rest = &raw[4..];
        if rest.len() >= 3 && is_drive_prefix(rest) && rest[2] == u16::from(b'\\') {
            return Some(rest.to_vec());
        }
        None
    }

    fn trim_norm_wide(s: &[u16], keep_verbatim_root: bool) -> &[u16] {
        let sep = u16::from(b'\\');
        if keep_verbatim_root {
            // Keep `\\?\Volume{...}\` root separator intact; trim trailing `\` only after a subpath.
            let Some(first_after) = s[4..].iter().position(|&u| u == sep).map(|p| p + 4) else {
                return s;
            };
            let mut end = s.len();
            while end > first_after + 1 && s[end - 1] == sep {
                end -= 1;
            }
            return &s[..end];
        }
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

    pub(crate) fn normalize_key_wide(path: &Path) -> Vec<u16> {
        let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
        let (buf, unstripped_verbatim) = if let Some(stripped) = strip_verbatim_wide(&raw) {
            (stripped, false)
        } else if raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\") {
            (raw, true)
        } else {
            let mut out = raw;
            for u in &mut out {
                if *u == u16::from(b'/') {
                    *u = u16::from(b'\\');
                }
            }
            (out, false)
        };
        trim_norm_wide(&buf, unstripped_verbatim).to_vec()
    }

    pub(crate) fn path_key_exact(path: &Path) -> PathBuf {
        PathBuf::from(OsString::from_wide(&normalize_key_wide(path)))
    }

    pub(crate) fn validate_path(path: &Path, check_len: bool) -> Result<PathBuf, crate::GitError> {
        let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
        let err = |why: &str| {
            Err(crate::GitError::InvalidInput(format!(
                "{why}: {}",
                path.display()
            )))
        };
        let (bs, sl, dot, sp, col) = (
            u16::from(b'\\'),
            u16::from(b'/'),
            u16::from(b'.'),
            u16::from(b' '),
            u16::from(b':'),
        );
        let is_verbatim = raw.len() >= 4 && eq_ascii_w(&raw[..4], br"\\?\");
        let plain: &[u16] = if raw.len() >= 8 && eq_ascii_w(&raw[..8], br"\\?\UNC\") {
            return err("Windows network path is unsupported for git");
        } else if is_verbatim {
            match &raw[4..] {
                r if r.len() >= 3 && is_drive_prefix(r) && r[2] == bs && !raw.contains(&sl) => r,
                _ => return err("Windows verbatim path is unsupported for git"),
            }
        } else if raw.len() >= 2 && (raw[0] == bs || raw[0] == sl) && (raw[1] == bs || raw[1] == sl)
        {
            return err("Windows network or device path is unsupported for git");
        } else {
            &raw
        };

        let mut first = !matches!(plain.first().copied(), Some(u) if u == bs || u == sl);
        for seg in plain
            .split(|&u| u == bs || u == sl)
            .filter(|s| !s.is_empty())
        {
            if (std::mem::take(&mut first) && seg.len() == 2 && is_drive_prefix(seg))
                || (!is_verbatim && (seg == [dot] || seg == [dot, dot]))
            {
                continue;
            }
            if seg == [dot] || seg == [dot, dot] {
                return err("Windows verbatim path contains relative segment");
            }
            if seg.contains(&col) {
                return err("Windows path component contains a colon");
            }
            if matches!(seg.last().copied(), Some(u) if u == dot || u == sp) {
                return err("Windows path component ends with a dot or space");
            }
            if fleet_core::win_fs::is_reserved_device_name(&String::from_utf16_lossy(seg)) {
                return err("Windows path contains a reserved device name");
            }
        }
        if check_len && plain.len() > crate::MAX_WIN_GIT_PATH_UNITS {
            return err(&format!(
                "Windows path length {} exceeds the {}-character limit for git",
                plain.len(),
                crate::MAX_WIN_GIT_PATH_UNITS
            ));
        }
        Ok(PathBuf::from(OsString::from_wide(plain)))
    }

    const UNSUPPORTED_WIN_FILE_URL: &str = "unsupported Windows file:// URL; use a local drive path or an unencoded file:///C:/... URL";

    fn open_dir_id(path: &Path) -> io::Result<fleet_core::win_fs::StableFileId> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let file = std::fs::OpenOptions::new()
            .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
            .share_mode(fleet_core::win_fs::SHARE_ALL)
            .custom_flags(0x0200_0000) // FILE_FLAG_BACKUP_SEMANTICS
            .open(path)?;
        fleet_core::win_fs::file_identity(&file)?.stable_id()
    }

    pub(crate) fn verified_plain_dir_path_with(
        path: &Path,
        mut id_of: impl FnMut(&Path) -> io::Result<fleet_core::win_fs::StableFileId>,
    ) -> Result<PathBuf, crate::GitError> {
        let plain = validate_path(path, false)?;
        if path == plain {
            return Ok(plain);
        }
        let expected = match id_of(path) {
            Ok(id) => id,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(plain),
            Err(e) => return Err(crate::GitError::io("verify git path", e)),
        };
        let bad = |why: &str| crate::GitError::InvalidInput(format!("{why}: {}", path.display()));
        let actual = id_of(&plain).map_err(|_| bad("plain Windows path cannot be verified"))?;
        if expected != actual {
            return Err(bad("plain Windows path resolves to a different folder"));
        }
        Ok(plain)
    }

    pub(crate) fn verified_plain_dir_path(path: &Path) -> Result<PathBuf, crate::GitError> {
        verified_plain_dir_path_with(path, open_dir_id)
    }

    fn decode_win_file_pct(rest: &str) -> Option<String> {
        if rest.contains(['?', '#']) {
            return None;
        }
        let rest = rest
            .get(..10)
            .filter(|p| p.eq_ignore_ascii_case("localhost/"))
            .map_or(rest, |_| &rest[9..]);
        let b = rest.strip_prefix('/')?.as_bytes();
        if b.len() < 3 || !b[0].is_ascii_alphabetic() || b[1] != b':' || b[2] != b'/' {
            return None;
        }
        let (mut out, mut i) = (Vec::with_capacity(b.len()), 0);
        while i < b.len() {
            if b[i] == b'%' {
                let hex = std::str::from_utf8(b.get(i + 1..i + 3)?).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            } else {
                out.push(if b[i] == b'/' { b'\\' } else { b[i] });
                i += 1;
            }
        }
        String::from_utf8(out).ok()
    }

    pub(crate) fn git_clone_source_arg(source: &str) -> Result<OsString, crate::GitError> {
        if let Some((scheme, rest)) = source.split_once("://")
            && scheme.eq_ignore_ascii_case("file")
        {
            if rest.contains('%') {
                let msg = decode_win_file_pct(rest).map_or_else(
                    || UNSUPPORTED_WIN_FILE_URL.to_owned(),
                    |p| {
                        format!(
                            "file:// URL contains percent encoding (folder: {p}); rename the folder to avoid percent-encoded characters, or pass the plain path when not using git URL options"
                        )
                    },
                );
                return Err(crate::GitError::InvalidInput(msg));
            }
            let path =
                fleet_core::file_uri::parse_unencoded_local_file_url(source).ok_or_else(|| {
                    crate::GitError::InvalidInput(UNSUPPORTED_WIN_FILE_URL.to_owned())
                })?;
            validate_path(&path, true)?;
            return Ok(OsString::from(source));
        }
        let b = source.as_bytes();
        let win_local = (b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':')
            || source.starts_with(r"\\")
            || source.starts_with("//");
        let is_scp = !win_local
            && source
                .find(':')
                .is_some_and(|i| i >= 1 && !source[..i].contains(['\\', '/']));
        if !win_local && (source.contains("://") || is_scp) {
            return Ok(OsString::from(source));
        }
        validate_path(Path::new(source), true).map(PathBuf::into_os_string)
    }
}

/// Whether seed refusal and non-missing metadata or Git probe errors stop a
/// clone without URL fallback. Enabled on Windows.
pub const WINDOWS_SEED_REFUSAL_IS_FINAL: bool = cfg!(windows);

/// Maximum plain Windows path length (UTF-16 code units) passed to Git CLI
/// arguments (`worktree add` and `clone`).
pub const MAX_WIN_GIT_PATH_UNITS: usize = 200;

/// Validates a path for a Git CLI argument and converts a Windows verbatim
/// drive path (`\\?\C:\...`) to its plain form (`C:\...`).
///
/// # Errors
///
/// On Windows, returns [`GitError::InvalidInput`] before Git starts for
/// `\\?\UNC\...`, network or device prefixes (`\\.\`, `//?/`, `//./`, `\\`,
/// `//`), non-drive colons, components ending in a dot or space, reserved DOS
/// device names, or paths exceeding [`MAX_WIN_GIT_PATH_UNITS`].
pub fn git_path_arg(path: &std::path::Path) -> Result<std::path::PathBuf, GitError> {
    #[cfg(windows)]
    {
        win_path::validate_path(path, true)
    }
    #[cfg(not(windows))]
    {
        Ok(path.to_owned())
    }
}

/// Validates Windows path prefixes and component names before filesystem resolution,
/// without enforcing [`MAX_WIN_GIT_PATH_UNITS`].
pub fn check_win_path_components(path: &std::path::Path) -> Result<(), GitError> {
    #[cfg(windows)]
    {
        win_path::validate_path(path, false).map(|_| ())
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

/// Validates a `git clone` source argument, leaving remote URLs unchanged and
/// normalizing local Windows paths via [`git_path_arg`].
///
/// # Errors
///
/// Returns [`GitError::InvalidInput`] when a local Windows path fails
/// [`git_path_arg`].
pub fn git_clone_source_arg(source: &str) -> Result<std::ffi::OsString, GitError> {
    #[cfg(windows)]
    {
        win_path::git_clone_source_arg(source)
    }
    #[cfg(not(windows))]
    {
        Ok(std::ffi::OsString::from(source))
    }
}

pub(crate) fn path_key(path: &std::path::Path) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStringExt as _;

        let mut units = win_path::normalize_key_wide(path);
        for u in &mut units {
            *u = win_path::fold_ordinal_unit(*u);
        }
        std::path::PathBuf::from(std::ffi::OsString::from_wide(&units))
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

#[cfg(windows)]
pub(crate) fn strip_verbatim_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    match win_path::strip_verbatim_wide(&raw) {
        Some(stripped) => std::path::PathBuf::from(std::ffi::OsString::from_wide(&stripped)),
        None => path.to_owned(),
    }
}

pub use diffstat::{
    CommittedCache, DiffBase, DiffCache, DiffInputs, DiffStats, LineDelta, UncommittedCache,
};
pub use error::GitError;
pub use parse::{Tracking, WorktreeEntry};
pub use reaper::Reaper;
pub use runner::{
    GitCall, GitOutput, GitRunner, GitStats, Priority, RepoGuard, RunnerConfig, WaitStats,
};
pub use status::{
    DiffInputsProvider, SchedulerStats, StatusScheduler, StatusUpdate, status, status_with_diff,
    tracking,
};
pub use watch::{MAIN_CHECKOUT, MirrorWatcher, ProbeStop, Roots, WatchConfig, WatchEvent};

#[cfg(all(test, windows))]
#[expect(
    unsafe_code,
    reason = "test fixtures for NTFS junctions and per-directory case sensitivity"
)]
pub(crate) mod win_test_util {
    use std::ffi::{OsStr, c_void};
    use std::io;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::fs::OpenOptionsExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::path::Path;
    use std::ptr::{self, null_mut};

    const FILE_WRITE_ATTRIBUTES: u32 = 0x0000_0100;
    const FILE_READ_ATTRIBUTES: u32 = 0x0000_0080;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_CASE_SENSITIVE_INFO_CLASS: i32 = 23;
    const FILE_CS_FLAG_CASE_SENSITIVE_DIR: u32 = 0x0000_0001;
    const INVALID_H: *mut c_void = ptr::without_provenance_mut(usize::MAX);

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            n: *const u16,
            a: u32,
            s: u32,
            sa: *const c_void,
            d: u32,
            f: u32,
            t: *mut c_void,
        ) -> *mut c_void;
        fn DeviceIoControl(
            h: *mut c_void,
            code: u32,
            ib: *const u8,
            il: u32,
            ob: *mut c_void,
            ol: u32,
            br: *mut u32,
            ov: *mut c_void,
        ) -> i32;
        fn SetFileInformationByHandle(
            h: *mut c_void,
            class: i32,
            buf: *const c_void,
            len: u32,
        ) -> i32;
    }

    pub(crate) fn set_dir_case_sensitive(dir: &Path) -> io::Result<()> {
        let f = std::fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES | FILE_READ_ATTRIBUTES)
            .share_mode(fleet_core::win_fs::SHARE_ALL)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)?;
        let flags = FILE_CS_FLAG_CASE_SENSITIVE_DIR;
        let len = u32::try_from(size_of::<u32>()).unwrap_or(4);
        // SAFETY: `f` owns a valid directory handle with `FILE_WRITE_ATTRIBUTES`.
        let ok = unsafe {
            SetFileInformationByHandle(
                f.as_raw_handle(),
                FILE_CASE_SENSITIVE_INFO_CLASS,
                (&raw const flags).cast(),
                len,
            )
        };
        if ok != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(crate) fn create_ntfs_junction(junction: &Path, target: &Path) -> io::Result<()> {
        std::fs::create_dir(junction)?;
        let print = crate::strip_verbatim_path(&target.canonicalize()?)
            .to_string_lossy()
            .into_owned();
        let sub = format!(r"\??\{print}");
        let sw: Vec<u16> = OsStr::new(&sub).encode_wide().collect();
        let pw: Vec<u16> = OsStr::new(&print).encode_wide().collect();
        let sb = u16::try_from(sw.len() * 2)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let pb = u16::try_from(pw.len() * 2)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let dlen = 8u16 + sb + 2 + pb + 2;
        let mut buf = Vec::with_capacity(8 + usize::from(dlen));
        buf.extend_from_slice(&0xA000_0003u32.to_le_bytes());
        for w in [dlen, 0, 0, sb, sb + 2, pb] {
            buf.extend_from_slice(&w.to_le_bytes());
        }
        for u in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
            buf.extend_from_slice(&u.to_le_bytes());
        }
        let jw: Vec<u16> = junction.as_os_str().encode_wide().chain(Some(0)).collect();
        let len =
            u32::try_from(buf.len()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let mut ret = 0u32;
        // SAFETY: `jw` is NUL-terminated UTF-16; `FSCTL_SET_REPARSE_POINT` receives valid `buf`.
        unsafe {
            let raw = CreateFileW(
                jw.as_ptr(),
                0x4000_0000,
                fleet_core::win_fs::SHARE_ALL,
                ptr::null(),
                3,
                0x0220_0000,
                null_mut(),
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
                null_mut(),
                0,
                &raw mut ret,
                null_mut(),
            );
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
}

#[cfg(all(test, windows))]
mod win_path_tests {
    use std::ffi::{OsStr, OsString};
    use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
    use std::path::{Path, PathBuf};

    use super::{path_key, strip_verbatim_path};

    fn wide_path(pre: &str, code: u16, tail: &str) -> PathBuf {
        let units: Vec<u16> = OsStr::new(pre)
            .encode_wide()
            .chain(Some(code))
            .chain(OsStr::new(tail).encode_wide())
            .collect();
        PathBuf::from(OsString::from_wide(&units))
    }

    #[test]
    fn windows_path_key_matches_ordinal_case_folding_and_distinguishes_surrogates() {
        let samples = [
            PathBuf::from("C:\\wt\\\u{039F}\u{0394}\u{039F}\u{03A3}"),
            PathBuf::from("c:/WT/\u{03BF}\u{03B4}\u{03BF}\u{03C3}/"),
            PathBuf::from("\\\\?\\C:\\wt\\\u{039F}\u{0394}\u{039F}\u{03A3}"),
            PathBuf::from("C:\\wt\\\u{03BF}\u{03B4}\u{03BF}\u{03C2}"),
            PathBuf::from("C:\\wt\\caf\u{00E9}"),
            PathBuf::from("c:/WT/CAF\u{00C9}"),
            PathBuf::from("C:\\wt\\\u{00DF}"),
            PathBuf::from(r"C:\wt\ss"),
            PathBuf::from("C:\\wt\\\u{0130}"),
            PathBuf::from("C:\\wt\\\u{212A}"),
            PathBuf::from(r"C:\wt\k"),
            PathBuf::from(r"C:\"),
            PathBuf::from("C:"),
            PathBuf::from(r"\\server\share\repo\"),
            PathBuf::from(r"\\?\UNC\SERVER\SHARE\REPO"),
            wide_path(r"C:\wt\", 0xD800, ""),
            wide_path(r"c:/WT/", 0xD800, r"\"),
            wide_path(r"C:\wt\", 0xD801, ""),
            wide_path(r"C:\wt\", 0xFFFD, ""),
        ];
        for a in &samples {
            for b in &samples {
                assert_eq!(
                    path_key(a) == path_key(b),
                    fleet_core::win_fs::path_eq_ci(a, b),
                    "mismatch for {a:?} vs {b:?}"
                );
            }
        }
        assert_eq!(
            path_key(Path::new("C:\\wt\\\u{039F}\u{0394}\u{039F}\u{03A3}")),
            path_key(Path::new("C:\\wt\\\u{03BF}\u{03B4}\u{03BF}\u{03C3}"))
        );
        assert_ne!(path_key(Path::new("C:")), path_key(Path::new(r"C:\")));
        assert_ne!(
            path_key(&wide_path(r"C:\wt\", 0xD800, "")),
            path_key(&wide_path(r"C:\wt\", 0xD801, ""))
        );
        assert_ne!(
            path_key(&wide_path(r"C:\wt\", 0xD800, "")),
            path_key(&wide_path(r"C:\wt\", 0xFFFD, ""))
        );
        assert_ne!(
            path_key(Path::new(
                r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\repo"
            )),
            path_key(Path::new(
                r"Volume{01234567-89ab-cdef-0123-456789abcdef}\repo"
            ))
        );
    }

    #[test]
    fn strip_verbatim_path_handles_supported_namespaces_and_keeps_device_paths() {
        assert_eq!(
            strip_verbatim_path(Path::new(r"\\?\C:\work\repo")),
            PathBuf::from(r"C:\work\repo")
        );
        assert_eq!(
            strip_verbatim_path(Path::new(r"\\?\C:\")),
            PathBuf::from(r"C:\")
        );
        assert_eq!(
            strip_verbatim_path(Path::new(r"\\?\UNC\server\share\repo")),
            PathBuf::from(r"\\server\share\repo")
        );
        assert_eq!(
            strip_verbatim_path(Path::new(r"\\?\unc\server\share\repo")),
            PathBuf::from(r"\\server\share\repo")
        );
        assert_eq!(
            strip_verbatim_path(&wide_path(r"\\?\C:\work\", 0xD800, r"\repo")),
            wide_path(r"C:\work\", 0xD800, r"\repo")
        );
        assert_eq!(
            strip_verbatim_path(&wide_path(r"\\?\UNC\srv\sh\", 0xD800, "")),
            wide_path(r"\\srv\sh\", 0xD800, "")
        );
        for keep in [
            r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\repo",
            r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\",
            r"\\?\GLOBALROOT\Device\HarddiskVolume1\repo",
            r"\\?\PhysicalDrive0",
            r"\\?\C:",
            r"\\?\C:/work/repo",
            r"\\?\UNC\",
            r"\\?\UNC\server\",
            r"\\.\pipe\fleet",
            r"\\.\C:\work\repo",
            r"C:\work\repo",
        ] {
            assert_eq!(
                strip_verbatim_path(Path::new(keep)),
                PathBuf::from(keep),
                "{keep}"
            );
        }
    }

    #[test]
    fn git_path_arg_strips_drive_verbatim_and_refuses_unsafe_windows_paths() {
        use crate::{MAX_WIN_GIT_PATH_UNITS, git_clone_source_arg, git_path_arg};

        assert_eq!(
            git_path_arg(Path::new(r"\\?\C:\work\repo")).unwrap(),
            PathBuf::from(r"C:\work\repo")
        );
        // Exact boundary: 200 UTF-16 code units allowed, 201 refused.
        let at_limit = format!(r"\\?\C:\{}", "a".repeat(MAX_WIN_GIT_PATH_UNITS - 3));
        assert_eq!(
            git_path_arg(Path::new(&at_limit))
                .unwrap()
                .to_string_lossy()
                .len(),
            MAX_WIN_GIT_PATH_UNITS
        );
        let over_limit = format!(r"\\?\C:\{}", "a".repeat(MAX_WIN_GIT_PATH_UNITS - 2));
        let err = git_path_arg(Path::new(&over_limit))
            .unwrap_err()
            .to_string();
        assert!(err.contains("200") && err.contains(&over_limit), "{err}");

        for bad in [
            r"\\?\UNC\server\share\repo",
            r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\repo",
            r"\\?\C:/work/repo",
            r"\\.\pipe\foo",
            r"\\.\C:\foo",
            r"//?/C:/foo",
            r"//?/UNC/server/share",
            r"//./pipe/foo",
            r"\\server\share\repo",
            r"//server/share/repo",
            r"\\?\C:\work\trail.",
            r"\\?\C:\work\trail \child",
            r"C:\work\CON",
            r"\\?\C:\work\nul.txt\repo",
            r"C:\work\com1",
            r"C:\work\LPT9.tar.gz",
            r"C:\work\aux .txt",
            r"C:\work\con:$DATA",
            r"C:\work\a:b",
            "C:\\work\\COM\u{00b2}",
            "C:\\work\\LPT\u{00b9}.txt",
            r"\\?\C:\work\.\repo",
            r"\\?\C:\work\..\repo",
            "/C:/repo",
        ] {
            let e = git_path_arg(Path::new(bad)).unwrap_err().to_string();
            assert!(e.contains(bad), "missing path in error for {bad}: {e}");
        }
        for ok in [
            r"C:\work\console",
            r"C:\work\com0",
            r"C:\work\lpt10",
            r"C:\work\.\..\ok",
        ] {
            assert!(git_path_arg(Path::new(ok)).is_ok(), "{ok}");
        }
        // Remote URLs pass through clone source arg untouched; local and file:// paths validate.
        for remote in [
            "https://github.com/org/con.git",
            "ssh://git@github.com/org/con.git",
            "git@github.com:org/con.git",
            "1:repo.git",
        ] {
            assert_eq!(git_clone_source_arg(remote).unwrap(), OsStr::new(remote));
        }
        assert_eq!(
            git_clone_source_arg("file:///C:/work/repo").unwrap(),
            OsStr::new("file:///C:/work/repo")
        );
        assert_eq!(
            git_clone_source_arg(r"\\?\C:\work\src").unwrap(),
            OsStr::new(r"C:\work\src")
        );
        assert!(crate::check_win_path_components(Path::new(&over_limit)).is_ok());
        assert!(crate::check_win_path_components(Path::new(r"\\?\C:\work\repo.")).is_err());
        let pct = git_clone_source_arg("file:///C:/My%20Repos/x")
            .unwrap_err()
            .to_string();
        assert!(
            pct.contains(r"(folder: C:\My Repos\x)")
                && pct.contains("when not using git URL options"),
            "{pct}"
        );
        for sensitive in [
            "file://user:secret@host/repo",
            "file:///C:/repo?token=secret",
            "file:///C:/My%20Repos/x?token=secret",
            "file:///C:/My%20Repos/x#secret",
        ] {
            let err = git_clone_source_arg(sensitive).unwrap_err().to_string();
            assert!(!err.contains("secret") && !err.contains("token"), "{err}");
        }
        let over_url = format!("file:///C:/{}", "a".repeat(MAX_WIN_GIT_PATH_UNITS));
        for bad_src in [
            r"\\?\UNC\server\share\src",
            r"\\server\share\src",
            r"//server/share/src",
            "C://work/con",
            "C:repo",
            "FILE:///C:/work/CON",
            over_url.as_str(),
        ] {
            assert!(git_clone_source_arg(bad_src).is_err(), "{bad_src}");
        }
    }

    #[tokio::test]
    async fn real_windows_git_accepts_verbatim_paths_and_refuses_bad_paths_before_spawn() {
        use crate::{GitCall, GitError, GitRunner, Priority, RunnerConfig, mirror, seed, worktree};

        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        assert!(root.to_string_lossy().starts_with(r"\\?\"));
        let (r, p, main_ref) = (
            GitRunner::new(RunnerConfig::default()),
            Priority::Interactive,
            "refs/remotes/origin/main",
        );

        let src = root.join("src");
        std::fs::create_dir(&src).unwrap();
        let src_plain = strip_verbatim_path(&src);
        std::fs::write(src.join("README.md"), b"hello\n").unwrap();
        for args in [
            &["init", "-b", "main"][..],
            &["config", "user.email", "t@example.com"],
            &["config", "user.name", "Test"],
            &["add", "."],
            &["commit", "-m", "init"],
        ] {
            r.run(GitCall::new(args.iter().copied()).cwd(&src_plain))
                .await
                .unwrap();
        }

        // clone --bare with verbatim source and verbatim mirror succeeds.
        let (mirror_dir, src_str) = (root.join("mirror.git"), src.to_string_lossy().into_owned());
        let outcome = mirror::clone_mirror(&r, &src_str, &mirror_dir)
            .await
            .unwrap();
        assert_eq!(outcome.default_branch, "main");
        let (fm, fu) = (
            root.join("f.git"),
            format!("file:///{}", src_plain.to_string_lossy().replace('\\', "/")),
        );
        mirror::clone_mirror(&r, &fu, &fm).await.unwrap();
        let fc = GitCall::new(["config", "--get", "remote.origin.url"]).git_dir(&fm);
        assert_eq!(r.run(fc).await.unwrap().stdout_trimmed(), fu);

        // --git-dir with verbatim mirror succeeds, and a 210-char plain --git-dir is not refused.
        let tip = r
            .run(GitCall::new(["rev-parse", "--verify", main_ref]).git_dir(&mirror_dir))
            .await
            .unwrap();
        assert_ne!(tip.stdout_trimmed(), "");
        let mut dir210 = strip_verbatim_path(&root);
        let mut rem = 210usize
            .checked_sub(dir210.as_os_str().encode_wide().count())
            .expect("tempdir path shorter than 210 chars");
        while rem > 40 {
            dir210.push("d".repeat(30));
            rem -= 31;
        }
        dir210.push("g".repeat(rem - 1));
        assert_eq!(dir210.as_os_str().encode_wide().count(), 210);
        std::fs::create_dir_all(&dir210).unwrap();
        r.run(GitCall::new(["init", "--bare", "--quiet"]).arg(&dir210))
            .await
            .unwrap();
        let is_bare = r
            .run(GitCall::new(["rev-parse", "--is-bare-repository"]).git_dir(&dir210))
            .await
            .unwrap();
        assert_eq!(is_bare.stdout_trimmed(), "true");

        // worktree add with verbatim mirror and verbatim checkout path succeeds.
        let wt_dir = root.join("wt-1");
        worktree::add(&r, &mirror_dir, &wt_dir, "feat-1", main_ref, p)
            .await
            .unwrap();
        assert!(wt_dir.join(".git").is_file() && wt_dir.join("README.md").is_file());

        // seed_mirror with verbatim seed and verbatim mirror succeeds.
        let (seeded_mirror, url) = (
            root.join("seeded.git"),
            "https://example.invalid/org/repo.git",
        );
        for args in [
            &["remote", "add", "origin", url][..],
            &["update-ref", main_ref, "HEAD"],
            &["symbolic-ref", "refs/remotes/origin/HEAD", main_ref],
        ] {
            r.run(GitCall::new(args.iter().copied()).cwd(&src_plain))
                .await
                .unwrap();
        }
        assert_eq!(
            seed::seed_mirror(&r, url, &src, &seeded_mirror)
                .await
                .unwrap()
                .default_branch,
            "main"
        );

        // Refused paths fail with InvalidInput before spawning any git process.
        let spawned_before = r.stats().spawned_total;
        let long_wt = PathBuf::from(format!(
            r"\\?\C:\{}",
            "x".repeat(crate::MAX_WIN_GIT_PATH_UNITS)
        ));
        for bad in [
            PathBuf::from(r"\\?\UNC\server\share\wt"),
            root.join("bad."),
            root.join("con"),
            long_wt,
        ] {
            assert!(matches!(
                worktree::add(&r, &mirror_dir, &bad, "never", main_ref, p).await,
                Err(GitError::InvalidInput(_))
            ));
            assert!(matches!(
                mirror::clone_mirror(&r, &src_str, &bad).await,
                Err(GitError::InvalidInput(_))
            ));
        }
        assert_eq!(r.stats().spawned_total, spawned_before);
    }
}

#[cfg(test)]
#[cfg(windows)]
mod win_runner_path_tests {
    use std::io;
    use std::path::Path;

    use crate::{GitCall, GitError, GitRunner, RunnerConfig, win_path};

    #[tokio::test]
    async fn runner_refuses_dotted_verbatim_cwd_and_verifies_stripped_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let normal = root.join("repo");
        let dotted = root.join("repo.");
        std::fs::create_dir(&normal).unwrap();
        std::fs::create_dir(&dotted).unwrap();

        let runner = GitRunner::new(RunnerConfig::default());
        let before = runner.stats().spawned_total;
        let res = runner.run(GitCall::new(["--version"]).cwd(&dotted)).await;
        let _ = std::fs::remove_dir(&dotted);
        assert!(matches!(res, Err(GitError::InvalidInput(_))), "{res:?}");
        assert_eq!(runner.stats().spawned_total, before);

        let v = Path::new(r"\\?\C:\work\repo");
        let mismatch = win_path::verified_plain_dir_path_with(v, |p| {
            Ok(if p == v { (1, 10) } else { (1, 20) })
        });
        assert!(matches!(mismatch, Err(GitError::InvalidInput(_))));
        let missing_plain = win_path::verified_plain_dir_path_with(v, |p| {
            if p == v {
                Ok((1, 10))
            } else {
                Err(io::ErrorKind::NotFound.into())
            }
        });
        assert!(matches!(missing_plain, Err(GitError::InvalidInput(_))));
        let same = win_path::verified_plain_dir_path_with(v, |_| Ok((1, 10)));
        assert_eq!(same.unwrap(), Path::new(r"C:\work\repo"));
    }
}

#[cfg(test)]
#[cfg(not(windows))]
mod unix_source_tests {
    #[test]
    fn non_windows_file_url_passes_through_unchanged() {
        let u = "file:///C:/My%20Repos/x";
        assert_eq!(
            crate::git_clone_source_arg(u).unwrap(),
            std::ffi::OsStr::new(u)
        );
    }
}
