//! Private, descriptor-relative storage of fleet-owned secret values.
//!
//! Entry ids are hashed, never interpreted as paths. Every operation reopens
//! and checks the vault directory; operations use that descriptor so replacing
//! the directory path cannot redirect a write after the check.

use std::fs::File;
#[cfg(any(unix, windows))]
use std::io::{Read as _, Write as _};
#[cfg(any(unix, windows))]
use std::path::Path;
use std::path::PathBuf;

use fleet_harness::endpoint::Secret;
use sha2::{Digest as _, Sha256};

use super::SecretError;

/// Storage backend for fleet-owned static credentials and future token sets.
pub trait Vault: Send + Sync + std::fmt::Debug {
    /// Atomically replaces one entry. Blocking; call off the async executor.
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError>;
    /// Reads one entry in full, or returns `None` if absent.
    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError>;
    /// Removes one entry, idempotently.
    fn delete(&self, id: &str) -> Result<(), SecretError>;
    /// Whether `put(id, ..)` can store a value now (a sealed entry needs the
    /// OS keychain), checked before work whose result must be stored.
    fn writable(&self, _id: &str) -> Result<(), SecretError> {
        Ok(())
    }
    /// Whether sealed entries can be read now without asking the OS keychain
    /// (the key is in memory, or a request already in flight was answered).
    /// Never prompts; background retries check it first.
    fn key_ready(&self) -> bool {
        true
    }
    /// The archived vault headers (`sealed`'s lost headers). None by default.
    fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
        Ok(Vec::new())
    }
    /// How many entries are not sealed records yet (headers and temporaries
    /// aside). A count for a report: never names or values.
    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        Ok(0)
    }
}

/// File backend rooted at `$FLEET_HOME/secrets`.
#[derive(Debug)]
pub struct FileVault {
    dir: PathBuf,
}

/// Serializes vault renames and unlinks (exclusive) with `file:` reads, which
/// hold it shared across open, [`refuse_opened`] and read: an entry cannot be
/// replaced or deleted between "this descriptor is not a vault entry" and the
/// read. Process-wide: one daemon owns one vault; uncontended in practice.
pub(super) static LOCK: parking_lot::RwLock<()> = parking_lot::RwLock::new(());

// Every entry is stored sealed (`super::sealed`), so the file holds the sealed
// size. OAuth entries contain access/refresh JWTs and validated discovery
// metadata; each upstream response is capped at 256 KiB, and their aggregate
// stays bounded.
#[cfg(any(unix, windows))]
fn entry_limit(id: &str) -> usize {
    super::sealed::sealed_len(super::sealed::plaintext_limit(id))
}

fn unavailable() -> SecretError {
    SecretError::Unavailable("fleet secret vault is unavailable or not private".into())
}

impl FileVault {
    /// Creates and checks a private vault. Existing permissions are checked,
    /// never silently tightened. Temporaries a crash left behind are removed.
    /// Blocking; call off the async executor.
    pub fn open(dir: impl Into<PathBuf>) -> Result<Self, SecretError> {
        let this = Self { dir: dir.into() };
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            match std::fs::DirBuilder::new().mode(0o700).create(&this.dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(unavailable()),
            }
        }
        #[cfg(windows)]
        {
            let (u, abs) = (
                |_| unavailable(),
                std::path::absolute(&this.dir).map_err(|_| unavailable())?,
            );
            match crate::win_fs::open_existing_private_dir(&abs) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let _ = crate::win_fs::create_private_dir(&abs).map_err(u)?;
                }
                Err(_) => return Err(unavailable()),
            }
        }
        #[cfg(not(any(unix, windows)))]
        std::fs::create_dir(&this.dir)
            .or_else(|e| {
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    Ok(())
                } else {
                    Err(e)
                }
            })
            .map_err(|_| unavailable())?;
        this.directory()?;
        #[cfg(any(unix, windows))]
        this.remove_temporaries()?;
        Ok(this)
    }

    /// Removes the `.tmp-*` files a crash left between a write and its rename.
    /// One left by a daemon before sealing holds a plaintext value. The daemon
    /// opens its vault once, under its instance lock and before any read, so
    /// every migration runs after this; the write lock keeps it from racing a
    /// write in this process.
    #[cfg(unix)]
    fn remove_temporaries(&self) -> Result<(), SecretError> {
        use rustix::fs::{AtFlags, unlinkat};
        let _exclusive = LOCK.write();
        let dir = self.directory()?;
        let temporaries = Self::files(&dir, |name| name.starts_with(".tmp-"))?;
        for name in &temporaries {
            unlinkat(&dir, name.as_str(), AtFlags::empty()).map_err(|_| unavailable())?;
        }
        if !temporaries.is_empty() {
            dir.sync_all().map_err(|_| unavailable())?;
        }
        Ok(())
    }

    /// The names of the regular files in `dir` that `keep` accepts, listed
    /// through the open descriptor.
    #[cfg(unix)]
    fn files(dir: &File, keep: impl Fn(&str) -> bool) -> Result<Vec<String>, SecretError> {
        use rustix::fs::{Dir, FileType};
        let mut names = Vec::new();
        for entry in Dir::read_from(dir).map_err(|_| unavailable())? {
            let entry = entry.map_err(|_| unavailable())?;
            let regular = matches!(entry.file_type(), FileType::RegularFile | FileType::Unknown);
            if let Ok(name) = entry.file_name().to_str()
                && regular
                && keep(name)
            {
                names.push(name.to_owned());
            }
        }
        Ok(names)
    }

    /// The flat, lower-case SHA-256 filename for any logical entry id, except
    /// the vault header, which keeps its readable name.
    #[must_use]
    pub fn filename(id: &str) -> String {
        if super::sealed::is_header_id(id) {
            return id.to_owned();
        }
        data_encoding::HEXLOWER.encode(&Sha256::digest(id.as_bytes()))
    }

    #[cfg(unix)]
    fn directory(&self) -> Result<File, SecretError> {
        use rustix::fs::{Mode, OFlags, open};
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let file = File::from(
            open(
                &self.dir,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|_| unavailable())?,
        );
        let meta = file.metadata().map_err(|_| unavailable())?;
        if !meta.is_dir()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.permissions().mode() & 0o777 != 0o700
        {
            return Err(unavailable());
        }
        Ok(file)
    }

    #[cfg(windows)]
    fn remove_temporaries(&self) -> Result<(), SecretError> {
        let (_ex, (dir, p)) = (LOCK.write(), self.directory()?);
        for n in Self::windows_files(&p, |n| n.starts_with(".tmp-"))? {
            unlink_win_child(&dir, n.as_ref())?;
        }
        Ok(())
    }

    #[cfg(windows)]
    fn windows_files(dir: &Path, keep: impl Fn(&str) -> bool) -> Result<Vec<String>, SecretError> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir).map_err(|_| unavailable())? {
            let e = e.map_err(|_| unavailable())?;
            let ft = e.file_type().map_err(|_| unavailable())?;
            if ft.is_file()
                && !ft.is_symlink()
                && let Ok(n) = e.file_name().into_string()
                && keep(&n)
            {
                out.push(n);
            }
        }
        Ok(out)
    }

    #[cfg(windows)]
    fn directory(&self) -> Result<(File, PathBuf), SecretError> {
        let u = |_| unavailable();
        let abs = std::path::absolute(&self.dir).map_err(u)?;
        let dir = crate::win_fs::open_existing_private_dir(&abs).map_err(u)?;
        let path = fleet_core::win_fs::handle_final_path(&dir).map_err(u)?;
        Ok((dir, path))
    }

    #[cfg(not(any(unix, windows)))]
    #[expect(
        clippy::unused_self,
        reason = "matches the Unix signature while non-Unix vault directory checks are unimplemented"
    )]
    fn directory(&self) -> Result<File, SecretError> {
        // Refuse to weaken descriptor-relative privacy on unsupported platforms.
        Err(SecretError::Unsupported(
            "fleet file vault requires Unix or Windows private permissions".into(),
        ))
    }
}

#[cfg(unix)]
impl Vault for FileVault {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        use rustix::fs::{AtFlags, Mode, OFlags, openat, renameat, unlinkat};
        if value.expose().is_empty() || value.expose().len() > entry_limit(id) {
            return Err(SecretError::Invalid(format!(
                "vault value must contain 1 to {} bytes",
                entry_limit(id)
            )));
        }
        let _exclusive = LOCK.write();
        let dir = self.directory()?;
        let name = Self::filename(id);
        let temp = format!(".tmp-{:032x}", rand::random::<u128>());
        let fd = openat(
            &dir,
            temp.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(|_| unavailable())?;
        let mut file = File::from(fd);
        let result = (|| {
            file.write_all(value.expose().as_bytes())
                .map_err(|_| unavailable())?;
            file.sync_all().map_err(|_| unavailable())?;
            renameat(&dir, temp.as_str(), &dir, name.as_str()).map_err(|_| unavailable())?;
            dir.sync_all().map_err(|_| unavailable())
        })();
        if result.is_err() {
            let _ = unlinkat(&dir, temp.as_str(), AtFlags::empty());
        }
        result
    }

    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        use rustix::fs::{Mode, OFlags, openat};
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let dir = self.directory()?;
        let fd = match openat(
            &dir,
            Self::filename(id).as_str(),
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let file = File::from(fd);
        let meta = file.metadata().map_err(|_| unavailable())?;
        if !meta.is_file()
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.permissions().mode() & 0o077 != 0
            || meta.len() > entry_limit(id) as u64
        {
            return Err(unavailable());
        }
        let mut bytes = Vec::new();
        file.take(entry_limit(id) as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| unavailable())?;
        if bytes.is_empty() || bytes.len() > entry_limit(id) {
            return Err(unavailable());
        }
        let value = String::from_utf8(bytes).map_err(|_| unavailable())?;
        Ok(Some(Secret::new(value)))
    }

    fn delete(&self, id: &str) -> Result<(), SecretError> {
        use rustix::fs::{AtFlags, unlinkat};
        let _exclusive = LOCK.write();
        let dir = self.directory()?;
        match unlinkat(&dir, Self::filename(id).as_str(), AtFlags::empty()) {
            Ok(()) => dir.sync_all().map_err(|_| unavailable()),
            Err(rustix::io::Errno::NOENT) => Ok(()),
            Err(_) => Err(unavailable()),
        }
    }

    fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
        let names = Self::files(&self.directory()?, |name| {
            name.starts_with(super::sealed::LOST_HEADER_PREFIX) && super::sealed::is_header_id(name)
        })?;
        names
            .iter()
            .filter_map(|name| self.get(name).transpose())
            .collect()
    }

    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        use rustix::fs::{Mode, OFlags, openat};
        let dir = self.directory()?;
        let entries = Self::files(&dir, |name| {
            !name.starts_with(".tmp-") && !super::sealed::is_header_id(name)
        })?;
        let prefix = super::sealed::SEALED_PREFIX.as_bytes();
        let mut unsealed = 0;
        for name in &entries {
            let Ok(fd) = openat(
                &dir,
                name.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) else {
                continue;
            };
            let mut head = vec![0; prefix.len()];
            let read = File::from(fd).read(&mut head).unwrap_or(0);
            if head.get(..read) != Some(prefix) {
                unsealed += 1;
            }
        }
        Ok(unsealed)
    }
}

#[cfg(windows)]
fn open_win_child(dir: &File, name: &std::ffi::OsStr, acc: u32) -> std::io::Result<File> {
    use fleet_core::win_fs as w;
    w::open_child_no_follow(
        dir,
        name,
        acc,
        w::SHARE_ALL,
        w::FILE_OPEN,
        w::FILE_NON_DIRECTORY_FILE,
    )
}
#[cfg(windows)]
fn opt_not_found<T>(res: std::io::Result<T>) -> Result<Option<T>, SecretError> {
    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(unavailable()),
    }
}
#[cfg(windows)]
fn unlink_win_child(dir: &File, name: &std::ffi::OsStr) -> Result<(), SecretError> {
    use fleet_core::win_fs as w;
    let acc = w::DELETE | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    if let Some(f) = opt_not_found(open_win_child(dir, name, acc))? {
        let f_id = w::file_identity(&f).and_then(|i| i.stable_id());
        f_id.and_then(|_| w::delete_handle(&f))
            .map_err(|_| unavailable())?;
    }
    Ok(())
}

#[cfg(windows)]
impl Vault for FileVault {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        let (lim, raw) = (entry_limit(id), value.expose());
        if raw.is_empty() || raw.len() > lim {
            return Err(SecretError::Invalid(format!(
                "vault value must contain 1 to {lim} bytes"
            )));
        }
        let (_ex, (dir, _)) = (LOCK.write(), self.directory()?);
        let tmp = format!(".tmp-{:032x}", rand::random::<u128>());
        let mut f = crate::win_fs::create_private_file_new_in(&dir, tmp.as_ref())
            .map_err(|_| unavailable())?;
        let dst = Self::filename(id);
        let res = f
            .write_all(raw.as_bytes())
            .and_then(|()| f.sync_all())
            .and_then(|()| crate::win_fs::replace_handle_into(&f, &dir, dst.as_ref(), true))
            .map_err(|_| unavailable());
        if res.is_err() {
            let _ = fleet_core::win_fs::delete_handle(&f);
        }
        res
    }
    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        use fleet_core::win_fs as w;
        let (lim, (dir, _)) = (entry_limit(id), self.directory()?);
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL;
        let Some(f) = opt_not_found(open_win_child(&dir, Self::filename(id).as_ref(), acc))? else {
            return Ok(None);
        };
        crate::win_fs::verify_private_handle(&f, false, true).map_err(|_| unavailable())?;
        let info = w::file_identity(&f).map_err(|_| unavailable())?;
        info.stable_id().map_err(|_| unavailable())?;
        let mut bytes = Vec::new();
        if info.size > lim as u64 {
            return Err(unavailable());
        }
        f.take(lim as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| unavailable())?;
        if bytes.is_empty() || bytes.len() > lim {
            return Err(unavailable());
        }
        Ok(Some(Secret::new(
            String::from_utf8(bytes).map_err(|_| unavailable())?,
        )))
    }
    fn delete(&self, id: &str) -> Result<(), SecretError> {
        let (_ex, (dir, _)) = (LOCK.write(), self.directory()?);
        unlink_win_child(&dir, Self::filename(id).as_ref())
    }
    fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
        let (_, dp) = self.directory()?;
        let is_lost = |n: &str| {
            n.starts_with(super::sealed::LOST_HEADER_PREFIX) && super::sealed::is_header_id(n)
        };
        Self::windows_files(&dp, is_lost)?
            .iter()
            .filter_map(|n| self.get(n).transpose())
            .collect()
    }
    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        let ((dir, dp), pfx, mut n) = (
            self.directory()?,
            super::sealed::SEALED_PREFIX.as_bytes(),
            0,
        );
        let keep = |s: &str| !s.starts_with(".tmp-") && !super::sealed::is_header_id(s);
        for name in Self::windows_files(&dp, keep)? {
            if let Ok(mut f) =
                open_win_child(&dir, name.as_ref(), fleet_core::win_fs::FILE_GENERIC_READ)
            {
                let mut head = vec![0; pfx.len()];
                let r = f.read(&mut head).unwrap_or(0);
                n += usize::from(head.get(..r) != Some(pfx));
            }
        }
        Ok(n)
    }
}

#[cfg(not(any(unix, windows)))]
impl Vault for FileVault {
    fn put(&self, _id: &str, _value: &Secret) -> Result<(), SecretError> {
        Err(unavailable())
    }
    fn get(&self, _id: &str) -> Result<Option<Secret>, SecretError> {
        Err(unavailable())
    }
    fn delete(&self, _id: &str) -> Result<(), SecretError> {
        Err(unavailable())
    }
}

/// Rejects an open `file:` reference when its file identity matches a vault
/// entry. On Unix the identity is the device and inode. On Windows it is the
/// volume serial number and file index. Fleet checks the identity when it reads
/// the file.
#[cfg(unix)]
pub(super) fn refuse_opened(dev: u64, ino: u64, vault: &Path) -> Result<(), SecretError> {
    use std::os::unix::fs::MetadataExt as _;
    let entries = match std::fs::read_dir(vault) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable()),
    };
    for entry in entries {
        let meta = match entry.and_then(|e| e.metadata()) {
            Ok(meta) => meta,
            // Gone since the listing (an abandoned temp file): not a match.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(unavailable()),
        };
        if meta.dev() == dev && meta.ino() == ino {
            return Err(SecretError::Invalid(
                "file references cannot read fleet's secret vault".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn refuse_opened(
    expected: fleet_core::win_fs::StableFileId,
    vault: &Path,
) -> Result<(), SecretError> {
    use fleet_core::win_fs as w;
    use std::io::ErrorKind::{IsADirectory, NotFound};
    let u = |_| unavailable();
    let Some(dir) = opt_not_found(w::open_dir_walk_no_follow(
        &std::path::absolute(vault).map_err(u)?,
    ))?
    else {
        return Ok(());
    };
    let Some(entries) = opt_not_found(std::fs::read_dir(w::handle_final_path(&dir).map_err(u)?))?
    else {
        return Ok(());
    };
    for e in entries {
        let Some(e) = opt_not_found(e)? else { continue };
        let f = match open_win_child(&dir, &e.file_name(), w::FILE_READ_ATTRIBUTES) {
            Ok(f) => f,
            Err(err) if matches!(err.kind(), NotFound | IsADirectory) => continue,
            Err(_) => return Err(unavailable()),
        };
        if w::file_identity(&f).map_err(u)?.stable_id().map_err(u)? == expected {
            return Err(SecretError::Invalid(
                "file references cannot read fleet's secret vault".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(all(test, windows))]
pub(crate) fn grant_everyone_for_test(path: &Path, is_dir: bool) -> std::io::Result<()> {
    use fleet_core::win_fs as w;
    use fleet_core::win_ipc_acl::{current_user_sid_string, encode_wide_nul};
    use std::os::windows::io::AsRawHandle as _;
    use std::ptr::null_mut as n0;
    use windows_sys::Win32::{
        Foundation as wf, Security as ws, Security::Authorization as wsa, Storage::FileSystem as fs,
    };
    let (p, l) = w::open_parent_and_leaf_no_follow(&std::path::absolute(path)?)?;
    let opt = if is_dir {
        w::FILE_DIRECTORY_FILE
    } else {
        w::FILE_NON_DIRECTORY_FILE
    };
    let acc = fs::WRITE_DAC | w::READ_CONTROL | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    let h = w::open_child_no_follow(&p, &l, acc, w::SHARE_ALL, w::FILE_OPEN, opt)?;
    let (sid, ace) = (current_user_sid_string()?, if is_dir { "OICI" } else { "" });
    let sddl = format!("O:{sid}D:P(A;{ace};FA;;;{sid})(A;{ace};FR;;;WD)");
    let wide = encode_wide_nul(std::ffi::OsStr::new(&sddl))?;
    let (mut sd, mut pr, mut df, mut acl) = (n0(), 0i32, 0i32, n0::<ws::ACL>());
    let info = ws::DACL_SECURITY_INFORMATION | ws::PROTECTED_DACL_SECURITY_INFORMATION;
    // SAFETY: `wide` is NUL-terminated UTF-16; `sd` is freed via `LocalFree` before return; `h` has `WRITE_DAC`.
    let st = unsafe {
        let c = wsa::ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide.as_ptr(),
            wsa::SDDL_REVISION_1,
            &raw mut sd,
            n0(),
        );
        if c == 0 || sd.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        let ok = ws::GetSecurityDescriptorDacl(sd, &raw mut pr, &raw mut acl, &raw mut df);
        let st = if ok == 0 || pr == 0 || acl.is_null() {
            wf::LocalFree(sd);
            return Err(std::io::Error::other("missing test DACL"));
        } else {
            wsa::SetSecurityInfo(
                h.as_raw_handle().cast(),
                wsa::SE_FILE_OBJECT,
                info,
                n0(),
                n0(),
                acl,
                n0(),
            )
        };
        wf::LocalFree(sd);
        st
    };
    (st == 0)
        .then_some(())
        .ok_or_else(|| std::io::Error::from_raw_os_error(st.cast_signed()))
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    #[test]
    fn vault_permissions_hashed_names_and_roundtrip() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("secrets");
        let vault = FileVault::open(&dir).unwrap();
        for id in ["mcp/server/env/X", "../escape", "/absolute", "a\0b"] {
            vault.put(id, &Secret::new("secret\nall lines")).unwrap();
            assert_eq!(
                vault.get(id).unwrap().unwrap().expose(),
                "secret\nall lines"
            );
            let name = FileVault::filename(id);
            assert_eq!(name.len(), 64);
            assert!(name.bytes().all(|b| b.is_ascii_hexdigit()));
            #[cfg(unix)]
            assert_eq!(
                std::fs::metadata(dir.join(name))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
            vault.delete(id).unwrap();
            assert!(vault.get(id).unwrap().is_none());
        }
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        #[cfg(windows)]
        {
            let tmp = dir.join(".tmp-deadbeef");
            std::fs::write(&tmp, b"stale").unwrap();
            let v = FileVault::open(&dir).unwrap();
            assert!(!tmp.exists());
            v.put("one", &Secret::new("value")).unwrap();
            let p = dir.join(FileVault::filename("one"));
            grant_everyone_for_test(&p, false).unwrap();
            assert!(v.get("one").is_err());
            grant_everyone_for_test(&dir, true).unwrap();
            assert!(v.put("two", &Secret::new("value")).is_err());
            assert!(v.get("one").is_err() && v.delete("one").is_err());
            // Existing insecure vault directory is refused WITHOUT mutating its DACL.
            let insecure = root.path().join("insecure-vault");
            std::fs::create_dir(&insecure).unwrap();
            assert!(FileVault::open(&insecure).is_err());
            assert!(crate::win_fs::open_existing_private_dir(&insecure).is_err());
        }
    }

    #[test]
    fn vault_writes_wait_for_a_file_read_in_progress() {
        let root = tempfile::tempdir().unwrap();
        let vault = std::sync::Arc::new(FileVault::open(root.path().join("secrets")).unwrap());
        let shared = LOCK.read();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = {
            let vault = std::sync::Arc::clone(&vault);
            std::thread::spawn(move || {
                vault.put("entry", &Secret::new("value")).unwrap();
                done_tx.send(()).unwrap();
            })
        };
        // While a reader holds the lock, the rename cannot happen.
        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(200))
                .is_err()
        );
        drop(shared);
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        writer.join().unwrap();
        assert_eq!(vault.get("entry").unwrap().unwrap().expose(), "value");
    }

    #[cfg(unix)]
    #[test]
    fn vault_refuses_symlinked_directories_and_insecure_entries_on_every_use() {
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real");
        let vault = FileVault::open(&real).unwrap();
        let link = root.path().join("secrets");
        symlink(&real, &link).unwrap();
        assert!(FileVault::open(link).is_err());
        vault.put("one", &Secret::new("value")).unwrap();
        let path = real.join(FileVault::filename("one"));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert!(vault.get("one").is_err());
        std::fs::remove_file(&path).unwrap();
        let target = root.path().join("target");
        std::fs::write(&target, "value").unwrap();
        symlink(target, path).unwrap();
        assert!(vault.get("one").is_err());
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o750)).unwrap();
        assert!(vault.put("two", &Secret::new("value")).is_err());
        assert!(vault.get("one").is_err());
        assert!(vault.delete("one").is_err());
    }
}
