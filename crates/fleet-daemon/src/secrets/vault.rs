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
        crate::win_fs::create_private_dir_strict(&this.dir).map_err(|_| unavailable())?;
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
        let _exclusive = LOCK.write();
        let (_dir, dir_path) = self.directory()?;
        let temporaries = Self::windows_files(&dir_path, |name| name.starts_with(".tmp-"))?;
        for name in &temporaries {
            match crate::win_fs::unlink_no_follow(&dir_path.join(name), false) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(unavailable()),
            }
        }
        Ok(())
    }

    #[cfg(windows)]
    fn windows_files(
        dir_path: &Path,
        keep: impl Fn(&str) -> bool,
    ) -> Result<Vec<String>, SecretError> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(dir_path).map_err(|_| unavailable())? {
            let entry = entry.map_err(|_| unavailable())?;
            let ft = entry.file_type().map_err(|_| unavailable())?;
            if ft.is_file()
                && !ft.is_symlink()
                && let Ok(name) = entry.file_name().into_string()
                && keep(&name)
            {
                names.push(name);
            }
        }
        Ok(names)
    }

    #[cfg(windows)]
    fn directory(&self) -> Result<(File, PathBuf), SecretError> {
        let dir = crate::win_fs::open_dir_pinned_no_follow(&self.dir).map_err(|_| unavailable())?;
        crate::win_fs::verify_private_handle(&dir, true, true).map_err(|_| unavailable())?;
        let path = crate::win_fs::handle_path(&dir).map_err(|_| unavailable())?;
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
impl Vault for FileVault {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        if value.expose().is_empty() || value.expose().len() > entry_limit(id) {
            return Err(SecretError::Invalid(format!(
                "vault value must contain 1 to {} bytes",
                entry_limit(id)
            )));
        }
        let _exclusive = LOCK.write();
        let (_dir, dir_path) = self.directory()?;
        let name = Self::filename(id);
        let temp = format!(".tmp-{:032x}", rand::random::<u128>());
        let temp_path = dir_path.join(&temp);
        let dest_path = dir_path.join(&name);
        let mut file =
            crate::win_fs::create_private_file_new(&temp_path).map_err(|_| unavailable())?;
        let result = (|| {
            file.write_all(value.expose().as_bytes())
                .map_err(|_| unavailable())?;
            file.sync_all().map_err(|_| unavailable())?;
            // Close before `MoveFileExW` replacement on Windows.
            drop(file);
            crate::win_fs::atomic_replace_file(&temp_path, &dest_path).map_err(|_| unavailable())
        })();
        if result.is_err() {
            let _ = crate::win_fs::unlink_no_follow(&temp_path, false);
        }
        result
    }

    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        let (_dir, dir_path) = self.directory()?;
        let path = dir_path.join(Self::filename(id));
        let file = match fleet_core::win_fs::open_file_no_follow(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        crate::win_fs::verify_private_handle(&file, false, true).map_err(|_| unavailable())?;
        let id_info = fleet_core::win_fs::file_identity(&file).map_err(|_| unavailable())?;
        if id_info.size > entry_limit(id) as u64 {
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
        let _exclusive = LOCK.write();
        let (_dir, dir_path) = self.directory()?;
        let path = dir_path.join(Self::filename(id));
        match crate::win_fs::unlink_no_follow(&path, false) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(unavailable()),
        }
    }

    fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
        let (_dir, dir_path) = self.directory()?;
        let names = Self::windows_files(&dir_path, |name| {
            name.starts_with(super::sealed::LOST_HEADER_PREFIX) && super::sealed::is_header_id(name)
        })?;
        names
            .iter()
            .filter_map(|name| self.get(name).transpose())
            .collect()
    }

    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        let (_dir, dir_path) = self.directory()?;
        let entries = Self::windows_files(&dir_path, |name| {
            !name.starts_with(".tmp-") && !super::sealed::is_header_id(name)
        })?;
        let prefix = super::sealed::SEALED_PREFIX.as_bytes();
        let mut unsealed = 0;
        for name in &entries {
            let Ok(mut file) = fleet_core::win_fs::open_file_no_follow(&dir_path.join(name)) else {
                continue;
            };
            let mut head = vec![0; prefix.len()];
            let read = file.read(&mut head).unwrap_or(0);
            if head.get(..read) != Some(prefix) {
                unsealed += 1;
            }
        }
        Ok(unsealed)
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
pub(super) fn refuse_opened(dev: u64, ino: u64, vault: &Path) -> Result<(), SecretError> {
    let vault_dir = match crate::win_fs::open_dir_pinned_no_follow(vault) {
        Ok(dir) => dir,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable()),
    };
    let vault_path = crate::win_fs::handle_path(&vault_dir).map_err(|_| unavailable())?;
    let entries = match std::fs::read_dir(&vault_path) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable()),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(unavailable()),
        };
        let file =
            match fleet_core::win_fs::open_file_no_follow(&vault_path.join(entry.file_name())) {
                Ok(file) => file,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::IsADirectory
                    ) =>
                {
                    continue;
                }
                Err(_) => return Err(unavailable()),
            };
        let id = fleet_core::win_fs::file_identity(&file).map_err(|_| unavailable())?;
        if id.id() == (dev, ino) {
            return Err(SecretError::Invalid(
                "file references cannot read fleet's secret vault".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(all(test, windows))]
mod win_tests {
    use super::*;

    #[test]
    fn vault_roundtrip_temp_sweep_and_acl_enforcement() {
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
            vault.delete(id).unwrap();
            assert!(vault.get(id).unwrap().is_none());
        }

        // Leftover `.tmp-*` files are cleaned up on reopen.
        let leftover = dir.join(".tmp-deadbeef");
        std::fs::write(&leftover, b"stale").unwrap();
        let vault = FileVault::open(&dir).unwrap();
        assert!(!leftover.exists());

        // Loosening entry or directory DACL fails closed on every operation.
        vault.put("one", &Secret::new("value")).unwrap();
        let entry_path = dir.join(FileVault::filename("one"));
        crate::win_fs::grant_everyone_read_for_test(&entry_path, false).unwrap();
        assert!(vault.get("one").is_err());

        crate::win_fs::grant_everyone_read_for_test(&dir, true).unwrap();
        assert!(vault.put("two", &Secret::new("value")).is_err());
        assert!(vault.get("one").is_err());
        assert!(vault.delete("one").is_err());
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
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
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
        assert_eq!(
            std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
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
