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
    /// Counts unsealed entries, excluding headers and temporaries, for
    /// reporting without exposing names or values. On Unix, entries that fail
    /// to open are skipped; on Windows, pending markers are settled under
    /// `LOCK.write` and invalid markers or open/read errors return unavailable.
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
/// read. On Windows, [`FileVault::get`] and [`FileVault::unsealed_entries`]
/// hold it shared for reads and take it exclusive to settle delete markers.
/// Process-wide: one daemon owns one vault; uncontended in practice.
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
    /// never silently tightened. On Unix, temporary files are removed during
    /// `open`; on Windows, temporary-file cleanup runs under `InstanceLock`
    /// during the daemon startup sweep. Blocking; call off the async executor.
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
            let abs = std::path::absolute(&this.dir).map_err(|_| unavailable())?;
            if let Err(err) = crate::win_fs::create_private_dir_no_tighten(&abs) {
                let note = if err.kind() == std::io::ErrorKind::PermissionDenied
                    && err.to_string().contains("reparse")
                {
                    "vault directory or ancestor is a reparse point; use a real local directory without deleting vault files"
                } else if err.kind() == std::io::ErrorKind::PermissionDenied {
                    "vault directory ACL or ownership check failed; fix directory permissions or move an empty directory aside without deleting vault files"
                } else {
                    "failed to open vault directory"
                };
                tracing::warn!(
                    step = "open_vault_dir",
                    kind = ?err.kind(),
                    error = %err,
                    "{note}"
                );
                return Err(unavailable());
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
        #[cfg(unix)]
        this.remove_temporaries()?;
        Ok(this)
    }

    /// Sweeps `.fleet-stage-*`, `.fleet-move-*`, and `.tmp-*` leftovers in the vault
    /// directory under proof that this process holds the daemon [`crate::server::InstanceLock`]
    /// for the matching data root.
    #[cfg(windows)]
    pub fn sweep_startup_leftovers(
        &self,
        lock: &crate::server::InstanceLock,
    ) -> Result<(), SecretError> {
        self.sweep_with_guard(&lock.vault_sweep_guard())
    }

    #[cfg(windows)]
    pub(crate) fn sweep_with_guard(
        &self,
        guard: &crate::server::VaultSweepGuard,
    ) -> Result<(), SecretError> {
        let vault_abs = std::path::absolute(&self.dir).map_err(|_| unavailable())?;
        let (parent, leaf) = fleet_core::win_fs::open_parent_and_leaf_no_follow(&vault_abs)
            .map_err(|_| unavailable())?;
        if !leaf
            .to_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("secrets"))
        {
            tracing::warn!(
                step = "verify_sweep_root",
                "vault startup sweep root did not match locked data root"
            );
            return Err(unavailable());
        }
        let parent_id = fleet_core::win_fs::file_identity(parent.dir())
            .and_then(|id| id.stable_id())
            .map_err(|_| unavailable())?;
        if parent_id != guard.home_id() {
            tracing::warn!(
                step = "verify_sweep_root",
                "vault startup sweep root did not match locked data root"
            );
            return Err(unavailable());
        }
        let _exclusive = LOCK.write();
        let dir = crate::win_fs::open_existing_private_child_dir(parent.dir(), &leaf)
            .map_err(|_| unavailable())?;
        drop(parent);
        Self::remove_temporaries_in(&dir)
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
    fn remove_temporaries_in(dir: &File) -> Result<(), SecretError> {
        use fleet_core::win_fs::{
            ChainedError, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
        };
        if let Err(err) = crate::win_fs::recover_move_aside_in(
            dir,
            VAULT_ASIDE_PFX,
            VAULT_DELETE_PFX,
            is_valid_vault_leaf,
            is_valid_vault_live,
        ) {
            tracing::warn!(
                step = "recover_move_aside",
                kind = ?err.kind(),
                error = %err,
                "vault startup recovery failed"
            );
            return Err(unavailable());
        }
        if let Err(err) = crate::win_fs::sweep_private_staging_leftovers_in(dir) {
            let cleanup_kind = err
                .get_ref()
                .and_then(|r| r.downcast_ref::<ChainedError>())
                .and_then(ChainedError::cleanup)
                .map(std::io::Error::kind);
            tracing::warn!(
                step = "sweep_private_staging_leftovers",
                kind = ?err.kind(),
                cleanup_kind = ?cleanup_kind,
                error = %err,
                "vault startup sweep failed"
            );
            return Err(unavailable());
        }
        let entries = match crate::win_fs::enumerate_dir_children(dir) {
            Ok(entries) => entries,
            Err(err) => {
                tracing::warn!(
                    step = "enumerate_vault_children",
                    kind = ?err.kind(),
                    error = %err,
                    "vault startup sweep failed"
                );
                return Err(unavailable());
            }
        };
        for (name, attrs) in entries {
            if !has_tmp_prefix(&name) {
                continue;
            }
            if (attrs & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0 {
                tracing::warn!(
                    step = "check_tmp_entry",
                    attrs,
                    "vault startup sweep encountered non-file temporary entry"
                );
                return Err(unavailable());
            }
            if let Err(err) = unlink_win_child_io(dir, &name, true) {
                tracing::warn!(
                    step = "unlink_tmp_entry",
                    kind = ?err.kind(),
                    error = %err,
                    "vault startup sweep failed"
                );
                return Err(unavailable());
            }
        }
        Ok(())
    }

    #[cfg(windows)]
    fn windows_files(dir: &File, keep: impl Fn(&str) -> bool) -> Result<Vec<String>, SecretError> {
        let skip = fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY
            | fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT;
        let entries = crate::win_fs::enumerate_dir_children(dir).map_err(|_| unavailable())?;
        Ok(entries
            .into_iter()
            .filter_map(|(name, a)| {
                ((a & skip) == 0)
                    .then(|| name.into_string().ok())
                    .flatten()
                    .filter(|n| keep(n))
            })
            .collect())
    }

    #[cfg(windows)]
    fn directory(&self) -> Result<File, SecretError> {
        std::path::absolute(&self.dir)
            .and_then(|abs| crate::win_fs::open_existing_private_dir(&abs))
            .map_err(|_| unavailable())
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
fn has_tmp_prefix(name: &std::ffi::OsStr) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    let mut it = name.encode_wide();
    b".tmp-".iter().all(|&want| {
        it.next()
            .is_some_and(|u| u8::try_from(u).is_ok_and(|c| c.eq_ignore_ascii_case(&want)))
    })
}

#[cfg(windows)]
fn open_win_child(dir: &File, name: &std::ffi::OsStr, acc: u32) -> std::io::Result<File> {
    use fleet_core::win_fs::{ChildDisposition, ChildKind, SHARE_ALL, open_child_no_follow};
    open_child_no_follow(
        dir,
        name,
        acc,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::File,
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
fn unlink_win_child_io(
    dir: &File,
    name: &std::ffi::OsStr,
    require_single_link: bool,
) -> std::io::Result<()> {
    use fleet_core::win_fs as w;
    let acc = w::DELETE | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    let share = if require_single_link {
        w::SHARE_NO_DELETE
    } else {
        w::SHARE_ALL
    };
    let open = w::open_child_no_follow(
        dir,
        name,
        acc,
        share,
        w::ChildDisposition::OpenExisting,
        w::ChildKind::File,
    );
    match open {
        Ok(f) => {
            if require_single_link {
                let id = w::file_identity(&f)?;
                if id.is_reparse_point() || id.is_dir() || id.links != 1 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "temporary entry is not a single-link regular file",
                    ));
                }
            }
            w::delete_handle(&f)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
const VAULT_ASIDE_PFX: &str = ".fleet-move-old-vault-";
#[cfg(windows)]
const VAULT_DELETE_PFX: &str = ".fleet-delete-vault-";

#[cfg(windows)]
fn vault_size_class(id: &str) -> crate::win_fs::VaultSizeClass {
    if id.starts_with("mcp-oauth/") {
        crate::win_fs::VaultSizeClass::OAuth
    } else if super::sealed::plaintext_before_sealing(id) {
        crate::win_fs::VaultSizeClass::StandardJson
    } else {
        crate::win_fs::VaultSizeClass::Standard
    }
}

#[cfg(windows)]
fn is_valid_vault_leaf(leaf: &str) -> bool {
    super::sealed::is_header_id(leaf)
        || (leaf.len() == 64 && leaf.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

#[cfg(windows)]
fn is_valid_vault_live(
    leaf: &str,
    class: crate::win_fs::VaultSizeClass,
    f: &File,
) -> std::io::Result<()> {
    use super::sealed as s;
    let max_pt = match class {
        crate::win_fs::VaultSizeClass::Standard | crate::win_fs::VaultSizeClass::StandardJson => {
            s::plaintext_limit("")
        }
        crate::win_fs::VaultSizeClass::OAuth => s::plaintext_limit("mcp-oauth/"),
    };
    let lim = if s::is_header_id(leaf) {
        entry_limit(leaf)
    } else {
        s::sealed_len(max_pt)
    };
    crate::win_fs::verify_private_handle(f, false, true)?;
    let mut b = Vec::new();
    if fleet_core::win_fs::file_identity(f)?.size <= lim as u64 {
        f.take(lim as u64 + 1).read_to_end(&mut b)?;
        if !b.is_empty()
            && b.len() <= lim
            && let Ok(text) = std::str::from_utf8(&b)
            && if s::is_header_id(leaf) {
                s::parse_header_structure(text).is_some()
            } else {
                s::parse_record_structure(
                    text,
                    max_pt,
                    class != crate::win_fs::VaultSizeClass::Standard,
                )
            }
        {
            return Ok(());
        }
    }
    Err(std::io::ErrorKind::InvalidData.into())
}

#[cfg(windows)]
fn settle_win_delete(dir: &File, leaf: &str) -> Result<bool, SecretError> {
    let (ap, dp, u) = (VAULT_ASIDE_PFX, VAULT_DELETE_PFX, |_| unavailable());
    if !crate::win_fs::has_delete_marker_in(dir, dp, leaf).map_err(u)? {
        return Ok(false);
    }
    crate::win_fs::finish_delete_in(dir, ap, dp, leaf, is_valid_vault_leaf).map_err(u)?;
    Ok(true)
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
        let (_exclusive, dir, dst) = (LOCK.write(), self.directory()?, Self::filename(id));
        if crate::win_fs::delete_marker_leaves_in(&dir, VAULT_DELETE_PFX, is_valid_vault_leaf)
            .map_err(|_| unavailable())?
            .iter()
            .any(|k| k.eq_ignore_ascii_case(&dst))
        {
            crate::win_fs::finish_delete_in(
                &dir,
                VAULT_ASIDE_PFX,
                VAULT_DELETE_PFX,
                &dst,
                is_valid_vault_leaf,
            )
            .map_err(|_| unavailable())?;
        }
        crate::win_fs::reconcile_asides_before_put_in(
            &dir,
            VAULT_ASIDE_PFX,
            &dst,
            is_valid_vault_leaf,
            |leaf, _, f| is_valid_vault_live(leaf, vault_size_class(id), f),
        )
        .map_err(|_| unavailable())?;
        let mut s =
            crate::win_fs::StagedPrivateFile::create_temp_in(&dir).map_err(|_| unavailable())?;
        s.write_all(raw.as_bytes())
            .and_then(|()| s.sync_all())
            .and_then(|()| s.publish_into_recoverable(&dir, dst.as_ref(), vault_size_class(id)))
            .map_err(|_| unavailable())
    }
    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        use fleet_core::win_fs as w;
        let (lim, leaf, u) = (entry_limit(id), Self::filename(id), |_| unavailable());
        let (mut r, mut w, mut dir) = (Some(LOCK.read()), None, self.directory()?);
        if crate::win_fs::has_delete_marker_in(&dir, VAULT_DELETE_PFX, &leaf).map_err(u)? {
            drop((dir, r.take()));
            (w, dir) = (Some(LOCK.write()), self.directory()?);
            if settle_win_delete(&dir, &leaf)? {
                return Ok(None);
            }
        }
        let _guards = (r, w);
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL;
        let Some(f) = opt_not_found(open_win_child(&dir, leaf.as_ref(), acc))? else {
            return Ok(None);
        };
        crate::win_fs::verify_private_handle(&f, false, true).map_err(u)?;
        if w::file_identity(&f).map_err(u)?.size > lim as u64 {
            return Err(unavailable());
        }
        let mut bytes = Vec::new();
        f.take(lim as u64 + 1).read_to_end(&mut bytes).map_err(u)?;
        if bytes.is_empty() || bytes.len() > lim {
            return Err(unavailable());
        }
        Ok(Some(Secret::new(
            String::from_utf8(bytes).map_err(|_| unavailable())?,
        )))
    }
    fn delete(&self, id: &str) -> Result<(), SecretError> {
        let (_exclusive, dir, leaf) = (LOCK.write(), self.directory()?, Self::filename(id));
        let pfx = (VAULT_ASIDE_PFX, VAULT_DELETE_PFX);
        if crate::win_fs::entry_absent_in(&dir, pfx, &leaf, is_valid_vault_leaf)
            .map_err(|_| unavailable())?
        {
            return Ok(());
        }
        crate::win_fs::write_delete_marker_in(&dir, VAULT_DELETE_PFX, &leaf)
            .and_then(|()| {
                crate::win_fs::finish_delete_in(
                    &dir,
                    VAULT_ASIDE_PFX,
                    VAULT_DELETE_PFX,
                    &leaf,
                    is_valid_vault_leaf,
                )
            })
            .map_err(|_| unavailable())
    }
    fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
        let is_lost = |n: &str| {
            n.starts_with(super::sealed::LOST_HEADER_PREFIX) && super::sealed::is_header_id(n)
        };
        Self::windows_files(&self.directory()?, is_lost)?
            .iter()
            .filter_map(|n| self.get(n).transpose())
            .collect()
    }
    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        let (pfx, mut n) = (super::sealed::SEALED_PREFIX.as_bytes(), 0);
        let keep = |s: &str| {
            !s.starts_with(".tmp-")
                && !crate::win_fs::is_reserved_prefix(s.as_ref())
                && !super::sealed::is_header_id(s)
        };
        let markers = |dir: &std::fs::File| {
            crate::win_fs::delete_marker_leaves_in(dir, VAULT_DELETE_PFX, is_valid_vault_leaf)
                .map_err(|_| unavailable())
        };
        let (mut r, mut w, mut dir) = (Some(LOCK.read()), None, self.directory()?);
        if !markers(&dir)?.is_empty() {
            drop((dir, r.take()));
            (w, dir) = (Some(LOCK.write()), self.directory()?);
            let pfx = (VAULT_ASIDE_PFX, VAULT_DELETE_PFX);
            crate::win_fs::settle_delete_markers_in(&dir, pfx, &is_valid_vault_leaf)
                .map_err(|_| unavailable())?;
        }
        let _guards = (r, w);
        for name in Self::windows_files(&dir, keep)? {
            let Some(mut f) = opt_not_found(open_win_child(
                &dir,
                name.as_ref(),
                fleet_core::win_fs::FILE_GENERIC_READ,
            ))?
            else {
                continue;
            };
            let mut head = vec![0; pfx.len()];
            let r = f.read(&mut head).map_err(|_| unavailable())?;
            n += usize::from(head.get(..r) != Some(pfx));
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

/// Refuses an opened `file:` reference that is one of this vault's entries,
/// matched by device and inode of the descriptor the caller already opened (so
/// symlinked ancestors, `..` and hard links are all covered). Runs only on an
/// actual read; the vault holds few entries.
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
    let abs = std::path::absolute(vault).map_err(|_| unavailable())?;
    let dir = match w::open_dir_walk_no_follow(&abs) {
        Ok(d) => d,
        Err(e) if e.kind() == NotFound => return Ok(()),
        Err(_) => return Err(unavailable()),
    };
    let entries = crate::win_fs::enumerate_dir_children(&dir).map_err(|_| unavailable())?;
    for (name, attrs) in entries {
        if (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(unavailable());
        }
        if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
            continue;
        }
        let f = match open_win_child(&dir, &name, w::FILE_READ_ATTRIBUTES) {
            Ok(f) => f,
            Err(err) if matches!(err.kind(), NotFound | IsADirectory) => continue,
            Err(_) => return Err(unavailable()),
        };
        if w::file_identity(&f)
            .and_then(|i| i.stable_id())
            .map_err(|_| unavailable())?
            == expected
        {
            return Err(SecretError::Invalid(
                "file references cannot read fleet's secret vault".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(all(test, windows))]
pub(super) fn grant_everyone_for_test(path: &Path, is_dir: bool) -> std::io::Result<()> {
    use fleet_core::win_fs as w;
    use fleet_core::win_ipc_acl::{current_user_sid_string, encode_wide_nul};
    use std::os::windows::io::AsRawHandle as _;
    use std::ptr::null_mut as n0;
    use windows_sys::Win32::{
        Foundation as wf, Security as ws, Security::Authorization as wsa, Storage::FileSystem as fs,
    };
    let (p, l) = w::open_parent_and_leaf_no_follow(&std::path::absolute(path)?)?;
    let kind = if is_dir {
        w::ChildKind::Directory
    } else {
        w::ChildKind::File
    };
    let acc = fs::WRITE_DAC | w::READ_CONTROL | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    let h = w::open_child_no_follow(
        p.dir(),
        &l,
        acc,
        w::SHARE_ALL,
        w::ChildDisposition::OpenExisting,
        kind,
    )?;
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
            let stg = dir.join(".fleet-stage-deadbeef");
            let mv = dir.join(".fleet-move-deadbeef");
            std::fs::write(&tmp, b"leftover").unwrap();
            std::fs::write(&stg, b"leftover-stage").unwrap();
            std::fs::create_dir(&mv).unwrap();
            std::fs::write(mv.join("child"), b"leftover-move").unwrap();
            // `FileVault::open` alone must NOT sweep leftovers without an owned `InstanceLock`.
            let v = FileVault::open(&dir).unwrap();
            assert!(tmp.exists() && stg.exists() && mv.exists());
            v.put("one", &Secret::new("value")).unwrap();
            assert_eq!(v.unsealed_entries().unwrap(), 1);
            let lost_id = format!("{}01", super::super::sealed::LOST_HEADER_PREFIX);
            v.put(&lost_id, &Secret::new("header-body")).unwrap();
            let lost = v.lost_headers().unwrap();
            assert_eq!(lost.len(), 1);
            assert_eq!(lost[0].expose(), "header-body");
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

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_vault_sweep_requires_matching_instance_lock() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let paths = crate::config::Paths::new(root.path());
        let other_paths = crate::config::Paths::new(other.path());
        let v = FileVault::open(&paths.secrets).unwrap();
        v.put("keep", &Secret::new("secret-val")).unwrap();
        let tmp = paths.secrets.join(".tmp-1");
        let stg = paths.secrets.join(".fleet-stage-1");
        let mv = paths.secrets.join(".fleet-move-1");
        std::fs::write(&tmp, b"leftover").unwrap();
        std::fs::write(&stg, b"leftover-stage").unwrap();
        std::fs::create_dir(&mv).unwrap();
        std::fs::write(mv.join("child"), b"leftover-move").unwrap();

        // Reopening without lock proof leaves staged files untouched.
        let v2 = FileVault::open(&paths.secrets).unwrap();
        assert!(tmp.exists() && stg.exists() && mv.exists());

        // An `InstanceLock` for a different data root is rejected.
        let other_lock = crate::server::InstanceLock::acquire(&other_paths)
            .await
            .unwrap();
        assert!(v2.sweep_startup_leftovers(&other_lock).is_err());
        assert!(tmp.exists() && stg.exists() && mv.exists());
        drop(other_lock);

        // An `InstanceLock` for the matching data root sweeps leftovers and leaves live entries intact.
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        // A guard carrying a mismatched home `StableFileId` is refused for the exact same path spelling.
        let bad_guard = lock.vault_sweep_guard();
        let (vol, fid) = bad_guard.home_id();
        let flipped_guard = bad_guard.with_home_id((vol, fid ^ 1));
        assert!(v2.sweep_with_guard(&flipped_guard).is_err());
        assert!(tmp.exists() && stg.exists() && mv.exists());
        drop((flipped_guard, bad_guard));

        // A vault under the same locked home whose leaf is not `secrets` is refused.
        let alt_vault_dir = paths.home.join("alt-vault");
        let alt_vault = FileVault::open(&alt_vault_dir).unwrap();
        let alt_tmp = alt_vault_dir.join(".tmp-alt");
        std::fs::write(&alt_tmp, b"keep-alt").unwrap();
        assert!(alt_vault.sweep_startup_leftovers(&lock).is_err());
        assert!(alt_tmp.exists());

        // Matching home handle identity via a verbatim path alias succeeds.
        let verb_secrets = PathBuf::from(format!(r"\\?\{}", paths.secrets.display()));
        let v_alias = FileVault::open(&verb_secrets).unwrap();
        v_alias.sweep_startup_leftovers(&lock).unwrap();
        assert!(!tmp.exists() && !stg.exists() && !mv.exists());
        assert_eq!(v2.get("keep").unwrap().unwrap().expose(), "secret-val");

        // Hard-linked `.tmp-*` leftover is refused without unlinking either link.
        let tmp_hl = paths.secrets.join(".tmp-hardlink");
        let tmp_peer = root.path().join("tmp-hardlink-peer");
        std::fs::write(&tmp_hl, b"shared-tmp").unwrap();
        std::fs::hard_link(&tmp_hl, &tmp_peer).unwrap();
        assert!(v2.sweep_startup_leftovers(&lock).is_err());
        assert_eq!(std::fs::read(&tmp_hl).unwrap(), b"shared-tmp");
        assert_eq!(std::fs::read(&tmp_peer).unwrap(), b"shared-tmp");
        std::fs::remove_file(&tmp_peer).unwrap();
        v2.sweep_startup_leftovers(&lock).unwrap();
        assert!(!tmp_hl.exists());

        // Non-Unicode UTF-16 tail after `.tmp-` is matched and removed.
        let bad_utf16 = <std::ffi::OsString as std::os::windows::ffi::OsStringExt>::from_wide(&[
            u16::from(b'.'),
            u16::from(b't'),
            u16::from(b'm'),
            u16::from(b'p'),
            u16::from(b'-'),
            0xD800,
        ]);
        let bad_utf16_path = paths.secrets.join(&bad_utf16);
        std::fs::write(&bad_utf16_path, b"non-unicode-tail").unwrap();
        v2.sweep_startup_leftovers(&lock).unwrap();
        assert!(!bad_utf16_path.exists());

        // `.tmp-*` subdirectory fails the sweep with the generic vault error.
        let tmp_dir = paths.secrets.join(".tmp-subdir");
        std::fs::create_dir(&tmp_dir).unwrap();
        assert_eq!(
            v2.sweep_startup_leftovers(&lock).unwrap_err(),
            unavailable()
        );
        assert!(tmp_dir.is_dir());
        std::fs::remove_dir(&tmp_dir).unwrap();

        // `.tmp-*` NTFS junction fails the sweep without touching its target.
        let outside = tempfile::tempdir().unwrap();
        let outside_keep = outside.path().join("keep.txt");
        std::fs::write(&outside_keep, b"intact").unwrap();
        let tmp_junc = paths.secrets.join(".tmp-junc");
        let status = std::os::windows::process::CommandExt::creation_flags(
            std::process::Command::new("cmd.exe")
                .args(["/C", "mklink", "/J"])
                .arg(&tmp_junc)
                .arg(outside.path())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null()),
            0x0800_0000,
        )
        .status()
        .unwrap();
        assert!(status.success());
        assert_eq!(
            v2.sweep_startup_leftovers(&lock).unwrap_err(),
            unavailable()
        );
        assert_eq!(std::fs::read(&outside_keep).unwrap(), b"intact");
        std::fs::remove_dir(&tmp_junc).unwrap();
        drop(lock);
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

    #[cfg(windows)]
    #[test]
    fn vault_get_waits_across_publish_rename_until_staged_handle_closes() {
        use std::sync::{Arc, mpsc};
        use std::time::Duration;

        let root = tempfile::tempdir().unwrap();
        let vault = Arc::new(FileVault::open(root.path().join("secrets")).unwrap());
        vault.put("entry", &Secret::new("v-init")).unwrap();

        let (renamed_tx, renamed_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let writer = {
            let vault = Arc::clone(&vault);
            std::thread::spawn(move || {
                crate::win_fs::set_after_publish_rename_hook(Some(Box::new(move || {
                    renamed_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })));
                vault.put("entry", &Secret::new("v-final")).unwrap();
            })
        };

        renamed_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (read_tx, read_rx) = mpsc::channel();
        let reader = {
            let vault = Arc::clone(&vault);
            std::thread::spawn(move || {
                read_tx.send(vault.get("entry")).unwrap();
            })
        };

        // While the staged handle stays open after rename, `get` waits on the shared lock.
        // This check uses a 120 ms receive timeout because the reader does not signal lock entry.
        if let Ok(early) = read_rx.recv_timeout(Duration::from_millis(120)) {
            let shown = early
                .as_ref()
                .map(|o| o.as_ref().map(|s| s.expose().to_owned()));
            let _ = release_tx.send(());
            let _ = writer.join();
            let _ = reader.join();
            panic!("get returned while staged handle was still open: {shown:?}");
        }

        release_tx.send(()).unwrap();
        writer.join().unwrap();
        let got = read_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .unwrap();
        reader.join().unwrap();
        assert_eq!(got.expose(), "v-final");
    }

    #[cfg(windows)]
    #[test]
    fn unsealed_entries_returns_unavailable_on_unreadable_entry() {
        use std::os::windows::fs::OpenOptionsExt as _;
        let root = tempfile::tempdir().unwrap();
        let vault_dir = root.path().join("secrets");
        let vault = FileVault::open(&vault_dir).unwrap();
        vault.put("entry", &Secret::new("plain")).unwrap();
        assert_eq!(vault.unsealed_entries().unwrap(), 1);
        let entry_path = vault_dir.join(FileVault::filename("entry"));
        let exclusive = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&entry_path)
            .unwrap();
        assert_eq!(vault.unsealed_entries().unwrap_err(), unavailable());
        drop(exclusive);
        assert_eq!(vault.unsealed_entries().unwrap(), 1);
    }

    #[cfg(windows)]
    #[test]
    fn windows_open_warning_keeps_vault_files() {
        let root = tempfile::tempdir().unwrap();
        let bad = root.path().join("bad");
        std::fs::create_dir(&bad).unwrap();
        grant_everyone_for_test(&bad, true).unwrap();
        let (real, junc) = (root.path().join("real"), root.path().join("junc"));
        std::fs::create_dir(&real).unwrap();
        let st = std::os::windows::process::CommandExt::creation_flags(
            std::process::Command::new("cmd.exe")
                .args(["/C", "mklink", "/J"])
                .arg(&junc)
                .arg(&real)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null()),
            0x0800_0000,
        )
        .status()
        .unwrap();
        assert!(st.success());
        for (path, want, forbid) in [
            (
                root.path().join("absent/secrets"),
                "failed to open vault directory",
                "remove",
            ),
            (bad, "without deleting vault files", "remove"),
            (junc.clone(), "reparse point", "ACL or ownership"),
        ] {
            let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
            let w = std::sync::Arc::clone(&buf);
            let sub = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .with_writer(move || {
                    struct W(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
                    impl std::io::Write for W {
                        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                            self.0.lock().unwrap().extend_from_slice(b);
                            Ok(b.len())
                        }
                        fn flush(&mut self) -> std::io::Result<()> {
                            Ok(())
                        }
                    }
                    W(std::sync::Arc::clone(&w))
                })
                .finish();
            let res = tracing::subscriber::with_default(sub, || FileVault::open(path));
            assert_eq!(res.unwrap_err(), unavailable());
            let msg = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
            assert!(
                msg.contains("open_vault_dir") && msg.contains(want) && !msg.contains(forbid),
                "{msg}"
            );
        }
        std::fs::remove_dir(&junc).unwrap();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_vault_move_aside_recovery_and_refusals() {
        use std::os::windows::fs::OpenOptionsExt as _;
        use windows_sys::Win32::Storage::FileSystem as wfs;
        let root = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(root.path());
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let (dir_path, vault) = (&paths.secrets, FileVault::open(&paths.secrets).unwrap());
        let (leaf, h1, h2) = (FileVault::filename("entry"), "0".repeat(32), "f".repeat(32));
        let aside1 = dir_path.join(format!(".fleet-move-old-vault-{leaf}-{h1}"));
        let aside2 = dir_path.join(format!(".fleet-move-old-vault-{leaf}-{h2}"));
        let stage_as = |id: &str, val: &str, dst: &std::path::Path| {
            vault.put(id, &Secret::new(val)).unwrap();
            std::fs::rename(dir_path.join(FileVault::filename(id)), dst).unwrap();
        };
        let fail = || assert_eq!(vault.sweep_startup_leftovers(&lock), Err(unavailable()));
        let set_ro = |p: &std::path::Path, ro: bool| {
            let mut m = std::fs::metadata(p).unwrap().permissions();
            m.set_readonly(ro);
            std::fs::set_permissions(p, m).unwrap();
        };
        let pfx = format!(".fleet-move-old-vault-s-{leaf}-");
        let list_asides = || -> Vec<std::path::PathBuf> {
            std::fs::read_dir(dir_path)
                .unwrap()
                .filter_map(|e| {
                    let n = e.unwrap().file_name().into_string().unwrap();
                    let h = n.strip_prefix(&pfx)?;
                    assert!(
                        h.len() == 32
                            && h.bytes()
                                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                    );
                    Some(dir_path.join(n))
                })
                .collect()
        };
        let b64 = data_encoding::BASE64URL_NOPAD;
        let mk_rec = |n| format!("fleet-sealed:v2:{}", b64.encode(&vec![7u8; 28 + n]));
        let (rec_ok, rec_v2) = (mk_rec(4), mk_rec(5));
        let (live, get) = (dir_path.join(&leaf), || vault.get("entry").unwrap());
        let produce_aside = |v: &str| {
            set_ro(&live, true);
            vault.put("entry", &Secret::new(v)).unwrap();
        };
        vault.put("entry", &Secret::new("old-secret")).unwrap();
        produce_aside("mid-secret");
        let prod = list_asides();
        assert_eq!(prod.len(), 1);
        set_ro(&prod[0], false);
        std::fs::remove_file(&live).unwrap();
        assert_eq!(
            vault.put("entry", &Secret::new("blocked")),
            Err(unavailable())
        );
        assert!(prod[0].exists() && !live.exists());
        let raw_dir = crate::win_fs::open_existing_private_dir(dir_path).unwrap();
        let sw_err = crate::win_fs::sweep_private_staging_leftovers_in(&raw_dir).unwrap_err();
        assert!(sw_err.kind() == std::io::ErrorKind::PermissionDenied && prod[0].exists());
        drop(raw_dir);
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!prod[0].exists() && get().unwrap().expose() == "old-secret");
        produce_aside("live-v3");
        let del = list_asides();
        assert!(del.len() == 1 && vault.delete("entry") == Err(unavailable()));
        assert_eq!(vault.get("entry"), Err(unavailable()));
        assert_eq!(vault.unsealed_entries(), Err(unavailable()));
        assert_eq!(
            vault.put("entry", &Secret::new("blocked")),
            Err(unavailable())
        );
        assert_eq!(std::fs::read(&live).unwrap(), b"live-v3");
        set_ro(&del[0], false);
        assert!(vault.get("entry") == Ok(None) && list_asides().is_empty() && !live.exists());
        // Absent delete leaves vault directory mtime untouched (no delete marker created).
        let old_t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000_000);
        let mut o = std::fs::OpenOptions::new();
        o.custom_flags(wfs::FILE_FLAG_BACKUP_SEMANTICS);
        o.access_mode(wfs::FILE_WRITE_ATTRIBUTES);
        o.open(dir_path).unwrap().set_modified(old_t).unwrap();
        vault.delete("absent-entry").unwrap();
        assert_eq!(
            std::fs::metadata(dir_path).unwrap().modified().unwrap(),
            old_t
        );
        vault.put("entry", &Secret::new(&rec_ok)).unwrap();
        set_ro(&live, true);
        assert_eq!(vault.delete("entry"), Err(unavailable()));
        set_ro(&live, false);
        assert!(vault.unsealed_entries() == Ok(0) && !live.exists());
        vault.put("entry", &Secret::new(&rec_v2)).unwrap();
        stage_as("b1", "vb1", &aside1);
        stage_as("b2", "vb2", &aside2);
        let up = leaf.to_ascii_uppercase();
        let upper = dir_path.join(format!(".fleet-move-old-vault-s-{up}-{h1}"));
        stage_as("u1", "vu", &upper);
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(
            !aside1.exists()
                && !aside2.exists()
                && !upper.exists()
                && get().unwrap().expose() == rec_v2
        );
        vault.delete("entry").unwrap();
        stage_as("d1", "v1", &aside1);
        stage_as("d2", "v2", &aside2);
        fail();
        assert!(aside1.exists() && aside2.exists());
        drop(crate::win_fs::create_private_file_new(&live).unwrap());
        fail();
        assert!(aside1.exists() && aside2.exists() && std::fs::remove_file(&live).is_ok());
        set_ro(&aside2, true);
        assert!(vault.delete("entry") == Err(unavailable()) && !aside1.exists() && aside2.exists());
        set_ro(&aside2, false);
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!aside2.exists() && get().is_none());
        let del_marker = dir_path.join(format!(".fleet-delete-vault-{leaf}"));
        stage_as("d4", "v4", &aside1);
        set_ro(&aside1, true);
        assert_eq!(vault.delete("entry"), Err(unavailable()));
        assert!(del_marker.exists() && vault.get("entry") == Err(unavailable()));
        assert_eq!(
            vault.put("entry", &Secret::new("blocked")),
            Err(unavailable())
        );
        assert!(!live.exists());
        set_ro(&aside1, false);
        assert!(vault.unsealed_entries() == Ok(0) && !aside1.exists() && !del_marker.exists());
        let mk_del = || {
            let d = crate::win_fs::open_existing_private_dir(dir_path).unwrap();
            crate::win_fs::write_delete_marker_in(&d, VAULT_DELETE_PFX, &leaf).unwrap();
        };
        mk_del();
        assert!(vault.unsealed_entries() == Ok(0) && !del_marker.exists());
        stage_as("t6", "x", &del_marker);
        assert!(vault.unsealed_entries() == Err(unavailable()) && del_marker.exists());
        std::fs::remove_file(&del_marker).unwrap();
        let (ma, mb) = (FileVault::filename("m-a"), FileVault::filename("m-b"));
        let (l1, l2, id2) = if ma < mb {
            (ma, mb, "m-b")
        } else {
            (mb, ma, "m-a")
        };
        let dm = |l: &str| dir_path.join(format!(".fleet-delete-vault-{l}"));
        vault.put("m-a", &Secret::new(&rec_ok)).unwrap();
        vault.put("m-b", &Secret::new(&rec_ok)).unwrap();
        let dh = crate::win_fs::open_existing_private_dir(dir_path).unwrap();
        crate::win_fs::write_delete_marker_in(&dh, VAULT_DELETE_PFX, &l1).unwrap();
        drop(dh);
        stage_as("m-bad", "x", &dm(&l2));
        assert!(vault.unsealed_entries() == Err(unavailable()) && dir_path.join(&l1).exists());
        assert!(dm(&l1).exists() && std::fs::remove_file(dm(&l2)).is_ok());
        assert!(vault.unsealed_entries() == Ok(0) && !dir_path.join(&l1).exists());
        vault.delete(id2).unwrap();
        mk_del();
        vault.put("entry", &Secret::new(&rec_ok)).unwrap();
        assert!(!aside1.exists() && !del_marker.exists());
        produce_aside(&rec_v2);
        let after = list_asides();
        assert_eq!(after.len(), 1);
        set_ro(&after[0], false);
        std::fs::remove_file(&live).unwrap();
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!after[0].exists() && get().unwrap().expose() == rec_ok);
        // Nonempty delete marker fails closed across recovery, get, put, delete, and unsealed scan.
        stage_as("nm1", "bak", &aside1);
        stage_as("nm2", "x", &del_marker);
        fail();
        assert_eq!(vault.get("entry"), Err(unavailable()));
        assert_eq!(vault.put("entry", &Secret::new("x")), Err(unavailable()));
        assert_eq!(vault.delete("entry"), Err(unavailable()));
        assert_eq!(vault.unsealed_entries(), Err(unavailable()));
        assert!(live.exists() && aside1.exists() && std::fs::remove_file(&del_marker).is_ok());
        let dh = crate::win_fs::open_existing_private_dir(dir_path).unwrap();
        let deny_w = |_: &str, _: crate::win_fs::VaultSizeClass, _: &File| {
            assert!(std::fs::OpenOptions::new().write(true).open(&live).is_err());
            Err(std::io::ErrorKind::InvalidData.into())
        };
        let (ap, ok) = (VAULT_ASIDE_PFX, is_valid_vault_leaf);
        assert!(crate::win_fs::reconcile_asides_before_put_in(&dh, ap, &leaf, ok, deny_w).is_err());
        drop(dh);
        vault.put("entry", &Secret::new("reconciled")).unwrap();
        assert!(!aside1.exists() && get().unwrap().expose() == "reconciled");
        // Truncated sealed record and JSON in a sealed-only slot keep backups across startup and put.
        vault
            .put("entry", &Secret::new("fleet-sealed:v2:"))
            .unwrap();
        stage_as("tr1", "bak", &aside1);
        fail();
        assert!(vault.put("entry", &Secret::new(&rec_v2)) == Err(unavailable()) && aside1.exists());
        std::fs::write(&live, r#"{"tok":"ok"}"#).unwrap();
        fail();
        assert!(vault.put("entry", &Secret::new(&rec_v2)) == Err(unavailable()) && aside1.exists());
        let s_aside = dir_path.join(format!(".fleet-move-old-vault-s-{leaf}-{h1}"));
        std::fs::rename(&aside1, &s_aside).unwrap();
        fail();
        assert!(
            vault.put("entry", &Secret::new(&rec_v2)) == Err(unavailable()) && s_aside.exists()
        );
        let o_aside = dir_path.join(format!(".fleet-move-old-vault-o-{leaf}-{h1}"));
        std::fs::rename(&s_aside, &o_aside).unwrap();
        assert!(
            vault.put("entry", &Secret::new(&rec_v2)) == Err(unavailable()) && o_aside.exists()
        );
        std::fs::remove_file(&o_aside).unwrap();
        for (id, tag) in [("mcp-oauth-registration/x", "j"), ("mcp-oauth/x", "o")] {
            let (lf, jv) = (FileVault::filename(id), r#"{"tok":"ok"}"#);
            let lv = dir_path.join(&lf);
            vault.put(id, &Secret::new(&rec_ok)).unwrap();
            set_ro(&lv, true);
            vault.put(id, &Secret::new(&rec_v2)).unwrap();
            let ap = format!(".fleet-move-old-vault-{tag}-{lf}-");
            let got: Vec<_> = std::fs::read_dir(dir_path)
                .unwrap()
                .filter_map(|e| {
                    let n = e.unwrap().file_name().into_string().unwrap();
                    n.starts_with(&ap).then(|| dir_path.join(n))
                })
                .collect();
            assert_eq!(got.len(), 1);
            set_ro(&got[0], false);
            std::fs::write(&lv, jv).unwrap();
            vault.sweep_startup_leftovers(&lock).unwrap();
            assert!(!got[0].exists() && vault.get(id).unwrap().unwrap().expose() == jv);
            if tag == "j" {
                let ja = |t, h| dir_path.join(format!(".fleet-move-old-vault-{t}-{lf}-{h}"));
                let (j1, j2, s1) = (ja("j", &h1), ja("j", &h2), ja("s", &h1));
                stage_as("mj1", "a", &j1);
                stage_as("mj2", "a", &j2);
                vault.sweep_startup_leftovers(&lock).unwrap();
                assert!(!j1.exists() && !j2.exists());
                stage_as("mj3", "a", &j2);
                stage_as("ms1", "a", &s1);
                fail();
                assert!(std::fs::remove_file(&j2).is_ok() && std::fs::remove_file(&s1).is_ok());
            }
            vault.delete(id).unwrap();
        }
        // Size-class parity: non-OAuth entry between Standard and OAuth limits keeps -s- backup;
        // OAuth entry of the same size retires its -o- backup.
        let big = mk_rec(super::super::sealed::plaintext_limit("") + 1);
        let std_aside = dir_path.join(format!(".fleet-move-old-vault-s-{leaf}-{h1}"));
        stage_as("sb", "ok", &std_aside);
        vault.put("mcp-oauth/big-tmp", &Secret::new(&big)).unwrap();
        let big_tmp = dir_path.join(FileVault::filename("mcp-oauth/big-tmp"));
        std::fs::remove_file(&live).unwrap();
        std::fs::rename(&big_tmp, &live).unwrap();
        fail();
        assert!(std_aside.exists() && std::fs::remove_file(&std_aside).is_ok());
        std::fs::remove_file(&live).unwrap();
        let oauth_id = "mcp-oauth/tok";
        let oauth_leaf = FileVault::filename(oauth_id);
        let oauth_live = dir_path.join(&oauth_leaf);
        vault.put(oauth_id, &Secret::new(&big)).unwrap();
        set_ro(&oauth_live, true);
        vault.put(oauth_id, &Secret::new(&big)).unwrap();
        let oauth_pfx = format!(".fleet-move-old-vault-o-{oauth_leaf}-");
        let oauth_asides: Vec<_> = std::fs::read_dir(dir_path)
            .unwrap()
            .filter_map(|e| {
                let n = e.unwrap().file_name().into_string().unwrap();
                n.starts_with(&oauth_pfx).then(|| dir_path.join(n))
            })
            .collect();
        assert_eq!(oauth_asides.len(), 1);
        set_ro(&oauth_asides[0], false);
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!oauth_asides[0].exists() && vault.get(oauth_id).unwrap().unwrap().expose() == big);
        vault.delete(oauth_id).unwrap();
        // Structural header check: malformed live header keeps backups; valid header retires them.
        let hdr_id = super::super::sealed::HEADER_ID;
        let hdr_aside = dir_path.join(format!(".fleet-move-old-vault-s-{hdr_id}-{h1}"));
        let hdr_live = dir_path.join(hdr_id);
        let valid_hdr = format!(
            "fleet-vault-header:v2:0123456789abcdef0123456789abcdef:{}",
            data_encoding::BASE64URL_NOPAD.encode(&[7u8; 60])
        );
        vault
            .put(hdr_id, &Secret::new("fleet-vault-header:v2:bad"))
            .unwrap();
        stage_as("hb", &valid_hdr, &hdr_aside);
        fail();
        assert!(hdr_aside.exists());
        assert_eq!(
            vault.put(hdr_id, &Secret::new(&valid_hdr)),
            Err(unavailable())
        );
        assert!(hdr_aside.exists() && std::fs::remove_file(&hdr_live).is_ok());
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!hdr_aside.exists() && vault.get(hdr_id).unwrap().unwrap().expose() == valid_hdr);
        stage_as("hb2", &valid_hdr, &hdr_aside);
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(!hdr_aside.exists() && vault.get(hdr_id).unwrap().unwrap().expose() == valid_hdr);
        vault.delete(hdr_id).unwrap();
        let bad_del = dir_path.join(".fleet-delete-vault-badleaf");
        let other_del = dir_path.join(".fleet-delete-other");
        stage_as("d6", "v6", &other_del);
        stage_as("d5", "v5", &bad_del);
        let raw = crate::win_fs::open_existing_private_dir(dir_path).unwrap();
        assert!(crate::win_fs::sweep_private_staging_leftovers_in(&raw).is_err());
        drop(raw);
        assert_eq!(vault.unsealed_entries(), Err(unavailable()));
        assert_eq!(vault.put("entry", &Secret::new("x")), Err(unavailable()));
        assert_eq!(vault.delete("entry"), Err(unavailable()));
        fail();
        assert!(bad_del.exists() && std::fs::remove_file(&bad_del).is_ok());
        assert!(vault.unsealed_entries() == Ok(1) && other_del.exists());
        vault.sweep_startup_leftovers(&lock).unwrap();
        assert!(other_del.exists() && std::fs::remove_file(&other_del).is_ok());
        let bad = dir_path.join(format!(".fleet-move-old-vault-badleaf-{h1}"));
        stage_as("d3", "v3", &bad);
        fail();
        assert!(bad.exists() && std::fs::remove_file(&bad).is_ok());
        let jt = root.path().join("target-dir");
        std::fs::create_dir(&jt).unwrap();
        let del_junc = dir_path.join(format!(".fleet-delete-vault-{leaf}"));
        crate::win_fs::create_test_junction(&del_junc, &jt);
        fail();
        assert_eq!(vault.unsealed_entries(), Err(unavailable()));
        assert!(del_junc.symlink_metadata().is_ok() && std::fs::remove_dir(&del_junc).is_ok());
        crate::win_fs::create_test_junction(&aside1, &jt);
        fail();
        assert!(aside1.symlink_metadata().is_ok() && std::fs::remove_dir(&aside1).is_ok());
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
