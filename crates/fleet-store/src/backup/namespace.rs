//! Trusted private namespace. Fd-relative operations pin ancestors; they do
//! not provide inode-conditional unlink against deliberate same-UID tampering.
//! New bootstraps retain one immutable, generation-bound `binding.pending`
//! journal (at most 4KiB), atomically published through `registry.next` before
//! appending the root marker. Only an exact journaled prefix can be resumed.

use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::ops::Deref;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::{FileExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};

use rustix::fs::{AtFlags, Mode, OFlags, RenameFlags, XattrFlags};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Boundary, Identity, LiveFiles, MAX_BYTES, Registry, invalid, parent};
use crate::error::{Result, StoreError};

pub(super) const REMEDY: &str = "recognized interrupted bootstrap resumes when a backup copy is required; unpublished slots resume during bound recovery; if refusal persists, stop all store owners and preserve BOTH the root binding and private backup namespace; use a compatible build and supported filesystem, restore the matching saved pair, or archive the pair together leaving both active names vacant; never remove only one member or overwrite backup data";
const JOURNAL_LIMIT: u64 = 4096;
const ROOT_LIMIT: u64 = MAX_BYTES + JOURNAL_LIMIT;
#[cfg(target_os = "macos")]
pub(super) const GENERATION: &str = "com.fleet.backup-generation";
#[cfg(not(target_os = "macos"))]
pub(super) const GENERATION: &str = "user.fleet.backup-generation";

pub(super) fn error(
    path: &Path,
    operation: &'static str,
    reason: impl std::fmt::Display,
) -> StoreError {
    StoreError::Backup {
        path: path.to_owned(),
        operation,
        reason: reason.to_string(),
        remedy: REMEDY,
    }
}

pub(super) fn sync(file: &File) -> io::Result<()> {
    file.sync_all()?;
    #[cfg(target_os = "macos")]
    if file.metadata()?.is_file() {
        rustix::fs::fcntl_fullfsync(file)?;
    }
    Ok(())
}

// Missing and malformed tokens confer no deletion authority. Other errors
// (including unsupported xattrs) must remain visible to the caller.
fn decode_generation(result: rustix::io::Result<usize>, bytes: &[u8]) -> io::Result<Option<Uuid>> {
    let length = match result {
        Ok(length) => length,
        Err(rustix::io::Errno::RANGE) => return Ok(None),
        #[cfg(target_os = "macos")]
        Err(rustix::io::Errno::NOATTR) => return Ok(None),
        #[cfg(not(target_os = "macos"))]
        Err(rustix::io::Errno::NODATA) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if length != 17 || bytes[0] != 2 {
        return Ok(None);
    }
    let mut token = [0; 16];
    token.copy_from_slice(&bytes[1..17]);
    Ok(Some(Uuid::from_bytes(token)))
}

fn candidate_identity(file: &File) -> io::Result<Identity> {
    let mut identity = Identity::of(&file.metadata()?)?;
    let mut bytes = [0_u8; 18];
    let result = rustix::fs::fgetxattr(file, GENERATION, &mut bytes[..]);
    identity.generation = decode_generation(result, &bytes)?;
    Ok(identity)
}

pub(super) fn read_identity(file: &File) -> io::Result<Identity> {
    let identity = candidate_identity(file)?;
    if identity.generation.is_none() {
        return Err(invalid("missing or malformed ownership generation"));
    }
    Ok(identity)
}

/// Inspect a live SQLite path without opening an auxiliary fd: closing any fd
/// for its inode could release this process's SQLite POSIX record locks.
pub(super) fn live_generation(path: &Path) -> io::Result<Option<Uuid>> {
    let mut bytes = [0_u8; 18];
    let result = rustix::fs::getxattr(path, GENERATION, &mut bytes[..]);
    if result == Err(rustix::io::Errno::NOENT) {
        return Ok(None);
    }
    decode_generation(result, &bytes)
}

pub(super) type LiveId = Identity;

pub(super) fn path_identity(path: &Path) -> io::Result<Option<Identity>> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(Some(Identity::of(&metadata)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn path_live_id(path: &Path) -> io::Result<Option<LiveId>> {
    path_identity(path)
}

pub(super) fn live_id_matches(live: LiveId, identity: Identity) -> bool {
    live.device == identity.device && live.inode == identity.inode
}

pub(super) fn encode_generation(token: Uuid) -> [u8; 17] {
    let mut bytes = [2; 17];
    bytes[1..].copy_from_slice(token.as_bytes());
    bytes
}

fn stamp(
    file: &File,
    path: &Path,
    hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
) -> Result<Identity> {
    let token = Uuid::now_v7();
    let bytes = encode_generation(token);
    rustix::fs::fsetxattr(file, GENERATION, &bytes, XattrFlags::CREATE).map_err(io::Error::from)?;
    hook(Boundary::GenerationWritten, path)?;
    sync(file)?;
    Ok(read_identity(file)?)
}

fn open_at(dir: &File, name: &OsStr, flags: OFlags) -> io::Result<File> {
    Ok(rustix::fs::openat(
        dir,
        name,
        flags | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::from_raw_mode(0o600),
    )?
    .into())
}

fn private(file: &File, directory: bool) -> io::Result<()> {
    let metadata = file.metadata()?;
    if metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.mode() & 0o777 != if directory { 0o700 } else { 0o600 }
        || if directory {
            !metadata.is_dir()
        } else {
            !metadata.is_file() || metadata.nlink() != 1
        }
    {
        return Err(invalid(
            "ownership requires an owner-only private directory/regular single-link file",
        ));
    }
    #[cfg(target_os = "macos")]
    if fleet_core::macos_acl::has_extended_acl(file)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "an extended ACL is present: mode bits do not remove it, `chmod -N` on the folder or file does",
        ));
    }
    Ok(())
}

/// Whether `path` is a private folder of this user, and no link.
pub(crate) fn private_folder(path: &Path) -> io::Result<()> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let folder = rustix::fs::open(path, flags, Mode::empty())?;
    private(&folder.into(), true)
}

#[expect(
    clippy::useless_conversion,
    reason = "stat device/inode widths vary between Linux and macOS"
)]
fn identity_at(dir: &File, name: &OsStr) -> io::Result<Option<Identity>> {
    match rustix::fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(Identity {
            device: u64::try_from(stat.st_dev).map_err(io::Error::other)?,
            inode: u64::try_from(stat.st_ino).map_err(io::Error::other)?,
            generation: None,
        })),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn live_at(dir: &File, name: &OsStr, live: &LiveFiles) -> io::Result<bool> {
    identity_at(dir, name)?.map_or(Ok(false), |identity| live.protects(identity))
}

fn exclude_live_at(dir: &File, name: &OsStr, live: &LiveFiles) -> io::Result<()> {
    if live_at(dir, name, live)? {
        return Err(invalid(
            "path aliases live SQLite file; refusing auxiliary descriptor",
        ));
    }
    Ok(())
}

// Check pinned ancestors before bootstrap can mutate even an unbound directory.
// Generation is deliberately absent here: stamping is permitted only after the
// complete unbound shape has been validated under the directory flock.
fn verify_pins(
    parent: &File,
    parent_path: &Path,
    expected_parent: Identity,
    directory: &File,
    dir_name: &OsStr,
) -> io::Result<()> {
    private(directory, true)?;
    let current_parent = Identity::of(&fs::metadata(parent_path)?)?;
    let held_parent = Identity::of(&parent.metadata()?)?;
    let held_directory = Identity::of(&directory.metadata()?)?;
    if current_parent != expected_parent
        || held_parent != expected_parent
        || identity_at(parent, dir_name)? != Some(held_directory)
    {
        return Err(invalid("pinned parent or namespace path replaced"));
    }
    Ok(())
}

fn bounded(file: &File, limit: u64) -> io::Result<Vec<u8>> {
    if !file.metadata()?.is_file() || file.metadata()?.len() > limit {
        return Err(invalid("metadata must be a bounded regular file"));
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > limit {
        return Err(invalid("oversized backup metadata"));
    }
    Ok(bytes)
}

fn validate_legacy_prefix(bytes: &[u8]) -> io::Result<()> {
    let mut value: serde_json::Value = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    if value.get("format").and_then(serde_json::Value::as_u64) != Some(1) {
        return Err(invalid(
            "legacy archive must contain exactly one format1 registry",
        ));
    }
    if let Some(entries) = value
        .get_mut("entries")
        .and_then(serde_json::Value::as_array_mut)
    {
        for entry in entries {
            if let Some(object) = entry.as_object_mut() {
                object
                    .entry("provenance")
                    .or_insert_with(|| serde_json::Value::String("protected".to_owned()));
            }
        }
    }
    let registry: Registry = serde_json::from_value(value).map_err(io::Error::other)?;
    registry.validate()
}

fn read_private_bytes(
    directory: &File,
    path: &Path,
    name: &str,
    limit: u64,
    live: &LiveFiles,
) -> Result<Option<(Vec<u8>, Identity)>> {
    let filename = OsStr::new(name);
    exclude_live_at(directory, filename, live)
        .map_err(|e| error(&path.join(name), "exclude live bootstrap metadata", e))?;
    let file = match open_at(directory, filename, OFlags::RDONLY) {
        Ok(file) => file,
        Err(error_value) if error_value.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error_value) => {
            return Err(error(
                &path.join(name),
                "open bootstrap metadata",
                error_value,
            ));
        }
    };
    private(&file, false).map_err(|e| error(&path.join(name), "validate bootstrap metadata", e))?;
    let identity = candidate_identity(&file)
        .map_err(|e| error(&path.join(name), "read bootstrap metadata identity", e))?;
    let bytes = bounded(&file, limit)
        .map_err(|e| error(&path.join(name), "read bounded bootstrap metadata", e))?;
    if live.protects(identity)?
        || identity_at(directory, filename)?
            != Some(Identity {
                generation: None,
                ..identity
            })
    {
        return Err(error(
            &path.join(name),
            "verify bootstrap metadata path",
            "identity changed/live alias",
        ));
    }
    Ok(Some((bytes, identity)))
}

fn read_pending_marker(directory: &File, path: &Path, live: &LiveFiles) -> Result<Option<Vec<u8>>> {
    let Some((bytes, identity)) =
        read_private_bytes(directory, path, "binding.pending", JOURNAL_LIMIT, live)?
    else {
        return Ok(None);
    };
    let binding: Binding = serde_json::from_slice(&bytes)
        .map_err(|e| error(&path.join("binding.pending"), "parse binding plan", e))?;
    let directory_identity = read_identity(directory)
        .map_err(|e| error(path, "verify journal namespace generation", e))?;
    if identity.generation.is_none()
        || binding.format != 2
        || !binding.namespace.same_generation(directory_identity)
    {
        return Err(error(
            &path.join("binding.pending"),
            "verify binding plan",
            "missing token or namespace generation mismatch",
        ));
    }
    let mut canonical = vec![b'\n'];
    canonical.extend(
        serde_json::to_vec(&binding)
            .map_err(|e| error(&path.join("binding.pending"), "encode binding plan", e))?,
    );
    if bytes != canonical {
        return Err(error(
            &path.join("binding.pending"),
            "verify binding plan bytes",
            "noncanonical or incomplete journal",
        ));
    }
    Ok(Some(bytes))
}

fn expected_root(legacy: Option<&[u8]>, marker: &[u8]) -> Vec<u8> {
    let mut bytes = legacy.unwrap_or_default().to_vec();
    bytes.extend_from_slice(marker);
    bytes
}

fn validate_empty_registry(bytes: &[u8]) -> io::Result<()> {
    let registry: Registry = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    registry.validate()?;
    if registry.format != 2
        || !registry.entries.is_empty()
        || registry.pin.is_some()
        || registry.prune_pending
        || registry.prune_plan.is_some()
    {
        return Err(invalid("unbound registry must be empty format2"));
    }
    Ok(())
}

// An unbound namespace has never authorized a large copy. Check the entire
// recognized bootstrap shape before stamping or reclaiming even one slot.
fn validate_unbound(
    directory: &File,
    path: &Path,
    legacy: Option<&[u8]>,
    live: &LiveFiles,
) -> Result<()> {
    use std::os::unix::ffi::OsStrExt as _;
    let entries = rustix::fs::Dir::read_from(directory)
        .map_err(|e| error(path, "enumerate unbound namespace", e))?;
    for entry in entries {
        let entry = entry.map_err(|e| error(path, "enumerate unbound namespace", e))?;
        let bytes = entry.file_name().to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        if !matches!(
            bytes,
            b"registry.json" | b"registry.next" | b"stage" | b"legacy-v1.json" | b"binding.pending"
        ) {
            return Err(error(
                &path.join(OsStr::from_bytes(bytes)),
                "validate unbound namespace",
                "unknown bootstrap name; preserving all contents",
            ));
        }
        let name = OsStr::from_bytes(bytes);
        exclude_live_at(directory, name, live)
            .map_err(|e| error(&path.join(name), "exclude live bootstrap file", e))?;
        let file = open_at(directory, name, OFlags::RDONLY)
            .map_err(|e| error(&path.join(name), "open bootstrap file", e))?;
        private(&file, false).map_err(|e| error(&path.join(name), "validate bootstrap file", e))?;
        let metadata = file
            .metadata()
            .map_err(|e| error(&path.join(name), "read bootstrap metadata", e))?;
        let identity = Identity::of(&metadata)
            .map_err(|e| error(&path.join(name), "read bootstrap identity", e))?;
        if live
            .protects(identity)
            .map_err(|e| error(&path.join(name), "exclude live bootstrap identity", e))?
            || identity_at(directory, name)
                .map_err(|e| error(&path.join(name), "recheck bootstrap identity", e))?
                != Some(identity)
        {
            return Err(error(
                &path.join(name),
                "validate bootstrap identity",
                "path changed/live alias",
            ));
        }
        match bytes {
            b"binding.pending" => {
                // read_pending_marker validates token, namespace generation and
                // bounded exact bytes before any bootstrap mutation.
                read_pending_marker(directory, path, live)?.ok_or_else(|| {
                    error(path, "validate binding journal", "journal disappeared")
                })?;
            }
            b"registry.json" => {
                read_identity(&file).map_err(|e| {
                    error(&path.join(name), "read bootstrap registry generation", e)
                })?;
                validate_empty_registry(
                    &bounded(&file, MAX_BYTES)
                        .map_err(|e| error(&path.join(name), "read bootstrap registry", e))?,
                )
                .map_err(|e| error(&path.join(name), "validate bootstrap registry", e))?;
            }
            b"legacy-v1.json" => {
                let bytes = bounded(&file, MAX_BYTES)
                    .map_err(|e| error(&path.join(name), "read legacy archive", e))?;
                if legacy != Some(bytes.as_slice()) {
                    return Err(error(
                        &path.join(name),
                        "validate legacy archive",
                        "archive differs from exact legacy root bytes",
                    ));
                }
            }
            b"stage" if metadata.len() != 0 => {
                return Err(error(
                    &path.join(name),
                    "validate bootstrap stage",
                    "unregistered stage contains data",
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

struct Slot {
    name: &'static str,
    // Keep the descriptor until retirement, so its inode cannot be reused.
    file: File,
    identity: Identity,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    format: u32,
    namespace: Identity,
}

#[derive(Debug)]
struct LockedDirectory(File);

impl LockedDirectory {
    fn acquire(file: File) -> rustix::io::Result<Self> {
        rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive)?;
        Ok(Self(file))
    }
}

impl Drop for LockedDirectory {
    fn drop(&mut self) {
        // The unlock is explicit, so it does not depend on other open descriptors.
        let _ = rustix::fs::flock(&self.0, rustix::fs::FlockOperation::Unlock);
    }
}

impl Deref for LockedDirectory {
    type Target = File;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsFd for LockedDirectory {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

#[derive(Debug)]
pub(super) struct Namespace {
    pub(super) path: PathBuf,
    pub(super) root_path: PathBuf,
    parent_path: PathBuf,
    parent: File,
    directory: LockedDirectory,
    root: File,
    root_name: OsString,
    dir_name: OsString,
    parent_identity: Identity,
    root_identity: Identity,
    directory_identity: Identity,
    root_bytes: Vec<u8>,
}

impl Namespace {
    /// No registry means no mutation until the first actual backup is needed.
    pub(super) fn open(database: &Path, create: bool, live: &LiveFiles) -> Result<Option<Self>> {
        Self::open_with_hook(database, create, live, &mut |_, _| Ok(()))
    }

    pub(super) fn open_with_hook(
        database: &Path,
        create: bool,
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<Option<Self>> {
        let parent_path =
            fs::canonicalize(parent(database)).map_err(|e| error(database, "resolve parent", e))?;
        let parent: File = rustix::fs::open(
            &parent_path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| error(database, "pin parent", e))?
        .into();
        let parent_metadata = parent
            .metadata()
            .map_err(|e| error(&parent_path, "read parent metadata", e))?;
        let parent_identity = Identity::of(&parent_metadata)
            .map_err(|e| error(&parent_path, "read parent identity", e))?;
        let basename = database
            .file_name()
            .ok_or_else(|| error(database, "open namespace", "missing database basename"))?;
        let mut root_name = basename.to_os_string();
        root_name.push(".fleet-backups.json");
        let mut dir_name = basename.to_os_string();
        dir_name.push(".fleet-backup-state");
        let root_path = parent_path.join(&root_name);
        let path = parent_path.join(&dir_name);
        exclude_live_at(&parent, &root_name, live)
            .map_err(|e| error(&root_path, "exclude live root binding", e))?;
        let root = match open_at(&parent, &root_name, OFlags::RDWR | OFlags::APPEND) {
            Ok(file) => Some(file),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(error(&root_path, "open root binding", e)),
        };
        if root.is_none() && !create {
            // Even an empty database may need a migration. A rootless leftover
            // directory must not hide unknown backup state from that decision.
            // This probe is strictly read-only: no sync, stamp, or slot cleanup.
            let directory = match open_at(&parent, &dir_name, OFlags::RDONLY | OFlags::DIRECTORY) {
                Ok(directory) => directory,
                Err(error_value) if error_value.kind() == io::ErrorKind::NotFound => {
                    return Ok(None);
                }
                Err(error_value) => {
                    return Err(error(&path, "pin rootless namespace", error_value));
                }
            };
            private(&directory, true)
                .map_err(|e| error(&path, "validate rootless namespace", e))?;
            let directory = LockedDirectory::acquire(directory)
                .map_err(|e| error(&path, "acquire rootless namespace ownership", e))?;
            verify_pins(
                &parent,
                &parent_path,
                parent_identity,
                &directory,
                &dir_name,
            )
            .map_err(|e| error(&path, "verify rootless namespace ancestors", e))?;
            let marker = read_pending_marker(&directory, &path, live)?;
            let legacy = if marker.is_some() {
                let legacy =
                    read_private_bytes(&directory, &path, "legacy-v1.json", MAX_BYTES, live)?
                        .map(|(bytes, _)| bytes);
                if let Some(prefix) = &legacy {
                    validate_legacy_prefix(prefix)
                        .map_err(|e| error(&path, "validate rootless legacy prefix", e))?;
                }
                let (registry, _) =
                    read_private_bytes(&directory, &path, "registry.json", MAX_BYTES, live)?
                        .ok_or_else(|| {
                            error(
                                &path,
                                "validate rootless binding plan",
                                "missing bootstrap registry",
                            )
                        })?;
                validate_empty_registry(&registry)
                    .map_err(|e| error(&path, "validate rootless binding plan", e))?;
                legacy
            } else {
                None
            };
            validate_unbound(&directory, &path, legacy.as_deref(), live)?;
            verify_pins(
                &parent,
                &parent_path,
                parent_identity,
                &directory,
                &dir_name,
            )
            .map_err(|e| error(&path, "revalidate rootless namespace ancestors", e))?;
            return Ok(None);
        }
        let bytes = if let Some(root) = &root {
            private(root, false).map_err(|e| error(&root_path, "validate root binding", e))?;
            bounded(root, ROOT_LIMIT).map_err(|e| error(&root_path, "read root binding", e))?
        } else {
            Vec::new()
        };
        let mut legacy = None;
        let parsed = (|| -> Result<Option<Binding>> {
            let binding = if bytes.is_empty() {
                // An empty root is resumable only when an already existing private
                // directory can establish the fixed bootstrap shape below.
                if root.is_some()
                    && identity_at(&parent, &dir_name)
                        .map_err(|e| error(&path, "inspect bootstrap directory", e))?
                        .is_none()
                {
                    return Err(error(
                        &root_path,
                        "parse root binding",
                        "empty root without bootstrap directory",
                    ));
                }
                None
            } else {
                let mut stream =
                    serde_json::Deserializer::from_slice(&bytes).into_iter::<serde_json::Value>();
                let mut first = stream
                    .next()
                    .ok_or_else(|| {
                        error(
                            &root_path,
                            "parse root binding",
                            "empty or interrupted bootstrap",
                        )
                    })?
                    .map_err(|e| error(&root_path, "parse root binding", e))?;
                let prefix_end = stream.byte_offset();
                if first.get("format").and_then(serde_json::Value::as_u64) == Some(1) {
                    // PR123 defaulted omitted provenance to protected history.
                    // Normalize only the validation value, never the archived bytes.
                    if let Some(entries) = first
                        .get_mut("entries")
                        .and_then(serde_json::Value::as_array_mut)
                    {
                        for entry in entries {
                            if let Some(object) = entry.as_object_mut() {
                                object.entry("provenance").or_insert_with(|| {
                                    serde_json::Value::String("protected".to_owned())
                                });
                            }
                        }
                    }
                    let old: Registry = serde_json::from_value(first)
                        .map_err(|e| error(&root_path, "read legacy registry", e))?;
                    old.validate()
                        .map_err(|e| error(&root_path, "validate legacy registry", e))?;
                    if prefix_end > usize::try_from(MAX_BYTES).unwrap_or(usize::MAX) {
                        return Err(error(
                            &root_path,
                            "read legacy prefix",
                            "oversized format1 registry",
                        ));
                    }
                    match stream.next() {
                        None => {
                            if bytes.len() > usize::try_from(MAX_BYTES).unwrap_or(usize::MAX) {
                                return Err(error(
                                    &root_path,
                                    "read legacy prefix",
                                    "oversized format1 registry",
                                ));
                            }
                            legacy = Some(bytes.clone());
                            None
                        }
                        Some(value) => {
                            let marker: Binding = serde_json::from_value(
                                value.map_err(|e| error(&root_path, "parse upgrade marker", e))?,
                            )
                            .map_err(|e| error(&root_path, "parse upgrade marker", e))?;
                            if stream.next().is_some() {
                                return Err(error(
                                    &root_path,
                                    "parse upgrade marker",
                                    "expected exactly one appended marker",
                                ));
                            }
                            if prefix_end > usize::try_from(MAX_BYTES).unwrap_or(usize::MAX) {
                                return Err(error(
                                    &root_path,
                                    "read legacy prefix",
                                    "oversized legacy prefix",
                                ));
                            }
                            Some(marker)
                        }
                    }
                } else {
                    let marker: Binding = serde_json::from_value(first)
                        .map_err(|e| error(&root_path, "parse root binding", e))?;
                    if stream.next().is_some() {
                        return Err(error(
                            &root_path,
                            "parse root binding",
                            "unexpected trailing metadata",
                        ));
                    }
                    Some(marker)
                }
            };
            if let Some(binding) = &binding
                && (binding.format != 2 || binding.namespace.generation.is_none())
            {
                return Err(error(
                    &root_path,
                    "validate format",
                    "unsupported backup format; downgrade is not supported",
                ));
            }
            Ok(binding)
        })();
        let (binding, parse_error) = match parsed {
            Ok(binding) => (binding, None),
            Err(error_value) => (None, Some(error_value)),
        };
        let bootstrap = binding.is_none();
        if bootstrap && create && parse_error.is_none() {
            match rustix::fs::mkdirat(&parent, &dir_name, Mode::from_raw_mode(0o700)) {
                Ok(()) | Err(rustix::io::Errno::EXIST) => {}
                Err(error_value) => return Err(error(&path, "create namespace", error_value)),
            }
        }
        let directory = match open_at(&parent, &dir_name, OFlags::RDONLY | OFlags::DIRECTORY) {
            Ok(directory) => directory,
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && bootstrap
                    && !create
                    && parse_error.is_none() =>
            {
                return Ok(None);
            }
            Err(e) => return Err(error(&path, "pin namespace", e)),
        };
        private(&directory, true).map_err(|e| error(&path, "validate namespace", e))?;
        // A replaced shared-parent OpenLock cannot split private ownership.
        let directory = LockedDirectory::acquire(directory)
            .map_err(|e| error(&path, "acquire exclusive namespace ownership", e))?;
        if bootstrap {
            hook(Boundary::NamespaceCreated, &path)?;
        }
        verify_pins(
            &parent,
            &parent_path,
            parent_identity,
            &directory,
            &dir_name,
        )
        .map_err(|e| error(&path, "verify bootstrap ancestors", e))?;
        let pending_marker = read_pending_marker(&directory, &path, live)?;
        if pending_marker.is_none()
            && let Some(error_value) = parse_error
        {
            return Err(error_value);
        }
        if let Some(marker) = &pending_marker {
            // The archived prefix and journal are independently durable. Never
            // guess a partial marker from its syntax or from fresh inode values.
            legacy = read_private_bytes(&directory, &path, "legacy-v1.json", MAX_BYTES, live)?
                .map(|(bytes, _)| bytes);
            if let Some(prefix) = &legacy {
                validate_legacy_prefix(prefix).map_err(|e| {
                    error(
                        &path.join("legacy-v1.json"),
                        "validate journal legacy prefix",
                        e,
                    )
                })?;
            }
            let expected = expected_root(legacy.as_deref(), marker);
            if !expected.starts_with(&bytes) || (!bootstrap && bytes != expected) {
                return Err(error(
                    &root_path,
                    "match durable binding plan",
                    "root is not an exact prefix of the journaled binding; preserving all bytes",
                ));
            }
        }
        if bootstrap {
            validate_unbound(&directory, &path, legacy.as_deref(), live)?;
            if pending_marker.is_some() {
                let (registry, _) =
                    read_private_bytes(&directory, &path, "registry.json", MAX_BYTES, live)?
                        .ok_or_else(|| {
                            error(&path, "resume binding plan", "missing bootstrap registry")
                        })?;
                validate_empty_registry(&registry)
                    .map_err(|e| error(&path, "resume binding plan", e))?;
            }
            if !create {
                return Ok(None);
            }
        }
        let directory_identity = if bootstrap {
            let identity = candidate_identity(&directory)
                .map_err(|e| error(&path, "read bootstrap generation", e))?;
            if identity.generation.is_some() {
                sync(&directory)?;
                identity
            } else {
                // Only a truly absent tag is resumable. A malformed tag is not
                // overwritten, and CREATE below also refuses any existing tag.
                verify_pins(
                    &parent,
                    &parent_path,
                    parent_identity,
                    &directory,
                    &dir_name,
                )
                .map_err(|e| error(&path, "verify before stamping", e))?;
                stamp(&directory, &path, hook)?
            }
        } else {
            read_identity(&directory)
                .map_err(|e| error(&path, "validate namespace generation", e))?
        };
        if bootstrap {
            hook(Boundary::NamespaceGenerationSynced, &path)?;
        }
        // Device/inode numbers can change after a stopped-owner restore. The
        // durable token binds restarts; directory_identity pins this session.
        if let Some(binding) = &binding
            && !binding.namespace.same_generation(directory_identity)
        {
            return Err(error(
                &path,
                "bind namespace",
                "directory generation mismatch",
            ));
        }
        verify_pins(
            &parent,
            &parent_path,
            parent_identity,
            &directory,
            &dir_name,
        )
        .map_err(|e| error(&path, "verify before reserving root", e))?;
        let root_reserved = root.is_none();
        let root = match root {
            Some(root) => root,
            None => open_at(
                &parent,
                &root_name,
                OFlags::RDWR | OFlags::APPEND | OFlags::CREATE | OFlags::EXCL,
            )
            .map_err(|e| error(&root_path, "reserve root binding", e))?,
        };
        let root_identity = Identity::of(
            &root
                .metadata()
                .map_err(|e| error(&root_path, "stat root binding", e))?,
        )
        .map_err(|e| error(&root_path, "stat root binding", e))?;
        let mut namespace = Self {
            path,
            root_path,
            parent_path,
            parent,
            directory,
            root,
            root_name,
            dir_name,
            parent_identity,
            root_identity,
            directory_identity,
            root_bytes: bytes,
        };
        if bootstrap {
            namespace.verify(live)?;
            if root_reserved {
                hook(Boundary::EmptyRootReserved, &namespace.root_path)?;
            }
            namespace.recover_slots(&Registry::default(), live)?;
            if let Some(bytes) = &legacy {
                if identity_at(&namespace.directory, OsStr::new("legacy-v1.json"))?.is_none() {
                    namespace.publish_legacy_archive(bytes, live, hook)?;
                }
                namespace.sync_bootstrap_file("legacy-v1.json", live)?;
            }
            if identity_at(&namespace.directory, OsStr::new("registry.json"))?.is_none() {
                namespace.write_registry_with_hook(
                    &serde_json::to_vec(&Registry::default())
                        .map_err(|e| error(&namespace.path, "encode initial registry", e))?,
                    None,
                    live,
                    hook,
                )?;
            } else {
                let (bytes, _) = namespace.read_registry(live)?;
                validate_empty_registry(&bytes)
                    .map_err(|e| error(&namespace.path, "validate bootstrap registry", e))?;
            }
            namespace.sync_bootstrap_file("registry.json", live)?;
            let marker = if let Some(marker) = pending_marker {
                marker
            } else {
                let mut marker = vec![b'\n'];
                marker.extend(
                    serde_json::to_vec(&Binding {
                        format: 2,
                        namespace: namespace.directory_identity,
                    })
                    .map_err(|e| error(&namespace.root_path, "encode binding plan", e))?,
                );
                namespace.publish_binding_plan(&marker, live, hook)?;
                marker
            };
            namespace.sync_bootstrap_file("binding.pending", live)?;
            let expected = expected_root(legacy.as_deref(), &marker);
            if !expected.starts_with(&namespace.root_bytes) {
                return Err(error(
                    &namespace.root_path,
                    "resume binding append",
                    "observed root differs from durable binding plan",
                ));
            }
            namespace.verify(live)?;
            hook(Boundary::BeforeRootAppend, &namespace.root_path)?;
            namespace.verify(live)?;
            // Append only the journaled suffix through the held descriptor.
            // A short write leaves an exact prefix that the next open resumes.
            (&namespace.root)
                .write_all(&expected[namespace.root_bytes.len()..])
                .map_err(|e| error(&namespace.root_path, "append binding", e))?;
            hook(Boundary::AfterRootAppend, &namespace.root_path)?;
            sync(&namespace.root).map_err(|e| error(&namespace.root_path, "sync binding", e))?;
            namespace
                .parent
                .sync_all()
                .map_err(|e| error(&namespace.root_path, "sync binding parent", e))?;
            namespace.root_bytes = expected;
            hook(Boundary::BindingSynced, &namespace.root_path)?;
            namespace.verify(live)?;
        }
        namespace.verify(live)?;
        Ok(Some(namespace))
    }

    pub(super) fn verify(&self, live: &LiveFiles) -> Result<()> {
        let mut bytes = vec![0; self.root_bytes.len() + 1];
        let mut read = 0;
        loop {
            let count = self
                .root
                .read_at(&mut bytes[read..], u64::try_from(read).unwrap_or(u64::MAX))
                .map_err(|e| error(&self.root_path, "verify immutable root binding", e))?;
            read += count;
            if count == 0 || read == bytes.len() {
                break;
            }
        }
        if bytes[..read] != self.root_bytes {
            return Err(error(
                &self.root_path,
                "verify immutable root binding",
                "binding bytes changed",
            ));
        }

        private(&self.directory, true)
            .map_err(|e| error(&self.path, "verify private namespace", e))?;
        private(&self.root, false).map_err(|e| error(&self.root_path, "verify root binding", e))?;
        let parent = fs::metadata(&self.parent_path)
            .map_err(|e| error(&self.parent_path, "verify pinned parent", e))?;
        if Identity::of(&parent).map_err(|e| error(&self.parent_path, "verify pinned parent", e))?
            != self.parent_identity
        {
            return Err(error(
                &self.parent_path,
                "verify pinned parent",
                "ancestor replaced",
            ));
        }
        let directory = open_at(
            &self.parent,
            &self.dir_name,
            OFlags::RDONLY | OFlags::DIRECTORY,
        )
        .map_err(|e| error(&self.path, "verify namespace path", e))?;
        exclude_live_at(&self.parent, &self.root_name, live)
            .map_err(|e| error(&self.root_path, "exclude live root path", e))?;
        let root = open_at(&self.parent, &self.root_name, OFlags::RDONLY)
            .map_err(|e| error(&self.root_path, "verify root path", e))?;
        if read_identity(&directory)
            .map_err(|e| error(&self.path, "verify namespace generation", e))?
            != self.directory_identity
            || Identity::of(
                &root
                    .metadata()
                    .map_err(|e| error(&self.root_path, "stat root path", e))?,
            )
            .map_err(|e| error(&self.root_path, "stat root path", e))?
                != self.root_identity
            || live
                .protects(self.root_identity)
                .map_err(|e| error(&self.root_path, "exclude live binding", e))?
        {
            return Err(error(
                &self.root_path,
                "verify binding",
                "root or namespace identity changed/live alias",
            ));
        }
        Ok(())
    }

    /// Reclaim only unpublished fixed slots after the active registry has
    /// been parsed and validated. This never infers ownership of snapshot data.
    pub(super) fn recover_slots(&self, registry: &Registry, live: &LiveFiles) -> Result<()> {
        self.verify(live)?;
        // A previous process may have written the entire binding but stopped
        // before fsync. Make that observed complete binding durable before any
        // recovery/copy mutation can make the bootstrap registry nonempty.
        sync(&self.root).map_err(|e| error(&self.root_path, "sync recovered binding", e))?;
        self.parent
            .sync_all()
            .map_err(|e| error(&self.root_path, "sync recovered binding parent", e))?;
        let mut slots = Vec::new();
        for name in ["registry.next", "stage"] {
            exclude_live_at(&self.directory, OsStr::new(name), live)
                .map_err(|e| error(&self.path.join(name), "exclude live scratch slot", e))?;
            let file = match open_at(&self.directory, OsStr::new(name), OFlags::RDONLY) {
                Ok(file) => file,
                Err(error_value) if error_value.kind() == io::ErrorKind::NotFound => continue,
                Err(error_value) => {
                    return Err(error(
                        &self.path.join(name),
                        "open unpublished slot",
                        error_value,
                    ));
                }
            };
            private(&file, false)
                .map_err(|e| error(&self.path.join(name), "validate unpublished slot", e))?;
            let identity = candidate_identity(&file)
                .map_err(|e| error(&self.path.join(name), "inspect slot generation", e))?;
            if name == "stage" {
                // Registration is written before stage is renamed and before
                // SQLite opens it. Registered slots belong to normal recovery.
                if registry
                    .entries
                    .iter()
                    .any(|entry| entry.identity.same_generation(identity))
                {
                    continue;
                }
                if file.metadata()?.len() != 0 {
                    return Err(error(
                        &self.path.join(name),
                        "recover unpublished stage",
                        "unregistered stage contains data; preserving slot",
                    ));
                }
            }
            slots.push(Slot {
                name,
                file,
                identity,
            });
        }
        // Validate every slot first: an unsafe second slot cannot cause even
        // partial cleanup of otherwise recognized bootstrap state.
        for slot in slots {
            self.verify(live)?;
            private(&slot.file, false).map_err(|e| {
                error(
                    &self.path.join(slot.name),
                    "revalidate scratch descriptor",
                    e,
                )
            })?;
            if live_at(&self.directory, OsStr::new(slot.name), live)?
                || candidate_identity(&slot.file)? != slot.identity
                || self.identity(OsStr::new(slot.name), live)? != Some(slot.identity)
            {
                return Err(error(
                    &self.path.join(slot.name),
                    "revalidate unpublished slot",
                    "identity changed/live alias",
                ));
            }
            rustix::fs::unlinkat(&self.directory, slot.name, AtFlags::empty())
                .map_err(|e| error(&self.path.join(slot.name), "reclaim unpublished slot", e))?;
            self.directory
                .sync_all()
                .map_err(|e| error(&self.path, "sync unpublished slot retirement", e))?;
        }
        Ok(())
    }

    fn publish_binding_plan(
        &self,
        bytes: &[u8],
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > JOURNAL_LIMIT {
            return Err(error(
                &self.path.join("binding.pending"),
                "write bounded binding plan",
                "marker exceeds 4KiB",
            ));
        }
        let (mut file, identity) = self.create_with_hook("registry.next", live, hook)?;
        file.write_all(bytes).map_err(|e| {
            error(
                &self.path.join("registry.next"),
                "write binding plan scratch",
                e,
            )
        })?;
        sync(&file).map_err(|e| {
            error(
                &self.path.join("registry.next"),
                "sync binding plan scratch",
                e,
            )
        })?;
        let destination = self.path.join("binding.pending");
        hook(Boundary::BeforeMetadataRename, &destination)?;
        self.rename_with_hook("registry.next", "binding.pending", identity, live, hook)?;
        hook(Boundary::AfterMetadataRename, &destination)?;
        Ok(())
    }

    fn publish_legacy_archive(
        &self,
        bytes: &[u8],
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        // Reuse the one unpublished metadata slot. A crash before rename can
        // leave partial bytes only here, never at the immutable archive name.
        let (mut file, identity) = self.create_with_hook("registry.next", live, hook)?;
        hook(
            Boundary::LegacyArchiveReserved,
            &self.path.join("registry.next"),
        )?;
        file.write_all(bytes).map_err(|e| {
            error(
                &self.path.join("registry.next"),
                "write legacy archive scratch",
                e,
            )
        })?;
        sync(&file).map_err(|e| {
            error(
                &self.path.join("registry.next"),
                "sync legacy archive scratch",
                e,
            )
        })?;
        let destination = self.path.join("legacy-v1.json");
        hook(Boundary::BeforeMetadataRename, &destination)?;
        self.rename_with_hook("registry.next", "legacy-v1.json", identity, live, hook)?;
        hook(Boundary::AfterMetadataRename, &destination)?;
        // rename_with_hook already syncs the directory. LegacyArchiveWritten
        // means the complete archive has been durably published, not merely
        // that a write to an unpublished file returned.
        hook(Boundary::LegacyArchiveWritten, &destination)?;
        Ok(())
    }

    fn sync_bootstrap_file(&self, name: &str, live: &LiveFiles) -> Result<()> {
        self.verify(live)?;
        let (file, _) = self
            .open_candidate(OsStr::new(name), live)?
            .ok_or_else(|| {
                error(
                    &self.path.join(name),
                    "sync resumed bootstrap",
                    "file missing",
                )
            })?;
        sync(&file).map_err(|e| error(&self.path.join(name), "sync resumed bootstrap", e))?;
        self.directory
            .sync_all()
            .map_err(|e| error(&self.path, "sync resumed bootstrap directory", e))
    }

    fn create_raw(&self, name: &str) -> Result<File> {
        open_at(
            &self.directory,
            OsStr::new(name),
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
        )
        .map_err(|e| error(&self.path.join(name), "reserve fixed slot", e))
    }

    #[cfg(test)]
    pub(super) fn create(&self, name: &str, live: &LiveFiles) -> Result<(File, Identity)> {
        self.create_with_hook(name, live, &mut |_, _| Ok(()))
    }

    pub(super) fn create_with_hook(
        &self,
        name: &str,
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<(File, Identity)> {
        self.verify(live)?;
        let file = self.create_raw(name)?;
        hook(Boundary::SlotCreated, &self.path.join(name))?;
        let identity = stamp(&file, &self.path.join(name), hook)
            .map_err(|e| error(&self.path.join(name), "persist generation", e))?;
        hook(Boundary::SlotGenerationSynced, &self.path.join(name))?;
        self.directory
            .sync_all()
            .map_err(|e| error(&self.path, "sync created slot", e))?;
        Ok((file, identity))
    }

    pub(super) fn identity(&self, name: &OsStr, live: &LiveFiles) -> Result<Option<Identity>> {
        Ok(self
            .open_candidate(name, live)?
            .map(|(_, identity)| identity))
    }

    fn open_candidate(&self, name: &OsStr, live: &LiveFiles) -> Result<Option<(File, Identity)>> {
        exclude_live_at(&self.directory, name, live)
            .map_err(|e| error(&self.path.join(name), "exclude live candidate", e))?;
        let file = match open_at(&self.directory, name, OFlags::RDONLY) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(error(&self.path.join(name), "open owned file", e)),
        };
        private(&file, false).map_err(|e| error(&self.path.join(name), "verify owned file", e))?;
        let identity = candidate_identity(&file)
            .map_err(|e| error(&self.path.join(name), "read ownership generation", e))?;
        if live.protects(identity)?
            || identity_at(&self.directory, name)?
                != Some(Identity {
                    generation: None,
                    ..identity
                })
        {
            return Err(error(
                &self.path.join(name),
                "verify opened candidate",
                "path changed/live alias",
            ));
        }
        Ok(Some((file, identity)))
    }

    pub(super) fn read_registry(&self, live: &LiveFiles) -> Result<(Vec<u8>, Identity)> {
        exclude_live_at(&self.directory, OsStr::new("registry.json"), live)
            .map_err(|e| error(&self.path.join("registry.json"), "exclude live registry", e))?;
        let file = open_at(&self.directory, OsStr::new("registry.json"), OFlags::RDONLY)
            .map_err(|e| error(&self.path.join("registry.json"), "open registry", e))?;
        private(&file, false)
            .map_err(|e| error(&self.path.join("registry.json"), "verify registry", e))?;
        let identity = read_identity(&file).map_err(|e| {
            error(
                &self.path.join("registry.json"),
                "read registry generation",
                e,
            )
        })?;
        let bytes = bounded(&file, MAX_BYTES)
            .map_err(|e| error(&self.path.join("registry.json"), "read registry", e))?;
        if live.protects(identity)?
            || self.identity(OsStr::new("registry.json"), live)? != Some(identity)
        {
            return Err(error(
                &self.path.join("registry.json"),
                "verify read registry",
                "same-session identity changed/live alias",
            ));
        }
        Ok((bytes, identity))
    }

    pub(super) fn write_registry(
        &self,
        bytes: &[u8],
        previous: Option<Identity>,
        live: &LiveFiles,
    ) -> Result<Identity> {
        self.write_registry_with_hook(bytes, previous, live, &mut |_, _| Ok(()))
    }

    pub(super) fn write_registry_with_hook(
        &self,
        bytes: &[u8],
        previous: Option<Identity>,
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<Identity> {
        self.verify(live)?;
        let current = self.identity(OsStr::new("registry.json"), live)?;
        if current != previous || current.is_some_and(|id| live.protects(id).unwrap_or(true)) {
            return Err(error(
                &self.path.join("registry.json"),
                "replace registry",
                "ownership changed/live alias",
            ));
        }
        let (mut file, identity) = self.create_with_hook("registry.next", live, hook)?;
        file.write_all(bytes)
            .map_err(|e| error(&self.path.join("registry.next"), "write registry", e))?;
        sync(&file).map_err(|e| error(&self.path.join("registry.next"), "sync registry", e))?;
        self.verify(live)?;
        if self.identity(OsStr::new("registry.next"), live)? != Some(identity)
            || self.identity(OsStr::new("registry.json"), live)? != previous
        {
            return Err(error(&self.path, "publish registry", "ownership changed"));
        }
        hook(
            Boundary::BeforeMetadataRename,
            &self.path.join("registry.json"),
        )?;
        self.verify(live)?;
        if self.identity(OsStr::new("registry.next"), live)? != Some(identity)
            || self.identity(OsStr::new("registry.json"), live)? != previous
        {
            return Err(error(
                &self.path,
                "revalidate registry publication",
                "same-session identity changed",
            ));
        }
        if previous.is_some() {
            rustix::fs::renameat(
                &self.directory,
                "registry.next",
                &self.directory,
                "registry.json",
            )
        } else {
            rustix::fs::renameat_with(
                &self.directory,
                "registry.next",
                &self.directory,
                "registry.json",
                RenameFlags::NOREPLACE,
            )
        }
        .map_err(|e| {
            error(
                &self.path.join("registry.json"),
                "publish registry atomically",
                e,
            )
        })?;
        hook(
            Boundary::AfterMetadataRename,
            &self.path.join("registry.json"),
        )?;
        self.directory
            .sync_all()
            .map_err(|e| error(&self.path, "sync registry publication", e))?;
        Ok(identity)
    }

    pub(super) fn rename_with_hook(
        &self,
        from: &str,
        to: &str,
        identity: Identity,
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        self.verify(live)?;
        if self.identity(OsStr::new(from), live)? != Some(identity)
            || live
                .protects(identity)
                .map_err(|e| error(&self.path, "exclude live publication", e))?
        {
            return Err(error(
                &self.path.join(from),
                "publish backup",
                "ownership generation changed/live alias",
            ));
        }
        hook(Boundary::BeforeNoReplaceRename, &self.path.join(to))?;
        self.verify(live)?;
        if self.identity(OsStr::new(from), live)? != Some(identity) {
            return Err(error(
                &self.path.join(from),
                "revalidate publication",
                "same-session identity changed",
            ));
        }
        rustix::fs::renameat_with(
            &self.directory,
            from,
            &self.directory,
            to,
            RenameFlags::NOREPLACE,
        )
        .map_err(|e| {
            error(
                &self.path.join(to),
                "atomic no-replace publication (required filesystem capability)",
                e,
            )
        })?;
        self.directory
            .sync_all()
            .map_err(|e| error(&self.path, "sync backup publication", e))
    }

    pub(super) fn unlink(
        &self,
        name: &OsStr,
        identity: Identity,
        live: &LiveFiles,
    ) -> Result<bool> {
        self.unlink_with_hook(name, identity, live, &mut |_, _| Ok(()))
    }

    /// True means retired or missing; false retains a mismatched/live victim's
    /// durable intent. Device/inode is freshly pinned for this operation.
    pub(super) fn unlink_with_hook(
        &self,
        name: &OsStr,
        identity: Identity,
        live: &LiveFiles,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<bool> {
        self.verify(live)?;
        if live_at(&self.directory, name, live)? {
            return Ok(false);
        }
        let (file, found) = match self.open_candidate(name, live)? {
            None => return Ok(true),
            Some((file, found)) if found.same_generation(identity) => (file, found),
            Some(_) => return Ok(false),
        };
        hook(Boundary::BeforeOwnedUnlink, &self.path.join(name))?;
        self.verify(live)?;
        // The persistent token allows relocation between sessions, never a
        // replacement within this operation, even one carrying a copied token.
        if live_at(&self.directory, name, live)? {
            return Ok(false);
        }
        match self.identity(name, live)? {
            None => return Ok(true),
            Some(current) if current == found => {}
            Some(_) => return Ok(false),
        }
        private(&file, false)
            .map_err(|e| error(&self.path.join(name), "revalidate unlink descriptor", e))?;
        if candidate_identity(&file)? != found {
            return Ok(false);
        }
        rustix::fs::unlinkat(&self.directory, name, AtFlags::empty())
            .map_err(|e| error(&self.path.join(name), "unlink owned file", e))?;
        hook(Boundary::AfterOwnedUnlink, &self.path.join(name))?;
        self.directory
            .sync_all()
            .map_err(|e| error(&self.path, "sync ownership retirement", e))?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::{Backups, append, namespace_path};
    use crate::migrate::Step;
    use rusqlite::Connection;
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};

    const LEGACY: &[u8] = b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}\n";

    fn database() -> (tempfile::TempDir, PathBuf, Connection) {
        let directory = tempfile::tempdir_in("/tmp").unwrap();
        let path = directory.path().join("fleet.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE sentinel(value); INSERT INTO sentinel VALUES('preserved'); PRAGMA user_version=1;").unwrap();
        (directory, path, conn)
    }

    #[test]
    fn dropping_namespace_unlocks_with_a_duplicate_descriptor_open() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let held = Namespace::open(&path, true, &live).unwrap().unwrap();
        let duplicate = held.directory.try_clone().unwrap();
        assert!(matches!(
            Namespace::open(&path, true, &live),
            Err(StoreError::Backup {
                operation: "acquire exclusive namespace ownership",
                reason,
                ..
            }) if reason == rustix::io::Errno::WOULDBLOCK.to_string()
        ));

        drop(held);
        let reopened = Namespace::open(&path, true, &live);
        assert!(matches!(&reopened, Ok(Some(_))), "{reopened:?}");
        drop(duplicate);
    }

    fn private_file(path: &Path, bytes: &[u8]) {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    async fn reopen_current_then_migrate(path: &Path) {
        let config = crate::StoreConfig {
            wal_presize_bytes: 0,
            ..Default::default()
        };
        let steps = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "ALTER TABLE sentinel ADD COLUMN extra;",
            },
        ];
        crate::Store::open_with_steps(path, &config, &steps[..1])
            .unwrap()
            .close()
            .await
            .unwrap();
        crate::Store::open_with_steps(path, &config, &steps)
            .unwrap()
            .close()
            .await
            .unwrap();
        let conn = Connection::open(path).unwrap();
        let value: String = conn
            .query_row("SELECT value FROM sentinel", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, "preserved");
        assert_eq!(crate::migrate::user_version(&conn).unwrap(), 2);
    }

    #[tokio::test]
    async fn interrupted_bootstrap_resumes_at_every_boundary_without_losing_legacy_bytes() {
        for legacy in [false, true] {
            for stop in [
                Boundary::NamespaceCreated,
                Boundary::GenerationWritten,
                Boundary::NamespaceGenerationSynced,
                Boundary::EmptyRootReserved,
                Boundary::LegacyArchiveReserved,
                Boundary::LegacyArchiveWritten,
                Boundary::SlotCreated,
                Boundary::SlotGenerationSynced,
                Boundary::BeforeMetadataRename,
                Boundary::AfterMetadataRename,
                Boundary::BeforeRootAppend,
                Boundary::AfterRootAppend,
                Boundary::BindingSynced,
            ] {
                if (legacy && stop == Boundary::EmptyRootReserved)
                    || (!legacy
                        && matches!(
                            stop,
                            Boundary::LegacyArchiveReserved | Boundary::LegacyArchiveWritten
                        ))
                {
                    continue;
                }
                let (_dir, path, conn) = database();
                let root = append(&path, ".fleet-backups.json");
                if legacy {
                    private_file(&root, LEGACY);
                }
                let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
                let interrupted =
                    Namespace::open_with_hook(&path, true, &live, &mut |boundary, _| {
                        if boundary == stop {
                            Err(io::Error::other("bootstrap crash").into())
                        } else {
                            Ok(())
                        }
                    });
                assert!(interrupted.is_err(), "must reach {stop:?}");
                drop(interrupted);
                drop(conn);
                reopen_current_then_migrate(&path).await;
                if legacy {
                    assert_eq!(
                        fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
                        LEGACY
                    );
                    assert!(fs::read(&root).unwrap().starts_with(LEGACY));
                }
                assert!(!namespace_path(&path).join("registry.next").exists());
                assert!(!namespace_path(&path).join("stage").exists());
                // Keep the repeated-reopen/no-growth oracle here instead of a
                // second matrix of the same bootstrap interruptions.
                if stop == Boundary::BeforeRootAppend {
                    let namespace = namespace_path(&path);
                    let before_root = fs::read(&root).unwrap();
                    let before: std::collections::BTreeMap<_, _> = fs::read_dir(&namespace)
                        .unwrap()
                        .map(|entry| {
                            let entry = entry.unwrap();
                            (entry.file_name(), fs::read(entry.path()).unwrap())
                        })
                        .collect();
                    let config = crate::StoreConfig {
                        wal_presize_bytes: 0,
                        ..Default::default()
                    };
                    let steps = [
                        crate::migrate::Step { sql: "SELECT 1;" },
                        crate::migrate::Step { sql: "SELECT 1;" },
                    ];
                    for _ in 0..10 {
                        crate::Store::open_with_steps(&path, &config, &steps)
                            .unwrap()
                            .close()
                            .await
                            .unwrap();
                    }
                    let after: std::collections::BTreeMap<_, _> = fs::read_dir(&namespace)
                        .unwrap()
                        .map(|entry| {
                            let entry = entry.unwrap();
                            (entry.file_name(), fs::read(entry.path()).unwrap())
                        })
                        .collect();
                    assert_eq!(after, before, "no alternative slots or registry growth");
                    assert_eq!(
                        fs::read(&root).unwrap(),
                        before_root,
                        "no repeated marker append"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn unpublished_fixed_slots_resume_after_creation_generation_and_metadata_crashes() {
        for slot in ["stage", "registry.next"] {
            for stop in [
                Boundary::SlotCreated,
                Boundary::GenerationWritten,
                Boundary::SlotGenerationSynced,
                Boundary::BeforeMetadataRename,
                Boundary::AfterMetadataRename,
            ] {
                if slot == "stage"
                    && matches!(
                        stop,
                        Boundary::BeforeMetadataRename | Boundary::AfterMetadataRename
                    )
                {
                    continue;
                }
                let (_dir, path, conn) = database();
                let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
                let namespace = Namespace::open(&path, true, &live).unwrap().unwrap();
                let mut hook = |boundary, _: &Path| {
                    if boundary == stop {
                        Err(io::Error::other("slot crash").into())
                    } else {
                        Ok(())
                    }
                };
                if slot == "stage" {
                    assert!(namespace.create_with_hook(slot, &live, &mut hook).is_err());
                } else {
                    let (_, previous) = namespace.read_registry(&live).unwrap();
                    assert!(
                        namespace
                            .write_registry_with_hook(
                                &serde_json::to_vec(&Registry::default()).unwrap(),
                                Some(previous),
                                &live,
                                &mut hook
                            )
                            .is_err()
                    );
                }
                drop(namespace);
                drop(conn);
                reopen_current_then_migrate(&path).await;
                assert!(
                    !namespace_path(&path).join(slot).exists(),
                    "reclaimed {slot} after {stop:?}"
                );
            }
        }
    }

    #[test]
    fn read_only_open_defers_legacy_upgrade_and_unbound_bootstrap() {
        for empty in [false, true] {
            let (_dir, path, conn) = database();
            let root = append(&path, ".fleet-backups.json");
            private_file(&root, if empty { b"" } else { LEGACY });
            if empty {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(namespace_path(&path))
                    .unwrap();
            }
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            assert!(Namespace::open(&path, false, &live).unwrap().is_none());
            assert_eq!(
                fs::read(root).unwrap(),
                if empty { b"".as_slice() } else { LEGACY }
            );
            if empty {
                assert_eq!(fs::read_dir(namespace_path(&path)).unwrap().count(), 0);
            } else {
                assert!(!namespace_path(&path).exists());
            }
        }
    }

    #[test]
    fn unbound_unknown_contents_and_unsafe_slots_are_preserved() {
        for bound in [false, true] {
            let (_dir, path, conn) = database();
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            if bound {
                drop(Namespace::open(&path, true, &live).unwrap());
            } else {
                fs::DirBuilder::new()
                    .mode(0o700)
                    .create(namespace_path(&path))
                    .unwrap();
            }
            let name = if bound { "stage" } else { "unknown" };
            let foreign = namespace_path(&path).join(name);
            private_file(&foreign, b"foreign bytes");
            assert!(
                Backups::open(&path, Some(&conn))
                    .and_then(|mut backups| backups.copy(&conn, 1))
                    .is_err()
            );
            assert_eq!(fs::read(foreign).unwrap(), b"foreign bytes");
        }
    }
    #[test]
    fn rejected_unbound_shapes_do_not_stamp_or_reclaim_before_validation() {
        for (name, bytes) in [
            ("unknown", b"foreign".as_slice()),
            ("stage", b"nonempty stage".as_slice()),
            ("legacy-v1.json", b"different archive".as_slice()),
            ("registry.json", b"invalid registry".as_slice()),
        ] {
            let (_dir, path, conn) = database();
            let directory_path = namespace_path(&path);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&directory_path)
                .unwrap();
            private_file(&directory_path.join(name), bytes);
            private_file(&directory_path.join("registry.next"), b"unpublished");
            let before = fs::metadata(&directory_path).unwrap();
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            assert!(Namespace::open(&path, true, &live).is_err());
            let after = fs::metadata(&directory_path).unwrap();
            assert_eq!(
                (after.ctime(), after.ctime_nsec()),
                (before.ctime(), before.ctime_nsec()),
                "invalid shape must not be stamped or partially cleaned"
            );
            assert_eq!(live_generation(&directory_path).unwrap(), None);
            assert_eq!(fs::read(directory_path.join(name)).unwrap(), bytes);
            assert_eq!(
                fs::read(directory_path.join("registry.next")).unwrap(),
                b"unpublished"
            );
            assert!(!append(&path, ".fleet-backups.json").exists());
        }
    }

    #[test]
    fn bound_namespace_with_stripped_generation_is_never_restamped() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let namespace = Namespace::open(&path, true, &live).unwrap().unwrap();
        rustix::fs::fremovexattr(&namespace.directory, GENERATION).unwrap();
        let before = namespace.directory.metadata().unwrap();
        let root_bytes = fs::read(&namespace.root_path).unwrap();
        drop(namespace);
        assert!(Namespace::open(&path, true, &live).is_err());
        let after = fs::metadata(namespace_path(&path)).unwrap();
        assert_eq!(
            (after.ctime(), after.ctime_nsec()),
            (before.ctime(), before.ctime_nsec())
        );
        assert_eq!(live_generation(&namespace_path(&path)).unwrap(), None);
        assert_eq!(
            fs::read(append(&path, ".fleet-backups.json")).unwrap(),
            root_bytes
        );
    }

    #[test]
    fn slot_cleanup_validates_all_slots_and_preserves_registered_generations() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let snapshot = backups.copy(&conn, 1).unwrap();
        let namespace = backups.namespace.as_ref().unwrap();
        fs::rename(&snapshot, namespace.path.join("stage")).unwrap();
        let bytes = fs::read(namespace.path.join("stage")).unwrap();
        namespace.recover_slots(&backups.registry, &live).unwrap();
        assert_eq!(
            fs::read(namespace.path.join("stage")).unwrap(),
            bytes,
            "registered stage belongs to ordinary phase recovery"
        );
        fs::rename(namespace.path.join("stage"), &snapshot).unwrap();
        private_file(
            &namespace.path.join("registry.next"),
            b"unpublished metadata",
        );
        private_file(&namespace.path.join("stage"), b"unregistered data");
        assert!(namespace.recover_slots(&backups.registry, &live).is_err());
        assert_eq!(
            fs::read(namespace.path.join("registry.next")).unwrap(),
            b"unpublished metadata",
            "validate both before deleting either"
        );
        assert_eq!(
            fs::read(namespace.path.join("stage")).unwrap(),
            b"unregistered data"
        );
    }

    #[test]
    fn unlink_skips_missing_or_malformed_generations_and_rechecks_same_token_replacement() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let namespace = Namespace::open(&path, true, &live).unwrap().unwrap();
        for missing in [false, true] {
            let (mut file, identity) = namespace.create("victim", &live).unwrap();
            file.write_all(b"preserve victim").unwrap();
            if missing {
                rustix::fs::fremovexattr(&file, GENERATION).unwrap();
            } else {
                rustix::fs::fsetxattr(&file, GENERATION, b"malformed", XattrFlags::REPLACE)
                    .unwrap();
            }
            assert_eq!(
                namespace
                    .identity(OsStr::new("victim"), &live)
                    .unwrap()
                    .unwrap()
                    .generation,
                None
            );
            assert!(
                !namespace
                    .unlink(OsStr::new("victim"), identity, &live)
                    .unwrap()
            );
            assert_eq!(
                fs::read(namespace.path.join("victim")).unwrap(),
                b"preserve victim"
            );
            fs::remove_file(namespace.path.join("victim")).unwrap();
        }
        let (_file, identity) = namespace.create("victim", &live).unwrap();
        let result = namespace
            .unlink_with_hook(
                OsStr::new("victim"),
                identity,
                &live,
                &mut |boundary, target| {
                    if boundary == Boundary::BeforeOwnedUnlink {
                        fs::rename(target, namespace.path.join("original")).unwrap();
                        private_file(target, b"replacement with copied generation");
                        let replacement = File::open(target).unwrap();
                        rustix::fs::fsetxattr(
                            &replacement,
                            GENERATION,
                            &encode_generation(identity.generation.unwrap()),
                            XattrFlags::CREATE,
                        )
                        .unwrap();
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert!(
            !result,
            "copied generation never authorizes a within-operation replacement"
        );
        assert_eq!(
            fs::read(namespace.path.join("victim")).unwrap(),
            b"replacement with copied generation"
        );
        assert_eq!(
            namespace.identity(OsStr::new("original"), &live).unwrap(),
            Some(identity)
        );
    }

    #[tokio::test]
    async fn interrupted_legacy_archive_reservation_resumes_store_migration() {
        for partial_write in [false, true] {
            let (_dir, path, conn) = database();
            let root = append(&path, ".fleet-backups.json");
            private_file(&root, LEGACY);
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            let mut reached = false;
            let result = Namespace::open_with_hook(&path, true, &live, &mut |boundary, scratch| {
                if boundary == Boundary::LegacyArchiveReserved {
                    reached = true;
                    if partial_write {
                        fs::write(scratch, &LEGACY[..LEGACY.len() / 2]).unwrap();
                    }
                    return Err(io::Error::other("crash during archive write").into());
                }
                Ok(())
            });
            assert!(reached && result.is_err());
            drop(result);
            assert_eq!(fs::read(&root).unwrap(), LEGACY);
            assert!(
                !namespace_path(&path).join("legacy-v1.json").exists(),
                "incomplete archive never reaches immutable name"
            );
            drop(conn);
            reopen_current_then_migrate(&path).await;
            assert_eq!(
                fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
                LEGACY
            );
            assert!(fs::read(&root).unwrap().starts_with(LEGACY));
            assert!(!namespace_path(&path).join("registry.next").exists());
        }
    }

    #[tokio::test]
    async fn interrupted_root_marker_append_resumes_store_migration_without_truncating_legacy() {
        const MARKER_PREFIX: &[u8] = b"\n{\"format\":2,\"namespace\":";
        for legacy in [false, true] {
            let (_dir, path, conn) = database();
            let root = append(&path, ".fleet-backups.json");
            if legacy {
                private_file(&root, LEGACY);
            }
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            let mut reached = false;
            let result =
                Namespace::open_with_hook(&path, true, &live, &mut |boundary, root_path| {
                    if boundary == Boundary::BeforeRootAppend {
                        reached = true;
                        let mut root_fd =
                            fs::OpenOptions::new().append(true).open(root_path).unwrap();
                        root_fd.write_all(MARKER_PREFIX).unwrap();
                        root_fd.sync_all().unwrap();
                        return Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "short marker append before ENOSPC",
                        )
                        .into());
                    }
                    Ok(())
                });
            assert!(reached && result.is_err());
            drop(result);
            let interrupted_bytes = fs::read(&root).unwrap();
            let mut expected = if legacy { LEGACY.to_vec() } else { Vec::new() };
            expected.extend_from_slice(MARKER_PREFIX);
            assert_eq!(interrupted_bytes, expected);
            drop(conn);
            reopen_current_then_migrate(&path).await;
            if legacy {
                assert!(fs::read(&root).unwrap().starts_with(LEGACY));
                assert_eq!(
                    fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
                    LEGACY
                );
            }
            assert!(
                fs::read(&root).unwrap().starts_with(&interrupted_bytes),
                "resume appends remaining marker; never truncate observed bytes"
            );
        }
    }
    #[tokio::test]
    async fn binding_journal_publication_interruptions_resume_without_partial_journal() {
        for legacy in [false, true] {
            for stop in [
                Boundary::SlotCreated,
                Boundary::GenerationWritten,
                Boundary::SlotGenerationSynced,
                Boundary::BeforeMetadataRename,
                Boundary::AfterMetadataRename,
            ] {
                let (_dir, path, conn) = database();
                let root = append(&path, ".fleet-backups.json");
                if legacy {
                    private_file(&root, LEGACY);
                }
                let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
                let mut registry_published = false;
                let mut reached = false;
                let result =
                    Namespace::open_with_hook(&path, true, &live, &mut |boundary, target| {
                        if target.file_name() == Some(OsStr::new("registry.json")) {
                            if boundary == Boundary::AfterMetadataRename {
                                registry_published = true;
                            }
                            return Ok(());
                        }
                        if registry_published && boundary == stop {
                            reached = true;
                            return Err(
                                io::Error::other("binding journal publication crash").into()
                            );
                        }
                        Ok(())
                    });
                assert!(reached && result.is_err(), "journal boundary {stop:?}");
                drop(result);
                let original = if legacy { LEGACY } else { b"".as_slice() };
                assert_eq!(
                    fs::read(&root).unwrap(),
                    original,
                    "journal durable before root write"
                );
                let journal_path = namespace_path(&path).join("binding.pending");
                assert_eq!(
                    journal_path.exists(),
                    stop == Boundary::AfterMetadataRename,
                    "incomplete journal never visible"
                );
                drop(conn);
                reopen_current_then_migrate(&path).await;
                let journal = fs::read(&journal_path).unwrap();
                assert!(u64::try_from(journal.len()).unwrap() <= JOURNAL_LIMIT);
                assert!(live_generation(&journal_path).unwrap().is_some());
                assert_eq!(
                    fs::read(&root).unwrap(),
                    expected_root(if legacy { Some(LEGACY) } else { None }, &journal)
                );
                assert!(!namespace_path(&path).join("registry.next").exists());
            }
        }
    }

    #[test]
    fn journaled_bootstrap_refuses_foreign_tail_and_invalid_journal_without_mutation() {
        for damage in [
            "tail",
            "missing-token",
            "malformed",
            "oversized",
            "wrong-generation",
            "unknown-name",
        ] {
            let (_dir, path, conn) = database();
            let root = append(&path, ".fleet-backups.json");
            private_file(&root, LEGACY);
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            assert!(
                Namespace::open_with_hook(&path, true, &live, &mut |boundary, _| {
                    if boundary == Boundary::BeforeRootAppend {
                        Err(io::Error::other("before journaled root append").into())
                    } else {
                        Ok(())
                    }
                })
                .is_err()
            );
            let directory_path = namespace_path(&path);
            let journal_path = directory_path.join("binding.pending");
            match damage {
                "tail" => {
                    fs::OpenOptions::new()
                        .append(true)
                        .open(&root)
                        .unwrap()
                        .write_all(b"foreign suffix")
                        .unwrap();
                }
                "missing-token" => {
                    rustix::fs::fremovexattr(File::open(&journal_path).unwrap(), GENERATION)
                        .unwrap();
                }
                "malformed" => {
                    fs::write(&journal_path, b"partial marker").unwrap();
                }
                "oversized" => {
                    fs::write(
                        &journal_path,
                        vec![b' '; usize::try_from(JOURNAL_LIMIT).unwrap() + 1],
                    )
                    .unwrap();
                }
                "wrong-generation" => {
                    let mut binding: Binding =
                        serde_json::from_slice(&fs::read(&journal_path).unwrap()).unwrap();
                    binding.namespace.generation = Some(Uuid::now_v7());
                    let mut bytes = vec![b'\n'];
                    bytes.extend(serde_json::to_vec(&binding).unwrap());
                    fs::write(&journal_path, bytes).unwrap();
                }
                "unknown-name" => {
                    private_file(&directory_path.join("unknown"), b"foreign");
                }
                _ => unreachable!(),
            }
            let before_directory = fs::metadata(&directory_path).unwrap();
            let before_root = fs::read(&root).unwrap();
            let before_journal = fs::read(&journal_path).unwrap();
            assert!(
                Namespace::open(&path, true, &live).is_err(),
                "refuse {damage}"
            );
            assert_eq!(fs::read(&root).unwrap(), before_root);
            assert_eq!(fs::read(&journal_path).unwrap(), before_journal);
            let after_directory = fs::metadata(&directory_path).unwrap();
            assert_eq!(
                (before_directory.ctime(), before_directory.ctime_nsec()),
                (after_directory.ctime(), after_directory.ctime_nsec())
            );
            assert_eq!(
                fs::read(directory_path.join("legacy-v1.json")).unwrap(),
                LEGACY
            );
        }
    }

    #[tokio::test]
    async fn repeated_short_marker_appends_resume_exact_journal_bytes_read_only_until_migration() {
        for legacy in [false, true] {
            let (_dir, path, conn) = database();
            let root = append(&path, ".fleet-backups.json");
            if legacy {
                private_file(&root, LEGACY);
            }
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            let mut previous = if legacy { LEGACY.to_vec() } else { Vec::new() };
            for _ in 0..4 {
                assert!(
                    Namespace::open_with_hook(&path, true, &live, &mut |boundary, target| {
                        if boundary == Boundary::BeforeRootAppend {
                            let marker =
                                fs::read(namespace_path(&path).join("binding.pending")).unwrap();
                            let expected =
                                expected_root(if legacy { Some(LEGACY) } else { None }, &marker);
                            let current = fs::read(target).unwrap();
                            assert!(expected.starts_with(&current));
                            let mut file =
                                fs::OpenOptions::new().append(true).open(target).unwrap();
                            file.write_all(&expected[current.len()..current.len() + 7])
                                .unwrap();
                            file.sync_all().unwrap();
                            return Err(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "another short append",
                            )
                            .into());
                        }
                        Ok(())
                    })
                    .is_err()
                );
                let partial = fs::read(&root).unwrap();
                assert!(partial.starts_with(&previous));
                assert_eq!(partial.len(), previous.len() + 7);
                let before = fs::metadata(&root).unwrap();
                assert!(Namespace::open(&path, false, &live).unwrap().is_none());
                let after = fs::metadata(&root).unwrap();
                assert_eq!(
                    (before.ctime(), before.ctime_nsec()),
                    (after.ctime(), after.ctime_nsec())
                );
                assert_eq!(fs::read(&root).unwrap(), partial);
                previous = partial;
            }
            drop(conn);
            reopen_current_then_migrate(&path).await;
            let journal = fs::read(namespace_path(&path).join("binding.pending")).unwrap();
            assert_eq!(
                fs::read(&root).unwrap(),
                expected_root(if legacy { Some(LEGACY) } else { None }, &journal)
            );
            assert!(fs::read(root).unwrap().starts_with(&previous));
        }
    }

    #[tokio::test]
    async fn relocated_partial_binding_reuses_old_planned_bytes_with_fresh_session_identity() {
        fn preserve_generation(from: &Path, to: &Path) {
            let expected = live_generation(from).unwrap();
            // macOS copyfile may preserve xattrs; Linux std::fs::copy may not.
            // Only this stopped-owner scratch fixture stamps a missing copy.
            if let Some(token) = expected
                && live_generation(to).unwrap().is_none()
            {
                rustix::fs::fsetxattr(
                    File::open(to).unwrap(),
                    GENERATION,
                    &encode_generation(token),
                    XattrFlags::CREATE,
                )
                .unwrap();
            }
            assert_eq!(
                live_generation(to).unwrap(),
                expected,
                "copied generation must match its source exactly"
            );
        }
        fn copy_owned_directory(from: &Path, to: &Path) {
            fs::DirBuilder::new().mode(0o700).create(to).unwrap();
            preserve_generation(from, to);
            for entry in fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_owned_directory(&entry.path(), &target);
                } else {
                    fs::copy(entry.path(), &target).unwrap();
                    preserve_generation(&entry.path(), &target);
                }
            }
        }
        let (dir, original_path, conn) = database();
        drop(conn);
        let home = dir.path().join("home");
        fs::DirBuilder::new().mode(0o700).create(&home).unwrap();
        let path = home.join("fleet.db");
        fs::rename(original_path, &path).unwrap();
        let root = append(&path, ".fleet-backups.json");
        private_file(&root, LEGACY);
        let live = LiveFiles::capture(&path, None).unwrap();
        assert!(
            Namespace::open_with_hook(&path, true, &live, &mut |boundary, target| {
                if boundary == Boundary::BeforeRootAppend {
                    fs::OpenOptions::new()
                        .append(true)
                        .open(target)
                        .unwrap()
                        .write_all(b"\n{\"format\":2,")
                        .unwrap();
                    return Err(io::Error::other(
                        "partial binding before stopped-owner relocation",
                    )
                    .into());
                }
                Ok(())
            })
            .is_err()
        );
        let old_journal = fs::read(namespace_path(&path).join("binding.pending")).unwrap();
        let old_identity = Identity::of(&fs::metadata(namespace_path(&path)).unwrap()).unwrap();
        let moved = dir.path().join("old-home");
        fs::rename(&home, &moved).unwrap();
        copy_owned_directory(&moved, &home);
        let fresh_identity = Identity::of(&fs::metadata(namespace_path(&path)).unwrap()).unwrap();
        assert_ne!(old_identity.inode, fresh_identity.inode);
        reopen_current_then_migrate(&path).await;
        assert_eq!(
            fs::read(namespace_path(&path).join("binding.pending")).unwrap(),
            old_journal
        );
        assert_eq!(
            fs::read(&root).unwrap(),
            expected_root(Some(LEGACY), &old_journal)
        );
        assert_eq!(
            fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
            LEGACY
        );
    }

    #[tokio::test]
    async fn completed_format2_binding_without_journal_remains_compatible() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        drop(Namespace::open(&path, true, &live).unwrap());
        let journal = namespace_path(&path).join("binding.pending");
        fs::remove_file(&journal).unwrap();
        let root = append(&path, ".fleet-backups.json");
        let original = fs::read(&root).unwrap();
        drop(conn);
        reopen_current_then_migrate(&path).await;
        assert_eq!(fs::read(root).unwrap(), original);
        assert!(
            !journal.exists(),
            "complete pre-journal bindings need no conversion"
        );
    }
    #[tokio::test]
    async fn rootless_unknown_namespace_refuses_empty_migration_but_current_store_warns_and_serves()
    {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        struct Warnings(Arc<AtomicUsize>);
        impl tracing::Subscriber for Warnings {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                if *event.metadata().level() == tracing::Level::WARN {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }
        for root_bytes in [
            None,
            Some(b"".as_slice()),
            Some(b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}".as_slice()),
        ] {
            let directory = tempfile::tempdir_in("/tmp").unwrap();
            let path = directory.path().join("fleet.db");
            drop(Connection::open(&path).unwrap());
            let root = append(&path, ".fleet-backups.json");
            if let Some(bytes) = root_bytes {
                private_file(&root, bytes);
            }
            let root_before = root_bytes.map(|_| fs::metadata(&root).unwrap());
            let namespace = namespace_path(&path);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&namespace)
                .unwrap();
            let unknown = namespace.join(".bak-v16");
            private_file(&unknown, b"foreign leftover snapshot");
            let before_directory = fs::metadata(&namespace).unwrap();
            let before_unknown = fs::metadata(&unknown).unwrap();
            let cfg = crate::StoreConfig {
                wal_presize_bytes: 0,
                ..Default::default()
            };
            let result = crate::Store::open_with_steps(&path, &cfg, crate::migrate::STEPS);
            let error = match result {
                Err(error) => error,
                Ok(store) => {
                    store.close().await.unwrap();
                    panic!("required empty migration must refuse unknown unbound namespace");
                }
            };
            assert!(error.to_string().contains("unknown") && error.to_string().contains("Remedy"));
            assert!(error.to_string().contains(&unknown.display().to_string()));
            let conn = Connection::open(&path).unwrap();
            assert_eq!(crate::migrate::user_version(&conn).unwrap(), 0);
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type='table'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                0
            );
            drop(conn);
            let warnings = Arc::new(AtomicUsize::new(0));
            tempfile::keep_log_lines();
            let current =
                tracing::subscriber::with_default(Warnings(Arc::clone(&warnings)), || {
                    crate::Store::open_with_steps(&path, &cfg, &[])
                })
                .unwrap();
            current.close().await.unwrap();
            assert!(
                warnings.load(Ordering::Relaxed) > 0,
                "current schema warns that backup maintenance is disabled"
            );
            assert_eq!(fs::read(&unknown).unwrap(), b"foreign leftover snapshot");
            let after_directory = fs::metadata(&namespace).unwrap();
            let after_unknown = fs::metadata(&unknown).unwrap();
            assert_eq!(
                (before_directory.ctime(), before_directory.ctime_nsec()),
                (after_directory.ctime(), after_directory.ctime_nsec())
            );
            assert_eq!(
                (before_unknown.ctime(), before_unknown.ctime_nsec()),
                (after_unknown.ctime(), after_unknown.ctime_nsec())
            );
            if let Some(bytes) = root_bytes {
                assert_eq!(fs::read(&root).unwrap(), bytes);
                let before = root_before.unwrap();
                let after = fs::metadata(&root).unwrap();
                assert_eq!(
                    (before.ctime(), before.ctime_nsec()),
                    (after.ctime(), after.ctime_nsec())
                );
            } else {
                assert!(!root.exists());
            }
            assert_eq!(live_generation(&namespace).unwrap(), None);
        }
    }

    #[tokio::test]
    async fn rootless_recognized_unbound_namespace_defers_read_only_and_empty_migration_succeeds() {
        for slot in [None, Some("stage"), Some("registry.next")] {
            let directory = tempfile::tempdir_in("/tmp").unwrap();
            let path = directory.path().join("fleet.db");
            let conn = Connection::open(&path).unwrap();
            let namespace = namespace_path(&path);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&namespace)
                .unwrap();
            if let Some(name) = slot {
                private_file(&namespace.join(name), b"");
            }
            let before = fs::metadata(&namespace).unwrap();
            let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
            assert!(Namespace::open(&path, false, &live).unwrap().is_none());
            drop(conn);
            let cfg = crate::StoreConfig {
                wal_presize_bytes: 0,
                ..Default::default()
            };
            crate::Store::open_with_steps(&path, &cfg, crate::migrate::STEPS)
                .unwrap()
                .close()
                .await
                .unwrap();
            let conn = Connection::open(&path).unwrap();
            assert_eq!(
                crate::migrate::user_version(&conn).unwrap(),
                crate::migrate::SCHEMA_VERSION
            );
            let after = fs::metadata(&namespace).unwrap();
            assert_eq!(
                (before.ctime(), before.ctime_nsec()),
                (after.ctime(), after.ctime_nsec())
            );
            if let Some(name) = slot {
                assert_eq!(fs::read(namespace.join(name)).unwrap(), b"");
            }
            assert_eq!(live_generation(&namespace).unwrap(), None);
            assert!(!append(&path, ".fleet-backups.json").exists());
        }
    }
}
