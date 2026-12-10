//! Trusted private backup namespace for Windows NTFS/ReFS volumes.
//!
//! Uses a dedicated owner-private `namespace.lock` file (`File::try_lock`)
//! inside a delete-pinned namespace directory (`open_dir_pinned_no_follow`) so
//! a replaced parent `OpenLock` cannot split ownership. Generation tokens are
//! stored in NTFS Alternate Data Streams (`:fleet-backup-generation`), with an
//! owner-private `.generation` fallback for the namespace directory only when
//! a volume rejects directory ADS while still supporting private ACLs and
//! regular-file ADS.

use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::os::windows::fs::{FileExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use fleet_core::win_fs::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FileIdentity, canonicalize,
    create_private_dir_one, create_private_file_new, create_private_file_new_append,
    create_private_file_new_shared, file_identity, handle_path, is_ads_unsupported_error,
    open_dir_no_follow, open_dir_pinned_no_follow, open_file_no_follow, open_file_rw_no_follow,
    open_or_create_private_file_rw, path_identity_no_follow, rename_no_replace, rename_replace,
    unlink_file_identity_no_follow, verify_private_handle,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Boundary, Identity, LiveFiles, MAX_BYTES, Registry, invalid, parent};
use crate::error::{Result, StoreError};

pub(super) const REMEDY: &str = "recognized interrupted bootstrap resumes when a backup copy is required; unpublished slots resume during bound recovery; if refusal persists, stop all store owners and preserve BOTH the root binding and private backup namespace; use a compatible build on NTFS or ReFS, restore the matching saved pair, or archive the pair together leaving both active names vacant; never remove only one member or overwrite backup data";

const JOURNAL_LIMIT: u64 = 4096;
const ROOT_LIMIT: u64 = MAX_BYTES + JOURNAL_LIMIT;
const GENERATION_STREAM: &str = ":fleet-backup-generation";
const DIR_GENERATION_FILE: &str = ".generation";
const LOCK_FILE: &str = "namespace.lock";
const SHARE_ALL: u32 = 0x0000_0001 | 0x0000_0002 | 0x0000_0004;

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
    let id = file_identity(file)?;
    if id.is_dir() {
        // Windows NTFS/ReFS rejects FlushFileBuffers on directory handles with
        // ERROR_ACCESS_DENIED; directory entry durability is provided by NTFS
        // metadata journaling and MOVEFILE_WRITE_THROUGH renames.
        return Ok(());
    }
    file.sync_all()
}

fn identity_from_win(id: FileIdentity) -> Identity {
    Identity {
        device: u64::from(id.volume_serial),
        inode: id.file_index,
        generation: None,
    }
}

fn append_stream(base: &Path, stream: &str) -> PathBuf {
    let mut name = base.as_os_str().to_os_string();
    name.push(stream);
    PathBuf::from(name)
}

fn decode_generation_bytes(bytes: &[u8]) -> Option<Uuid> {
    if bytes.len() != 17 || bytes[0] != 2 {
        return None;
    }
    let mut token = [0u8; 16];
    token.copy_from_slice(&bytes[1..17]);
    Some(Uuid::from_bytes(token))
}

pub(super) fn encode_generation(token: Uuid) -> [u8; 17] {
    let mut bytes = [2u8; 17];
    bytes[1..].copy_from_slice(token.as_bytes());
    bytes
}

#[cfg(test)]
pub(super) fn test_set_generation(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let stream_path = append_stream(path, GENERATION_STREAM);
    let mut stream = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .share_mode(SHARE_ALL)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&stream_path)?;
    stream.write_all(bytes)?;
    stream.sync_all()
}

#[cfg(test)]
pub(super) fn test_remove_generation(path: &Path) -> io::Result<()> {
    fs::remove_file(append_stream(path, GENERATION_STREAM))
}

fn read_ads_generation(file: &File) -> io::Result<Option<Uuid>> {
    let base_id = file_identity(file)?;
    let stream_path = append_stream(&handle_path(file)?, GENERATION_STREAM);
    let stream = match OpenOptions::new()
        .read(true)
        .share_mode(SHARE_ALL)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&stream_path)
    {
        Ok(stream) => stream,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let stream_id = file_identity(&stream)?;
    if !stream_id.same_file(base_id) {
        return Err(invalid("generation stream identity mismatch"));
    }
    let mut bytes = Vec::with_capacity(18);
    stream.take(18).read_to_end(&mut bytes)?;
    Ok(decode_generation_bytes(&bytes))
}

fn stamp_ads(file: &File, token: Uuid) -> io::Result<()> {
    let base_id = file_identity(file)?;
    let stream_path = append_stream(&handle_path(file)?, GENERATION_STREAM);
    let mut stream = OpenOptions::new()
        .write(true)
        .create_new(true)
        .share_mode(SHARE_ALL)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&stream_path)?;
    let stream_id = file_identity(&stream)?;
    if !stream_id.same_file(base_id) {
        return Err(invalid("generation stream identity mismatch during stamp"));
    }
    stream.write_all(&encode_generation(token))?;
    stream.sync_all()
}

fn read_fallback_dir_generation(dir: &File) -> io::Result<Option<Uuid>> {
    let fallback_path = handle_path(dir)?.join(DIR_GENERATION_FILE);
    let file = match open_file_no_follow(&fallback_path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    private(&file, false)?;
    let bytes = bounded(&file, 18)?;
    Ok(decode_generation_bytes(&bytes))
}

fn stamp_fallback_dir_generation(dir: &File, token: Uuid) -> io::Result<()> {
    let fallback_path = handle_path(dir)?.join(DIR_GENERATION_FILE);
    let mut file = create_private_file_new(&fallback_path)?;
    file.write_all(&encode_generation(token))?;
    file.sync_all()
}

fn candidate_file_identity(file: &File) -> io::Result<Identity> {
    let mut identity = identity_from_win(file_identity(file)?);
    identity.generation = read_ads_generation(file)?;
    Ok(identity)
}

enum DirGenerationMode {
    Ads(Option<Uuid>),
    FallbackFile,
}

fn probe_dir_ads(dir: &File) -> io::Result<DirGenerationMode> {
    match read_ads_generation(dir) {
        Ok(token) => Ok(DirGenerationMode::Ads(token)),
        Err(err) if is_ads_unsupported_error(&err) => Ok(DirGenerationMode::FallbackFile),
        Err(err) => Err(err),
    }
}

fn candidate_dir_identity(dir: &File) -> io::Result<Identity> {
    let mut identity = identity_from_win(file_identity(dir)?);
    identity.generation = match probe_dir_ads(dir)? {
        DirGenerationMode::Ads(token) => token,
        DirGenerationMode::FallbackFile => read_fallback_dir_generation(dir)?,
    };
    Ok(identity)
}

pub(super) fn read_identity(file: &File) -> io::Result<Identity> {
    let id = file_identity(file)?;
    let identity = if id.is_dir() {
        candidate_dir_identity(file)?
    } else {
        candidate_file_identity(file)?
    };
    if identity.generation.is_none() {
        return Err(invalid("missing or malformed ownership generation"));
    }
    Ok(identity)
}

pub(super) fn live_generation(path: &Path) -> io::Result<Option<Uuid>> {
    let Some(base_id) = path_identity_no_follow(path)? else {
        return Ok(None);
    };
    if base_id.is_reparse_point() {
        return Err(invalid("live path is a reparse point"));
    }
    if base_id.is_dir() {
        let dir = match open_dir_no_follow(path) {
            Ok(dir) => dir,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        if !file_identity(&dir)?.same_file(base_id) {
            return Err(invalid("live directory identity mismatch"));
        }
        return match probe_dir_ads(&dir)? {
            DirGenerationMode::Ads(token) => Ok(token),
            DirGenerationMode::FallbackFile => read_fallback_dir_generation(&dir),
        };
    }
    let stream_path = append_stream(path, GENERATION_STREAM);
    let stream = match OpenOptions::new()
        .read(true)
        .share_mode(SHARE_ALL)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&stream_path)
    {
        Ok(stream) => stream,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let stream_id = file_identity(&stream)?;
    if !stream_id.same_file(base_id) {
        return Err(invalid("live generation stream identity mismatch"));
    }
    let mut bytes = Vec::with_capacity(18);
    stream.take(18).read_to_end(&mut bytes)?;
    Ok(decode_generation_bytes(&bytes))
}

fn stamp_file(
    file: &File,
    path: &Path,
    hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
) -> Result<Identity> {
    let token = Uuid::now_v7();
    stamp_ads(file, token)?;
    hook(Boundary::GenerationWritten, path)?;
    sync(file)?;
    Ok(read_identity(file)?)
}

fn stamp_dir(
    dir: &File,
    path: &Path,
    hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
) -> Result<Identity> {
    let token = Uuid::now_v7();
    match probe_dir_ads(dir)? {
        DirGenerationMode::Ads(Some(_)) => {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists).into());
        }
        DirGenerationMode::Ads(None) => match stamp_ads(dir, token) {
            Ok(()) => {}
            Err(err) if is_ads_unsupported_error(&err) => {
                return Err(invalid(
                    "volume rejected directory ADS write after allowing directory ADS read",
                )
                .into());
            }
            Err(err) => return Err(err.into()),
        },
        DirGenerationMode::FallbackFile => {
            stamp_fallback_dir_generation(dir, token)?;
        }
    }
    hook(Boundary::GenerationWritten, path)?;
    sync(dir)?;
    Ok(read_identity(dir)?)
}

fn private(file: &File, directory: bool) -> io::Result<()> {
    verify_private_handle(file, directory)?;
    let id = file_identity(file)?;
    if !directory && id.links != 1 {
        return Err(invalid(
            "ownership requires an owner-only private directory/regular single-link file",
        ));
    }
    Ok(())
}

fn child_path(dir: &File, name: &OsStr) -> io::Result<PathBuf> {
    Ok(handle_path(dir)?.join(name))
}

fn identity_at(dir: &File, name: &OsStr) -> io::Result<Option<Identity>> {
    let path = child_path(dir, name)?;
    Ok(path_identity_no_follow(&path)?.map(identity_from_win))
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

fn verify_pins(
    parent: &File,
    parent_path: &Path,
    expected_parent: Identity,
    directory: &File,
    dir_name: &OsStr,
) -> io::Result<()> {
    private(directory, true)?;
    let current_parent = path_identity_no_follow(parent_path)?
        .ok_or_else(|| invalid("pinned parent path disappeared"))?;
    if current_parent.is_reparse_point() || !current_parent.is_dir() {
        return Err(invalid("pinned parent path is no longer a real directory"));
    }
    let held_parent = identity_from_win(file_identity(parent)?);
    let held_directory = identity_from_win(file_identity(directory)?);
    if identity_from_win(current_parent) != expected_parent
        || held_parent != expected_parent
        || identity_at(parent, dir_name)? != Some(held_directory)
    {
        return Err(invalid("pinned parent or namespace path replaced"));
    }
    Ok(())
}

fn bounded(file: &File, limit: u64) -> io::Result<Vec<u8>> {
    let id = file_identity(file)?;
    if id.is_dir() || id.is_reparse_point() || id.size > limit {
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
    let target = child_path(directory, filename)
        .map_err(|e| error(&path.join(name), "resolve bootstrap metadata", e))?;
    let file = match open_file_no_follow(&target) {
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
    let identity = candidate_file_identity(&file)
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

fn validate_unbound(
    directory: &File,
    path: &Path,
    legacy: Option<&[u8]>,
    live: &LiveFiles,
) -> Result<()> {
    let dir_live_path =
        handle_path(directory).map_err(|e| error(path, "resolve unbound namespace", e))?;
    let allow_fallback_generation = matches!(
        probe_dir_ads(directory).map_err(|e| error(path, "probe unbound namespace ads", e))?,
        DirGenerationMode::FallbackFile
    );
    let entries =
        fs::read_dir(&dir_live_path).map_err(|e| error(path, "enumerate unbound namespace", e))?;
    for entry in entries {
        let entry = entry.map_err(|e| error(path, "enumerate unbound namespace", e))?;
        let name_os = entry.file_name();
        let Some(name_str) = name_os.to_str() else {
            return Err(error(
                &path.join(&name_os),
                "validate unbound namespace",
                "non-UTF-8 bootstrap name; preserving all contents",
            ));
        };
        let lower = name_str.to_ascii_lowercase();
        let allowed = matches!(
            lower.as_str(),
            "registry.json"
                | "registry.next"
                | "stage"
                | "legacy-v1.json"
                | "binding.pending"
                | LOCK_FILE
        ) || (allow_fallback_generation && lower == DIR_GENERATION_FILE);
        if !allowed {
            return Err(error(
                &path.join(&name_os),
                "validate unbound namespace",
                "unknown bootstrap name; preserving all contents",
            ));
        }
        let meta = entry
            .metadata()
            .map_err(|e| error(&path.join(&name_os), "read bootstrap metadata", e))?;
        if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(error(
                &path.join(&name_os),
                "validate unbound namespace",
                "reparse point in backup namespace",
            ));
        }
        exclude_live_at(directory, &name_os, live)
            .map_err(|e| error(&path.join(&name_os), "exclude live bootstrap file", e))?;
        let file = open_file_no_follow(&dir_live_path.join(&name_os))
            .map_err(|e| error(&path.join(&name_os), "open bootstrap file", e))?;
        private(&file, false)
            .map_err(|e| error(&path.join(&name_os), "validate bootstrap file", e))?;
        let win_id = file_identity(&file)
            .map_err(|e| error(&path.join(&name_os), "read bootstrap identity", e))?;
        let identity = identity_from_win(win_id);
        if live
            .protects(identity)
            .map_err(|e| error(&path.join(&name_os), "exclude live bootstrap identity", e))?
            || identity_at(directory, &name_os)
                .map_err(|e| error(&path.join(&name_os), "recheck bootstrap identity", e))?
                != Some(identity)
        {
            return Err(error(
                &path.join(&name_os),
                "validate bootstrap identity",
                "path changed/live alias",
            ));
        }
        match lower.as_str() {
            "binding.pending" => {
                read_pending_marker(directory, path, live)?.ok_or_else(|| {
                    error(path, "validate binding journal", "journal disappeared")
                })?;
            }
            "registry.json" => {
                read_identity(&file).map_err(|e| {
                    error(
                        &path.join(&name_os),
                        "read bootstrap registry generation",
                        e,
                    )
                })?;
                validate_empty_registry(
                    &bounded(&file, MAX_BYTES)
                        .map_err(|e| error(&path.join(&name_os), "read bootstrap registry", e))?,
                )
                .map_err(|e| error(&path.join(&name_os), "validate bootstrap registry", e))?;
            }
            "legacy-v1.json" => {
                let bytes = bounded(&file, MAX_BYTES)
                    .map_err(|e| error(&path.join(&name_os), "read legacy archive", e))?;
                if legacy != Some(bytes.as_slice()) {
                    return Err(error(
                        &path.join(&name_os),
                        "validate legacy archive",
                        "archive differs from exact legacy root bytes",
                    ));
                }
            }
            "stage" if win_id.size != 0 => {
                return Err(error(
                    &path.join(&name_os),
                    "validate bootstrap stage",
                    "unregistered stage contains data",
                ));
            }
            DIR_GENERATION_FILE => {
                let bytes = bounded(&file, 18)
                    .map_err(|e| error(&path.join(&name_os), "read fallback generation", e))?;
                if decode_generation_bytes(&bytes).is_none() {
                    return Err(error(
                        &path.join(&name_os),
                        "validate fallback generation",
                        "malformed fallback generation file",
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn try_lock_exclusive(file: &File) -> io::Result<()> {
    file.try_lock().map_err(|err| match err {
        TryLockError::WouldBlock => {
            io::Error::new(io::ErrorKind::WouldBlock, "namespace lock already held")
        }
        TryLockError::Error(err) => err,
    })
}

fn acquire_namespace_lock(
    directory: &File,
    path: &Path,
    create: bool,
) -> Result<Option<(File, Identity)>> {
    let lock_path = child_path(directory, OsStr::new(LOCK_FILE))
        .map_err(|e| error(&path.join(LOCK_FILE), "resolve namespace lock", e))?;
    let lock_file = if create {
        open_or_create_private_file_rw(&lock_path, false)
            .map_err(|e| error(&path.join(LOCK_FILE), "open namespace lock", e))?
    } else {
        match open_file_rw_no_follow(&lock_path, false, false) {
            Ok(file) => {
                private(&file, false)
                    .map_err(|e| error(&path.join(LOCK_FILE), "validate namespace lock", e))?;
                file
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(error(&path.join(LOCK_FILE), "open namespace lock", err)),
        }
    };
    try_lock_exclusive(&lock_file).map_err(|e| {
        error(
            &path.join(LOCK_FILE),
            "acquire exclusive namespace ownership",
            e,
        )
    })?;
    let lock_id = identity_from_win(
        file_identity(&lock_file)
            .map_err(|e| error(&path.join(LOCK_FILE), "stat namespace lock", e))?,
    );
    if identity_at(directory, OsStr::new(LOCK_FILE))
        .map_err(|e| error(&path.join(LOCK_FILE), "verify namespace lock path", e))?
        != Some(lock_id)
    {
        return Err(error(
            &path.join(LOCK_FILE),
            "verify namespace lock path",
            "namespace lock replaced during acquisition",
        ));
    }
    Ok(Some((lock_file, lock_id)))
}

struct Slot {
    name: &'static str,
    // Keep the handle open until retirement so its file index cannot be reused.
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
pub(super) struct Namespace {
    pub(super) path: PathBuf,
    pub(super) root_path: PathBuf,
    parent_path: PathBuf,
    parent: File,
    directory: File,
    lock_file: File,
    root: File,
    root_name: OsString,
    dir_name: OsString,
    parent_identity: Identity,
    root_identity: Identity,
    directory_identity: Identity,
    lock_identity: Identity,
    root_bytes: Vec<u8>,
}

impl Drop for Namespace {
    fn drop(&mut self) {
        let _ = self.lock_file.unlock();
    }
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
            canonicalize(parent(database)).map_err(|e| error(database, "resolve parent", e))?;
        let parent = open_dir_pinned_no_follow(&parent_path)
            .map_err(|e| error(database, "pin parent", e))?;
        let parent_identity = identity_from_win(
            file_identity(&parent).map_err(|e| error(&parent_path, "read parent identity", e))?,
        );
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
        let root_live = child_path(&parent, &root_name)
            .map_err(|e| error(&root_path, "resolve root binding", e))?;
        let root = match open_file_rw_no_follow(&root_live, true, true) {
            Ok(file) => Some(file),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(error(&root_path, "open root binding", e)),
        };
        if root.is_none() && !create {
            // Strictly read-only rootless probe: never creates namespace.lock,
            // never stamps, and never cleans slots.
            let dir_live = child_path(&parent, &dir_name)
                .map_err(|e| error(&path, "resolve rootless namespace", e))?;
            let directory = match open_dir_pinned_no_follow(&dir_live) {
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
            let _lock = acquire_namespace_lock(&directory, &path, false)?;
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
        let dir_live = child_path(&parent, &dir_name)
            .map_err(|e| error(&path, "resolve namespace path", e))?;
        if bootstrap && create && parse_error.is_none() {
            create_private_dir_one(&dir_live).map_err(|e| error(&path, "create namespace", e))?;
        }
        let directory = match open_dir_pinned_no_follow(&dir_live) {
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
        let lock_create = !bootstrap || create;
        let lock_pair = acquire_namespace_lock(&directory, &path, lock_create)?;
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
        let (lock_file, lock_identity) = lock_pair.ok_or_else(|| {
            error(
                &path.join(LOCK_FILE),
                "acquire exclusive namespace ownership",
                "namespace lock missing",
            )
        })?;
        let directory_identity = if bootstrap {
            let identity = candidate_dir_identity(&directory)
                .map_err(|e| error(&path, "read bootstrap generation", e))?;
            if identity.generation.is_some() {
                sync(&directory)?;
                identity
            } else {
                verify_pins(
                    &parent,
                    &parent_path,
                    parent_identity,
                    &directory,
                    &dir_name,
                )
                .map_err(|e| error(&path, "verify before stamping", e))?;
                stamp_dir(&directory, &path, hook)?
            }
        } else {
            read_identity(&directory)
                .map_err(|e| error(&path, "validate namespace generation", e))?
        };
        if bootstrap {
            hook(Boundary::NamespaceGenerationSynced, &path)?;
        }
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
            None => create_private_file_new_append(&root_live)
                .map_err(|e| error(&root_path, "reserve root binding", e))?,
        };
        let root_identity = identity_from_win(
            file_identity(&root).map_err(|e| error(&root_path, "stat root binding", e))?,
        );
        let mut namespace = Self {
            path,
            root_path,
            parent_path,
            parent,
            directory,
            lock_file,
            root,
            root_name,
            dir_name,
            parent_identity,
            root_identity,
            directory_identity,
            lock_identity,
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
            (&namespace.root)
                .write_all(&expected[namespace.root_bytes.len()..])
                .map_err(|e| error(&namespace.root_path, "append binding", e))?;
            hook(Boundary::AfterRootAppend, &namespace.root_path)?;
            sync(&namespace.root).map_err(|e| error(&namespace.root_path, "sync binding", e))?;
            namespace.root_bytes = expected;
            hook(Boundary::BindingSynced, &namespace.root_path)?;
            namespace.verify(live)?;
        }
        namespace.verify(live)?;
        Ok(Some(namespace))
    }

    pub(super) fn verify(&self, live: &LiveFiles) -> Result<()> {
        let mut bytes = vec![0u8; self.root_bytes.len() + 1];
        let mut read = 0usize;
        loop {
            let count = self
                .root
                .seek_read(&mut bytes[read..], u64::try_from(read).unwrap_or(u64::MAX))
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
        private(&self.lock_file, false)
            .map_err(|e| error(&self.path.join(LOCK_FILE), "verify namespace lock", e))?;

        let parent_id = path_identity_no_follow(&self.parent_path)
            .map_err(|e| error(&self.parent_path, "verify pinned parent", e))?
            .ok_or_else(|| error(&self.parent_path, "verify pinned parent", "parent missing"))?;
        if parent_id.is_reparse_point()
            || !parent_id.is_dir()
            || identity_from_win(parent_id) != self.parent_identity
        {
            return Err(error(
                &self.parent_path,
                "verify pinned parent",
                "ancestor replaced",
            ));
        }
        let dir_live = child_path(&self.parent, &self.dir_name)
            .map_err(|e| error(&self.path, "resolve namespace path", e))?;
        let directory = open_dir_pinned_no_follow(&dir_live)
            .map_err(|e| error(&self.path, "verify namespace path", e))?;
        exclude_live_at(&self.parent, &self.root_name, live)
            .map_err(|e| error(&self.root_path, "exclude live root path", e))?;
        let root_live = child_path(&self.parent, &self.root_name)
            .map_err(|e| error(&self.root_path, "resolve root path", e))?;
        let root = open_file_no_follow(&root_live)
            .map_err(|e| error(&self.root_path, "verify root path", e))?;
        if read_identity(&directory)
            .map_err(|e| error(&self.path, "verify namespace generation", e))?
            != self.directory_identity
            || identity_from_win(
                file_identity(&root).map_err(|e| error(&self.root_path, "stat root path", e))?,
            ) != self.root_identity
            || identity_at(&self.directory, OsStr::new(LOCK_FILE))
                .map_err(|e| error(&self.path.join(LOCK_FILE), "verify lock path", e))?
                != Some(self.lock_identity)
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

    pub(super) fn recover_slots(&self, registry: &Registry, live: &LiveFiles) -> Result<()> {
        self.verify(live)?;
        sync(&self.root).map_err(|e| error(&self.root_path, "sync recovered binding", e))?;
        let mut slots = Vec::new();
        for name in ["registry.next", "stage"] {
            exclude_live_at(&self.directory, OsStr::new(name), live)
                .map_err(|e| error(&self.path.join(name), "exclude live scratch slot", e))?;
            let target = child_path(&self.directory, OsStr::new(name))
                .map_err(|e| error(&self.path.join(name), "resolve unpublished slot", e))?;
            let file = match open_file_no_follow(&target) {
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
            let identity = candidate_file_identity(&file)
                .map_err(|e| error(&self.path.join(name), "inspect slot generation", e))?;
            if name == "stage" {
                if registry
                    .entries
                    .iter()
                    .any(|entry| entry.identity.same_generation(identity))
                {
                    continue;
                }
                if file_identity(&file)?.size != 0 {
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
                || candidate_file_identity(&slot.file)? != slot.identity
                || self.identity(OsStr::new(slot.name), live)? != Some(slot.identity)
            {
                return Err(error(
                    &self.path.join(slot.name),
                    "revalidate unpublished slot",
                    "identity changed/live alias",
                ));
            }
            let target = child_path(&self.directory, OsStr::new(slot.name))
                .map_err(|e| error(&self.path.join(slot.name), "resolve slot unlink", e))?;
            let unlinked =
                unlink_file_identity_no_follow(&target, slot.identity.device, slot.identity.inode)
                    .map_err(|e| {
                        error(&self.path.join(slot.name), "reclaim unpublished slot", e)
                    })?;
            drop(slot.file);
            if !unlinked {
                return Err(error(
                    &self.path.join(slot.name),
                    "reclaim unpublished slot",
                    "identity changed before unlink",
                ));
            }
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
        drop(file);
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
        drop(file);
        let destination = self.path.join("legacy-v1.json");
        hook(Boundary::BeforeMetadataRename, &destination)?;
        self.rename_with_hook("registry.next", "legacy-v1.json", identity, live, hook)?;
        hook(Boundary::AfterMetadataRename, &destination)?;
        hook(Boundary::LegacyArchiveWritten, &destination)?;
        Ok(())
    }

    fn sync_bootstrap_file(&self, name: &str, live: &LiveFiles) -> Result<()> {
        self.verify(live)?;
        let filename = OsStr::new(name);
        exclude_live_at(&self.directory, filename, live)
            .map_err(|e| error(&self.path.join(name), "exclude live bootstrap sync", e))?;
        let target = child_path(&self.directory, filename)
            .map_err(|e| error(&self.path.join(name), "resolve resumed bootstrap", e))?;
        let file = open_file_rw_no_follow(&target, false, true)
            .map_err(|e| error(&self.path.join(name), "open resumed bootstrap", e))?;
        private(&file, false)
            .map_err(|e| error(&self.path.join(name), "verify resumed bootstrap", e))?;
        let identity = candidate_file_identity(&file)
            .map_err(|e| error(&self.path.join(name), "stat resumed bootstrap", e))?;
        if live.protects(identity)?
            || identity_at(&self.directory, filename)?
                != Some(Identity {
                    generation: None,
                    ..identity
                })
        {
            return Err(error(
                &self.path.join(name),
                "verify resumed bootstrap",
                "path changed/live alias",
            ));
        }
        sync(&file).map_err(|e| error(&self.path.join(name), "sync resumed bootstrap", e))
    }

    fn create_raw(&self, name: &str) -> Result<File> {
        let target = child_path(&self.directory, OsStr::new(name))
            .map_err(|e| error(&self.path.join(name), "resolve fixed slot", e))?;
        create_private_file_new_shared(&target, true, true)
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
        let identity = stamp_file(&file, &self.path.join(name), hook)
            .map_err(|e| error(&self.path.join(name), "persist generation", e))?;
        hook(Boundary::SlotGenerationSynced, &self.path.join(name))?;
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
        let target = child_path(&self.directory, name)
            .map_err(|e| error(&self.path.join(name), "resolve owned file", e))?;
        let file = match open_file_no_follow(&target) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(error(&self.path.join(name), "open owned file", e)),
        };
        private(&file, false).map_err(|e| error(&self.path.join(name), "verify owned file", e))?;
        let identity = candidate_file_identity(&file)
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
        let name = OsStr::new("registry.json");
        exclude_live_at(&self.directory, name, live)
            .map_err(|e| error(&self.path.join(name), "exclude live registry", e))?;
        let target = child_path(&self.directory, name)
            .map_err(|e| error(&self.path.join(name), "resolve registry", e))?;
        let file = open_file_no_follow(&target)
            .map_err(|e| error(&self.path.join(name), "open registry", e))?;
        private(&file, false).map_err(|e| error(&self.path.join(name), "verify registry", e))?;
        let identity = read_identity(&file)
            .map_err(|e| error(&self.path.join(name), "read registry generation", e))?;
        let bytes = bounded(&file, MAX_BYTES)
            .map_err(|e| error(&self.path.join(name), "read registry", e))?;
        if live.protects(identity)? || self.identity(name, live)? != Some(identity) {
            return Err(error(
                &self.path.join(name),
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
        drop(file);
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
        let from_live = child_path(&self.directory, OsStr::new("registry.next"))
            .map_err(|e| error(&self.path.join("registry.next"), "resolve registry", e))?;
        let to_live = child_path(&self.directory, OsStr::new("registry.json"))
            .map_err(|e| error(&self.path.join("registry.json"), "resolve registry", e))?;
        if previous.is_some() {
            rename_replace(&from_live, &to_live)
        } else {
            rename_no_replace(&from_live, &to_live)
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
        let from_live = child_path(&self.directory, OsStr::new(from))
            .map_err(|e| error(&self.path.join(from), "resolve rename source", e))?;
        let to_live = child_path(&self.directory, OsStr::new(to))
            .map_err(|e| error(&self.path.join(to), "resolve rename target", e))?;
        rename_no_replace(&from_live, &to_live).map_err(|e| {
            error(
                &self.path.join(to),
                "atomic no-replace publication (required filesystem capability)",
                e,
            )
        })
    }

    pub(super) fn unlink(
        &self,
        name: &OsStr,
        identity: Identity,
        live: &LiveFiles,
    ) -> Result<bool> {
        self.unlink_with_hook(name, identity, live, &mut |_, _| Ok(()))
    }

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
        if candidate_file_identity(&file)? != found {
            return Ok(false);
        }
        let target = child_path(&self.directory, name)
            .map_err(|e| error(&self.path.join(name), "resolve owned unlink", e))?;
        let unlinked = unlink_file_identity_no_follow(&target, found.device, found.inode)
            .map_err(|e| error(&self.path.join(name), "unlink owned file", e))?;
        drop(file);
        if !unlinked {
            return Ok(false);
        }
        hook(Boundary::AfterOwnedUnlink, &self.path.join(name))?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::{Backups, append, namespace_path};
    use crate::migrate::Step;
    use rusqlite::Connection;

    const LEGACY: &[u8] = b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}\n";

    fn database() -> (tempfile::TempDir, PathBuf, Connection) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fleet.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE sentinel(value); INSERT INTO sentinel VALUES('preserved'); PRAGMA user_version=1;",
        )
        .unwrap();
        (directory, path, conn)
    }

    fn private_file(path: &Path, bytes: &[u8]) {
        let mut file = create_private_file_new(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    #[test]
    fn windows_ads_and_fallback_generation_tokens_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("ns");
        assert!(create_private_dir_one(&sub).unwrap());
        let dir_handle = open_dir_pinned_no_follow(&sub).unwrap();
        assert_eq!(
            candidate_dir_identity(&dir_handle).unwrap().generation,
            None
        );
        let stamped = stamp_dir(&dir_handle, &sub, &mut |_, _| Ok(())).unwrap();
        assert!(stamped.generation.is_some());
        assert_eq!(live_generation(&sub).unwrap(), stamped.generation);

        // Stamping again refuses to overwrite an existing generation stream.
        assert!(stamp_ads(&dir_handle, Uuid::now_v7()).is_err());

        // Fallback `.generation` helper roundtrips independently.
        let fallback_dir = dir.path().join("fallback");
        assert!(create_private_dir_one(&fallback_dir).unwrap());
        let fb_handle = open_dir_pinned_no_follow(&fallback_dir).unwrap();
        let token = Uuid::now_v7();
        stamp_fallback_dir_generation(&fb_handle, token).unwrap();
        assert_eq!(
            read_fallback_dir_generation(&fb_handle).unwrap(),
            Some(token)
        );
        assert!(stamp_fallback_dir_generation(&fb_handle, Uuid::now_v7()).is_err());
    }

    #[test]
    fn namespace_lock_excludes_concurrent_openers_and_read_only_probe_leaves_empty_dir_clean() {
        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();

        // Read-only probe on an empty pre-created namespace creates zero files.
        let ns_dir = namespace_path(&path);
        assert!(create_private_dir_one(&ns_dir).unwrap());
        assert!(Namespace::open(&path, false, &live).unwrap().is_none());
        assert_eq!(fs::read_dir(&ns_dir).unwrap().count(), 0);

        // Exclusive namespace lock blocks a second opener even without OpenLock.
        let first = Namespace::open(&path, true, &live).unwrap().unwrap();
        assert!(Namespace::open(&path, true, &live).is_err());
        drop(first);

        // After drop, reopening succeeds cleanly.
        let second = Namespace::open(&path, false, &live).unwrap().unwrap();
        assert!(second.verify(&live).is_ok());
    }

    #[tokio::test]
    async fn interrupted_bootstrap_resumes_cleanly_on_windows() {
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
                crate::Store::open_with_steps(&path, &config, &steps[..1])
                    .unwrap()
                    .close()
                    .await
                    .unwrap();
                crate::Store::open_with_steps(&path, &config, &steps)
                    .unwrap()
                    .close()
                    .await
                    .unwrap();
                let reopened = Connection::open(&path).unwrap();
                let value: String = reopened
                    .query_row("SELECT value FROM sentinel", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(value, "preserved");
                assert_eq!(crate::migrate::user_version(&reopened).unwrap(), 2);
                if legacy {
                    assert_eq!(
                        fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
                        LEGACY
                    );
                    assert!(fs::read(&root).unwrap().starts_with(LEGACY));
                }
                assert!(!namespace_path(&path).join("registry.next").exists());
                assert!(!namespace_path(&path).join("stage").exists());
            }
        }
    }

    #[test]
    fn windows_namespace_refuses_junctions_foreign_files_and_unowned_unlinks() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let (_dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let outside = tempfile::tempdir().unwrap();
        let ns_dir = namespace_path(&path);
        let status = Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .arg(&ns_dir)
            .arg(outside.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .unwrap();
        assert!(status.success(), "mklink /J failed");
        assert!(Namespace::open(&path, true, &live).is_err());
        fleet_core::win_fs::remove_dir_all_no_follow(&ns_dir).unwrap();

        // Unknown file inside an unbound namespace is refused and preserved.
        assert!(create_private_dir_one(&ns_dir).unwrap());
        let foreign = ns_dir.join("unknown");
        private_file(&foreign, b"operator data");
        assert!(
            Backups::open(&path, Some(&conn))
                .and_then(|mut backups| backups.copy(&conn, 1))
                .is_err()
        );
        assert_eq!(fs::read(&foreign).unwrap(), b"operator data");
        fleet_core::win_fs::remove_dir_all_no_follow(&ns_dir).unwrap();

        // On NTFS where directory ADS is supported, a stray `.generation` file
        // inside an unbound namespace is refused and preserved.
        assert!(create_private_dir_one(&ns_dir).unwrap());
        let stray_gen = ns_dir.join(DIR_GENERATION_FILE);
        let stray_bytes = encode_generation(Uuid::now_v7());
        private_file(&stray_gen, &stray_bytes);
        assert!(Namespace::open(&path, true, &live).is_err());
        assert_eq!(fs::read(&stray_gen).unwrap(), stray_bytes);
        fleet_core::win_fs::remove_dir_all_no_follow(&ns_dir).unwrap();

        // Owned unlink refuses to remove a foreign file without a matching generation.
        let ns = Namespace::open(&path, true, &live).unwrap().unwrap();
        let (_, owned_id) = ns.create("owned-slot", &live).unwrap();
        let victim = ns.path.join("foreign-victim");
        private_file(&victim, b"preserve me");
        assert!(
            !ns.unlink(OsStr::new("foreign-victim"), owned_id, &live)
                .unwrap()
        );
        assert_eq!(fs::read(&victim).unwrap(), b"preserve me");
        assert!(
            ns.unlink(OsStr::new("owned-slot"), owned_id, &live)
                .unwrap()
        );
        assert!(!ns.path.join("owned-slot").exists());
    }
}
