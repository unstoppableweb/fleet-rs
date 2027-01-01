//! The content-addressed, immutable plugin root store.
//!
//! ```text
//! <store>/
//!   roots/<sha256-hex>/…        published roots, read-only
//!   roots/.trash-<random>/      roots being deleted by gc (crash leftovers are swept)
//!   tmp/ingest-<random>/        staging area; never visible under roots/
//!   pins/<sha256-hex>/<owner>   one small file per (root, owner) lease
//! ```
//!
//! # Publishing
//!
//! `ingest_map` hashes the map; if `roots/<hex>` exists the call is a cheap
//! dedupe hit (one `stat`, plus an occasional mtime refresh). Otherwise the
//! files are written into a random staging directory, every file is
//! `fsync`ed, files and sub-directories are made read-only, and the staging
//! directory is `rename`d to `roots/<hex>` (atomic). If another thread or
//! process won the race the staging copy is discarded. The top directory is
//! made read-only right after the rename (a directory cannot be renamed
//! across parents on Linux unless it is writable), and any later ingest of
//! the same content re-seals it if a crash skipped that step.
//!
//! Executability is derived from content, not preserved from the source
//! tree: a file starting with `#!` is published `0555`, everything else
//! `0444`. That keeps the canonical hash independent of file modes.
//!
//! # Pins and gc
//!
//! A *pin* says "owner X is using root R". Pin bookkeeping lives here, on
//! disk, rather than in the daemon's SQLite store: roots are used by
//! processes (the CLI, harness children) that must be able to run gc without
//! the daemon, a pin is a single file create so it is atomic and crash-safe,
//! and gc can answer "is it pinned?" with one `read_dir`. The daemon keeps
//! the session -> refs mapping in its own store and re-establishes pins from
//! it at startup if the pin directory was lost.
//!
//! `gc(min_age)` removes a root only if it has no pins **and** it was last
//! used (published, deduped onto, or pinned) at least `min_age` ago.
//! Removal is `rename` to a trash name, a second pin check, then delete, so a
//! pin created concurrently either wins (the root is renamed back) or fails
//! with [`StoreError::RootMissing`]. [`PluginStore::ingest_map_pinned`] pins
//! *before* publishing and is race-free; plain `ingest_*` followed by `pin`
//! relies on `min_age` being longer than the gap between the two calls.
//! Timestamps are refreshed at 10-second granularity.

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

use crate::error::{PluginError, StoreError};
use crate::filemap::{FileMap, FileMapLimits, ReadDirOptions, read_dir};
use crate::layout::detect_layouts;
use crate::root::{PluginRef, RootId, root_id};

const TOUCH_GRANULARITY: Duration = Duration::from_secs(10);
/// Staging and trash entries younger than this are never swept, whatever `min_age`
/// a caller passes: they may belong to a live ingest or gc in another process.
const STALE_AFTER: Duration = Duration::from_hours(1);
const MAX_OWNER_BYTES: usize = 256;

/// How [`PluginStore::ingest_dir`] reads a directory.
#[derive(Debug, Clone, Default)]
pub struct IngestOptions {
    /// Directory walking options (exclusions and size caps).
    pub read: ReadDirOptions,
}

impl IngestOptions {
    /// Options with custom size caps.
    #[must_use]
    pub fn with_limits(limits: FileMapLimits) -> Self {
        Self {
            read: ReadDirOptions {
                limits,
                ..ReadDirOptions::default()
            },
        }
    }
}

/// What a [`PluginStore::gc`] pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GcReport {
    /// Roots deleted.
    pub removed: Vec<RootId>,
    /// Roots kept because they have pins.
    pub kept_pinned: usize,
    /// Roots kept because they were used less than `min_age` ago.
    pub kept_young: usize,
    /// Stale staging / trash entries swept.
    pub swept_tmp: usize,
}

/// A directory of immutable plugin roots. Cheap to clone; all methods take
/// `&self` and are safe to call concurrently from threads and processes.
#[derive(Debug, Clone)]
pub struct PluginStore {
    base: PathBuf,
}

fn io_err(op: &'static str, path: &Path) -> impl FnOnce(io::Error) -> StoreError {
    let path = path.to_path_buf();
    move |source| StoreError::Io { op, path, source }
}

impl PluginStore {
    /// Opens (creating if needed) the store at `base`, normally
    /// `$FLEET_HOME/plugins`.
    pub fn open(base: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let base = base.into();
        for dir in ["roots", "tmp", "pins"] {
            let p = base.join(dir);
            fs::create_dir_all(&p).map_err(io_err("create store directory", &p))?;
        }
        Ok(Self { base })
    }

    /// The store directory.
    #[must_use]
    pub fn base(&self) -> &Path {
        &self.base
    }

    fn roots_dir(&self) -> PathBuf {
        self.base.join("roots")
    }

    fn tmp_dir(&self) -> PathBuf {
        self.base.join("tmp")
    }

    fn pin_dir(&self, id: RootId) -> PathBuf {
        self.base.join("pins").join(id.to_hex())
    }

    /// The directory of `plugin`'s root. Pure: does not check existence.
    #[must_use]
    pub fn root_path(&self, plugin: &PluginRef) -> PathBuf {
        self.roots_dir().join(plugin.id().to_hex())
    }

    /// Whether the root is currently published.
    #[must_use]
    pub fn contains(&self, plugin: &PluginRef) -> bool {
        self.root_path(plugin).is_dir()
    }

    // ── ingest ──

    /// Reads `dir` and publishes it. See the module docs for the protocol.
    pub fn ingest_dir(&self, dir: &Path) -> Result<PluginRef, StoreError> {
        self.ingest_dir_with(dir, &IngestOptions::default())
    }

    /// [`Self::ingest_dir`] with explicit options.
    pub fn ingest_dir_with(
        &self,
        dir: &Path,
        options: &IngestOptions,
    ) -> Result<PluginRef, StoreError> {
        let files = read_dir(dir, &options.read)?;
        self.ingest_checked(&files, &options.read.limits, None)
    }

    /// Publishes `files` (default size caps).
    pub fn ingest_map(&self, files: &FileMap) -> Result<PluginRef, StoreError> {
        self.ingest_checked(files, &FileMapLimits::default(), None)
    }

    /// Publishes `files` and pins the result for `owner` before it becomes
    /// visible, so a concurrent [`Self::gc`] cannot remove it.
    pub fn ingest_map_pinned(&self, files: &FileMap, owner: &str) -> Result<PluginRef, StoreError> {
        self.ingest_checked(files, &FileMapLimits::default(), Some(owner))
    }

    fn ingest_checked(
        &self,
        files: &FileMap,
        limits: &FileMapLimits,
        owner: Option<&str>,
    ) -> Result<PluginRef, StoreError> {
        limits.check(files)?;
        let layouts = detect_layouts(files);
        if layouts.is_empty() {
            return Err(PluginError::UnrecognizedLayout.into());
        }
        let id = root_id(files);
        let plugin = PluginRef::from_parts(id, layouts);
        if let Some(owner) = owner {
            self.write_pin(id, owner)?;
        }
        self.publish(files, id)?;
        Ok(plugin)
    }

    fn publish(&self, files: &FileMap, id: RootId) -> Result<(), StoreError> {
        let target = self.roots_dir().join(id.to_hex());
        if target.is_dir() {
            Self::refresh(&target);
            seal_top_if_needed(&target);
            tracing::trace!(root = %id, "plugin root deduplicated");
            return Ok(());
        }
        let tmp = self.tmp_dir();
        #[allow(
            clippy::disallowed_methods,
            reason = "publish owns staging and explicitly discards any failed sealed tree"
        )]
        let stage = tempfile::Builder::new()
            .prefix("ingest-")
            .tempdir_in(&tmp)
            .map_err(io_err("create staging directory", &tmp))?;
        let stage_path = stage.keep();
        if let Err(e) =
            write_tree(&stage_path, files).and_then(|()| seal_subtree(&stage_path, files))
        {
            // Sealed sub-directories defeat TempDir's own cleanup, so remove by hand.
            discard_tree(&stage_path);
            return Err(e);
        }
        match fs::rename(&stage_path, &target) {
            Ok(()) => {
                seal_top(&target);
                sync_dir(&self.roots_dir());
                tracing::debug!(root = %id, files = files.len(), "plugin root published");
                Ok(())
            }
            Err(e) => {
                discard_tree(&stage_path);
                if target.is_dir() {
                    // Lost a race with an identical ingest: same content, nothing to do.
                    Self::refresh(&target);
                    tracing::debug!(root = %id, "plugin root published concurrently; staging copy discarded");
                    Ok(())
                } else {
                    Err(StoreError::Io {
                        op: "publish root",
                        path: target,
                        source: e,
                    })
                }
            }
        }
    }

    /// Marks the root as recently used (at [`TOUCH_GRANULARITY`] resolution).
    fn refresh(root: &Path) {
        let stale = fs::metadata(root)
            .and_then(|m| m.modified())
            .map_or(true, |mtime| {
                mtime.elapsed().unwrap_or_default() > TOUCH_GRANULARITY
            });
        if stale {
            // Best effort: failing to refresh only makes gc more eager for this root.
            let _ = File::open(root).and_then(|f| f.set_modified(SystemTime::now()));
        }
    }

    /// Reads a published root back into a [`FileMap`] (e.g. to re-project it).
    pub fn read_root(&self, plugin: &PluginRef) -> Result<FileMap, StoreError> {
        let path = self.root_path(plugin);
        if !path.is_dir() {
            return Err(StoreError::RootMissing(plugin.id()));
        }
        Ok(read_dir(&path, &verify_options())?)
    }

    fn extension_files(&self, plugin: &PluginRef) -> Option<FileMap> {
        let path = self.root_path(plugin);
        if !path.symlink_metadata().ok()?.is_dir() {
            return None;
        }
        let options = ReadDirOptions {
            limits: FileMapLimits::default(),
            exclude_names: Vec::new(),
        };
        let files = read_dir(&path, &options).ok()?;
        (root_id(&files) == plugin.id()).then_some(files)
    }

    pub fn extension_panel(
        &self,
        plugin: &PluginRef,
        name: &str,
        grants: &[String],
    ) -> Option<(bytes::Bytes, Vec<fleet_core::plugins::PanelTab>)> {
        let mut files = self.extension_files(plugin)?;
        let tabs = crate::extension::panel(&files, name, grants)?;
        Some((files.remove(crate::extension::COMPONENT)?, tabs))
    }

    pub fn extension_tools(
        &self,
        plugin: &PluginRef,
        name: &str,
        grants: &[String],
    ) -> Option<Vec<crate::ExtensionTool>> {
        let files = self.extension_files(plugin)?;
        crate::extension::tool_metadata(&files, name, grants)
    }

    pub fn extension_tool(
        &self,
        plugin: &PluginRef,
        name: &str,
        grants: &[String],
        tool: &str,
    ) -> Option<bytes::Bytes> {
        let files = self.extension_files(plugin)?;
        crate::extension::tool_component(files, name, grants, tool)
    }

    /// Re-hashes the root on disk and compares it with its name.
    pub fn verify(&self, plugin: &PluginRef) -> Result<(), StoreError> {
        let files = self.read_root(plugin)?;
        let actual = root_id(&files);
        if actual == plugin.id() {
            Ok(())
        } else {
            Err(StoreError::Corrupt {
                id: plugin.id(),
                actual,
            })
        }
    }

    /// All published roots.
    pub fn list(&self) -> Result<Vec<RootId>, StoreError> {
        let dir = self.roots_dir();
        let mut ids = Vec::new();
        for entry in fs::read_dir(&dir).map_err(io_err("list roots", &dir))? {
            let entry = entry.map_err(io_err("list roots", &dir))?;
            if let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<RootId>().ok())
            {
                ids.push(id);
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    // ── pins ──

    /// Records that `owner` (e.g. a session id) uses `plugin`. Idempotent.
    pub fn pin(&self, plugin: &PluginRef, owner: &str) -> Result<(), StoreError> {
        self.write_pin(plugin.id(), owner)?;
        let root = self.root_path(plugin);
        if root.is_dir() {
            Self::refresh(&root);
            Ok(())
        } else {
            // Raced with gc (or the root never existed): do not leave a dangling pin.
            let _ = fs::remove_file(self.pin_file(plugin.id(), owner));
            Err(StoreError::RootMissing(plugin.id()))
        }
    }

    /// Removes `owner`'s pin on `plugin`. Missing pins are fine.
    pub fn unpin(&self, plugin: &PluginRef, owner: &str) -> Result<(), StoreError> {
        validate_owner(owner)?;
        let file = self.pin_file(plugin.id(), owner);
        match fs::remove_file(&file) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("remove pin", &file)(e)),
        }
        // GC removes the directory with the root. A concurrent pin can still use it.
        // Unpinning is a use: give the root a full `min_age` of grace.
        Self::refresh(&self.root_path(plugin));
        Ok(())
    }

    /// Owners currently pinning `plugin`, sorted.
    pub fn pins(&self, plugin: &PluginRef) -> Result<Vec<String>, StoreError> {
        let dir = self.pin_dir(plugin.id());
        let mut owners = Vec::new();
        match fs::read_dir(&dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.map_err(io_err("list pins", &dir))?;
                    if let Ok(owner) = fs::read_to_string(entry.path()) {
                        owners.push(owner);
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("list pins", &dir)(e)),
        }
        owners.sort();
        Ok(owners)
    }

    fn pin_file(&self, id: RootId, owner: &str) -> PathBuf {
        let digest = Sha256::digest(owner.as_bytes());
        self.pin_dir(id).join(HEXLOWER.encode(&digest[..16]))
    }

    fn write_pin(&self, id: RootId, owner: &str) -> Result<(), StoreError> {
        validate_owner(owner)?;
        let file = self.pin_file(id, owner);
        let dir = self.pin_dir(id);
        // GC or an older Fleet can remove the directory during either operation.
        for attempt in 1..=4 {
            match fs::create_dir_all(&dir) {
                Ok(()) => {}
                Err(e) if attempt < 4 && e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(io_err("create pin directory", &dir)(e)),
            }
            match fs::write(&file, owner) {
                Ok(()) => return Ok(()),
                Err(e) if attempt < 4 && e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err("write pin", &file)(e)),
            }
        }
        unreachable!()
    }

    fn has_pins(&self, id: RootId) -> bool {
        fs::read_dir(self.pin_dir(id)).is_ok_and(|mut it| it.next().is_some())
    }

    // ── gc ──

    /// Deletes unpinned roots not used for `min_age`, and sweeps staging and
    /// trash entries abandoned for over an hour (crash leftovers). Safe to run
    /// concurrently with ingests, pins and other gc passes.
    pub fn gc(&self, min_age: Duration) -> Result<GcReport, StoreError> {
        let mut report = GcReport::default();
        let roots = self.roots_dir();
        for entry in fs::read_dir(&roots).map_err(io_err("scan roots", &roots))? {
            let entry = entry.map_err(io_err("scan roots", &roots))?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(".trash-") {
                if trash_is_stale(name, &entry.path()) {
                    discard_tree(&entry.path());
                    report.swept_tmp += 1;
                }
                continue;
            }
            let Ok(id) = name.parse::<RootId>() else {
                continue;
            };
            if self.has_pins(id) {
                report.kept_pinned += 1;
                continue;
            }
            if !older_than(&entry.path(), min_age) {
                report.kept_young += 1;
                continue;
            }
            // Move out of the namespace first, then re-check pins: a pin written
            // after the first check now either sees the root missing or wins here.
            let trash = roots.join(format!(
                ".trash-{}-{}-{}",
                id.to_hex(),
                unix_secs(),
                unique_suffix()
            ));
            if let Err(e) = move_aside(&entry.path(), &trash) {
                // Either someone else is handling it (a concurrent gc moved it
                // first), or the platform refused: say so, because an
                // unremovable root would otherwise live forever without a trace.
                if e.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(root = %id, error = %e, "plugin root could not be moved aside for collection");
                }
                continue;
            }
            if self.has_pins(id) {
                if fs::rename(&trash, entry.path()).is_err() {
                    discard_tree(&trash); // an identical root was re-published meanwhile
                } else {
                    seal_top(&entry.path());
                }
                report.kept_pinned += 1;
                continue;
            }
            discard_tree(&trash);
            let _ = fs::remove_dir(self.pin_dir(id));
            tracing::debug!(root = %id, "plugin root collected");
            report.removed.push(id);
        }
        let tmp = self.tmp_dir();
        for entry in fs::read_dir(&tmp).map_err(io_err("scan staging", &tmp))? {
            let entry = entry.map_err(io_err("scan staging", &tmp))?;
            if older_than(&entry.path(), STALE_AFTER) {
                discard_tree(&entry.path());
                report.swept_tmp += 1;
            }
        }
        report.removed.sort_unstable();
        Ok(report)
    }
}

fn validate_owner(owner: &str) -> Result<(), StoreError> {
    if owner.is_empty() || owner.len() > MAX_OWNER_BYTES {
        return Err(StoreError::InvalidOwner);
    }
    Ok(())
}

fn verify_options() -> ReadDirOptions {
    ReadDirOptions {
        limits: FileMapLimits {
            max_file_bytes: u64::MAX,
            max_total_bytes: u64::MAX,
            max_files: usize::MAX,
        },
        exclude_names: Vec::new(),
    }
}

fn older_than(path: &Path, age: Duration) -> bool {
    fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .is_ok_and(|mtime| mtime.elapsed().is_ok_and(|e| e >= age))
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Trash names carry the time gc moved the root aside (`.trash-<id>-<secs>-…`):
/// the directory's own mtime is the root's last use and says nothing about
/// whether a gc is still deciding its fate.
fn trash_is_stale(name: &str, path: &Path) -> bool {
    let moved_at = name.split('-').nth(2).and_then(|s| s.parse::<u64>().ok());
    match moved_at {
        Some(secs) => unix_secs().saturating_sub(secs) >= STALE_AFTER.as_secs(),
        None => older_than(path, STALE_AFTER),
    }
}

fn unique_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{:x}-{:x}-{:x}",
        std::process::id(),
        nanos,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

// ── filesystem helpers ──

fn write_tree(base: &Path, files: &FileMap) -> Result<(), StoreError> {
    let mut created = std::collections::HashSet::new();
    let mut dirs = std::collections::BTreeSet::new();
    for (path, bytes) in files {
        let raw = path.as_str();
        let mut dir_path = base.to_path_buf();
        for (idx, _) in raw.match_indices('/') {
            let prefix = &raw[..idx];
            let seg = prefix.rsplit_once('/').map_or(prefix, |(_, s)| s);
            dir_path.push(seg);
            if created.insert(prefix) {
                fs::create_dir(&dir_path).map_err(io_err("create directory", &dir_path))?;
                dirs.insert(dir_path.clone());
            }
        }
        let dest = path.to_path(base);
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest)
            .map_err(io_err("create file", &dest))?;
        file.write_all(bytes).map_err(io_err("write file", &dest))?;
        file.sync_all().map_err(io_err("fsync file", &dest))?;
    }
    for dir in &dirs {
        sync_dir(dir);
    }
    sync_dir(base);
    Ok(())
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(path: &Path, mode: u32) -> io::Result<()> {
    let mut perms = fs::metadata(path)?.permissions();
    perms.set_readonly(mode & 0o200 == 0);
    fs::set_permissions(path, perms)
}

fn sync_dir(path: &Path) {
    #[cfg(unix)]
    {
        // Best effort: a failed directory fsync only weakens crash durability.
        let _ = File::open(path).and_then(|d| d.sync_all());
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// Makes every file and every directory below `base` (not `base` itself)
/// read-only; `#!` scripts keep their execute bit.
fn seal_subtree(base: &Path, files: &FileMap) -> Result<(), StoreError> {
    let mut dirs = std::collections::BTreeSet::new();
    for (path, bytes) in files {
        let dest = path.to_path(base);
        let mode = if bytes.starts_with(b"#!") {
            0o555
        } else {
            0o444
        };
        set_mode(&dest, mode).map_err(io_err("seal file", &dest))?;
        let mut parent = dest.parent();
        while let Some(dir) = parent {
            if dir == base {
                break;
            }
            dirs.insert(dir.to_path_buf());
            parent = dir.parent();
        }
    }
    // Deepest first so a parent is never sealed before its children are done.
    for dir in dirs.iter().rev() {
        set_mode(dir, 0o555).map_err(io_err("seal directory", dir))?;
    }
    Ok(())
}

/// Renames the sealed root `from` to `to`, a sibling.
///
/// The root's top directory is read-only, and renaming a directory its owner
/// cannot write fails with `EACCES` on macOS up to 15 (Linux and macOS 26 allow
/// it). So the top is made writable first and sealed again if the move does
/// not happen. A crash in between leaves a writable top that the next
/// [`PluginStore::publish`] of the same content (`seal_top_if_needed`) repairs;
/// the contents stay sealed throughout.
fn move_aside(from: &Path, to: &Path) -> io::Result<()> {
    // Best effort: if this fails the rename reports the real reason.
    let _ = set_mode(from, 0o755);
    fs::rename(from, to).inspect_err(|_| seal_top(from))
}

fn seal_top(dir: &Path) {
    // Best effort: `seal_top_if_needed` repairs this on the next ingest of the same content.
    let _ = set_mode(dir, 0o555);
}

#[cfg(unix)]
fn seal_top_if_needed(dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if fs::metadata(dir).is_ok_and(|m| m.permissions().mode() & 0o222 != 0) {
        seal_top(dir);
    }
}

#[cfg(not(unix))]
fn seal_top_if_needed(dir: &Path) {
    seal_top(dir);
}

/// Deletes a tree whose directories may be read-only.
fn discard_tree(path: &Path) {
    unseal(path);
    let _ = fs::remove_dir_all(path);
}

fn unseal(path: &Path) {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return;
    };
    if !meta.is_dir() {
        return;
    }
    let _ = set_mode(path, 0o755);
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            unseal(&entry.path());
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use fleet_test_tempdir as tempfile;

    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn mode(path: &Path) -> u32 {
        // 0 when unreadable, which no assertion below expects.
        fs::metadata(path).map_or(0, |m| m.permissions().mode() & 0o777)
    }

    #[test]
    fn a_sealed_root_can_be_moved_aside() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        fs::create_dir_all(root.join("sub")).unwrap();
        fs::write(root.join("sub/f"), "x").unwrap();
        set_mode(&root.join("sub/f"), 0o444).unwrap();
        set_mode(&root.join("sub"), 0o555).unwrap();
        set_mode(&root, 0o555).unwrap();

        let trash = dir.path().join(".trash-root");
        // macOS up to 15 refuses a plain rename of the read-only directory.
        move_aside(&root, &trash).unwrap();

        assert!(!root.exists() && trash.is_dir());
        assert_eq!(mode(&trash.join("sub")), 0o555, "contents stay sealed");
        discard_tree(&trash);
        assert!(!trash.exists(), "a moved-aside root is still deletable");
    }

    #[test]
    fn a_failed_move_leaves_the_root_sealed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        fs::create_dir(&root).unwrap();
        set_mode(&root, 0o555).unwrap();

        // The destination's parent does not exist, so the rename fails.
        let gone = dir.path().join("missing/.trash-root");
        assert!(move_aside(&root, &gone).is_err());

        assert_eq!(mode(&root), 0o555);
        discard_tree(&root);
    }
}

#[cfg(test)]
mod staging_tests {
    use fleet_test_tempdir as tempfile;

    use super::*;
    use crate::error::FileMapError;
    use crate::filemap::FileMapExt;

    #[test]
    fn write_tree_creates_files_exclusively() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("README.md");
        fs::write(&existing, "first").unwrap();
        let mut files = FileMap::new();
        let name = if cfg!(windows) {
            "readme.md"
        } else {
            "README.md"
        };
        files.insert_text(name, "second").unwrap();
        let err = write_tree(dir.path(), &files).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Io { op: "create file", ref source, .. }
                if source.kind() == io::ErrorKind::AlreadyExists
        ));
        assert_eq!(fs::read_to_string(&existing).unwrap(), "first");
    }

    #[test]
    fn write_tree_creates_directories_exclusively() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("Dir")).unwrap();
        let mut files = FileMap::new();
        let p = ["Dir/a.md", "dir/a.md"][usize::from(cfg!(windows))];
        files.insert_text(p, "x").unwrap();
        let err = write_tree(dir.path(), &files).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Io { op: "create directory", ref source, .. }
                if source.kind() == io::ErrorKind::AlreadyExists
        ));
        assert!(!dir.path().join("Dir").join("a.md").exists());
    }

    #[test]
    fn ingest_map_rejects_case_aliases_and_windows_depth_cap() {
        let dir = tempfile::tempdir().unwrap();
        let store = PluginStore::open(dir.path().join("store")).unwrap();
        let mut alias = FileMap::new();
        alias
            .insert_text(".claude-plugin/plugin.json", r#"{"name":"p"}"#)
            .unwrap();
        alias.insert_text("README.md", "a").unwrap();
        alias.insert_text("readme.md", "b").unwrap();
        assert!(matches!(
            store.ingest_map(&alias),
            Err(StoreError::FileMap(FileMapError::CaseCollision(..)))
        ));
        #[cfg(windows)]
        {
            let mut deep = FileMap::new();
            deep.insert_text(".claude-plugin/plugin.json", r#"{"name":"p"}"#)
                .unwrap();
            deep.insert_text(&format!("{}f.md", "a/".repeat(65)), "x")
                .unwrap();
            assert!(matches!(
                store.ingest_map(&deep),
                Err(StoreError::FileMap(FileMapError::MaxDepthExceeded {
                    depth: 65,
                    limit: 64
                }))
            ));
        }
    }
}
