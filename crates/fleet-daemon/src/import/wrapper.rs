//! Local plugins that wrap standalone skills, which have no catalog of their own.
//!
//! fleet's catalog holds plugins. A Canopy skill that is not in a plugin has
//! to be put in one to be used: a *wrapper plugin* under
//! `$FLEET_HOME/imports/<source>/<plugin>/`:
//!
//! ```text
//! imports/canopy/<plugin>/plugin/           the plugin, as `fleet plugin add` would read it
//!   .claude-plugin/plugin.json
//!   skills/<name>/SKILL.md ...              copied from the source, byte for byte
//! imports/canopy/<plugin>/import.json       which items it holds (the importer's ledger)
//! ```
//!
//! The directory is ordinary data the user can read, edit and `fleet plugin
//! add` again; the catalog entry's source is the `plugin/` path, so
//! `fleet plugin list` shows where it came from. Nothing here references the
//! other tool's files: skills are copied in.
//!
//! The ledger (`import.json`) is how a re-run knows an item was imported
//! without trusting names: an item is *already imported* when a ledger lists it
//! and the catalog still has the plugin.

mod dir;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{self, ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dir::Dir;
use fleet_core::plugins::{PluginEntry, PluginSource};
use fleet_plugins::{FileMap, FileMapLimits, ReadDirOptions, read_dir};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// Directory name of staged imports under `$FLEET_HOME`.
const IMPORTS: &str = "imports";
/// File name of the ledger beside a wrapper plugin's tree.
const LEDGER: &str = "import.json";
/// Upper byte limit for reading and writing a staging ledger (`1 MiB`).
const MAX_LEDGER_BYTES: u64 = fleet_import::canopy::MAX_WRAPPER_LEDGER_BYTES;
/// Directory name of the plugin tree inside its wrapper directory.
const TREE: &str = "plugin";
const SCRATCH: &str = ".tmp-";
const RETIRED: &str = ".retired-";

/// What `import.json` holds.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Ledger {
    version: u32,
    source: String,
    items: BTreeSet<String>,
}

/// Where wrapper plugins of one source live (`$FLEET_HOME/imports/<source>`).
#[must_use]
pub(super) fn source_dir(home: &Path, source: &str) -> PathBuf {
    home.join(IMPORTS).join(source)
}

pub(super) fn owns(entry: &PluginEntry, name: &str, staging: &Path, configured: &Path) -> bool {
    entry.name.as_str() == name
        && matches!(&entry.source, PluginSource::Path { path, .. }
            if path == &staging.join(name).join(TREE) || path == &configured.join(name).join(TREE))
}

#[derive(Debug)]
pub(crate) struct Retired {
    held: Arc<Dir>,
    sibling: String,
}

impl Retired {
    pub(crate) async fn restore(self, name: &str) -> Result<(), String> {
        let target = name.to_owned();
        let restored = tokio::task::spawn_blocking(move || self.held.relocate(&target).map(drop))
            .await
            .map_err(io::Error::other)
            .flatten();
        restored.map_err(|error| {
            format!(
                "could not restore `{name}`; wrapper preserved at imports/canopy/{}: {error}",
                self.sibling
            )
        })
    }
}

pub(crate) fn retire(home: &Path, name: &str, entry: &PluginEntry) -> io::Result<Option<Retired>> {
    if name != "canopy-custom-skills"
        && !name.starts_with("canopy-skills-")
        && !name.starts_with("canopy-mcp-")
    {
        return Ok(None);
    }
    let resolved = home.canonicalize()?;
    let Some(staging) = missing(Dir::staging(&resolved, false))? else {
        return Ok(None);
    };
    let configured = source_dir(home, "canopy");
    let canonical = verified_dir_path(&source_dir(&resolved, "canopy"), &staging.file)
        .ok_or(ErrorKind::InvalidData)?;
    let owned = owns(entry, name, &canonical, &configured);
    let Some(wrapper) = admit_wrapper(&staging, name, owned, None).map_err(io::Error::other)?
    else {
        return Ok(None);
    };
    read_ledger_from_open_wrapper(Some(&wrapper), "canopy").map_err(|error| {
        let path = format!("imports/canopy/{name}/{LEDGER}");
        let reason = format_io_error(&error);
        io::Error::other(format!("Fix or move aside `{path}` and retry: {reason}"))
    })?;
    wrapper.walk(false, 0)?;
    let sibling = format!("{RETIRED}{}", uuid::Uuid::now_v7());
    let held = wrapper.relocate(&sibling)?;
    Ok(Some(Retired { held, sibling }))
}

const DETAIL_LINK: &str = "symbolic link or reparse point";
const DETAIL_NOT_DIR: &str = "not a directory";
const DETAIL_NOT_REGULAR: &str = "not a regular file";
const DETAIL_SIZE_LIMIT: &str = "exceeds 1 MiB size limit";
const DETAIL_PERMISSION: &str = "permission denied";
const DETAIL_UNSUPPORTED_LEDGER: &str = "unsupported staging ledger version or source";

/// Which ancestor of the staging hierarchy could not be opened safely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StagingLevel {
    Home,
    Imports,
    Source,
}

impl StagingLevel {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Home => "fleet home directory",
            Self::Imports => "imports staging directory",
            Self::Source => "source staging directory",
        }
    }
}

/// Staging directory error preventing verification of any wrapper ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StagingDirError {
    pub(super) level: StagingLevel,
    pub(super) detail: String,
}

/// Classification of why a staged wrapper directory or its ledger was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WrapperRejectKind {
    /// The wrapper directory or its ledger is a symbolic link, reparse point,
    /// or non-regular file.
    RefusedLink,
    /// The `import.json` ledger is oversized, malformed, unsupported, or unreadable.
    RejectedLedger,
}

/// Rejection record for one staged wrapper plugin directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WrapperRejection {
    pub(super) kind: WrapperRejectKind,
    pub(super) detail: String,
}

/// Classified error returned when opening or reading a staging ledger file.
#[derive(Debug)]
enum LedgerReadError {
    NotFound,
    RefusedLink(String),
    RejectedLedger(String),
}

fn is_link_io_error(err: &io::Error) -> bool {
    #[cfg(windows)]
    if err.kind() == io::ErrorKind::PermissionDenied
        && err
            .get_ref()
            .is_some_and(|src| src.to_string() == "reparse point")
    {
        return true;
    }
    #[cfg(unix)]
    if err.raw_os_error().is_some_and(|code| {
        code == rustix::io::Errno::LOOP.raw_os_error()
            || code == rustix::io::Errno::MLINK.raw_os_error()
    }) {
        return true;
    }
    #[cfg(not(any(unix, windows)))]
    let _ = err;
    false
}

/// Maps an `io::Error` to a fixed, value-free diagnostic category (`<= 128`
/// bytes) with no raw OS message strings or filesystem paths.
fn format_io_error(err: &io::Error) -> String {
    if is_link_io_error(err) {
        return DETAIL_LINK.to_owned();
    }
    match err.kind() {
        io::ErrorKind::NotADirectory => DETAIL_NOT_DIR.to_owned(),
        io::ErrorKind::IsADirectory => DETAIL_NOT_REGULAR.to_owned(),
        io::ErrorKind::PermissionDenied => DETAIL_PERMISSION.to_owned(),
        io::ErrorKind::InvalidData => {
            if let Some(src) = err.get_ref() {
                let text = src.to_string();
                if text == DETAIL_SIZE_LIMIT
                    || text == DETAIL_NOT_REGULAR
                    || text == DETAIL_NOT_DIR
                    || text == DETAIL_LINK
                    || text == DETAIL_UNSUPPORTED_LEDGER
                    || text.starts_with("invalid staging ledger (")
                {
                    return text;
                }
            }
            "invalid staging data".to_owned()
        }
        kind => format!("I/O error ({kind:?})"),
    }
}

/// Formats a `serde_json::Error` using only its category and position so raw
/// input strings from a ledger file never appear in diagnostics.
fn format_ledger_parse_error(err: &serde_json::Error) -> String {
    use serde_json::error::Category;
    let kind = match err.classify() {
        Category::Io => "io",
        Category::Syntax => "syntax",
        Category::Data => "data",
        Category::Eof => "eof",
    };
    format!(
        "invalid staging ledger ({kind} at line {}, column {})",
        err.line(),
        err.column()
    )
}

fn ledger_read_error_to_io(err: LedgerReadError) -> io::Error {
    match err {
        LedgerReadError::NotFound => io::Error::from(io::ErrorKind::NotFound),
        LedgerReadError::RefusedLink(detail) | LedgerReadError::RejectedLedger(detail) => {
            io::Error::new(io::ErrorKind::InvalidData, detail)
        }
    }
}

fn read_regular_file_bounded(file: fs::File, max_bytes: u64) -> Result<Vec<u8>, LedgerReadError> {
    use std::io::Read as _;

    let meta = file
        .metadata()
        .map_err(|e| LedgerReadError::RejectedLedger(format_io_error(&e)))?;
    if !meta.is_file() {
        return Err(LedgerReadError::RefusedLink(DETAIL_NOT_REGULAR.to_owned()));
    }
    if meta.len() > max_bytes {
        return Err(LedgerReadError::RejectedLedger(
            DETAIL_SIZE_LIMIT.to_owned(),
        ));
    }
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|e| LedgerReadError::RejectedLedger(format_io_error(&e)))?;
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= max_bytes) {
        return Err(LedgerReadError::RejectedLedger(
            DETAIL_SIZE_LIMIT.to_owned(),
        ));
    }
    Ok(bytes)
}

#[cfg(unix)]
fn open_dir_no_follow(path: &Path) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open};

    open(
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn open_child_dir_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, openat};

    openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(unix)]
fn open_child_file_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, openat};

    openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(io::Error::from)
}

#[cfg(any(unix, windows))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildHint {
    Directory,
    Link,
    #[cfg(unix)]
    Unknown,
}

#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq)]
enum UnixNonDirKind {
    Absent,
    RegularFile,
    RefusedLink(String),
    Rejected(String),
}

#[cfg(unix)]
fn classify_unix_not_a_dir(parent: &fs::File, name: &str) -> UnixNonDirKind {
    use rustix::fs::{AtFlags, FileType, statat};

    match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => match FileType::from_raw_mode(stat.st_mode) {
            FileType::Symlink => UnixNonDirKind::RefusedLink(DETAIL_LINK.to_owned()),
            FileType::RegularFile => UnixNonDirKind::RegularFile,
            FileType::Directory => UnixNonDirKind::Rejected(DETAIL_NOT_DIR.to_owned()),
            _ => UnixNonDirKind::RefusedLink(DETAIL_NOT_DIR.to_owned()),
        },
        Err(rustix::io::Errno::NOENT) => UnixNonDirKind::Absent,
        Err(errno) => UnixNonDirKind::Rejected(format_io_error(&io::Error::from(errno))),
    }
}

#[cfg(any(unix, windows))]
fn classify_staging_child_error(parent: &fs::File, name: &str, err: &io::Error) -> String {
    #[cfg(unix)]
    if err.kind() == io::ErrorKind::NotADirectory {
        return match classify_unix_not_a_dir(parent, name) {
            UnixNonDirKind::RefusedLink(detail) | UnixNonDirKind::Rejected(detail) => detail,
            UnixNonDirKind::RegularFile => DETAIL_NOT_DIR.to_owned(),
            UnixNonDirKind::Absent => format_io_error(err),
        };
    }
    #[cfg(windows)]
    let _ = (parent, name);
    format_io_error(err)
}

#[cfg(unix)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<(String, ChildHint)>> {
    use rustix::fs::{Dir, FileType};

    let mut entries = Vec::new();
    for entry in Dir::read_from(dir).map_err(io::Error::from)? {
        let entry = entry.map_err(io::Error::from)?;
        let hint = match entry.file_type() {
            FileType::Directory => ChildHint::Directory,
            FileType::Symlink => ChildHint::Link,
            FileType::Unknown => ChildHint::Unknown,
            _ => continue,
        };
        if let Ok(name) = entry.file_name().to_str()
            && name != "."
            && name != ".."
        {
            entries.push((name.to_owned(), hint));
        }
    }
    Ok(entries)
}

#[cfg(windows)]
fn open_dir_no_follow(path: &Path) -> io::Result<fs::File> {
    let abs = std::path::absolute(path)?;
    let dir = fleet_core::win_fs::open_dir_walk_no_follow(&abs)?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&dir)?;
    Ok(dir)
}

#[cfg(windows)]
fn open_child_dir_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use std::ffi::OsStr;

    let child = fleet_core::win_fs::open_child_no_follow(
        dir,
        OsStr::new(name),
        fleet_core::win_fs::DIR_READ_ACCESS,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::Directory,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&child)?;
    Ok(child)
}

#[cfg(windows)]
fn open_child_file_no_follow(dir: &fs::File, name: &str) -> io::Result<fs::File> {
    use std::ffi::OsStr;

    let file = fleet_core::win_fs::open_child_no_follow(
        dir,
        OsStr::new(name),
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::File,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    let id = fleet_core::win_fs::file_identity(&file)?;
    if id.is_dir() {
        return Err(io::Error::from(io::ErrorKind::IsADirectory));
    }
    if id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "reparse point",
        ));
    }
    Ok(file)
}

#[cfg(windows)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<(String, ChildHint)>> {
    let mut entries = Vec::new();
    fleet_core::win_fs::visit_dir_entries(dir, |name, attrs| {
        let hint = if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            Some(ChildHint::Link)
        } else if (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0 {
            Some(ChildHint::Directory)
        } else {
            None
        };
        if let Some(hint) = hint
            && let Some(text) = name.to_str()
            && text != "."
            && text != ".."
        {
            entries.push((text.to_owned(), hint));
        }
        true
    })?;
    Ok(entries)
}

#[cfg(any(unix, windows))]
fn read_ledger_in_open_dir(wrapper: &fs::File) -> Result<Vec<u8>, LedgerReadError> {
    let file = match open_child_file_no_follow(wrapper, LEDGER) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(LedgerReadError::NotFound),
        Err(e) if is_link_io_error(&e) => {
            return Err(LedgerReadError::RefusedLink(DETAIL_LINK.to_owned()));
        }
        Err(e) if e.kind() == io::ErrorKind::IsADirectory => {
            return Err(LedgerReadError::RefusedLink(DETAIL_NOT_REGULAR.to_owned()));
        }
        Err(e) => return Err(LedgerReadError::RejectedLedger(format_io_error(&e))),
    };
    read_regular_file_bounded(file, MAX_LEDGER_BYTES)
}

#[cfg(any(test, not(any(unix, windows))))]
fn read_ledger_bytes(wrapper: &Path) -> io::Result<Vec<u8>> {
    #[cfg(any(unix, windows))]
    {
        let dir = open_dir_no_follow(wrapper)?;
        read_ledger_in_open_dir(&dir).map_err(ledger_read_error_to_io)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let dir_meta = fs::symlink_metadata(wrapper)?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, DETAIL_LINK));
        }
        let path = wrapper.join(LEDGER);
        if fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, DETAIL_LINK));
        }
        read_regular_file_bounded(fs::File::open(&path)?, MAX_LEDGER_BYTES)
            .map_err(ledger_read_error_to_io)
    }
}

fn is_single_normal_component(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(_)), None)
    ) && !name.contains(['/', '\\', '\0'])
}

fn missing<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        other => other.map(Some),
    }
}

fn admit_wrapper(
    staging: &Arc<Dir>,
    name: &str,
    owned: bool,
    listed: Option<&HashSet<String>>,
) -> Result<Option<Arc<Dir>>, String> {
    let invalid = io_text("validating the staging path");
    let Some(dir) = missing(staging.directory(name, false)).map_err(invalid)? else {
        return Ok(None);
    };
    if !owned {
        return Err(occupied_message(name));
    }
    let exact = match listed {
        Some(names) => names.contains(name),
        None => list_child_dir_names(&staging.file)
            .map_err(invalid)?
            .iter()
            .any(|(entry, _)| entry == name),
    };
    if !exact {
        return Err(format!(
            "Wrapper `{name}` name differs on disk; restore its spelling and rescan"
        ));
    }
    if let Some(root) = missing(dir.child(TREE, false)).map_err(invalid)?
        && let Some(manifest) = missing(root.child(".claude-plugin", false)).map_err(invalid)?
        && missing(manifest.is_dir("plugin.json")).map_err(invalid)? == Some(true)
    {
        return Err(invalid(ErrorKind::IsADirectory.into()));
    }
    Ok(Some(dir))
}

pub(super) fn conflicts(
    home: &Path,
    items: &[super::SourceItem],
    listed: &HashSet<String>,
    owned: impl Fn(&str) -> bool,
) -> HashMap<String, String> {
    let names: HashSet<_> = items.iter().filter_map(super::exec::skill_plugin).collect();
    let mut out = HashMap::new();
    if names.is_empty() {
        return out;
    }
    let staging = missing(Dir::staging(home, false));
    for name in names {
        let reason = match &staging {
            Ok(Some(dir)) => admit_wrapper(dir, name, owned(name), Some(listed)).err(),
            Ok(None) => break,
            Err(error) => Some(format_io_error(error)),
        };
        if let Some(reason) = reason {
            out.insert(name.to_owned(), reason);
        }
    }
    out
}

#[cfg(not(any(unix, windows)))]
fn validate_existing_wrapper_no_follow(
    home: &Path,
    source: &str,
    plugin: &str,
) -> io::Result<bool> {
    if !is_single_normal_component(source) || !is_single_normal_component(plugin) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid staging path component",
        ));
    }
    let mut current = home.to_path_buf();
    let mut wrapper_exists = false;
    for (idx, part) in [None, Some(IMPORTS), Some(source), Some(plugin), Some(TREE)]
        .into_iter()
        .enumerate()
    {
        if let Some(name) = part {
            current = current.join(name);
        }
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "staging path component is not a directory",
                ));
            }
            Ok(_) => {
                if idx == 3 {
                    wrapper_exists = true;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(wrapper_exists),
            Err(e) => return Err(e),
        }
    }
    Ok(wrapper_exists)
}

/// Ownership and rejected-ledger state read from `<home>/imports/<source>`.
#[derive(Debug, Default)]
pub(super) struct LedgerIndex {
    pub(super) names: HashSet<String>,
    /// `item id -> wrapper plugin` from every valid, bounded staging ledger.
    pub(super) items: HashMap<String, String>,
    /// Wrapper directories whose directory or `import.json` ledger was rejected
    /// (`wrapper plugin -> rejection`).
    pub(super) rejected: BTreeMap<String, WrapperRejection>,
    /// Set when `<home>`, `<home>/imports`, or `<home>/imports/<source>` could
    /// not be opened safely (excluding `NotFound`).
    pub(super) staging_error: Option<StagingDirError>,
    /// Verified final path of `<home>/imports/<source>` when opened safely
    /// (captures on-disk directory casing such as `Imports`).
    pub(super) staging_path: Option<PathBuf>,
}

fn insert_parsed_ledger(out: &mut LedgerIndex, plugin: String, bytes: &[u8], source: &str) {
    match parse_ledger(bytes, source) {
        Ok(ledger) => {
            for item in ledger.items {
                out.items.insert(item, plugin.clone());
            }
        }
        Err(e) => {
            out.rejected.insert(
                plugin,
                WrapperRejection {
                    kind: WrapperRejectKind::RejectedLedger,
                    detail: format_io_error(&e),
                },
            );
        }
    }
}

#[cfg(any(unix, windows))]
fn read_ledger_index_in_open_dir(source_dir: &fs::File, source: &str) -> LedgerIndex {
    let mut out = LedgerIndex::default();
    let plugins = match list_child_dir_names(source_dir) {
        Ok(plugins) => plugins,
        Err(e) => {
            out.staging_error = Some(StagingDirError {
                level: StagingLevel::Source,
                detail: format_io_error(&e),
            });
            return out;
        }
    };
    let reject =
        |out: &mut LedgerIndex, plugin: String, kind: WrapperRejectKind, detail: String| {
            out.rejected
                .insert(plugin, WrapperRejection { kind, detail });
        };
    for (plugin, hint) in plugins {
        if plugin.starts_with(SCRATCH) || plugin.starts_with(RETIRED) {
            continue;
        }
        out.names.insert(plugin.clone());
        if hint == ChildHint::Link {
            reject(
                &mut out,
                plugin,
                WrapperRejectKind::RefusedLink,
                DETAIL_LINK.to_owned(),
            );
            continue;
        }
        let wrapper = match open_child_dir_no_follow(source_dir, &plugin) {
            Ok(wrapper) => wrapper,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) if e.kind() == io::ErrorKind::NotADirectory => {
                #[cfg(unix)]
                match classify_unix_not_a_dir(source_dir, &plugin) {
                    UnixNonDirKind::Absent | UnixNonDirKind::RegularFile => continue,
                    UnixNonDirKind::RefusedLink(d) => {
                        reject(&mut out, plugin, WrapperRejectKind::RefusedLink, d);
                        continue;
                    }
                    UnixNonDirKind::Rejected(d) => {
                        reject(&mut out, plugin, WrapperRejectKind::RejectedLedger, d);
                        continue;
                    }
                }
                #[cfg(windows)]
                continue;
            }
            Err(e) if is_link_io_error(&e) => {
                reject(
                    &mut out,
                    plugin,
                    WrapperRejectKind::RefusedLink,
                    DETAIL_LINK.to_owned(),
                );
                continue;
            }
            Err(e) => {
                reject(
                    &mut out,
                    plugin,
                    WrapperRejectKind::RejectedLedger,
                    format_io_error(&e),
                );
                continue;
            }
        };
        match read_ledger_in_open_dir(&wrapper) {
            Ok(bytes) => insert_parsed_ledger(&mut out, plugin, &bytes, source),
            Err(LedgerReadError::NotFound) => {}
            Err(LedgerReadError::RefusedLink(d)) => {
                reject(&mut out, plugin, WrapperRejectKind::RefusedLink, d);
            }
            Err(LedgerReadError::RejectedLedger(d)) => {
                reject(&mut out, plugin, WrapperRejectKind::RejectedLedger, d);
            }
        }
    }
    out
}

/// Ownership and rejected-ledger state for every ledger under
/// `<home>/imports/<source>`.
#[cfg(windows)]
fn verified_dir_path(_path: &Path, open_dir: &fs::File) -> Option<PathBuf> {
    fleet_core::win_fs::handle_final_path(open_dir).ok()
}

#[cfg(unix)]
fn verified_dir_path(path: &Path, open_dir: &fs::File) -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt as _;

    let open_meta = open_dir.metadata().ok()?;
    let candidate = fs::canonicalize(path).ok()?;
    let canon_meta = fs::symlink_metadata(&candidate).ok()?;
    (open_meta.dev() == canon_meta.dev() && open_meta.ino() == canon_meta.ino())
        .then_some(candidate)
}

#[must_use]
pub(super) fn read_ledger_index_in_home(home: &Path, source: &str) -> LedgerIndex {
    #[cfg(any(unix, windows))]
    {
        let fail = |level, detail| LedgerIndex {
            staging_error: Some(StagingDirError { level, detail }),
            ..LedgerIndex::default()
        };
        let home_dir = match open_dir_no_follow(home) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return LedgerIndex::default(),
            Err(e) => return fail(StagingLevel::Home, format_io_error(&e)),
        };
        let imports_dir = match open_child_dir_no_follow(&home_dir, IMPORTS) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return LedgerIndex::default(),
            Err(e) => {
                return fail(
                    StagingLevel::Imports,
                    classify_staging_child_error(&home_dir, IMPORTS, &e),
                );
            }
        };
        let source_dir_handle = match open_child_dir_no_follow(&imports_dir, source) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return LedgerIndex {
                    staging_path: verified_dir_path(&home.join(IMPORTS), &imports_dir)
                        .map(|dir| dir.join(source)),
                    ..LedgerIndex::default()
                };
            }
            Err(e) => {
                return fail(
                    StagingLevel::Source,
                    classify_staging_child_error(&imports_dir, source, &e),
                );
            }
        };
        let mut out = read_ledger_index_in_open_dir(&source_dir_handle, source);
        out.staging_path = verified_dir_path(&source_dir(home, source), &source_dir_handle);
        out
    }
    #[cfg(not(any(unix, windows)))]
    {
        read_ledger_index(&source_dir(home, source), source)
    }
}

#[cfg(not(any(unix, windows)))]
fn read_ledger_index(source_dir: &Path, source: &str) -> LedgerIndex {
    let mut out = LedgerIndex::default();
    let fail = |out: &mut LedgerIndex, detail: String| {
        out.staging_error = Some(StagingDirError {
            level: StagingLevel::Source,
            detail,
        });
    };
    let meta = match fs::symlink_metadata(source_dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return out,
        Err(e) => {
            fail(&mut out, format_io_error(&e));
            return out;
        }
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        fail(
            &mut out,
            if meta.file_type().is_symlink() {
                DETAIL_LINK
            } else {
                DETAIL_NOT_DIR
            }
            .to_owned(),
        );
        return out;
    }
    let entries = match fs::read_dir(source_dir) {
        Ok(entries) => entries,
        Err(e) => {
            fail(&mut out, format_io_error(&e));
            return out;
        }
    };
    for entry in entries.filter_map(Result::ok) {
        let Some(plugin) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if plugin.starts_with(SCRATCH) || plugin.starts_with(RETIRED) {
            continue;
        }
        let path = entry.path();
        if let Ok(m) = fs::symlink_metadata(&path) {
            if m.file_type().is_symlink() {
                out.rejected.insert(
                    plugin,
                    WrapperRejection {
                        kind: WrapperRejectKind::RefusedLink,
                        detail: DETAIL_LINK.to_owned(),
                    },
                );
                continue;
            }
            if !m.is_dir() {
                continue;
            }
        }
        match read_ledger_bytes(&path) {
            Ok(bytes) => insert_parsed_ledger(&mut out, plugin, &bytes, source),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                let detail = format_io_error(&e);
                let kind = if detail == DETAIL_LINK || detail == DETAIL_NOT_REGULAR {
                    WrapperRejectKind::RefusedLink
                } else {
                    WrapperRejectKind::RejectedLedger
                };
                out.rejected
                    .insert(plugin, WrapperRejection { kind, detail });
            }
        }
    }
    out
}

/// `item id -> wrapper plugin` for every ledger under `<home>/imports/<source>`.
#[must_use]
#[cfg(test)]
pub(super) fn read_ledgers_in_home(home: &Path, source: &str) -> HashMap<String, String> {
    read_ledger_index_in_home(home, source).items
}

/// `item id -> wrapper plugin` for every ledger under `source_dir`.
#[must_use]
#[cfg(test)]
pub(super) fn read_ledgers(source_dir: &Path) -> HashMap<String, String> {
    let source = source_dir
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("canopy");
    #[cfg(any(unix, windows))]
    {
        let Ok(dir) = open_dir_no_follow(source_dir) else {
            return HashMap::new();
        };
        read_ledger_index_in_open_dir(&dir, source).items
    }
    #[cfg(not(any(unix, windows)))]
    {
        read_ledger_index(source_dir, source).items
    }
}

/// Names of the wrapper plugins that have a directory.
#[must_use]
#[cfg(test)]
pub(super) fn staged_plugins(source_dir: &Path) -> BTreeSet<String> {
    fs::read_dir(source_dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|e| e.path().join(TREE).is_dir())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| !name.starts_with(RETIRED))
        .collect()
}

/// One skill to put in a wrapper plugin.
#[derive(Debug, Clone)]
pub(super) struct SkillInput {
    /// Ledger id of the import item.
    pub(super) item: String,
    /// Directory name under `skills/`.
    pub(super) skill: String,
    /// The skill's directory in the other tool.
    pub(super) dir: PathBuf,
}

/// What staging a group of skills did, per input, in input order.
#[derive(Debug)]
pub(super) struct Staged {
    /// The wrapper plugin's tree (ingest this).
    pub(super) tree: PathBuf,
    /// `Ok` when the skill is in the tree.
    pub(super) results: Vec<Result<(), String>>,
    pub(super) created: Option<CreatedWrapper>,
}

#[derive(Debug)]
pub(super) struct CreatedWrapper(Arc<Dir>);

impl CreatedWrapper {
    pub(super) fn rollback(self, plugin: &str) -> Result<(), String> {
        let scratch = scratch_name();
        self.0.discard(&scratch).map_err(|_| {
            format!(
                "Cleanup failed. Inspect `imports/canopy/{plugin}` and `imports/canopy/{scratch}`; \
                 move any remaining wrapper folders aside before retrying."
            )
        })
    }
}

pub(super) fn occupied_message(plugin: &str) -> String {
    format!(
        "The folder `imports/canopy/{plugin}` has no matching catalog entry; \
         move it aside, because it can hold the only copy of its source, then rescan."
    )
}

pub(super) enum Target {
    New,
    Owned(FileMap),
}

/// Aggregate byte and file budget shared across all skills in one staging batch.
#[derive(Debug, Clone, Copy)]
struct SkillBudget {
    max_file_bytes: u64,
    remaining_bytes: u64,
    remaining_files: usize,
}

impl SkillBudget {
    fn new(limits: FileMapLimits) -> Self {
        Self {
            max_file_bytes: limits.max_file_bytes,
            remaining_bytes: limits.max_total_bytes,
            remaining_files: limits.max_files,
        }
    }

    fn options(self) -> ReadDirOptions {
        ReadDirOptions {
            limits: FileMapLimits {
                max_file_bytes: self.max_file_bytes,
                max_total_bytes: self.remaining_bytes,
                max_files: self.remaining_files,
            },
            ..ReadDirOptions::default()
        }
    }

    fn consume(&mut self, files: &FileMap) {
        let bytes = files.values().fold(0_u64, |acc, content| {
            acc.saturating_add(u64::try_from(content.len()).unwrap_or(u64::MAX))
        });
        self.remaining_bytes = self.remaining_bytes.saturating_sub(bytes);
        self.remaining_files = self.remaining_files.saturating_sub(files.len());
    }
}

/// Puts `skills` into the wrapper plugin `plugin` under `<home>/imports/<source>`,
/// creating it if need be and keeping the skills that are already there. A skill
/// that cannot be read (a symbolic link, a file over the size cap) fails alone.
pub(super) fn stage_skills(
    home: &Path,
    source: &str,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    target: Target,
) -> Result<Staged, String> {
    stage_skills_with_limits(
        home,
        source,
        plugin,
        description,
        skills,
        target,
        FileMapLimits::default(),
    )
}

fn stage_skills_with_limits(
    home: &Path,
    source: &str,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    target: Target,
    limits: FileMapLimits,
) -> Result<Staged, String> {
    if source != "canopy" || !is_single_normal_component(plugin) {
        return Err("invalid staging path component".to_owned());
    }
    let new = matches!(target, Target::New);
    let staging =
        missing(Dir::staging(home, false)).map_err(io_text("validating the staging path"))?;
    let existing = match staging {
        Some(dir) => admit_wrapper(&dir, plugin, !new, None)?,
        None => None,
    };
    let mut ledger = read_ledger_from_open_wrapper(existing.as_deref(), source)
        .map_err(io_text("reading the ledger"))?;

    let tree = source_dir(home, source).join(plugin).join(TREE);
    let mut budget = SkillBudget::new(limits);
    let mut results = Vec::with_capacity(skills.len());
    let mut created = None;
    let mut cleanup = Ok(());
    let mut errors = Vec::new();
    let mut first = skills
        .iter()
        .find_map(|skill| match read_skill(skill, &budget.options()) {
            Ok(files) => Some(files),
            Err(message) => {
                results.push(Err(message));
                None
            }
        });
    let stage = || -> io::Result<()> {
        if first.is_none() {
            return Ok(());
        }
        let wrapper = if let Some(dir) = existing {
            dir
        } else {
            let dir = Dir::staging(home, true)?.directory(plugin, true)?;
            if new {
                created = Some(CreatedWrapper(dir.clone()));
            }
            dir
        };
        wrapper.verify()?;
        wrapper.walk(false, 0)?;
        let scratch = scratch_name();
        let batch = wrapper.directory(&scratch, true)?;
        let staged = (|| {
            let start = results.len();
            results.resize(skills.len(), Ok(()));
            let mut names = HashMap::new();
            for (index, skill) in skills.iter().enumerate() {
                let name = &skill.skill;
                let dir = match batch.directory(name, true) {
                    Ok(dir) => dir,
                    Err(error) if error.kind() != ErrorKind::AlreadyExists => return Err(error),
                    Err(_) => batch.directory(name, false)?,
                };
                #[cfg(unix)]
                let id = rustix::fs::fstat(&dir.file)?.st_ino;
                #[cfg(windows)]
                let id = fleet_core::win_fs::file_identity(&dir.file)?.stable_id()?;
                if let Some(previous) = names.insert(id, index) {
                    let other = &skills[previous].skill;
                    let clash = format!("`{other}` and `{name}` have the same name on this disk");
                    results[index] = Err(clash.clone());
                    results[previous] = Err(clash);
                }
            }
            let mut ready = Vec::new();
            for (skill, result) in skills.iter().zip(&mut results).skip(start) {
                let initial = first.take();
                if result.is_err() {
                    continue;
                }
                let files = initial.map_or_else(|| read_skill(skill, &budget.options()), Ok);
                *result = match files {
                    Ok(files) => {
                        let written = copy_tree(&batch.directory(&skill.skill, false)?, &files)?;
                        if written.is_ok() {
                            budget.consume(&files);
                            ledger.items.insert(skill.item.clone());
                            ready.push(skill.skill.as_str());
                        }
                        written.map_err(io_text("copying the skill"))
                    }
                    Err(message) => Err(message),
                };
            }
            if ready.is_empty() {
                return Ok(());
            }
            let bytes = serialize_ledger(&ledger)?;
            if let Target::Owned(seed) = target
                && missing(wrapper.child(TREE, false))?.is_none()
            {
                let seed_name = scratch_name();
                copy_tree(&batch.directory(&seed_name, true)?, &seed)??;
                batch.publish(&seed_name, &wrapper, TREE, true)?;
            }
            let root = wrapper.child(TREE, true)?;
            let destination = root.child("skills", true)?;
            for name in &ready {
                missing(destination.child(name, false))?;
            }
            root.child(".claude-plugin", true)?
                .replace_file("plugin.json", manifest_json(plugin, description).as_bytes())?;
            for name in ready {
                if missing(destination.child(name, false))?.is_some() {
                    let backup = scratch_name();
                    destination.publish(name, &wrapper, &backup, true)?;
                    if let Err(error) = batch.publish(name, &destination, name, true) {
                        if let Err(restore) = wrapper.publish(&backup, &destination, name, true) {
                            errors.push(format!(
                                "Restoring the original from `imports/canopy/{plugin}/{backup}`: {}",
                                format_io_error(&restore)
                            ));
                        }
                        return Err(error);
                    }
                    wrapper.child(&backup, false)?.walk(true, 0)?;
                    wrapper.unlink(&backup, true)?;
                } else {
                    batch.publish(name, &destination, name, true)?;
                }
            }
            wrapper.replace_file(LEDGER, &bytes)?;
            root.verify()
        })();
        cleanup = batch.walk(true, 0).and_then(|()| {
            drop(batch);
            wrapper.unlink(&scratch, true)
        });
        staged
    };
    if let Err(error) = stage() {
        errors.push(io_text("staging the wrapper and writing the ledger")(error));
    }
    if let Err(error) = cleanup {
        if let Some(reason) = results.iter().find_map(|result| result.as_ref().err()) {
            errors.push(reason.clone());
        }
        errors.push(io_text("cleaning up the batch")(error));
    }
    if (!errors.is_empty() || results.iter().all(Result::is_err))
        && let Some(empty) = created.take()
        && let Err(reason) = empty.rollback(plugin)
    {
        errors.push(reason);
    }
    if !errors.is_empty() {
        return Err(errors.join("; "));
    }
    Ok(Staged {
        tree,
        results,
        created,
    })
}

fn io_text(what: &'static str) -> impl Fn(io::Error) -> String + Copy {
    move |e| format!("{what}: {}", format_io_error(&e))
}

fn manifest_json(plugin: &str, description: &str) -> String {
    let mut text = serde_json::to_string_pretty(&json!({
        "name": plugin,
        "description": description,
    }))
    .unwrap_or_default();
    text.push('\n');
    text
}

/// Reads and validates one skill directory without modifying staging files.
fn read_skill(skill: &SkillInput, options: &ReadDirOptions) -> Result<FileMap, String> {
    // The folder itself must not be a link either (links inside it are
    // refused by the reader), or the copy would follow it out of the source.
    if fs::symlink_metadata(&skill.dir).is_ok_and(|m| m.file_type().is_symlink()) {
        return Err("the skill folder is a symbolic link".to_owned());
    }
    let files = read_dir(&skill.dir, options).map_err(|e| format!("reading the skill: {e}"))?;
    if !files.keys().any(|p| p.as_str() == "SKILL.md") {
        return Err("the folder has no SKILL.md".to_owned());
    }
    Ok(files)
}

fn scratch_name() -> String {
    format!("{SCRATCH}{}", uuid::Uuid::now_v7())
}

fn copy_tree(fresh: &Arc<Dir>, files: &FileMap) -> io::Result<io::Result<()>> {
    let copied = files.iter().try_for_each(|(rel, bytes)| {
        let mut dir = fresh.clone();
        for part in rel.parent_str().split_terminator('/') {
            dir = dir.child(part, true)?;
        }
        dir.open(rel.file_name(), false, true)?.write_all(bytes)
    });
    fresh.verify()?;
    Ok(copied)
}

fn empty_ledger(source: &str) -> Ledger {
    Ledger {
        version: 1,
        source: source.to_owned(),
        items: BTreeSet::new(),
    }
}

fn parse_ledger(bytes: &[u8], expected_source: &str) -> io::Result<Ledger> {
    let ledger = serde_json::from_slice::<Ledger>(bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format_ledger_parse_error(&e)))?;
    if ledger.version != 1 || ledger.source != expected_source {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            DETAIL_UNSUPPORTED_LEDGER,
        ));
    }
    Ok(ledger)
}

fn read_ledger_from_open_wrapper(wrapper: Option<&Dir>, source: &str) -> io::Result<Ledger> {
    let Some(dir) = wrapper else {
        return Ok(empty_ledger(source));
    };
    let Some(file) = missing(dir.open(LEDGER, false, false))? else {
        return Ok(empty_ledger(source));
    };
    #[cfg(windows)]
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    let bytes =
        read_regular_file_bounded(file, MAX_LEDGER_BYTES).map_err(ledger_read_error_to_io)?;
    parse_ledger(&bytes, source)
}

#[cfg(any(test, not(any(unix, windows))))]
fn read_ledger_for_source(wrapper: &Path, source: &str) -> io::Result<Ledger> {
    match read_ledger_bytes(wrapper) {
        Ok(bytes) => parse_ledger(&bytes, source),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(empty_ledger(source)),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
fn read_ledger(wrapper: &Path) -> io::Result<Ledger> {
    read_ledger_for_source(wrapper, "canopy")
}

fn serialize_ledger(ledger: &Ledger) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(ledger)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format_ledger_parse_error(&e)))?;
    bytes.push(b'\n');
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= MAX_LEDGER_BYTES) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            DETAIL_SIZE_LIMIT,
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
pub(super) mod tests {
    use super::Target::{New, Owned};
    use super::*;

    fn staging_home() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
    }

    /// Skill directory names under a staged tree.
    fn staged_skill_names(tree: &Path) -> BTreeMap<String, usize> {
        fs::read_dir(tree.join("skills"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| {
                (
                    e.file_name().into_string().unwrap(),
                    fs::read_dir(e.path()).unwrap().count(),
                )
            })
            .collect()
    }

    fn skill_dir(root: &Path, name: &str, files: &[(&str, &str)]) -> PathBuf {
        let dir = root.join("src").join(name);
        for (rel, text) in files {
            let path = dir.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, text).unwrap();
        }
        dir
    }

    fn input(dir: PathBuf, name: &str) -> SkillInput {
        SkillInput {
            item: format!("skill:custom:app/{name}"),
            skill: name.to_owned(),
            dir,
        }
    }

    #[test]
    fn wrapper_creation_and_ledger_discovery() {
        #[cfg(unix)]
        let tmp = tempfile::tempdir_in(".").unwrap();
        #[cfg(unix)]
        let home = Path::new(tmp.path().file_name().unwrap());
        #[cfg(windows)]
        let tmp = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let home = tmp.path();

        let files = [("SKILL.md", "sample"), (".fleet-stage-cache/data", "kept")];
        let dir = skill_dir(home, "one", &files);
        let staged = stage_skills(home, "canopy", "wrap", "d", &[input(dir, "one")], New).unwrap();
        let path = staged.tree.join("skills/one/.fleet-stage-cache/data");
        assert_eq!(fs::read(path).unwrap(), b"kept");
        assert!(staged.results[0].is_ok());
        assert_eq!(
            fs::read(staged.tree.join("skills/one/SKILL.md")).unwrap(),
            b"sample"
        );
        assert!(staged.tree.join(".claude-plugin/plugin.json").is_file());
        assert_eq!(
            read_ledgers_in_home(home, "canopy")["skill:custom:app/one"],
            "wrap"
        );
        staged.created.unwrap().rollback("wrap").unwrap();
    }

    #[test]
    fn failed_first_staging_allows_retry() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().canonicalize().unwrap();
        let dir = skill_dir(&home, "one", &[("SKILL.md", "sample")]);
        let good = input(dir.clone(), "one");
        let bad = input(dir, &"x".repeat(512));
        let stage = |skills: &[SkillInput]| stage_skills(&home, "canopy", "wrap", "d", skills, New);
        let err = stage(&[good.clone(), bad]).unwrap_err();
        assert!(err.contains("staging the wrapper"), "{err}");
        let staging = source_dir(&home, "canopy");
        assert_eq!(fs::read_dir(staging).unwrap().count(), 0);
        let retry = stage(&[good]).unwrap();
        assert!(retry.tree.join("skills/one/SKILL.md").is_file());
        let old = retry.tree.join("skills/fail-publish");
        fs::rename(retry.tree.join("skills/one"), &old).unwrap();
        let new = skill_dir(&home, "new", &[("SKILL.md", "changed")]);
        let replacement = input(new, "fail-publish");
        assert!(stage_canopy(&home, "wrap", &[replacement], None).is_err());
        assert_eq!(fs::read(old.join("SKILL.md")).unwrap(), b"sample");
    }

    #[test]
    fn failed_directory_open_frees_the_name() {
        let tmp = staging_home();
        let staging = Dir::staging(tmp.path(), true).unwrap();
        #[cfg(unix)]
        {
            let err = staging.directory("fail-open", true).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::IsADirectory);
        }
        assert!(staging.directory("fail-verify", true).is_err());
        assert_eq!(staging.names().unwrap(), Vec::<String>::new());
    }

    #[cfg(unix)]
    #[test]
    fn staging_refuses_redirected_resolved_parent() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("parent");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(parent.join("home")).unwrap();
        fs::create_dir_all(outside.join("home")).unwrap();
        let resolved = parent.join("home").canonicalize().unwrap();
        fs::rename(&parent, tmp.path().join("original")).unwrap();
        std::os::unix::fs::symlink(&outside, &parent).unwrap();
        assert!(Dir::staging(&resolved, true).is_err());
        assert!(!outside.join("home/imports").exists());
    }

    #[test]
    fn discovery_skips_retired_wrappers() {
        let tmp = staging_home();
        let home = tmp.path();
        let dir = skill_dir(home, "one", &[("SKILL.md", "sample")]);
        stage_skills(home, "canopy", "wrap", "d", &[input(dir, "one")], New).unwrap();
        let staging = source_dir(home, "canopy");
        assert_eq!(read_ledgers_in_home(home, "canopy").len(), 1);
        let retired = format!(".retired-{}", uuid::Uuid::now_v7());
        fs::rename(staging.join("wrap"), staging.join(retired)).unwrap();
        assert!(read_ledgers_in_home(home, "canopy").is_empty());
    }

    #[test]
    fn skills_accumulate_in_one_tree_and_restaging_is_idempotent() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let a = skill_dir(
            tmp.path(),
            "a",
            &[("SKILL.md", "---\nname: a\n---\n"), ("refs/x.md", "x")],
        );
        let b = skill_dir(tmp.path(), "b", &[("SKILL.md", "---\nname: b\n---\n")]);

        let first = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(a.clone(), "a")],
            New,
        )
        .unwrap();
        assert!(first.results[0].is_ok());
        let second = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(b, "b"), input(a, "a")],
            Owned(FileMap::new()),
        )
        .unwrap();
        assert!(second.results.iter().all(Result::is_ok));
        assert_eq!(
            staged_skill_names(&second.tree).keys().collect::<Vec<_>>(),
            ["a", "b"],
            "the earlier skill is kept"
        );
        assert!(second.tree.join("skills/a/refs/x.md").is_file());
        let ledgers = read_ledgers(&sources);
        assert_eq!(ledgers["skill:custom:app/a"], "wrap");
        assert_eq!(ledgers["skill:custom:app/b"], "wrap");
        assert_eq!(
            staged_plugins(&sources),
            BTreeSet::from(["wrap".to_owned()])
        );
        // No scratch directories survive.
        let leftovers = fs::read_dir(sources.join("wrap"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(SCRATCH))
            .count();
        assert_eq!(leftovers, 0);
    }

    #[test]
    fn a_bad_skill_fails_alone() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let good = skill_dir(tmp.path(), "good", &[("SKILL.md", "ok")]);
        let empty = skill_dir(tmp.path(), "empty", &[("notes.md", "no skill file")]);
        let missing = tmp.path().join("src/missing");
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[
                input(empty, "empty"),
                input(missing, "missing"),
                input(good, "good"),
                #[cfg(unix)]
                input(
                    skill_dir(tmp.path(), "bad", &[("SKILL.md", "ok"), ("fail-open", "")]),
                    "bad",
                ),
            ],
            New,
        )
        .unwrap();
        assert!(
            staged.results[0]
                .as_ref()
                .unwrap_err()
                .contains("no SKILL.md")
        );
        assert!(staged.results[1].is_err());
        assert!(staged.results[2].is_ok());
        #[cfg(unix)]
        assert!(staged.results[3].is_err());
        assert_eq!(staged_skill_names(&staged.tree).len(), 1);
        let ledgers = read_ledgers(&sources);
        assert_eq!(ledgers.len(), 1);
        assert!(
            ledgers.contains_key("skill:custom:app/good")
                && !ledgers.contains_key("skill:custom:app/empty")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_in_a_skill_is_refused() {
        let tmp = staging_home();
        let dir = skill_dir(tmp.path(), "linked", &[("SKILL.md", "ok")]);
        std::os::unix::fs::symlink("/etc/hosts", dir.join("hosts")).unwrap();
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(dir, "linked")],
            New,
        )
        .unwrap();
        assert!(staged.results[0].is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_skill_folder_that_is_a_symbolic_link_is_refused() {
        let tmp = staging_home();
        let real = skill_dir(tmp.path(), "real", &[("SKILL.md", "ok")]);
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(link, "link")],
            New,
        )
        .unwrap();
        assert!(
            staged.results[0]
                .as_ref()
                .unwrap_err()
                .contains("symbolic link")
        );
    }

    #[test]
    fn a_lost_tree_is_restored_from_the_catalog_copy() {
        let tmp = staging_home();
        let mut seed = FileMap::new();
        seed.insert(
            fleet_plugins::RelPath::new("skills/kept/SKILL.md").unwrap(),
            "kept".into(),
        );
        let dir = skill_dir(tmp.path(), "new", &[("SKILL.md", "new")]);
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(dir, "new")],
            Owned(seed),
        )
        .unwrap();
        assert_eq!(
            staged_skill_names(&staged.tree).keys().collect::<Vec<_>>(),
            ["kept", "new"]
        );
    }

    fn padded_ledger(item: &str, total_bytes: usize) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(&Ledger {
            version: 1,
            source: "canopy".to_owned(),
            items: BTreeSet::from([item.to_owned()]),
        })
        .unwrap();
        assert!(bytes.len() <= total_bytes);
        bytes.resize(total_bytes, b' ');
        bytes
    }

    fn write_wrapper_ledger(sources: &Path, name: &str, bytes: impl AsRef<[u8]>) -> PathBuf {
        let dir = sources.join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(LEDGER), bytes).unwrap();
        dir
    }

    #[test]
    fn staging_ledger_accepts_up_to_cap_and_rejects_oversized_or_non_regular() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let exact_dir = write_wrapper_ledger(
            &sources,
            "exact",
            padded_ledger("skill:custom:app/exact", cap),
        );
        let over_dir = write_wrapper_ledger(
            &sources,
            "oversized",
            padded_ledger("skill:custom:app/over", cap + 1),
        );
        let missing_dir = sources.join("missing");
        fs::create_dir_all(&missing_dir).unwrap();
        let dir_ledger = sources.join("dir-ledger");
        fs::create_dir_all(dir_ledger.join(LEDGER)).unwrap();

        assert_eq!(read_ledger_bytes(&exact_dir).unwrap().len(), cap);
        assert_eq!(
            read_ledger_bytes(&over_dir).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            read_ledger_bytes(&missing_dir).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(read_ledger_bytes(&dir_ledger).is_err());

        assert_eq!(
            read_ledger(&exact_dir).unwrap().items,
            BTreeSet::from(["skill:custom:app/exact".to_owned()])
        );
        assert_eq!(
            read_ledger(&over_dir).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(read_ledger(&dir_ledger).is_err());
        assert!(read_ledger(&missing_dir).unwrap().items.is_empty());

        let ledgers = read_ledgers_in_home(tmp.path(), "canopy");
        assert_eq!(ledgers.len(), 1);
        assert_eq!(ledgers["skill:custom:app/exact"], "exact");
        assert!(!ledgers.contains_key("skill:custom:app/over"));
    }

    pub(in crate::import) fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let rel = path.strip_prefix(root).unwrap().to_owned();
                if let Ok(target) = fs::read_link(&path) {
                    out.insert(rel, Some(target.as_os_str().as_encoded_bytes().to_vec()));
                } else if entry.file_type().unwrap().is_dir() {
                    out.insert(rel, None);
                    visit(root, &path, out);
                } else {
                    out.insert(rel, Some(fs::read(&path).unwrap()));
                }
            }
        }

        let mut out = BTreeMap::new();
        visit(root, root, &mut out);
        out
    }

    fn ledger_with_serialized_len(items: &[&str], target_bytes: usize) -> Ledger {
        let mut ledger = Ledger {
            version: 1,
            source: "canopy".to_owned(),
            items: items.iter().map(|s| (*s).to_owned()).collect(),
        };
        let prefix = "skill:custom:app/pad-";
        ledger.items.insert(prefix.to_owned());
        let mut base_bytes = serde_json::to_vec_pretty(&ledger).unwrap();
        base_bytes.push(b'\n');
        assert!(base_bytes.len() <= target_bytes);
        let extra = target_bytes - base_bytes.len();
        ledger.items.remove(prefix);
        ledger
            .items
            .insert(format!("{prefix}{}", "a".repeat(extra)));
        let mut final_bytes = serde_json::to_vec_pretty(&ledger).unwrap();
        final_bytes.push(b'\n');
        assert_eq!(final_bytes.len(), target_bytes);
        ledger
    }

    fn stage_canopy(
        home: &Path,
        plugin: &str,
        skills: &[SkillInput],
        seed: Option<FileMap>,
    ) -> Result<Staged, String> {
        let seed = Owned(seed.unwrap_or_default());
        stage_skills(home, "canopy", plugin, "desc", skills, seed)
    }

    fn write_ledger(wrapper: &Path, ledger: &Ledger) -> io::Result<()> {
        let home = wrapper.ancestors().nth(3).unwrap();
        let name = wrapper.file_name().unwrap().to_str().unwrap();
        let dir = Dir::staging(home, false)?.directory(name, false)?;
        dir.replace_file(LEDGER, &serialize_ledger(ledger)?)
    }

    #[test]
    fn stage_skills_rejects_oversized_or_malformed_ledger_before_writes() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let existing = skill_dir(tmp.path(), "existing", &[("SKILL.md", "original")]);
        stage_canopy(tmp.path(), "wrap", &[input(existing, "existing")], None).unwrap();

        let wrapper = sources.join("wrap");
        let oversized = padded_ledger("skill:custom:app/existing", cap + 1);
        fs::write(wrapper.join(LEDGER), &oversized).unwrap();
        fs::write(wrapper.join(format!("{SCRATCH}keep")), b"untouched").unwrap();
        let before = snapshot_tree(&wrapper);

        let updated = skill_dir(tmp.path(), "existing-v2", &[("SKILL.md", "updated")]);
        let added = skill_dir(tmp.path(), "added", &[("SKILL.md", "added")]);
        let err = stage_canopy(
            tmp.path(),
            "wrap",
            &[input(updated, "existing"), input(added.clone(), "added")],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("reading the ledger") && err.contains("size limit"),
            "{err}"
        );
        assert_eq!(snapshot_tree(&wrapper), before);

        // A missing tree with a seed and an oversized ledger also fails before writes.
        let seeded_wrap = write_wrapper_ledger(&sources, "seeded", &oversized);
        let seeded_before = snapshot_tree(&seeded_wrap);
        let mut seed = FileMap::new();
        seed.insert(
            fleet_plugins::RelPath::new("skills/kept/SKILL.md").unwrap(),
            "kept".into(),
        );
        let err = stage_canopy(
            tmp.path(),
            "seeded",
            &[input(added.clone(), "added")],
            Some(seed),
        )
        .unwrap_err();
        assert!(err.contains("reading the ledger"), "{err}");
        assert_eq!(snapshot_tree(&seeded_wrap), seeded_before);

        // Malformed JSON in an existing ledger fails before touching disk.
        let malformed_wrap = write_wrapper_ledger(&sources, "malformed", b"{not-json");
        let malformed_before = snapshot_tree(&malformed_wrap);
        let err =
            stage_canopy(tmp.path(), "malformed", &[input(added, "added")], None).unwrap_err();
        assert!(err.contains("reading the ledger"), "{err}");
        assert_eq!(snapshot_tree(&malformed_wrap), malformed_before);
    }

    #[test]
    fn stage_skills_and_write_ledger_enforce_publish_size_cap() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let kept = skill_dir(tmp.path(), "kept", &[("SKILL.md", "kept")]);
        stage_canopy(tmp.path(), "wrap", &[input(kept.clone(), "kept")], None).unwrap();
        let wrapper = sources.join("wrap");

        // Writing a ledger right below the cap succeeds, and merging one more skill within cap succeeds.
        let near_cap = ledger_with_serialized_len(&["skill:custom:app/kept"], cap - 64);
        write_ledger(&wrapper, &near_cap).unwrap();
        let merged = skill_dir(tmp.path(), "fit", &[("SKILL.md", "fit")]);
        let staged = stage_canopy(tmp.path(), "wrap", &[input(merged, "fit")], None).unwrap();
        assert!(staged.results.iter().all(Result::is_ok));
        let after_merge = read_ledger(&wrapper).unwrap();
        assert!(after_merge.items.contains("skill:custom:app/kept"));
        assert!(after_merge.items.contains("skill:custom:app/fit"));

        // Writing a ledger at the exact cap succeeds and restaging an already-recorded item succeeds.
        let exact = ledger_with_serialized_len(&["skill:custom:app/kept"], cap);
        write_ledger(&wrapper, &exact).unwrap();
        let exact_bytes = fs::read(wrapper.join(LEDGER)).unwrap();
        assert_eq!(exact_bytes.len(), cap);
        let restaged = stage_canopy(tmp.path(), "wrap", &[input(kept, "kept")], None).unwrap();
        assert!(restaged.results[0].is_ok());
        assert_eq!(fs::read(wrapper.join(LEDGER)).unwrap(), exact_bytes);

        // Direct write_ledger 1 byte over the cap fails without modifying the existing ledger or leaving scratch.
        let over_by_one = ledger_with_serialized_len(&["skill:custom:app/kept"], cap + 1);
        assert_eq!(
            write_ledger(&wrapper, &over_by_one).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(fs::read(wrapper.join(LEDGER)).unwrap(), exact_bytes);
        assert!(!wrapper.join(format!("{SCRATCH}ledger")).exists());

        // Adding a new skill that pushes the merged ledger over the cap fails before any mutation.
        fs::write(wrapper.join(format!("{SCRATCH}keep")), b"untouched").unwrap();
        let before = snapshot_tree(&wrapper);
        let overflow = skill_dir(tmp.path(), "overflow", &[("SKILL.md", "overflow")]);
        let err =
            stage_canopy(tmp.path(), "wrap", &[input(overflow, "overflow")], None).unwrap_err();
        assert!(
            err.contains("writing the ledger") && err.contains("size limit"),
            "{err}"
        );
        assert_eq!(snapshot_tree(&wrapper), before);
    }

    #[test]
    fn stage_skills_stages_valid_sibling_when_unreadable_sibling_would_exceed_cap() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let kept = skill_dir(tmp.path(), "kept", &[("SKILL.md", "kept")]);
        stage_canopy(tmp.path(), "wrap", &[input(kept, "kept")], None).unwrap();
        let wrapper = sources.join("wrap");

        let near_cap = ledger_with_serialized_len(&["skill:custom:app/kept"], cap - 64);
        write_ledger(&wrapper, &near_cap).unwrap();

        let valid_fit = skill_dir(tmp.path(), "fit", &[("SKILL.md", "fit")]);
        let unreadable_missing = SkillInput {
            item: format!("skill:custom:app/{}", "x".repeat(120)),
            skill: "missing".to_owned(),
            dir: tmp.path().join("src/missing"),
        };
        let unreadable_empty = SkillInput {
            item: format!("skill:custom:app/{}", "y".repeat(120)),
            skill: "empty".to_owned(),
            dir: skill_dir(tmp.path(), "empty", &[("notes.md", "no skill")]),
        };

        let staged = stage_canopy(
            tmp.path(),
            "wrap",
            &[
                unreadable_missing.clone(),
                input(valid_fit, "fit"),
                unreadable_empty.clone(),
            ],
            None,
        )
        .unwrap();
        assert!(staged.results[0].is_err());
        assert!(staged.results[1].is_ok());
        assert!(
            staged.results[2]
                .as_ref()
                .unwrap_err()
                .contains("no SKILL.md")
        );
        assert!(staged.tree.join("skills/fit/SKILL.md").is_file());
        let ledger = read_ledger(&wrapper).unwrap();
        assert!(ledger.items.contains("skill:custom:app/kept"));
        assert!(ledger.items.contains("skill:custom:app/fit"));
        assert!(!ledger.items.contains(&unreadable_missing.item));
        assert!(!ledger.items.contains(&unreadable_empty.item));
        assert!(fs::read(wrapper.join(LEDGER)).unwrap().len() <= cap);
    }

    #[cfg(unix)]
    pub(in crate::import) fn create_dir_link(link: &Path, target: &Path) {
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    #[cfg(windows)]
    pub(in crate::import) fn create_dir_link(link: &Path, target: &Path) {
        let status = std::os::windows::process::CommandExt::creation_flags(
            std::process::Command::new("cmd.exe")
                .args(["/C", "mklink", "/J"])
                .arg(link)
                .arg(target)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null()),
            0x0800_0000,
        )
        .status()
        .unwrap();
        assert!(status.success());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn stage_skills_refuses_links_at_staging_ancestors_without_writes() {
        let tmp = staging_home();
        let skill = skill_dir(tmp.path(), "demo", &[("SKILL.md", "demo")]);
        for (idx, label) in ["imports", "source", "wrapper", "plugin"]
            .into_iter()
            .enumerate()
        {
            let home = tmp.path().join(format!("home-{label}"));
            let outside = tmp.path().join(format!("outside-{label}"));
            fs::create_dir_all(&outside).unwrap();
            let link = match idx {
                0 => {
                    fs::create_dir_all(&home).unwrap();
                    home.join(IMPORTS)
                }
                1 => {
                    fs::create_dir_all(home.join(IMPORTS)).unwrap();
                    source_dir(&home, "canopy")
                }
                2 => {
                    fs::create_dir_all(source_dir(&home, "canopy")).unwrap();
                    source_dir(&home, "canopy").join("wrap")
                }
                _ => {
                    let wrap = source_dir(&home, "canopy").join("wrap");
                    fs::create_dir_all(&wrap).unwrap();
                    wrap.join(TREE)
                }
            };
            create_dir_link(&link, &outside);
            let before = snapshot_tree(&outside);
            let err =
                stage_canopy(&home, "wrap", &[input(skill.clone(), "demo")], None).unwrap_err();
            assert!(
                err.contains("validating the staging path"),
                "{label}: {err}"
            );
            assert_eq!(snapshot_tree(&outside), before, "{label}");
        }
    }

    #[cfg(any(unix, windows))]
    fn assert_staging_err(home: &Path, level: StagingLevel, detail: &str) {
        assert_eq!(
            read_ledger_index_in_home(home, "canopy").staging_error,
            Some(StagingDirError {
                level,
                detail: detail.to_owned(),
            })
        );
    }

    #[cfg(any(unix, windows))]
    fn rejection(kind: WrapperRejectKind, detail: &str) -> WrapperRejection {
        WrapperRejection {
            kind,
            detail: detail.to_owned(),
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn staging_ledger_and_index_refuse_links_across_hierarchy() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        let ext_wrap = write_wrapper_ledger(
            &outside,
            "ext-wrap",
            padded_ledger("skill:custom:app/ext", 128),
        );
        let ext_ledger = ext_wrap.join(LEDGER);

        // Linked wrapper directory + stray regular file + non-regular ledger directory.
        let home_a = tmp.path().join("home-a");
        let src_a = source_dir(&home_a, "canopy");
        fs::create_dir_all(&src_a).unwrap();
        fs::write(src_a.join("stray.txt"), b"ignore").unwrap();
        let linked_wrap = src_a.join("canopy-mcp-linked");
        create_dir_link(&linked_wrap, &ext_wrap);
        fs::create_dir_all(src_a.join("canopy-mcp-dir-ledger").join(LEDGER)).unwrap();
        assert!(read_ledger_bytes(&linked_wrap).is_err() && read_ledger(&linked_wrap).is_err());
        assert!(read_ledgers_in_home(&home_a, "canopy").is_empty());
        let idx_a = read_ledger_index_in_home(&home_a, "canopy");
        assert!(idx_a.staging_error.is_none() && idx_a.items.is_empty());
        assert!(!idx_a.rejected.contains_key("stray.txt"));
        assert_eq!(
            idx_a.rejected["canopy-mcp-linked"],
            rejection(WrapperRejectKind::RefusedLink, DETAIL_LINK)
        );
        assert_eq!(
            idx_a.rejected["canopy-mcp-dir-ledger"],
            rejection(WrapperRejectKind::RefusedLink, DETAIL_NOT_REGULAR)
        );

        // Linked <home>/imports/canopy, linked <home>/imports, and regular file at source dir.
        let home_b = tmp.path().join("home-b");
        fs::create_dir_all(home_b.join(IMPORTS)).unwrap();
        create_dir_link(&source_dir(&home_b, "canopy"), &outside);
        assert!(read_ledgers_in_home(&home_b, "canopy").is_empty());
        assert_staging_err(&home_b, StagingLevel::Source, DETAIL_LINK);

        let home_c = tmp.path().join("home-c");
        let outside_imports = tmp.path().join("outside-imports");
        write_wrapper_ledger(
            &outside_imports.join("canopy"),
            "ext-wrap",
            padded_ledger("skill:custom:app/ext", 128),
        );
        fs::create_dir_all(&home_c).unwrap();
        create_dir_link(&home_c.join(IMPORTS), &outside_imports);
        assert!(read_ledgers_in_home(&home_c, "canopy").is_empty());
        assert_staging_err(&home_c, StagingLevel::Imports, DETAIL_LINK);

        let home_file = tmp.path().join("home-source-file");
        fs::create_dir_all(home_file.join(IMPORTS)).unwrap();
        fs::write(source_dir(&home_file, "canopy"), b"not-a-dir").unwrap();
        assert_staging_err(&home_file, StagingLevel::Source, DETAIL_NOT_DIR);

        // Platform-specific link checks at import.json and Unix statat ENOTDIR classification.
        #[cfg(unix)]
        {
            let outside_file = tmp.path().join("outside-file.txt");
            fs::write(&outside_file, b"plain").unwrap();
            let wrap_f = source_dir(&tmp.path().join("home-f"), "canopy").join("wrap-f");
            fs::create_dir_all(&wrap_f).unwrap();
            std::os::unix::fs::symlink(&ext_ledger, wrap_f.join(LEDGER)).unwrap();
            assert!(read_ledger_bytes(&wrap_f).is_err() && read_ledger(&wrap_f).is_err());
            assert!(read_ledgers_in_home(&tmp.path().join("home-f"), "canopy").is_empty());

            std::os::unix::fs::symlink(&outside_file, src_a.join("canopy-mcp-file-link")).unwrap();
            let source_fd = open_dir_no_follow(&src_a).unwrap();
            let not_dir = io::Error::from(io::ErrorKind::NotADirectory);
            for (name, want) in [
                (
                    "canopy-mcp-file-link",
                    UnixNonDirKind::RefusedLink(DETAIL_LINK.to_owned()),
                ),
                (
                    "canopy-mcp-linked",
                    UnixNonDirKind::RefusedLink(DETAIL_LINK.to_owned()),
                ),
                ("stray.txt", UnixNonDirKind::RegularFile),
                ("absent", UnixNonDirKind::Absent),
            ] {
                assert_eq!(classify_unix_not_a_dir(&source_fd, name), want);
            }
            assert_eq!(
                classify_staging_child_error(&source_fd, "canopy-mcp-file-link", &not_dir),
                DETAIL_LINK
            );
            assert_eq!(
                classify_staging_child_error(&source_fd, "stray.txt", &not_dir),
                DETAIL_NOT_DIR
            );
            assert_eq!(
                read_ledger_index_in_home(&home_a, "canopy").rejected["canopy-mcp-file-link"],
                rejection(WrapperRejectKind::RefusedLink, DETAIL_LINK)
            );

            let home_sl = tmp.path().join("home-source-file-link");
            fs::create_dir_all(home_sl.join(IMPORTS)).unwrap();
            std::os::unix::fs::symlink(&outside_file, source_dir(&home_sl, "canopy")).unwrap();
            assert_staging_err(&home_sl, StagingLevel::Source, DETAIL_LINK);
        }
        #[cfg(windows)]
        {
            let home_d = tmp.path().join("home-d");
            let wrap_d = source_dir(&home_d, "canopy").join("wrap-d");
            fs::create_dir_all(&wrap_d).unwrap();
            create_dir_link(&wrap_d.join(LEDGER), &ext_wrap);
            assert!(read_ledger_bytes(&wrap_d).is_err());
            assert!(read_ledgers_in_home(&home_d, "canopy").is_empty());

            let home_e = tmp.path().join("home-e");
            let wrap_e = source_dir(&home_e, "canopy").join("wrap-e");
            fs::create_dir_all(&wrap_e).unwrap();
            if std::os::windows::fs::symlink_file(&ext_ledger, wrap_e.join(LEDGER)).is_ok() {
                assert!(read_ledger_bytes(&wrap_e).is_err() && read_ledger(&wrap_e).is_err());
                assert!(read_ledgers_in_home(&home_e, "canopy").is_empty());
            }
        }
    }

    fn stage_canopy_limited(
        home: &Path,
        plugin: &str,
        skills: &[SkillInput],
        limits: FileMapLimits,
    ) -> Result<Staged, String> {
        let target = Owned(FileMap::new());
        stage_skills_with_limits(home, "canopy", plugin, "d", skills, target, limits)
    }

    #[test]
    fn stage_skills_enforces_aggregate_budget_and_streams_near_cap_preflight() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");

        let body_600 = "a".repeat(600);
        let body_200 = "b".repeat(200);
        let first = skill_dir(tmp.path(), "first", &[("SKILL.md", &body_600)]);
        let second = skill_dir(tmp.path(), "second", &[("SKILL.md", &body_600)]);
        let third = skill_dir(tmp.path(), "third", &[("SKILL.md", &body_200)]);

        let byte_limits = FileMapLimits {
            max_file_bytes: 1024,
            max_total_bytes: 1024,
            max_files: 16,
        };
        let staged = stage_canopy_limited(
            tmp.path(),
            "byte-wrap",
            &[
                input(first.clone(), "first"),
                input(second.clone(), "second"),
                input(third.clone(), "third"),
            ],
            byte_limits,
        )
        .unwrap();
        assert!(staged.results[0].is_ok());
        assert!(staged.results[1].is_err());
        assert!(staged.results[2].is_ok());
        let ledger = read_ledger(&sources.join("byte-wrap")).unwrap();
        assert!(ledger.items.contains("skill:custom:app/first"));
        assert!(!ledger.items.contains("skill:custom:app/second"));
        assert!(ledger.items.contains("skill:custom:app/third"));

        // Aggregate file count budget also bounds multi-skill batches.
        let two_files_a = skill_dir(tmp.path(), "fa", &[("SKILL.md", "a"), ("ref.md", "1")]);
        let two_files_b = skill_dir(tmp.path(), "fb", &[("SKILL.md", "b"), ("ref.md", "2")]);
        let one_file_c = skill_dir(tmp.path(), "fc", &[("SKILL.md", "c")]);
        let file_limits = FileMapLimits {
            max_file_bytes: 1024,
            max_total_bytes: 1024,
            max_files: 3,
        };
        let staged_files = stage_canopy_limited(
            tmp.path(),
            "file-wrap",
            &[
                input(two_files_a, "fa"),
                input(two_files_b, "fb"),
                input(one_file_c, "fc"),
            ],
            file_limits,
        )
        .unwrap();
        assert!(staged_files.results[0].is_ok());
        assert!(staged_files.results[1].is_err());
        assert!(staged_files.results[2].is_ok());

        // Near-cap preflight excludes an over-budget sibling with a long id so the
        // within-budget sibling still stages cleanly.
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();
        let kept = skill_dir(tmp.path(), "kept", &[("SKILL.md", "k")]);
        stage_canopy(tmp.path(), "near-cap", &[input(kept, "kept")], None).unwrap();
        let near_wrapper = sources.join("near-cap");
        let near_cap = ledger_with_serialized_len(&["skill:custom:app/kept"], cap - 64);
        write_ledger(&near_wrapper, &near_cap).unwrap();
        #[cfg(unix)]
        {
            let files = [("SKILL.md", body_600.as_str()), ("fail-open", "!")];
            let mut bad = input(skill_dir(tmp.path(), "bad", &files), "bad");
            bad.item.push_str(&"x".repeat(120));
            let pair = [bad, input(first.clone(), "first")];
            let limits = FileMapLimits {
                max_files: 2,
                max_total_bytes: 601,
                ..byte_limits
            };
            for name in ["empty", "near-cap"] {
                let staged = stage_canopy_limited(tmp.path(), name, &pair, limits).unwrap();
                assert!(staged.results[0].is_err());
                assert!(staged.results[1].is_ok());
                let ledger = read_ledger(&sources.join(name)).unwrap();
                assert!(!ledger.items.contains(&pair[0].item));
                assert!(ledger.items.contains(&pair[1].item));
            }
            write_ledger(&near_wrapper, &near_cap).unwrap();
        }
        let over_budget_long = SkillInput {
            item: format!("skill:custom:app/{}", "z".repeat(120)),
            skill: "second".to_owned(),
            dir: second,
        };
        let near_staged = stage_canopy_limited(
            tmp.path(),
            "near-cap",
            &[input(first, "first"), over_budget_long.clone()],
            byte_limits,
        )
        .unwrap();
        assert!(near_staged.results[0].is_ok());
        assert!(near_staged.results[1].is_err());
        let near_ledger = read_ledger(&near_wrapper).unwrap();
        assert!(near_ledger.items.contains("skill:custom:app/first"));
        assert!(!near_ledger.items.contains(&over_budget_long.item));

        // When a within-budget readable skill would push the ledger over the cap,
        // streaming preflight rejects before touching staging files.
        let exact = ledger_with_serialized_len(&["skill:custom:app/kept"], cap);
        write_ledger(&near_wrapper, &exact).unwrap();
        fs::write(near_wrapper.join(format!("{SCRATCH}keep")), b"untouched").unwrap();
        let before = snapshot_tree(&near_wrapper);
        let err = stage_canopy_limited(
            tmp.path(),
            "near-cap",
            &[input(third, "third")],
            byte_limits,
        )
        .unwrap_err();
        assert!(
            err.contains("writing the ledger") && err.contains("size limit"),
            "{err}"
        );
        assert_eq!(snapshot_tree(&near_wrapper), before);

        let src = tmp.path().join("src");
        if !src.join("FIRST").is_dir() {
            eprintln!("skipping skill name collision on a case-sensitive disk");
            return;
        }
        skill_dir(tmp.path(), "full", &[("SKILL.md", &"x".repeat(1024))]);
        let skills = [("demo", "first"), ("Demo", "third"), ("later", "full")]
            .map(|(name, dir)| input(src.join(dir), name));
        let staged = stage_canopy_limited(tmp.path(), "case", &skills, byte_limits).unwrap();
        for result in &staged.results[..2] {
            let message = result.as_ref().unwrap_err();
            assert!(message.contains("same name on this disk"));
            assert!(message.contains("`demo`") && message.contains("`Demo`"));
        }
        assert!(staged.results[2].is_ok());
        assert!(!staged.tree.join("skills/demo").exists());
        assert!(staged.tree.join("skills/later/SKILL.md").is_file());
        let ledger = read_ledger(&sources.join("case")).unwrap();
        assert_eq!(ledger.items, BTreeSet::from([skills[2].item.clone()]));
    }

    #[test]
    fn read_ledger_index_records_rejected_ledgers_and_ignores_missing_or_scratch() {
        let tmp = staging_home();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        write_wrapper_ledger(
            &sources,
            "canopy-mcp-exact",
            padded_ledger("mcp:exact/default", cap),
        );
        write_wrapper_ledger(
            &sources,
            "canopy-mcp-over",
            padded_ledger("mcp:over/default", cap + 1),
        );
        write_wrapper_ledger(&sources, "canopy-mcp-malformed", b"{not-json");
        let wrong_version = write_wrapper_ledger(
            &sources,
            "canopy-mcp-v2",
            r#"{"version":2,"source":"canopy","items":["mcp:v2/default"]}"#,
        );
        fs::create_dir_all(sources.join("canopy-mcp-missing")).unwrap();
        write_wrapper_ledger(&sources, &format!("{SCRATCH}leftover"), b"{not-json");

        let index = read_ledger_index_in_home(tmp.path(), "canopy");
        assert!(index.staging_error.is_none());
        assert_eq!(index.items.len(), 1);
        assert_eq!(index.items["mcp:exact/default"], "canopy-mcp-exact");
        assert!(!index.rejected.contains_key("canopy-mcp-exact"));
        assert!(!index.rejected.contains_key("canopy-mcp-missing"));
        assert!(!index.rejected.contains_key(&format!("{SCRATCH}leftover")));
        for (name, needle) in [
            ("canopy-mcp-over", "size limit"),
            (
                "canopy-mcp-malformed",
                "invalid staging ledger (syntax at line 1, column 2)",
            ),
            ("canopy-mcp-v2", DETAIL_UNSUPPORTED_LEDGER),
        ] {
            let entry = &index.rejected[name];
            assert_eq!(entry.kind, WrapperRejectKind::RejectedLedger);
            assert!(entry.detail.contains(needle), "{name}: {}", entry.detail);
        }

        // A wrong version or source also fails closed in stage_skills before writes.
        let before = snapshot_tree(&wrong_version);
        let skill = skill_dir(tmp.path(), "demo", &[("SKILL.md", "ok")]);
        let err =
            stage_canopy(tmp.path(), "canopy-mcp-v2", &[input(skill, "demo")], None).unwrap_err();
        assert!(err.contains(DETAIL_UNSUPPORTED_LEDGER), "{err}");
        assert_eq!(snapshot_tree(&wrong_version), before);
    }

    #[cfg(unix)]
    #[test]
    fn unix_verified_dir_path_matches_open_handle_and_keeps_parent_casing() {
        let tmp = tempfile::tempdir().unwrap();
        let dir_a = tmp.path().join("dir-a");
        let dir_b = tmp.path().join("dir-b");
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();
        let open_a = open_dir_no_follow(&dir_a).unwrap();
        assert_eq!(
            verified_dir_path(&dir_a, &open_a),
            Some(fs::canonicalize(&dir_a).unwrap())
        );
        assert_eq!(verified_dir_path(&dir_b, &open_a), None);

        // When <home>/imports exists and <source> is absent, keep the verified parent path.
        let home = tmp.path().join("home-parent");
        fs::create_dir_all(home.join(IMPORTS)).unwrap();
        let canon_imports = fs::canonicalize(home.join(IMPORTS)).unwrap();
        assert_eq!(
            read_ledger_index_in_home(&home, "canopy").staging_path,
            Some(canon_imports.join("canopy"))
        );

        // On case-insensitive volumes (such as default macOS APFS), keep on-disk `Imports` casing.
        let mixed = tmp.path().join("home-mixed");
        fs::create_dir_all(mixed.join("Imports")).unwrap();
        if mixed.join(IMPORTS).exists() {
            let expected_suffix = Path::new("Imports").join("canopy");
            assert!(
                read_ledger_index_in_home(&mixed, "canopy")
                    .staging_path
                    .is_some_and(|p| p.ends_with(&expected_suffix))
            );
            fs::create_dir_all(mixed.join("Imports").join("canopy")).unwrap();
            assert!(
                read_ledger_index_in_home(&mixed, "canopy")
                    .staging_path
                    .is_some_and(|p| p.ends_with(&expected_suffix))
            );
        }
    }
}
