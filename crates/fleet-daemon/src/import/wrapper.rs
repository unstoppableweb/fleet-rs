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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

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
/// Prefix of scratch directories, removed on the next staging.
const SCRATCH: &str = ".tmp-";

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

fn read_regular_file_bounded(file: fs::File, max_bytes: u64) -> io::Result<Vec<u8>> {
    use std::io::Read as _;

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger is not a regular file",
        ));
    }
    if meta.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger exceeds size limit",
        ));
    }
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= max_bytes) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger exceeds size limit",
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

#[cfg(unix)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<String>> {
    use rustix::fs::{Dir, FileType};

    let mut names = Vec::new();
    for entry in Dir::read_from(dir).map_err(io::Error::from)? {
        let entry = entry.map_err(io::Error::from)?;
        if !matches!(
            entry.file_type(),
            FileType::Directory | FileType::Symlink | FileType::Unknown
        ) {
            continue;
        }
        if let Ok(name) = entry.file_name().to_str()
            && name != "."
            && name != ".."
        {
            names.push(name.to_owned());
        }
    }
    Ok(names)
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
    if id.is_dir() || id.is_reparse_point() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger is not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(windows)]
fn list_child_dir_names(dir: &fs::File) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    fleet_core::win_fs::visit_dir_entries(dir, |name, attrs| {
        let is_dir_or_reparse = (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0
            || (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        if is_dir_or_reparse
            && let Some(text) = name.to_str()
            && text != "."
            && text != ".."
        {
            names.push(text.to_owned());
        }
        true
    })?;
    Ok(names)
}

#[cfg(any(unix, windows))]
fn read_ledger_in_open_dir(wrapper: &fs::File) -> io::Result<Vec<u8>> {
    let file = open_child_file_no_follow(wrapper, LEDGER)?;
    read_regular_file_bounded(file, MAX_LEDGER_BYTES)
}

#[cfg(any(test, not(any(unix, windows))))]
fn read_ledger_bytes(wrapper: &Path) -> io::Result<Vec<u8>> {
    #[cfg(any(unix, windows))]
    {
        let dir = open_dir_no_follow(wrapper)?;
        read_ledger_in_open_dir(&dir)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let dir_meta = fs::symlink_metadata(wrapper)?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staging wrapper is not a directory",
            ));
        }
        let path = wrapper.join(LEDGER);
        if fs::symlink_metadata(&path)?.file_type().is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "staging ledger is a symbolic link",
            ));
        }
        read_regular_file_bounded(fs::File::open(&path)?, MAX_LEDGER_BYTES)
    }
}

fn is_single_normal_component(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(_)), None)
    ) && !name.contains(['/', '\\', '\0'])
}

#[cfg(any(unix, windows))]
fn open_optional_child_dir_no_follow(dir: &fs::File, name: &str) -> io::Result<Option<fs::File>> {
    match open_child_dir_no_follow(dir, name) {
        Ok(child) => Ok(Some(child)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Walks `<home>/imports/<source>/<plugin>` without following links or reparse
/// points and returns the opened wrapper directory when it already exists.
#[cfg(any(unix, windows))]
fn open_existing_wrapper_no_follow(
    home: &Path,
    source: &str,
    plugin: &str,
) -> io::Result<Option<fs::File>> {
    if !is_single_normal_component(source) || !is_single_normal_component(plugin) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid staging path component",
        ));
    }
    let home_dir = match open_dir_no_follow(home) {
        Ok(dir) => dir,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(imports_dir) = open_optional_child_dir_no_follow(&home_dir, IMPORTS)? else {
        return Ok(None);
    };
    let Some(source_dir) = open_optional_child_dir_no_follow(&imports_dir, source)? else {
        return Ok(None);
    };
    let Some(wrapper_dir) = open_optional_child_dir_no_follow(&source_dir, plugin)? else {
        return Ok(None);
    };
    let _ = open_optional_child_dir_no_follow(&wrapper_dir, TREE)?;
    Ok(Some(wrapper_dir))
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
    /// `item id -> wrapper plugin` from every valid, bounded staging ledger.
    pub(super) items: HashMap<String, String>,
    /// Wrapper directories whose staging ledger (`import.json`) was rejected
    /// (`wrapper plugin -> reason`).
    pub(super) rejected: BTreeMap<String, String>,
    /// Set when the staging hierarchy could not be opened safely (excluding
    /// `NotFound`).
    pub(super) staging_error: Option<String>,
}

#[cfg(any(unix, windows))]
fn read_ledger_index_in_open_dir(source_dir: &fs::File, source: &str) -> LedgerIndex {
    let mut out = LedgerIndex::default();
    let plugins = match list_child_dir_names(source_dir) {
        Ok(plugins) => plugins,
        Err(e) => {
            out.staging_error = Some(e.to_string());
            return out;
        }
    };
    for plugin in plugins {
        if plugin.starts_with(SCRATCH) {
            continue;
        }
        let wrapper = match open_child_dir_no_follow(source_dir, &plugin) {
            Ok(wrapper) => wrapper,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                continue;
            }
            Err(e) => {
                out.rejected.insert(plugin, e.to_string());
                continue;
            }
        };
        let bytes = match read_ledger_in_open_dir(&wrapper) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                out.rejected.insert(plugin, e.to_string());
                continue;
            }
        };
        match serde_json::from_slice::<Ledger>(&bytes) {
            Ok(ledger) if ledger.version == 1 && ledger.source == source => {
                for item in ledger.items {
                    out.items.insert(item, plugin.clone());
                }
            }
            Ok(_) => {
                out.rejected.insert(
                    plugin,
                    "unsupported staging ledger version or source".to_owned(),
                );
            }
            Err(e) => {
                out.rejected
                    .insert(plugin, format!("invalid staging ledger: {e}"));
            }
        }
    }
    out
}

/// Ownership and rejected-ledger state for every ledger under
/// `<home>/imports/<source>`.
#[must_use]
pub(super) fn read_ledger_index_in_home(home: &Path, source: &str) -> LedgerIndex {
    #[cfg(any(unix, windows))]
    {
        let home_dir = match open_dir_no_follow(home) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return LedgerIndex::default(),
            Err(e) => {
                return LedgerIndex {
                    staging_error: Some(e.to_string()),
                    ..LedgerIndex::default()
                };
            }
        };
        let imports_dir = match open_child_dir_no_follow(&home_dir, IMPORTS) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return LedgerIndex::default(),
            Err(e) => {
                return LedgerIndex {
                    staging_error: Some(e.to_string()),
                    ..LedgerIndex::default()
                };
            }
        };
        let source_dir = match open_child_dir_no_follow(&imports_dir, source) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return LedgerIndex::default(),
            Err(e) => {
                return LedgerIndex {
                    staging_error: Some(e.to_string()),
                    ..LedgerIndex::default()
                };
            }
        };
        read_ledger_index_in_open_dir(&source_dir, source)
    }
    #[cfg(not(any(unix, windows)))]
    {
        read_ledger_index(&source_dir(home, source), source)
    }
}

#[cfg(not(any(unix, windows)))]
fn read_ledger_index(source_dir: &Path, source: &str) -> LedgerIndex {
    let mut out = LedgerIndex::default();
    let meta = match fs::symlink_metadata(source_dir) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return out,
        Err(e) => {
            out.staging_error = Some(e.to_string());
            return out;
        }
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        out.staging_error = Some("staging path component is not a directory".to_owned());
        return out;
    }
    let entries = match fs::read_dir(source_dir) {
        Ok(entries) => entries,
        Err(e) => {
            out.staging_error = Some(e.to_string());
            return out;
        }
    };
    for entry in entries.filter_map(Result::ok) {
        let Some(plugin) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if plugin.starts_with(SCRATCH) {
            continue;
        }
        let bytes = match read_ledger_bytes(&entry.path()) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => {
                out.rejected.insert(plugin, e.to_string());
                continue;
            }
        };
        match serde_json::from_slice::<Ledger>(&bytes) {
            Ok(ledger) if ledger.version == 1 && ledger.source == source => {
                for item in ledger.items {
                    out.items.insert(item, plugin.clone());
                }
            }
            Ok(_) => {
                out.rejected.insert(
                    plugin,
                    "unsupported staging ledger version or source".to_owned(),
                );
            }
            Err(e) => {
                out.rejected
                    .insert(plugin, format!("invalid staging ledger: {e}"));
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
/// `seed` is the catalog's copy of the plugin, used only when the tree is gone.
pub(super) fn stage_skills(
    home: &Path,
    source: &str,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    seed: Option<FileMap>,
) -> Result<Staged, String> {
    stage_skills_with_limits(
        home,
        source,
        plugin,
        description,
        skills,
        seed,
        FileMapLimits::default(),
    )
}

fn stage_skills_with_limits(
    home: &Path,
    source: &str,
    plugin: &str,
    description: &str,
    skills: &[SkillInput],
    seed: Option<FileMap>,
    limits: FileMapLimits,
) -> Result<Staged, String> {
    #[cfg(any(unix, windows))]
    let mut ledger = {
        let existing = open_existing_wrapper_no_follow(home, source, plugin)
            .map_err(io_text("validating the staging path"))?;
        read_ledger_from_open_wrapper(existing.as_ref()).map_err(io_text("reading the ledger"))?
    };
    #[cfg(not(any(unix, windows)))]
    let mut ledger = {
        let exists = validate_existing_wrapper_no_follow(home, source, plugin)
            .map_err(io_text("validating the staging path"))?;
        if exists {
            read_ledger(&source_dir(home, source).join(plugin))
                .map_err(io_text("reading the ledger"))?
        } else {
            empty_ledger()
        }
    };

    // Fast path: when adding every requested item stays within the ledger cap,
    // any subset of readable skills also fits, so we skip the preflight read
    // pass and stream each skill straight to staging one at a time.
    let mut all_projected = ledger.clone();
    for skill in skills {
        all_projected.items.insert(skill.item.clone());
    }
    let preflight = if serialize_ledger(&all_projected).is_ok() {
        None
    } else {
        serialize_ledger(&ledger).map_err(io_text("writing the ledger"))?;
        let mut projected = ledger.clone();
        let mut budget = SkillBudget::new(limits);
        let mut checked = Vec::with_capacity(skills.len());
        for skill in skills {
            match read_skill(skill, &budget.options()) {
                Ok(files) => {
                    budget.consume(&files);
                    drop(files);
                    if projected.items.insert(skill.item.clone()) {
                        serialize_ledger(&projected).map_err(io_text("writing the ledger"))?;
                    }
                    checked.push(Ok(()));
                }
                Err(message) => checked.push(Err(message)),
            }
        }
        serialize_ledger(&projected).map_err(io_text("writing the ledger"))?;
        Some(checked)
    };

    let wrapper = source_dir(home, source).join(plugin);
    let tree = wrapper.join(TREE);
    fs::create_dir_all(&wrapper).map_err(io_text("creating the wrapper directory"))?;
    sweep_scratch(&wrapper);
    if let Some(files) = seed
        && !tree.is_dir()
    {
        write_tree(&wrapper, &tree, &files).map_err(io_text("restoring the plugin"))?;
    }
    write_manifest(&tree, plugin, description).map_err(io_text("writing the manifest"))?;

    let mut budget = SkillBudget::new(limits);
    let mut results = Vec::with_capacity(skills.len());
    for (idx, skill) in skills.iter().enumerate() {
        let outcome = match preflight.as_ref().and_then(|list| list.get(idx)) {
            Some(Err(message)) => Err(message.clone()),
            _ => match read_skill(skill, &budget.options()) {
                Ok(files) => {
                    let written = write_skill(&wrapper, &tree, &skill.skill, &files);
                    if written.is_ok() {
                        budget.consume(&files);
                    }
                    drop(files);
                    written
                }
                Err(message) => Err(message),
            },
        };
        if outcome.is_ok() {
            ledger.items.insert(skill.item.clone());
        }
        results.push(outcome);
    }
    write_ledger(&wrapper, &ledger).map_err(io_text("writing the ledger"))?;
    Ok(Staged { tree, results })
}

fn io_text(what: &'static str) -> impl FnOnce(io::Error) -> String {
    move |e| format!("{what}: {} ({})", e.kind(), e)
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

fn write_manifest(tree: &Path, plugin: &str, description: &str) -> io::Result<()> {
    let dir = tree.join(".claude-plugin");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("plugin.json"), manifest_json(plugin, description))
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

/// Writes one validated skill directory into `tree/skills/<skill>`, replacing it.
fn write_skill(wrapper: &Path, tree: &Path, skill: &str, files: &FileMap) -> Result<(), String> {
    let scratch = wrapper.join(format!("{SCRATCH}{}", uuid::Uuid::now_v7()));
    let result = (|| {
        for (rel, bytes) in files {
            let target = scratch.join(rel.as_str());
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&target, bytes)?;
        }
        let dest = tree.join("skills").join(skill);
        fs::create_dir_all(tree.join("skills"))?;
        remove_if_present(&dest)?;
        fs::rename(&scratch, &dest)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&scratch);
    }
    result.map_err(io_text("copying the skill"))
}

/// Writes `files` as the tree at `tree`, replacing what is there, through a
/// scratch directory beside it.
fn write_tree(wrapper: &Path, tree: &Path, files: &FileMap) -> io::Result<()> {
    let scratch = wrapper.join(format!("{SCRATCH}{}", uuid::Uuid::now_v7()));
    let built = (|| {
        fs::create_dir_all(&scratch)?;
        for (rel, bytes) in files {
            let target = scratch.join(rel.as_str());
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&target, bytes)?;
        }
        remove_if_present(tree)?;
        fs::rename(&scratch, tree)
    })();
    if built.is_err() {
        let _ = fs::remove_dir_all(&scratch);
    }
    built
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Removes scratch directories a crashed staging left behind.
fn sweep_scratch(wrapper: &Path) {
    for entry in fs::read_dir(wrapper)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
    {
        if entry.file_name().to_string_lossy().starts_with(SCRATCH) {
            let _ = fs::remove_dir_all(entry.path()).or_else(|_| fs::remove_file(entry.path()));
        }
    }
}

fn empty_ledger() -> Ledger {
    Ledger {
        version: 1,
        source: "canopy".to_owned(),
        items: BTreeSet::new(),
    }
}

fn parse_ledger(bytes: &[u8]) -> io::Result<Ledger> {
    let mut ledger = serde_json::from_slice::<Ledger>(bytes).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid staging ledger: {e}"),
        )
    })?;
    ledger.version = 1;
    "canopy".clone_into(&mut ledger.source);
    Ok(ledger)
}

#[cfg(any(unix, windows))]
fn read_ledger_from_open_wrapper(wrapper: Option<&fs::File>) -> io::Result<Ledger> {
    let Some(dir) = wrapper else {
        return Ok(empty_ledger());
    };
    match read_ledger_in_open_dir(dir) {
        Ok(bytes) => parse_ledger(&bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(empty_ledger()),
        Err(e) => Err(e),
    }
}

#[cfg(any(test, not(any(unix, windows))))]
fn read_ledger(wrapper: &Path) -> io::Result<Ledger> {
    match read_ledger_bytes(wrapper) {
        Ok(bytes) => parse_ledger(&bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(empty_ledger()),
        Err(e) => Err(e),
    }
}

fn serialize_ledger(ledger: &Ledger) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(ledger).map_err(io::Error::other)?;
    bytes.push(b'\n');
    if !u64::try_from(bytes.len()).is_ok_and(|n| n <= MAX_LEDGER_BYTES) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging ledger exceeds size limit",
        ));
    }
    Ok(bytes)
}

fn write_ledger(wrapper: &Path, ledger: &Ledger) -> io::Result<()> {
    let bytes = serialize_ledger(ledger)?;
    let scratch = wrapper.join(format!("{SCRATCH}ledger"));
    let result = (|| {
        fs::write(&scratch, &bytes)?;
        fs::rename(&scratch, wrapper.join(LEDGER))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&scratch);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn skills_accumulate_in_one_tree_and_restaging_is_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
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
            None,
        )
        .unwrap();
        assert!(first.results[0].is_ok());
        let second = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(b, "b"), input(a, "a")],
            None,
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
        let tmp = tempfile::tempdir().unwrap();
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
            ],
            None,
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
        let ledgers = read_ledgers(&sources);
        assert!(
            ledgers.contains_key("skill:custom:app/good")
                && !ledgers.contains_key("skill:custom:app/empty")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_in_a_skill_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = skill_dir(tmp.path(), "linked", &[("SKILL.md", "ok")]);
        std::os::unix::fs::symlink("/etc/hosts", dir.join("hosts")).unwrap();
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(dir, "linked")],
            None,
        )
        .unwrap();
        assert!(staged.results[0].is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_skill_folder_that_is_a_symbolic_link_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let real = skill_dir(tmp.path(), "real", &[("SKILL.md", "ok")]);
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "d",
            &[input(link, "link")],
            None,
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
        let tmp = tempfile::tempdir().unwrap();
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
            Some(seed),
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

    #[test]
    fn staging_ledger_accepts_up_to_cap_and_rejects_oversized_or_non_regular() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let exact_dir = sources.join("exact");
        fs::create_dir_all(&exact_dir).unwrap();
        fs::write(
            exact_dir.join(LEDGER),
            padded_ledger("skill:custom:app/exact", cap),
        )
        .unwrap();

        let over_dir = sources.join("oversized");
        fs::create_dir_all(&over_dir).unwrap();
        fs::write(
            over_dir.join(LEDGER),
            padded_ledger("skill:custom:app/over", cap + 1),
        )
        .unwrap();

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

    fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let rel = path.strip_prefix(root).unwrap().to_owned();
                if entry.file_type().unwrap().is_dir() {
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

    #[test]
    fn stage_skills_rejects_oversized_or_malformed_ledger_before_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let existing = skill_dir(tmp.path(), "existing", &[("SKILL.md", "original")]);
        stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "initial-desc",
            &[input(existing, "existing")],
            None,
        )
        .unwrap();

        let wrapper = sources.join("wrap");
        let oversized = padded_ledger("skill:custom:app/existing", cap + 1);
        fs::write(wrapper.join(LEDGER), &oversized).unwrap();
        fs::write(wrapper.join(format!("{SCRATCH}keep")), b"untouched").unwrap();
        let before = snapshot_tree(&wrapper);

        let updated = skill_dir(tmp.path(), "existing-v2", &[("SKILL.md", "updated")]);
        let added = skill_dir(tmp.path(), "added", &[("SKILL.md", "added")]);
        let err = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "new-desc",
            &[input(updated, "existing"), input(added.clone(), "added")],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("reading the ledger"),
            "unexpected error: {err}"
        );
        assert!(err.contains("size limit"), "unexpected error: {err}");
        assert_eq!(snapshot_tree(&wrapper), before);

        // A missing tree with a seed and an oversized ledger also fails before writes.
        let seeded_wrap = sources.join("seeded");
        fs::create_dir_all(&seeded_wrap).unwrap();
        fs::write(seeded_wrap.join(LEDGER), &oversized).unwrap();
        let seeded_before = snapshot_tree(&seeded_wrap);
        let mut seed = FileMap::new();
        seed.insert(
            fleet_plugins::RelPath::new("skills/kept/SKILL.md").unwrap(),
            "kept".into(),
        );
        let err = stage_skills(
            tmp.path(),
            "canopy",
            "seeded",
            "desc",
            &[input(added.clone(), "added")],
            Some(seed),
        )
        .unwrap_err();
        assert!(
            err.contains("reading the ledger"),
            "unexpected error: {err}"
        );
        assert_eq!(snapshot_tree(&seeded_wrap), seeded_before);

        // Malformed JSON in an existing ledger fails before touching disk.
        let malformed_wrap = sources.join("malformed");
        fs::create_dir_all(&malformed_wrap).unwrap();
        fs::write(malformed_wrap.join(LEDGER), b"{not-json").unwrap();
        let malformed_before = snapshot_tree(&malformed_wrap);
        let err = stage_skills(
            tmp.path(),
            "canopy",
            "malformed",
            "desc",
            &[input(added, "added")],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("reading the ledger"),
            "unexpected error: {err}"
        );
        assert_eq!(snapshot_tree(&malformed_wrap), malformed_before);
    }

    #[test]
    fn stage_skills_and_write_ledger_enforce_publish_size_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let kept = skill_dir(tmp.path(), "kept", &[("SKILL.md", "kept")]);
        stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "initial-desc",
            &[input(kept.clone(), "kept")],
            None,
        )
        .unwrap();
        let wrapper = sources.join("wrap");

        // Writing a ledger right below the cap succeeds, and merging one more skill within cap succeeds.
        let near_cap = ledger_with_serialized_len(&["skill:custom:app/kept"], cap - 64);
        write_ledger(&wrapper, &near_cap).unwrap();
        let merged = skill_dir(tmp.path(), "fit", &[("SKILL.md", "fit")]);
        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "merged-desc",
            &[input(merged, "fit")],
            None,
        )
        .unwrap();
        assert!(staged.results.iter().all(Result::is_ok));
        let after_merge = read_ledger(&wrapper).unwrap();
        assert!(after_merge.items.contains("skill:custom:app/kept"));
        assert!(after_merge.items.contains("skill:custom:app/fit"));

        // Writing a ledger at the exact cap succeeds and restaging an already-recorded item succeeds.
        let exact = ledger_with_serialized_len(&["skill:custom:app/kept"], cap);
        write_ledger(&wrapper, &exact).unwrap();
        let exact_bytes = fs::read(wrapper.join(LEDGER)).unwrap();
        assert_eq!(exact_bytes.len(), cap);
        let restaged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "exact-desc",
            &[input(kept, "kept")],
            None,
        )
        .unwrap();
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
        let err = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "overflow-desc",
            &[input(overflow, "overflow")],
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("writing the ledger"),
            "unexpected error: {err}"
        );
        assert!(err.contains("size limit"), "unexpected error: {err}");
        assert_eq!(snapshot_tree(&wrapper), before);
    }

    #[test]
    fn stage_skills_stages_valid_sibling_when_unreadable_sibling_would_exceed_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let kept = skill_dir(tmp.path(), "kept", &[("SKILL.md", "kept")]);
        stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "initial-desc",
            &[input(kept, "kept")],
            None,
        )
        .unwrap();
        let wrapper = sources.join("wrap");

        // Leave enough room for the readable sibling, but not for the unreadable sibling's long id.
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

        let staged = stage_skills(
            tmp.path(),
            "canopy",
            "wrap",
            "merged-desc",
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
    #[test]
    fn stage_skills_refuses_symlink_at_staging_ancestors_without_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let skill = skill_dir(tmp.path(), "demo", &[("SKILL.md", "demo")]);

        // Symlink at <home>/imports.
        let home_a = tmp.path().join("home-a");
        let outside_a = tmp.path().join("outside-a");
        fs::create_dir_all(&home_a).unwrap();
        fs::create_dir_all(&outside_a).unwrap();
        std::os::unix::fs::symlink(&outside_a, home_a.join(IMPORTS)).unwrap();
        let before_a = snapshot_tree(&outside_a);
        let err = stage_skills(
            &home_a,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_a), before_a);

        // Symlink at <home>/imports/canopy.
        let home_b = tmp.path().join("home-b");
        let outside_b = tmp.path().join("outside-b");
        fs::create_dir_all(home_b.join(IMPORTS)).unwrap();
        fs::create_dir_all(&outside_b).unwrap();
        std::os::unix::fs::symlink(&outside_b, source_dir(&home_b, "canopy")).unwrap();
        let before_b = snapshot_tree(&outside_b);
        let err = stage_skills(
            &home_b,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_b), before_b);

        // Symlink at <home>/imports/canopy/wrap.
        let home_c = tmp.path().join("home-c");
        let outside_c = tmp.path().join("outside-c");
        fs::create_dir_all(source_dir(&home_c, "canopy")).unwrap();
        fs::create_dir_all(&outside_c).unwrap();
        std::os::unix::fs::symlink(&outside_c, source_dir(&home_c, "canopy").join("wrap")).unwrap();
        let before_c = snapshot_tree(&outside_c);
        let err = stage_skills(
            &home_c,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_c), before_c);

        // Symlink at <home>/imports/canopy/wrap/plugin.
        let home_d = tmp.path().join("home-d");
        let outside_d = tmp.path().join("outside-d");
        let wrap_d = source_dir(&home_d, "canopy").join("wrap");
        fs::create_dir_all(&wrap_d).unwrap();
        fs::create_dir_all(&outside_d).unwrap();
        std::os::unix::fs::symlink(&outside_d, wrap_d.join(TREE)).unwrap();
        let before_d = snapshot_tree(&outside_d);
        let err = stage_skills(
            &home_d,
            "canopy",
            "wrap",
            "d",
            &[input(skill, "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_d), before_d);
    }

    #[cfg(unix)]
    #[test]
    fn staging_ledger_refuses_symlinks_across_staging_hierarchy() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir_all(outside.join("ext-wrap")).unwrap();
        let ext_ledger = outside.join("ext-wrap").join(LEDGER);
        fs::write(&ext_ledger, padded_ledger("skill:custom:app/ext", 128)).unwrap();

        // File symlink at import.json inside a real wrapper directory.
        let home_a = tmp.path().join("home-a");
        let wrap_a = source_dir(&home_a, "canopy").join("wrap-a");
        fs::create_dir_all(&wrap_a).unwrap();
        std::os::unix::fs::symlink(&ext_ledger, wrap_a.join(LEDGER)).unwrap();
        assert!(read_ledger_bytes(&wrap_a).is_err());
        assert!(read_ledger(&wrap_a).is_err());
        assert!(read_ledgers_in_home(&home_a, "canopy").is_empty());

        // Directory symlink at the wrapper plugin directory.
        let home_b = tmp.path().join("home-b");
        let src_b = source_dir(&home_b, "canopy");
        fs::create_dir_all(&src_b).unwrap();
        std::os::unix::fs::symlink(outside.join("ext-wrap"), src_b.join("linked")).unwrap();
        assert!(read_ledger_bytes(&src_b.join("linked")).is_err());
        assert!(read_ledgers_in_home(&home_b, "canopy").is_empty());

        // Directory symlink at <home>/imports/canopy.
        let home_c = tmp.path().join("home-c");
        fs::create_dir_all(home_c.join(IMPORTS)).unwrap();
        std::os::unix::fs::symlink(&outside, source_dir(&home_c, "canopy")).unwrap();
        assert!(read_ledgers_in_home(&home_c, "canopy").is_empty());

        // Directory symlink at <home>/imports.
        let home_d = tmp.path().join("home-d");
        let outside_imports = tmp.path().join("outside-imports");
        fs::create_dir_all(outside_imports.join("canopy").join("ext-wrap")).unwrap();
        fs::write(
            outside_imports.join("canopy").join("ext-wrap").join(LEDGER),
            padded_ledger("skill:custom:app/ext", 128),
        )
        .unwrap();
        fs::create_dir_all(&home_d).unwrap();
        std::os::unix::fs::symlink(&outside_imports, home_d.join(IMPORTS)).unwrap();
        assert!(read_ledgers_in_home(&home_d, "canopy").is_empty());
    }

    #[cfg(windows)]
    fn create_junction(link: &Path, target: &Path) {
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

    #[cfg(windows)]
    #[test]
    fn staging_ledger_refuses_junctions_and_reparse_points() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir_all(outside.join("ext-wrap")).unwrap();
        let ext_ledger = outside.join("ext-wrap").join(LEDGER);
        fs::write(&ext_ledger, padded_ledger("skill:custom:app/ext", 128)).unwrap();

        // Junction at the wrapper plugin directory.
        let home_a = tmp.path().join("home-a");
        let src_a = source_dir(&home_a, "canopy");
        fs::create_dir_all(&src_a).unwrap();
        let linked_wrap = src_a.join("linked");
        create_junction(&linked_wrap, &outside.join("ext-wrap"));
        assert!(read_ledger_bytes(&linked_wrap).is_err());
        assert!(read_ledger(&linked_wrap).is_err());
        assert!(read_ledgers_in_home(&home_a, "canopy").is_empty());

        // Junction at <home>/imports/canopy.
        let home_b = tmp.path().join("home-b");
        fs::create_dir_all(home_b.join(IMPORTS)).unwrap();
        create_junction(&source_dir(&home_b, "canopy"), &outside);
        assert!(read_ledgers_in_home(&home_b, "canopy").is_empty());

        // Junction at <home>/imports.
        let home_c = tmp.path().join("home-c");
        let outside_imports = tmp.path().join("outside-imports");
        fs::create_dir_all(outside_imports.join("canopy").join("ext-wrap")).unwrap();
        fs::write(
            outside_imports.join("canopy").join("ext-wrap").join(LEDGER),
            padded_ledger("skill:custom:app/ext", 128),
        )
        .unwrap();
        fs::create_dir_all(&home_c).unwrap();
        create_junction(&home_c.join(IMPORTS), &outside_imports);
        assert!(read_ledgers_in_home(&home_c, "canopy").is_empty());

        // Junction at import.json inside a real wrapper directory.
        let home_d = tmp.path().join("home-d");
        let wrap_d = source_dir(&home_d, "canopy").join("wrap-d");
        fs::create_dir_all(&wrap_d).unwrap();
        create_junction(&wrap_d.join(LEDGER), &outside.join("ext-wrap"));
        assert!(read_ledger_bytes(&wrap_d).is_err());
        assert!(read_ledgers_in_home(&home_d, "canopy").is_empty());

        // File symlink at import.json when symlink creation is permitted.
        let home_e = tmp.path().join("home-e");
        let wrap_e = source_dir(&home_e, "canopy").join("wrap-e");
        fs::create_dir_all(&wrap_e).unwrap();
        if std::os::windows::fs::symlink_file(&ext_ledger, wrap_e.join(LEDGER)).is_ok() {
            assert!(read_ledger_bytes(&wrap_e).is_err());
            assert!(read_ledger(&wrap_e).is_err());
            assert!(read_ledgers_in_home(&home_e, "canopy").is_empty());
        }
    }

    #[cfg(windows)]
    #[test]
    fn stage_skills_refuses_junction_at_staging_ancestors_without_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let skill = skill_dir(tmp.path(), "demo", &[("SKILL.md", "demo")]);

        // Junction at <home>/imports.
        let home_a = tmp.path().join("home-a");
        let outside_a = tmp.path().join("outside-a");
        fs::create_dir_all(&home_a).unwrap();
        fs::create_dir_all(&outside_a).unwrap();
        create_junction(&home_a.join(IMPORTS), &outside_a);
        let before_a = snapshot_tree(&outside_a);
        let err = stage_skills(
            &home_a,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_a), before_a);

        // Junction at <home>/imports/canopy.
        let home_b = tmp.path().join("home-b");
        let outside_b = tmp.path().join("outside-b");
        fs::create_dir_all(home_b.join(IMPORTS)).unwrap();
        fs::create_dir_all(&outside_b).unwrap();
        create_junction(&source_dir(&home_b, "canopy"), &outside_b);
        let before_b = snapshot_tree(&outside_b);
        let err = stage_skills(
            &home_b,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_b), before_b);

        // Junction at <home>/imports/canopy/wrap.
        let home_c = tmp.path().join("home-c");
        let outside_c = tmp.path().join("outside-c");
        fs::create_dir_all(source_dir(&home_c, "canopy")).unwrap();
        fs::create_dir_all(&outside_c).unwrap();
        create_junction(&source_dir(&home_c, "canopy").join("wrap"), &outside_c);
        let before_c = snapshot_tree(&outside_c);
        let err = stage_skills(
            &home_c,
            "canopy",
            "wrap",
            "d",
            &[input(skill.clone(), "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_c), before_c);

        // Junction at <home>/imports/canopy/wrap/plugin.
        let home_d = tmp.path().join("home-d");
        let outside_d = tmp.path().join("outside-d");
        let wrap_d = source_dir(&home_d, "canopy").join("wrap");
        fs::create_dir_all(&wrap_d).unwrap();
        fs::create_dir_all(&outside_d).unwrap();
        create_junction(&wrap_d.join(TREE), &outside_d);
        let before_d = snapshot_tree(&outside_d);
        let err = stage_skills(
            &home_d,
            "canopy",
            "wrap",
            "d",
            &[input(skill, "demo")],
            None,
        )
        .unwrap_err();
        assert!(err.contains("validating the staging path"), "{err}");
        assert_eq!(snapshot_tree(&outside_d), before_d);
    }

    #[test]
    fn stage_skills_enforces_aggregate_budget_and_streams_near_cap_preflight() {
        let tmp = tempfile::tempdir().unwrap();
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
        let staged = stage_skills_with_limits(
            tmp.path(),
            "canopy",
            "byte-wrap",
            "d",
            &[
                input(first.clone(), "first"),
                input(second.clone(), "second"),
                input(third.clone(), "third"),
            ],
            None,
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
        let staged_files = stage_skills_with_limits(
            tmp.path(),
            "canopy",
            "file-wrap",
            "d",
            &[
                input(two_files_a, "fa"),
                input(two_files_b, "fb"),
                input(one_file_c, "fc"),
            ],
            None,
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
        stage_skills(
            tmp.path(),
            "canopy",
            "near-cap",
            "initial",
            &[input(kept, "kept")],
            None,
        )
        .unwrap();
        let near_wrapper = sources.join("near-cap");
        let near_cap = ledger_with_serialized_len(&["skill:custom:app/kept"], cap - 64);
        write_ledger(&near_wrapper, &near_cap).unwrap();
        let over_budget_long = SkillInput {
            item: format!("skill:custom:app/{}", "z".repeat(120)),
            skill: "second".to_owned(),
            dir: second,
        };
        let near_staged = stage_skills_with_limits(
            tmp.path(),
            "canopy",
            "near-cap",
            "updated",
            &[input(first, "first"), over_budget_long.clone()],
            None,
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
        let err = stage_skills_with_limits(
            tmp.path(),
            "canopy",
            "near-cap",
            "overflow",
            &[input(third, "third")],
            None,
            byte_limits,
        )
        .unwrap_err();
        assert!(err.contains("writing the ledger"), "{err}");
        assert!(err.contains("size limit"), "{err}");
        assert_eq!(snapshot_tree(&near_wrapper), before);
    }

    #[test]
    fn read_ledger_index_records_rejected_ledgers_and_ignores_missing_or_scratch() {
        let tmp = tempfile::tempdir().unwrap();
        let sources = source_dir(tmp.path(), "canopy");
        let cap = usize::try_from(MAX_LEDGER_BYTES).unwrap();

        let exact = sources.join("canopy-mcp-exact");
        fs::create_dir_all(&exact).unwrap();
        fs::write(exact.join(LEDGER), padded_ledger("mcp:exact/default", cap)).unwrap();

        let over = sources.join("canopy-mcp-over");
        fs::create_dir_all(&over).unwrap();
        fs::write(
            over.join(LEDGER),
            padded_ledger("mcp:over/default", cap + 1),
        )
        .unwrap();

        let malformed = sources.join("canopy-mcp-malformed");
        fs::create_dir_all(&malformed).unwrap();
        fs::write(malformed.join(LEDGER), b"{not-json").unwrap();

        let wrong_version = sources.join("canopy-mcp-v2");
        fs::create_dir_all(&wrong_version).unwrap();
        fs::write(
            wrong_version.join(LEDGER),
            r#"{"version":2,"source":"canopy","items":["mcp:v2/default"]}"#,
        )
        .unwrap();

        let missing = sources.join("canopy-mcp-missing");
        fs::create_dir_all(&missing).unwrap();

        let scratch = sources.join(format!("{SCRATCH}leftover"));
        fs::create_dir_all(&scratch).unwrap();
        fs::write(scratch.join(LEDGER), b"{not-json").unwrap();

        let index = read_ledger_index_in_home(tmp.path(), "canopy");
        assert!(index.staging_error.is_none());
        assert_eq!(index.items.len(), 1);
        assert_eq!(index.items["mcp:exact/default"], "canopy-mcp-exact");
        assert!(!index.rejected.contains_key("canopy-mcp-exact"));
        assert!(!index.rejected.contains_key("canopy-mcp-missing"));
        assert!(!index.rejected.contains_key(&format!("{SCRATCH}leftover")));
        assert!(index.rejected["canopy-mcp-over"].contains("size limit"));
        assert!(index.rejected["canopy-mcp-malformed"].contains("invalid staging ledger"));
        assert!(index.rejected["canopy-mcp-v2"].contains("unsupported staging ledger"));
    }
}
