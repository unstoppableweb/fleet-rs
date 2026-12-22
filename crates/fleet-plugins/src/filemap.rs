//! The in-memory plugin tree every other module works on.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use bytes::Bytes;

use crate::error::{FileMapError, PathError};
use crate::extension::{
    COMPONENT, ExtensionError, MANIFEST, MAX_MANIFEST, is_extension_file,
    strip_reserved_extension_paths,
};
use crate::path::RelPath;

/// A plugin as `relative path -> bytes`, sorted by path.
///
/// Cloning is cheap (`Bytes` is reference counted), which is what lets
/// projections copy untouched files without copying data.
pub type FileMap = BTreeMap<RelPath, Bytes>;

/// Size caps applied when a [`FileMap`] is read from disk or ingested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileMapLimits {
    /// Largest accepted single file.
    pub max_file_bytes: u64,
    /// Largest accepted sum of file sizes.
    pub max_total_bytes: u64,
    /// Largest accepted file count.
    pub max_files: usize,
}

impl Default for FileMapLimits {
    fn default() -> Self {
        Self {
            max_file_bytes: 16 * 1024 * 1024,
            max_total_bytes: 256 * 1024 * 1024,
            max_files: 50_000,
        }
    }
}

fn fold_windows_case(s: &str) -> String {
    s.chars()
        .map(|ch| {
            if u32::from(ch) > 0xFFFF {
                return ch;
            }
            match ch {
                '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => {
                    char::from_u32(u32::from(ch) + 8).unwrap_or(ch)
                }
                '\u{1FB3}' => '\u{1FBC}',
                '\u{1FC3}' => '\u{1FCC}',
                '\u{1FF3}' => '\u{1FFC}',
                _ => {
                    let mut up = ch.to_uppercase();
                    up.next()
                        .filter(|&c| u32::from(c) <= 0xFFFF && up.next().is_none())
                        .unwrap_or(ch)
                }
            }
        })
        .collect()
}

fn check_map_structure_for(
    files: &FileMap,
    limits: &FileMapLimits,
    windows: bool,
) -> Result<(), FileMapError> {
    if !windows {
        let mut seen = BTreeMap::new();
        let mut prefix = String::new();
        for path in files.keys() {
            let raw = path.as_str();
            if let Some(other) = seen.insert(raw.to_ascii_lowercase(), path) {
                return Err(FileMapError::CaseCollision(other.to_string(), raw.into()));
            }
            prefix.clear();
            prefix.push_str(raw);
            prefix.push('/');
            let bounds = (
                std::ops::Bound::Included(prefix.as_str()),
                std::ops::Bound::Unbounded,
            );
            if let Some((next, _)) = files.range::<str, _>(bounds).next()
                && next.as_str().starts_with(prefix.as_str())
            {
                return Err(FileMapError::CaseCollision(raw.into(), next.to_string()));
            }
        }
        return Ok(());
    }
    let cap = max_entries_for(limits);
    let mut total = files.len();
    let too_many = |count| FileMapError::TooManyEntries { count, limit: cap };
    if total > cap {
        return Err(too_many(total));
    }
    let mut seen: BTreeMap<String, (&RelPath, &str, bool)> = BTreeMap::new();
    for path in files.keys() {
        let raw = path.as_str();
        if raw
            .split('/')
            .any(fleet_core::file_uri::is_invalid_windows_component)
        {
            return Err(FileMapError::Path(PathError::ForbiddenCharacter(
                raw.into(),
            )));
        }
        let mut depth = 0usize;
        for (idx, _) in raw.match_indices('/') {
            depth += 1;
            if depth > MAX_WALK_DEPTH {
                return Err(FileMapError::MaxDepthExceeded {
                    depth,
                    limit: MAX_WALK_DEPTH,
                });
            }
            let prefix = &raw[..idx];
            let key = fold_windows_case(prefix);
            if let Some(&(other, other_prefix, is_dir)) = seen.get(&key) {
                if !is_dir || other_prefix != prefix {
                    return Err(FileMapError::CaseCollision(
                        other.to_string(),
                        path.to_string(),
                    ));
                }
            } else {
                total = total.saturating_add(1);
                if total > cap {
                    return Err(too_many(total));
                }
                seen.insert(key, (path, prefix, true));
            }
        }
        let key = fold_windows_case(raw);
        if let Some((other, _, _)) = seen.insert(key, (path, raw, false)) {
            return Err(FileMapError::CaseCollision(
                other.to_string(),
                path.to_string(),
            ));
        }
    }
    Ok(())
}

impl FileMapLimits {
    /// Checks `files` against the caps.
    pub fn check(&self, files: &FileMap) -> Result<(), FileMapError> {
        if files.len() > self.max_files {
            return Err(FileMapError::TooManyFiles {
                count: files.len(),
                limit: self.max_files,
            });
        }
        check_map_structure_for(files, self, cfg!(windows))?;
        let mut total: u64 = 0;
        for (path, bytes) in files {
            let size = bytes.len() as u64;
            if size > self.max_file_bytes {
                return Err(FileMapError::FileTooLarge {
                    path: path.to_string(),
                    size,
                    limit: self.max_file_bytes,
                });
            }
            total = total.saturating_add(size);
        }
        if total > self.max_total_bytes {
            return Err(FileMapError::PluginTooLarge {
                size: total,
                limit: self.max_total_bytes,
            });
        }
        Ok(())
    }
}

/// How [`read_dir`] walks a directory.
#[derive(Debug, Clone)]
pub struct ReadDirOptions {
    /// Size caps.
    pub limits: FileMapLimits,
    /// Entry names (files or directories, at any depth) that are skipped.
    pub exclude_names: Vec<String>,
}

impl Default for ReadDirOptions {
    fn default() -> Self {
        Self {
            limits: FileMapLimits::default(),
            exclude_names: vec![".git".into(), ".DS_Store".into(), "__pycache__".into()],
        }
    }
}

/// Reads every regular file under `root` into a [`FileMap`].
///
/// Symbolic links and special files are rejected, never followed. Empty
/// directories are dropped. File modes are not recorded (see the store docs for
/// how executability is derived).
pub fn read_dir(root: &Path, options: &ReadDirOptions) -> Result<FileMap, FileMapError> {
    let mut files = FileMap::new();
    let mut total: u64 = 0;
    walk_root(root, options, &mut files, &mut total, None)?;
    Ok(files)
}

/// Reads a catalog source, with separate refusal for the two extension files.
pub fn read_catalog_dir(root: &Path) -> Result<(FileMap, Option<ExtensionError>), FileMapError> {
    let mut files = FileMap::new();
    let mut total = 0;
    let mut problem = None;
    walk_root(
        root,
        &ReadDirOptions::default(),
        &mut files,
        &mut total,
        Some(&mut problem),
    )?;
    if problem.is_some() {
        strip_reserved_extension_paths(&mut files);
    }
    Ok((files, problem))
}

fn io_err(op: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> FileMapError {
    let path = path.to_path_buf();
    move |source| FileMapError::Io { op, path, source }
}

fn map_extension_error(component: bool, error: &FileMapError) -> ExtensionError {
    match error {
        FileMapError::FileTooLarge { .. } if component => ExtensionError::ComponentTooLarge,
        FileMapError::FileTooLarge { .. } => ExtensionError::ManifestTooLarge,
        FileMapError::PluginTooLarge { .. }
        | FileMapError::TooManyFiles { .. }
        | FileMapError::TooManyEntries { .. }
        | FileMapError::MaxDepthExceeded { .. } => ExtensionError::MemberOverBudget,
        FileMapError::NotRegular(_) | FileMapError::Path(_) => ExtensionError::UnsafePath,
        _ => ExtensionError::UnreadableMember,
    }
}

#[cfg(not(windows))]
fn walk_root(
    root: &Path,
    options: &ReadDirOptions,
    files: &mut FileMap,
    total: &mut u64,
    extension_problem: Option<&mut Option<ExtensionError>>,
) -> Result<(), FileMapError> {
    walk(root, "", options, files, total, extension_problem)
}

#[cfg(not(windows))]
fn walk(
    dir: &Path,
    prefix: &str,
    options: &ReadDirOptions,
    files: &mut FileMap,
    total: &mut u64,
    mut extension_problem: Option<&mut Option<ExtensionError>>,
) -> Result<(), FileMapError> {
    let mut entries = fs::read_dir(dir)
        .map_err(io_err("read directory", dir))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io_err("read directory", dir))?;
    extension_problem = extension_problem.filter(|_| {
        entries.iter().any(|entry| {
            entry.file_name() == MANIFEST && !entry.file_type().is_ok_and(|kind| kind.is_dir())
        })
    });
    // Give the ordinary plugin first use of the shared byte and file limits.
    entries.sort_by_key(|entry| {
        let name = entry.file_name();
        let deferred = extension_problem.is_some() && name.to_str().is_some_and(is_extension_file);
        (deferred, name)
    });
    for entry in entries {
        let path = entry.path();
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| FileMapError::NonUtf8Name(path.clone()))?;
        if options.exclude_names.contains(&name) {
            continue;
        }
        if let Some(problem) = extension_problem.as_deref_mut()
            && is_extension_file(&name)
        {
            if problem.is_none() {
                *problem =
                    read_extension_entry(&entry, &path, name, &options.limits, files, total).err();
            }
            continue;
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let file_type = entry.file_type().map_err(io_err("stat", &path))?;
        if file_type.is_dir() {
            walk(&path, &rel, options, files, total, None)?;
        } else if file_type.is_file() {
            read_file(&entry, &path, rel, &options.limits, files, total)?;
        } else {
            return Err(FileMapError::NotRegular(path));
        }
    }
    Ok(())
}

#[cfg(not(windows))]
fn read_extension_entry(
    entry: &fs::DirEntry,
    path: &Path,
    name: String,
    limits: &FileMapLimits,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), ExtensionError> {
    if !matches!(name.as_str(), MANIFEST | COMPONENT) {
        return Err(ExtensionError::UnsafePath);
    }
    let file_type = entry
        .file_type()
        .map_err(|_| ExtensionError::UnreadableMember)?;
    if !file_type.is_file() {
        return Err(ExtensionError::UnsafePath);
    }
    let component = name == COMPONENT;
    let mut limits = *limits;
    if !component {
        limits.max_file_bytes = limits.max_file_bytes.min(MAX_MANIFEST as u64);
    }
    read_file(entry, path, name, &limits, files, total)
        .map_err(|error| map_extension_error(component, &error))
}

#[cfg(not(windows))]
fn read_file(
    entry: &fs::DirEntry,
    path: &Path,
    rel: String,
    limits: &FileMapLimits,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), FileMapError> {
    let size = entry.metadata().map_err(io_err("stat", path))?.len();
    if size > limits.max_file_bytes {
        return Err(FileMapError::FileTooLarge {
            path: rel,
            size,
            limit: limits.max_file_bytes,
        });
    }
    if total.saturating_add(size) > limits.max_total_bytes {
        return Err(FileMapError::PluginTooLarge {
            size: total.saturating_add(size),
            limit: limits.max_total_bytes,
        });
    }
    if files.len() >= limits.max_files {
        return Err(FileMapError::TooManyFiles {
            count: files.len() + 1,
            limit: limits.max_files,
        });
    }
    // Cap the read and check the actual size.
    let cap = limits
        .max_file_bytes
        .min(limits.max_total_bytes.saturating_sub(*total));
    let bytes = read_capped(path, cap)?;
    let read = bytes.len() as u64;
    if read > limits.max_file_bytes {
        return Err(FileMapError::FileTooLarge {
            path: rel,
            size: read,
            limit: limits.max_file_bytes,
        });
    }
    let new_total = total.saturating_add(read);
    if new_total > limits.max_total_bytes {
        return Err(FileMapError::PluginTooLarge {
            size: new_total,
            limit: limits.max_total_bytes,
        });
    }
    files.insert(RelPath::new(rel)?, Bytes::from(bytes));
    *total = new_total;
    Ok(())
}

/// Reads at most `cap + 1` bytes of the regular file `path`, so a caller can
/// tell a file over `cap` from one at it without reading all of it.
///
/// The entry is opened without following a symlink (and without blocking on
/// a fifo), and its type is checked on the opened handle: an entry swapped
/// after it was listed can never make this read a special file or follow a
/// link.
#[cfg(unix)]
fn read_capped(path: &Path, cap: u64) -> Result<Vec<u8>, FileMapError> {
    use rustix::fs::{CWD, FileType, Mode, OFlags, fstat, openat};
    use std::io::Read as _;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let fd = openat(CWD, path, flags, Mode::empty()).map_err(|e| match e {
        rustix::io::Errno::LOOP | rustix::io::Errno::MLINK => {
            FileMapError::NotRegular(path.to_path_buf())
        }
        e => io_err("open", path)(e.into()),
    })?;
    let stat = fstat(&fd).map_err(|e| io_err("stat", path)(e.into()))?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(FileMapError::NotRegular(path.to_path_buf()));
    }
    let mut bytes = Vec::new();
    fs::File::from(fd)
        .take(cap.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(io_err("read", path))?;
    Ok(bytes)
}

#[cfg(windows)]
fn is_reparse_err(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::PermissionDenied
        && err
            .get_ref()
            .is_some_and(|src| src.to_string() == "reparse point")
}

#[cfg(windows)]
fn map_win_open(path: &Path, err: std::io::Error) -> FileMapError {
    if is_reparse_err(&err) || err.kind() == std::io::ErrorKind::IsADirectory {
        FileMapError::NotRegular(path.to_path_buf())
    } else {
        io_err("open", path)(err)
    }
}

/// Maximum directory nesting depth accepted when walking a plugin or skill tree.
pub const MAX_WALK_DEPTH: usize = 64;

/// Maximum directory entries inspected when walking a plugin or skill tree.
pub const MAX_WALK_ENTRIES: usize = 100_000;

#[cfg(windows)]
struct WinWalk<'a> {
    opts: &'a ReadDirOptions,
    files: &'a mut FileMap,
    total: &'a mut u64,
    entries: usize,
    max_entries: usize,
    max_depth: usize,
}

fn max_entries_for(limits: &FileMapLimits) -> usize {
    limits
        .max_files
        .saturating_mul(2)
        .clamp(256, MAX_WALK_ENTRIES)
}

#[cfg(windows)]
fn walk_root(
    root: &Path,
    options: &ReadDirOptions,
    files: &mut FileMap,
    total: &mut u64,
    extension_problem: Option<&mut Option<ExtensionError>>,
) -> Result<(), FileMapError> {
    let abs = std::path::absolute(root).map_err(io_err("open", root))?;
    let dir_handle = fleet_core::win_fs::open_dir_walk_no_follow(&abs).map_err(|err| {
        if is_reparse_err(&err) {
            FileMapError::NotRegular(root.to_path_buf())
        } else {
            io_err("read directory", root)(err)
        }
    })?;
    let mut walk = WinWalk {
        opts: options,
        files,
        total,
        entries: 0,
        max_entries: max_entries_for(&options.limits),
        max_depth: MAX_WALK_DEPTH,
    };
    walk_windows(&dir_handle, root, "", 0, &mut walk, extension_problem)?;
    check_map_structure_for(walk.files, &options.limits, true)?;
    Ok(())
}

#[cfg(windows)]
fn walk_windows(
    dir_h: &fs::File,
    dir: &Path,
    prefix: &str,
    depth: usize,
    walk: &mut WinWalk<'_>,
    mut extension_problem: Option<&mut Option<ExtensionError>>,
) -> Result<(), FileMapError> {
    use fleet_core::win_fs as w;

    let mut entries = Vec::new();
    let mut limit_err = None;
    w::visit_dir_entries(dir_h, |name, attrs| {
        walk.entries = walk.entries.saturating_add(1);
        if walk.entries > walk.max_entries {
            limit_err = Some(FileMapError::TooManyEntries {
                count: walk.entries,
                limit: walk.max_entries,
            });
            return false;
        }
        entries.push((name, attrs));
        true
    })
    .map_err(io_err("read directory", dir))?;
    if let Some(err) = limit_err {
        return Err(err);
    }
    extension_problem = extension_problem.filter(|_| {
        entries.iter().any(|(name, attrs)| {
            name == MANIFEST
                && ((attrs & w::FILE_ATTRIBUTE_DIRECTORY) == 0
                    || (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0)
        })
    });
    let defer = extension_problem.is_some();
    entries.sort_by(|(a, _), (b, _)| {
        let a_key = (defer && a.to_str().is_some_and(is_extension_file), a);
        let b_key = (defer && b.to_str().is_some_and(is_extension_file), b);
        a_key.cmp(&b_key)
    });
    for (os_name, attrs) in entries {
        let path = dir.join(&os_name);
        let Ok(name) = os_name.clone().into_string() else {
            return Err(FileMapError::NonUtf8Name(path));
        };
        if walk.opts.exclude_names.contains(&name) {
            continue;
        }
        if let Some(problem) = extension_problem.as_deref_mut()
            && is_extension_file(&name)
        {
            if problem.is_none() {
                *problem = read_win_extension_entry(
                    dir_h,
                    &os_name,
                    &path,
                    name,
                    &walk.opts.limits,
                    walk.files,
                    walk.total,
                )
                .err();
            }
            continue;
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let dir_hint = (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0
            && (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) == 0;
        let acc = if dir_hint {
            w::DIR_READ_ACCESS
        } else {
            w::FILE_GENERIC_READ
        };
        let child = w::open_child_no_follow(
            dir_h,
            &os_name,
            acc,
            w::SHARE_ALL,
            w::ChildDisposition::OpenExisting,
            w::ChildKind::Any,
        )
        .map_err(|err| map_win_open(&path, err))?;
        let id = w::file_identity(&child).map_err(io_err("stat", &path))?;
        if id.is_reparse_point() || (id.attributes & 0x0040) != 0 {
            return Err(FileMapError::NotRegular(path));
        }
        if id.is_dir() {
            if depth >= walk.max_depth {
                return Err(FileMapError::MaxDepthExceeded {
                    depth: depth + 1,
                    limit: walk.max_depth,
                });
            }
            let dir_child = if dir_hint {
                child
            } else {
                w::reopen_dir_handle_no_follow(&child, w::DIR_READ_ACCESS, w::SHARE_ALL)
                    .map_err(|err| map_win_open(&path, err))?
            };
            walk_windows(&dir_child, &path, &rel, depth + 1, walk, None)?;
        } else {
            read_win_handle(
                &child,
                id.size,
                &path,
                rel,
                &walk.opts.limits,
                walk.files,
                walk.total,
            )?;
        }
    }
    Ok(())
}

#[cfg(windows)]
fn read_win_extension_entry(
    dir_h: &fs::File,
    os_name: &std::ffi::OsStr,
    path: &Path,
    name: String,
    limits: &FileMapLimits,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), ExtensionError> {
    use fleet_core::win_fs as w;

    if !matches!(name.as_str(), MANIFEST | COMPONENT) {
        return Err(ExtensionError::UnsafePath);
    }
    let component = name == COMPONENT;
    let child = w::open_child_no_follow(
        dir_h,
        os_name,
        w::FILE_GENERIC_READ,
        w::SHARE_ALL,
        w::ChildDisposition::OpenExisting,
        w::ChildKind::Any,
    )
    .map_err(|err| map_extension_error(component, &map_win_open(path, err)))?;
    let id = w::file_identity(&child).map_err(|_| ExtensionError::UnreadableMember)?;
    if id.is_reparse_point() || id.is_dir() || (id.attributes & 0x0040) != 0 {
        return Err(ExtensionError::UnsafePath);
    }
    let mut limits = *limits;
    if !component {
        limits.max_file_bytes = limits.max_file_bytes.min(MAX_MANIFEST as u64);
    }
    read_win_handle(&child, id.size, path, name, &limits, files, total)
        .map_err(|error| map_extension_error(component, &error))
}

#[cfg(windows)]
fn read_handle_capped(file: &fs::File, path: &Path, cap: u64) -> Result<Vec<u8>, FileMapError> {
    use std::io::Read as _;

    let mut bytes = Vec::new();
    file.take(cap.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(io_err("read", path))?;
    Ok(bytes)
}

#[cfg(windows)]
fn read_win_handle(
    child: &fs::File,
    size: u64,
    path: &Path,
    rel: String,
    limits: &FileMapLimits,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), FileMapError> {
    let check_size = |sz: u64| {
        if sz > limits.max_file_bytes {
            Err(FileMapError::FileTooLarge {
                path: rel.clone(),
                size: sz,
                limit: limits.max_file_bytes,
            })
        } else if total.saturating_add(sz) > limits.max_total_bytes {
            Err(FileMapError::PluginTooLarge {
                size: total.saturating_add(sz),
                limit: limits.max_total_bytes,
            })
        } else {
            Ok(())
        }
    };
    check_size(size)?;
    if files.len() >= limits.max_files {
        return Err(FileMapError::TooManyFiles {
            count: files.len() + 1,
            limit: limits.max_files,
        });
    }
    let cap = limits
        .max_file_bytes
        .min(limits.max_total_bytes.saturating_sub(*total));
    let bytes = read_handle_capped(child, path, cap)?;
    let read = bytes.len() as u64;
    check_size(read)?;
    files.insert(RelPath::new(rel)?, Bytes::from(bytes));
    *total = total.saturating_add(read);
    Ok(())
}

#[cfg(all(windows, test))]
fn read_capped(path: &Path, cap: u64) -> Result<Vec<u8>, FileMapError> {
    use fleet_core::win_fs as w;

    let abs = std::path::absolute(path).map_err(io_err("open", path))?;
    let file = w::open_file_walk_no_follow(&abs, w::FILE_GENERIC_READ, w::SHARE_ALL)
        .map_err(|err| map_win_open(path, err))?;
    read_handle_capped(&file, path, cap)
}

#[cfg(not(any(unix, windows)))]
fn read_capped(path: &Path, _cap: u64) -> Result<Vec<u8>, FileMapError> {
    Err(io_err("open", path)(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "safe non-following file reads are not implemented on this platform",
    )))
}

/// Convenience accessors on [`FileMap`].
pub trait FileMapExt {
    /// The file as UTF-8 text; `None` when absent or not valid UTF-8.
    fn text(&self, path: &str) -> Option<&str>;
    /// Inserts UTF-8 text at a validated path.
    fn insert_text(&mut self, path: &str, text: impl Into<String>) -> Result<(), PathError>;
    /// Inserts bytes at a validated path.
    fn insert_bytes(&mut self, path: &str, bytes: Bytes) -> Result<(), PathError>;
    /// Sum of all file sizes.
    fn total_bytes(&self) -> u64;
    /// Files whose path is directly under `dir` (no deeper), in path order.
    fn direct_children<'a>(
        &'a self,
        dir: &'a str,
    ) -> Box<dyn Iterator<Item = (&'a RelPath, &'a Bytes)> + 'a>;
}

impl FileMapExt for FileMap {
    fn text(&self, path: &str) -> Option<&str> {
        std::str::from_utf8(self.get(path)?).ok()
    }

    fn insert_text(&mut self, path: &str, text: impl Into<String>) -> Result<(), PathError> {
        self.insert(RelPath::new(path)?, Bytes::from(text.into()));
        Ok(())
    }

    fn insert_bytes(&mut self, path: &str, bytes: Bytes) -> Result<(), PathError> {
        self.insert(RelPath::new(path)?, bytes);
        Ok(())
    }

    fn total_bytes(&self) -> u64 {
        self.values().map(|b| b.len() as u64).sum()
    }

    fn direct_children<'a>(
        &'a self,
        dir: &'a str,
    ) -> Box<dyn Iterator<Item = (&'a RelPath, &'a Bytes)> + 'a> {
        Box::new(self.iter().filter(move |(path, _)| {
            if dir.is_empty() {
                !path.as_str().contains('/')
            } else {
                path.as_str()
                    .strip_prefix(dir)
                    .and_then(|r| r.strip_prefix('/'))
                    .is_some_and(|r| !r.contains('/'))
            }
        }))
    }
}

/// The files at or below `dir` (`""` = all), in path order, with the path
/// relative to `dir`.
pub(crate) fn below<'a>(
    files: &'a FileMap,
    dir: &str,
) -> impl Iterator<Item = (&'a RelPath, &'a str, &'a Bytes)> + 'a {
    let prefix = if dir.is_empty() {
        String::new()
    } else {
        format!("{dir}/")
    };
    files.iter().filter_map(move |(path, bytes)| {
        path.as_str()
            .strip_prefix(prefix.as_str())
            .map(|rest| (path, rest, bytes))
    })
}

#[cfg(test)]
mod tests {
    use fleet_test_tempdir as tempfile;

    use super::*;

    fn write(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, body).unwrap();
    }

    #[test]
    fn reads_tree_and_skips_excluded() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.md", "A");
        write(dir.path(), "skills/x/SKILL.md", "S");
        write(dir.path(), ".git/config", "ignored");
        write(dir.path(), "skills/__pycache__/x.pyc", "ignored");
        fs::create_dir_all(dir.path().join("empty")).unwrap();
        let files = read_dir(dir.path(), &ReadDirOptions::default()).unwrap();
        assert_eq!(
            files.keys().map(RelPath::as_str).collect::<Vec<_>>(),
            ["a.md", "skills/x/SKILL.md"]
        );
        assert_eq!(files.text("a.md"), Some("A"));
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "real.md", "x");
        std::os::unix::fs::symlink("real.md", dir.path().join("link.md")).unwrap();
        let err = read_dir(dir.path(), &ReadDirOptions::default()).unwrap_err();
        assert!(matches!(err, FileMapError::NotRegular(_)), "{err}");
    }

    #[test]
    fn enforces_caps() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "big.bin", &"x".repeat(100));
        write(dir.path(), "b.bin", "y");
        let tiny_file = ReadDirOptions {
            limits: FileMapLimits {
                max_file_bytes: 50,
                ..FileMapLimits::default()
            },
            ..ReadDirOptions::default()
        };
        assert!(matches!(
            read_dir(dir.path(), &tiny_file),
            Err(FileMapError::FileTooLarge { .. })
        ));
        let tiny_total = ReadDirOptions {
            limits: FileMapLimits {
                max_total_bytes: 100,
                ..FileMapLimits::default()
            },
            ..ReadDirOptions::default()
        };
        assert!(matches!(
            read_dir(dir.path(), &tiny_total),
            Err(FileMapError::PluginTooLarge { .. })
        ));
        let few = ReadDirOptions {
            limits: FileMapLimits {
                max_files: 1,
                ..FileMapLimits::default()
            },
            ..ReadDirOptions::default()
        };
        assert!(matches!(
            read_dir(dir.path(), &few),
            Err(FileMapError::TooManyFiles { .. })
        ));
    }

    #[test]
    fn limits_check_rejects_case_collisions() {
        let lim = FileMapLimits::default();
        let map = |xs: &[&str]| {
            let mut m = FileMap::new();
            for p in xs {
                m.insert_text(p, "x").unwrap();
            }
            m
        };
        for (a, b) in [
            ("Skill.md", "skill.md"),
            ("caf\u{00e9}.md", "CAF\u{00c9}.md"),
            ("Dir/a.md", "dir/b.md"),
            ("Dir/a.md", "dir"),
            ("\u{1F80}.md", "\u{1F88}.md"),
            ("\u{1F87}.md", "\u{1F8F}.md"),
            ("\u{1F90}.md", "\u{1F98}.md"),
            ("\u{1F97}.md", "\u{1F9F}.md"),
            ("\u{1FA0}.md", "\u{1FA8}.md"),
            ("\u{1FA7}.md", "\u{1FAF}.md"),
            ("\u{1FB3}.md", "\u{1FBC}.md"),
            ("\u{1FC3}.md", "\u{1FCC}.md"),
            ("\u{1FF3}.md", "\u{1FFC}.md"),
        ] {
            assert!(
                matches!(
                    check_map_structure_for(&map(&[a, b]), &lim, true),
                    Err(FileMapError::CaseCollision(..))
                ),
                "{a} vs {b}"
            );
        }
        let ok_win = map(&[
            "Stra\u{00df}e.md",
            "STRASSE.md",
            "\u{10428}.md",
            "\u{10400}.md",
        ]);
        assert!(check_map_structure_for(&ok_win, &lim, true).is_ok());
        let ok_unix = map(&[
            "Docs/setup.md",
            "docs/usage.md",
            "a/b",
            "a/b-1",
            "a/b.txt",
            "a/b0",
            &format!("{}f.md", "u/".repeat(100)),
        ]);
        assert!(check_map_structure_for(&ok_unix, &lim, false).is_ok());
        for bad_pair in [
            &["Docs/setup.md", "Docs"][..],
            &["a/b", "a/b.txt", "a/b/c"][..],
            &["a/b", "a/b-1", "a/b/c"][..],
        ] {
            assert!(
                matches!(
                    check_map_structure_for(&map(bad_pair), &lim, false),
                    Err(FileMapError::CaseCollision(..))
                ),
                "{bad_pair:?}"
            );
        }
        assert!(RelPath::new("assets/aux.json").is_ok());
        assert!(
            check_map_structure_for(&map(&["assets/aux.json", "dir/file."]), &lim, false).is_ok()
        );
        for bad in [
            "CON/a.md",
            "assets/aux.json",
            "foo./bar.md",
            "dir/file.",
            "dir/a<b.md",
            "CONIN$/a.md",
            "com\u{00B2}/a.md",
            "foo /bar.md",
            "dir/file ",
            "dir/a\x01b.md",
        ] {
            assert!(
                matches!(
                    check_map_structure_for(&map(&[bad]), &lim, true),
                    Err(FileMapError::Path(PathError::ForbiddenCharacter(_)))
                ),
                "{bad}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn limits_check_matches_windows_depth_and_entry_caps() {
        let deep_ok = format!("{}f.md", "a/".repeat(MAX_WALK_DEPTH));
        let mut ok_map = FileMap::new();
        ok_map.insert_text(&deep_ok, "ok").unwrap();
        assert!(FileMapLimits::default().check(&ok_map).is_ok());

        let too_deep = format!("{}f.md", "a/".repeat(MAX_WALK_DEPTH + 1));
        let mut deep_map = FileMap::new();
        deep_map.insert_text(&too_deep, "no").unwrap();
        assert!(matches!(
            FileMapLimits::default().check(&deep_map),
            Err(FileMapError::MaxDepthExceeded {
                depth: 65,
                limit: 64
            })
        ));

        let mut wide_map = FileMap::new();
        for i in 0..130 {
            wide_map
                .insert_text(&format!("d{i:03}/s/f.md"), "x")
                .unwrap();
        }
        let mut limits = FileMapLimits {
            max_files: 130,
            ..FileMapLimits::default()
        };
        assert!(matches!(
            limits.check(&wide_map),
            Err(FileMapError::TooManyEntries {
                count: 261,
                limit: 260
            })
        ));
        limits.max_files = 1;
        assert!(matches!(
            limits.check(&wide_map),
            Err(FileMapError::TooManyFiles { .. })
        ));
    }

    #[test]
    fn limits_check_in_memory_maps() {
        let mut files = FileMap::new();
        files.insert_text("a", "12345").unwrap();
        let limits = FileMapLimits {
            max_file_bytes: 4,
            ..FileMapLimits::default()
        };
        assert!(limits.check(&files).is_err());
        assert!(FileMapLimits::default().check(&files).is_ok());
    }

    #[test]
    fn direct_children_and_below() {
        let mut files = FileMap::new();
        for p in [
            "commands/a.md",
            "commands/sub/b.md",
            "commands2/c.md",
            "top.md",
        ] {
            files.insert_text(p, "x").unwrap();
        }
        let direct: Vec<_> = files
            .direct_children("commands")
            .map(|(p, _)| p.as_str())
            .collect();
        assert_eq!(direct, ["commands/a.md"]);
        let top: Vec<_> = files.direct_children("").map(|(p, _)| p.as_str()).collect();
        assert_eq!(top, ["top.md"]);
        let rests: Vec<_> = below(&files, "commands").map(|(_, r, _)| r).collect();
        assert_eq!(rests, ["a.md", "sub/b.md"]);
    }

    /// Gate item 3: the bytes read are bounded by the cap, not by the size
    /// `stat` reported (a file can grow after it was listed).
    #[test]
    fn reads_are_capped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        fs::write(&path, "0123456789").unwrap();
        assert_eq!(read_capped(&path, 4).unwrap(), b"01234");
        assert_eq!(read_capped(&path, 64).unwrap(), b"0123456789");
    }

    /// N4: a source entry is opened without following a link and checked
    /// on the opened handle, so a swapped entry (a symlink, a fifo) is never
    /// followed or read.
    #[cfg(unix)]
    #[test]
    fn swapped_entries_are_never_followed_or_read() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::write(&target, "secret").unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(matches!(
            read_capped(&link, 64),
            Err(FileMapError::NotRegular(_))
        ));
        let fifo = dir.path().join("fifo");
        let made = std::process::Command::new("/usr/bin/mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success();
        assert!(made);
        // Opened without blocking, refused by the handle's type.
        assert!(matches!(
            read_capped(&fifo, 64),
            Err(FileMapError::NotRegular(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_ntfs_junction_is_rejected_by_read_dir() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        let make_junction = |junc: &Path, target: &Path| {
            let junc_str = fleet_core::file_uri::strip_verbatim(&junc.to_string_lossy());
            let target_str = fleet_core::file_uri::strip_verbatim(&target.to_string_lossy());
            let status = Command::new("cmd.exe")
                .args(["/C", "mklink", "/J", &junc_str, &target_str])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(0x0800_0000)
                .status()
                .unwrap();
            assert!(status.success(), "mklink /J failed: {status}");
        };

        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("outside.md"), "outside").unwrap();
        let junc = root.path().join("linked");
        make_junction(&junc, outside.path());

        let err = read_dir(root.path(), &ReadDirOptions::default()).unwrap_err();
        assert!(matches!(err, FileMapError::NotRegular(_)), "{err:?}");
        let err2 = read_dir(&junc, &ReadDirOptions::default()).unwrap_err();
        assert!(matches!(err2, FileMapError::NotRegular(_)), "{err2:?}");
        let err3 = read_capped(&junc.join("outside.md"), 64).unwrap_err();
        assert!(matches!(err3, FileMapError::NotRegular(_)), "{err3:?}");
        fs::remove_dir(&junc).unwrap();

        let catalog = tempfile::tempdir().unwrap();
        write(catalog.path(), "a.md", "A");
        let ext_junc = catalog.path().join(MANIFEST);
        make_junction(&ext_junc, outside.path());
        let (files, problem) = read_catalog_dir(catalog.path()).unwrap();
        assert_eq!(files.text("a.md"), Some("A"));
        assert!(matches!(problem, Some(ExtensionError::UnsafePath)));
        fs::remove_dir(&ext_junc).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_walk_uses_opened_directory_handle() {
        let root = tempfile::tempdir().unwrap();
        let orig = root.path().join("orig");
        let moved = root.path().join("moved");
        write(&orig, "inside.md", "original");

        let abs = std::path::absolute(&orig).unwrap();
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&abs).unwrap();
        fs::rename(&orig, &moved).unwrap();
        write(&orig, "other.md", "replacement");

        let opts = ReadDirOptions::default();
        let mut files = FileMap::new();
        let mut total = 0u64;
        let mut walk = WinWalk {
            opts: &opts,
            files: &mut files,
            total: &mut total,
            entries: 0,
            max_entries: max_entries_for(&opts.limits),
            max_depth: MAX_WALK_DEPTH,
        };
        walk_windows(&dir_h, &orig, "", 0, &mut walk, None).unwrap();
        assert_eq!(
            files.keys().map(RelPath::as_str).collect::<Vec<_>>(),
            ["inside.md"]
        );
        assert_eq!(files.text("inside.md"), Some("original"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_walk_enforces_entry_and_depth_budgets() {
        let deep = tempfile::tempdir().unwrap();
        let mut cur = deep.path().to_path_buf();
        for _ in 0..65 {
            cur = cur.join("a");
        }
        fs::create_dir_all(&cur).unwrap();
        assert!(matches!(
            read_dir(deep.path(), &ReadDirOptions::default()),
            Err(FileMapError::MaxDepthExceeded {
                depth: 65,
                limit: 64
            })
        ));

        let wide = tempfile::tempdir().unwrap();
        for i in 0..260 {
            fs::create_dir(wide.path().join(format!("d{i:03}"))).unwrap();
        }
        let few = ReadDirOptions {
            limits: FileMapLimits {
                max_files: 1,
                ..FileMapLimits::default()
            },
            ..ReadDirOptions::default()
        };
        assert!(matches!(
            read_dir(wide.path(), &few),
            Err(FileMapError::TooManyEntries {
                count: 257,
                limit: 256
            })
        ));

        let small = tempfile::tempdir().unwrap();
        for i in 0..10 {
            fs::create_dir(small.path().join(format!("e{i:02}"))).unwrap();
        }
        let abs = std::path::absolute(small.path()).unwrap();
        let dir_h = fleet_core::win_fs::open_dir_walk_no_follow(&abs).unwrap();
        let opts = ReadDirOptions::default();
        let mut files = FileMap::new();
        let mut total = 0u64;
        let mut walk = WinWalk {
            opts: &opts,
            files: &mut files,
            total: &mut total,
            entries: 0,
            max_entries: 4,
            max_depth: 2,
        };
        let err = walk_windows(&dir_h, small.path(), "", 0, &mut walk, None).unwrap_err();
        assert!(matches!(
            err,
            FileMapError::TooManyEntries { count: 5, limit: 4 }
        ));
        assert_eq!(walk.entries, 5);
    }

    #[cfg(windows)]
    #[test]
    fn windows_read_handle_enforces_byte_cap_on_growing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("growing.bin");
        fs::write(&path, "x".repeat(200)).unwrap();
        let abs = std::path::absolute(&path).unwrap();
        let file = fleet_core::win_fs::open_file_walk_no_follow(
            &abs,
            fleet_core::win_fs::FILE_GENERIC_READ,
            fleet_core::win_fs::SHARE_ALL,
        )
        .unwrap();
        let limits = FileMapLimits {
            max_file_bytes: 50,
            ..FileMapLimits::default()
        };
        let mut files = FileMap::new();
        let mut total = 0u64;
        let err = read_win_handle(
            &file,
            0,
            &path,
            "growing.bin".to_owned(),
            &limits,
            &mut files,
            &mut total,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            FileMapError::FileTooLarge {
                size: 51,
                limit: 50,
                ..
            }
        ));
    }
}
