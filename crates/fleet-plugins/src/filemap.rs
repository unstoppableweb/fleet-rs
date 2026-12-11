//! The in-memory plugin tree every other module works on.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use bytes::Bytes;

use crate::error::{FileMapError, PathError};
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

impl FileMapLimits {
    /// Checks `files` against the caps.
    pub fn check(&self, files: &FileMap) -> Result<(), FileMapError> {
        let mut seen: std::collections::BTreeMap<String, &RelPath> =
            std::collections::BTreeMap::new();
        for path in files.keys() {
            if let Some(other) = seen.insert(path.as_str().to_ascii_lowercase(), path) {
                return Err(FileMapError::CaseCollision(
                    other.to_string(),
                    path.to_string(),
                ));
            }
        }
        if files.len() > self.max_files {
            return Err(FileMapError::TooManyFiles {
                count: files.len(),
                limit: self.max_files,
            });
        }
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
    #[cfg(windows)]
    {
        let abs = std::path::absolute(root).map_err(io_err("open", root))?;
        let dir_handle = fleet_core::win_fs::open_dir_walk_no_follow(&abs).map_err(|e| {
            if e.kind() == std::io::ErrorKind::PermissionDenied {
                FileMapError::NotRegular(root.to_path_buf())
            } else {
                io_err("read directory", root)(e)
            }
        })?;
        walk_windows(&dir_handle, root, "", options, &mut files, &mut total)?;
    }
    #[cfg(not(windows))]
    walk(root, "", options, &mut files, &mut total)?;
    Ok(files)
}

fn io_err(op: &'static str, path: &Path) -> impl FnOnce(std::io::Error) -> FileMapError {
    let path = path.to_path_buf();
    move |source| FileMapError::Io { op, path, source }
}

#[cfg(not(windows))]
fn walk(
    dir: &Path,
    prefix: &str,
    options: &ReadDirOptions,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), FileMapError> {
    let mut entries = fs::read_dir(dir)
        .map_err(io_err("read directory", dir))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io_err("read directory", dir))?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let path = entry.path();
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| FileMapError::NonUtf8Name(path.clone()))?;
        if options.exclude_names.contains(&name) {
            continue;
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let file_type = entry.file_type().map_err(io_err("stat", &path))?;
        if file_type.is_dir() {
            walk(&path, &rel, options, files, total)?;
        } else if file_type.is_file() {
            let size = entry.metadata().map_err(io_err("stat", &path))?.len();
            if size > options.limits.max_file_bytes {
                return Err(FileMapError::FileTooLarge {
                    path: rel,
                    size,
                    limit: options.limits.max_file_bytes,
                });
            }
            if total.saturating_add(size) > options.limits.max_total_bytes {
                return Err(FileMapError::PluginTooLarge {
                    size: total.saturating_add(size),
                    limit: options.limits.max_total_bytes,
                });
            }
            if files.len() >= options.limits.max_files {
                return Err(FileMapError::TooManyFiles {
                    count: files.len() + 1,
                    limit: options.limits.max_files,
                });
            }
            // The size `stat` reported can be stale (the file can grow): the
            // read itself is capped, and the caps apply to what was read.
            let cap = options
                .limits
                .max_file_bytes
                .min(options.limits.max_total_bytes.saturating_sub(*total));
            let bytes = read_capped(&path, cap)?;
            let read = bytes.len() as u64;
            if read > options.limits.max_file_bytes {
                return Err(FileMapError::FileTooLarge {
                    path: rel,
                    size: read,
                    limit: options.limits.max_file_bytes,
                });
            }
            *total = total.saturating_add(read);
            if *total > options.limits.max_total_bytes {
                return Err(FileMapError::PluginTooLarge {
                    size: *total,
                    limit: options.limits.max_total_bytes,
                });
            }
            files.insert(RelPath::new(rel)?, Bytes::from(bytes));
        } else {
            return Err(FileMapError::NotRegular(path));
        }
    }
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
fn walk_windows(
    dir_handle: &fs::File,
    dir: &Path,
    prefix: &str,
    options: &ReadDirOptions,
    files: &mut FileMap,
    total: &mut u64,
) -> Result<(), FileMapError> {
    use fleet_core::win_fs as wfs;
    use std::io::Read as _;
    let fd = wfs::handle_final_path(dir_handle).map_err(io_err("read directory", dir))?;
    let mut entries = fs::read_dir(&fd)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(io_err("read directory", dir))?;
    entries.sort_by_key(fs::DirEntry::file_name);
    let lim = options.limits;
    for entry in entries {
        let os_name = entry.file_name();
        let path = dir.join(&os_name);
        let Ok(name) = os_name.clone().into_string() else {
            return Err(FileMapError::NonUtf8Name(path));
        };
        if options.exclude_names.contains(&name) {
            continue;
        }
        let rel = if prefix.is_empty() {
            name
        } else {
            format!("{prefix}/{name}")
        };
        let acc = wfs::FILE_GENERIC_READ | wfs::FILE_TRAVERSE;
        let child =
            wfs::open_child_no_follow(dir_handle, &os_name, acc, wfs::SHARE_ALL, wfs::FILE_OPEN, 0)
                .map_err(|e| map_win_open(&path, e))?;
        let id = wfs::file_identity(&child).map_err(io_err("stat", &path))?;
        if id.is_reparse_point() {
            return Err(FileMapError::NotRegular(path));
        }
        if id.is_dir() {
            walk_windows(&child, &path, &rel, options, files, total)?;
            continue;
        }
        if files.len() >= lim.max_files {
            return Err(FileMapError::TooManyFiles {
                count: files.len() + 1,
                limit: lim.max_files,
            });
        }
        check_win_size(&rel, id.size, *total, lim)?;
        let cap = lim
            .max_file_bytes
            .min(lim.max_total_bytes.saturating_sub(*total));
        let mut bytes = Vec::new();
        child
            .take(cap.saturating_add(1))
            .read_to_end(&mut bytes)
            .map_err(io_err("read", &path))?;
        let read = bytes.len() as u64;
        check_win_size(&rel, read, *total, lim)?;
        *total = total.saturating_add(read);
        files.insert(RelPath::new(rel)?, Bytes::from(bytes));
    }
    Ok(())
}

#[cfg(windows)]
fn map_win_open(path: &Path, e: std::io::Error) -> FileMapError {
    use std::io::ErrorKind::{IsADirectory, PermissionDenied};
    if matches!(e.kind(), PermissionDenied | IsADirectory) {
        FileMapError::NotRegular(path.to_path_buf())
    } else {
        io_err("open", path)(e)
    }
}

#[cfg(windows)]
fn check_win_size(
    rel: &str,
    size: u64,
    total: u64,
    lim: FileMapLimits,
) -> Result<(), FileMapError> {
    if size > lim.max_file_bytes {
        Err(FileMapError::FileTooLarge {
            path: rel.into(),
            size,
            limit: lim.max_file_bytes,
        })
    } else if total.saturating_add(size) > lim.max_total_bytes {
        Err(FileMapError::PluginTooLarge {
            size: total.saturating_add(size),
            limit: lim.max_total_bytes,
        })
    } else {
        Ok(())
    }
}

#[cfg(all(windows, test))]
fn read_capped(path: &Path, cap: u64) -> Result<Vec<u8>, FileMapError> {
    use fleet_core::win_fs as wfs;
    use std::io::Read as _;
    let abs = std::path::absolute(path).map_err(io_err("open", path))?;
    let f = wfs::open_file_walk_no_follow(&abs, wfs::FILE_GENERIC_READ, wfs::SHARE_ALL)
        .map_err(|e| map_win_open(path, e))?;
    let mut bytes = Vec::new();
    f.take(cap.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(io_err("read", path))?;
    Ok(bytes)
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
        let mut files = FileMap::new();
        files.insert_text("Skill.md", "a").unwrap();
        files.insert_text("skill.md", "b").unwrap();
        assert!(matches!(
            FileMapLimits::default().check(&files),
            Err(FileMapError::CaseCollision(..))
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
        let (root, outside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        fs::write(outside.path().join("secret.md"), "outside").unwrap();
        let junc = root.path().join("linked");
        tempfile::create_ntfs_junction(&junc, outside.path()).unwrap();
        let err = read_dir(root.path(), &ReadDirOptions::default()).unwrap_err();
        assert!(matches!(err, FileMapError::NotRegular(_)), "{err:?}");
        let err2 = read_dir(&junc, &ReadDirOptions::default()).unwrap_err();
        assert!(matches!(err2, FileMapError::NotRegular(_)), "{err2:?}");
        fs::remove_dir(&junc).unwrap();
    }
}
