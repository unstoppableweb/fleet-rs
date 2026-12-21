//! Bounded, tolerant reading of Canopy's JSON files.
//!
//! Canopy rewrites its own files and keeps fields it does not know, so the
//! reader ignores unknown fields and checks the `version` it understands
//! before looking at anything else. A file that is missing is normal; a file
//! that is too large, unreadable, malformed or of another version becomes a
//! note that names it, never a failed scan.

use std::fmt;
use std::fs::{self, File};
use std::io::Read as _;
use std::path::Path;

use fleet_core::import::ImportNote;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Largest JSON file the reader opens. The biggest ordinary file (the
/// plugin cache, or a busy workspace's worktree list) is a couple of MiB;
/// anything beyond this is not a Canopy file, and parsing it would cost the
/// daemon hundreds of MiB.
pub(super) const MAX_JSON_BYTES: u64 = 16 * 1024 * 1024;

/// Collects the notes a scan produces, naming files relative to the root.
#[derive(Debug, Default)]
pub(super) struct Notes(Vec<ImportNote>);

impl Notes {
    /// A warning about `what` (a root-relative path or a short subject).
    pub(super) fn warn(&mut self, what: &str, problem: impl fmt::Display) {
        self.0
            .push(ImportNote::warning(format!("{what}: {problem}")));
    }

    /// An informational note.
    pub(super) fn info(&mut self, text: impl Into<String>) {
        self.0.push(ImportNote::info(text));
    }

    pub(super) fn into_vec(self) -> Vec<ImportNote> {
        self.0
    }
}

/// What reading one file gave.
#[derive(Debug)]
pub(super) enum Loaded<T> {
    /// The file does not exist.
    Missing,
    /// Parsed, at a supported version.
    Found(T),
    /// Present but not usable; a note was recorded.
    Unusable,
}

impl<T> Loaded<T> {
    pub(super) fn found(self) -> Option<T> {
        match self {
            Self::Found(value) => Some(value),
            Self::Missing | Self::Unusable => None,
        }
    }
}

#[cfg(windows)]
fn extract_drive_letter(path: &Path) -> std::io::Result<u8> {
    use std::path::{Component, Prefix};
    let invalid = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be an absolute local drive path",
        )
    };
    if !path.is_absolute() {
        return Err(invalid());
    }
    match path.components().next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Ok(drive),
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

#[cfg(windows)]
pub(super) fn local_drive_abs(path: &Path) -> std::io::Result<std::path::PathBuf> {
    let drive = extract_drive_letter(path)?;
    fleet_core::win_fs::ensure_local_drive_letter(drive)?;
    let abs = std::path::absolute(path)?;
    let abs_drive = extract_drive_letter(&abs)?;
    if !abs_drive.eq_ignore_ascii_case(&drive) {
        fleet_core::win_fs::ensure_local_drive_letter(abs_drive)?;
    }
    Ok(abs)
}

#[cfg(windows)]
pub(super) fn open_regular_no_follow(path: &Path) -> std::io::Result<File> {
    let abs = local_drive_abs(path)?;
    let file = fleet_core::win_fs::open_file_walk_no_follow(
        &abs,
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    Ok(file)
}

#[cfg(windows)]
pub(super) fn has_regular_file_no_follow(path: &Path) -> bool {
    let Ok(abs) = local_drive_abs(path) else {
        return false;
    };
    let Ok(file) = fleet_core::win_fs::open_file_walk_no_follow(
        &abs,
        fleet_core::win_fs::FILE_READ_ATTRIBUTES,
        fleet_core::win_fs::SHARE_ALL,
    ) else {
        return false;
    };
    fleet_core::win_fs::ensure_handle_on_local_disk(&file).is_ok()
}

#[cfg(windows)]
pub(super) fn open_dir_no_follow(path: &Path) -> std::io::Result<File> {
    let abs = local_drive_abs(path)?;
    let dir = fleet_core::win_fs::open_dir_walk_no_follow(&abs)?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&dir)?;
    Ok(dir)
}

#[cfg(windows)]
pub(super) fn warn_refused_dir(what: &str, err: &std::io::Error, notes: &mut Notes) {
    if err.kind() == std::io::ErrorKind::PermissionDenied
        && err
            .get_ref()
            .is_some_and(|src| src.to_string() == "reparse point")
    {
        notes.warn(
            what,
            "is a symbolic link, which fleet does not follow; skipped",
        );
    } else {
        notes.warn(what, format!("could not be read ({}); skipped", err.kind()));
    }
}

#[cfg(windows)]
pub(super) fn open_child_dir_no_follow(parent: &File, name: &str) -> std::io::Result<File> {
    let dir = fleet_core::win_fs::open_child_no_follow(
        parent,
        name.as_ref(),
        fleet_core::win_fs::DIR_READ_ACCESS,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::Directory,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&dir)?;
    Ok(dir)
}

#[cfg(windows)]
pub(super) fn open_child_file_no_follow(parent: &File, name: &str) -> std::io::Result<File> {
    let file = fleet_core::win_fs::open_child_no_follow(
        parent,
        name.as_ref(),
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::File,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    Ok(file)
}

#[cfg(windows)]
pub(super) fn open_child_file_attrs_no_follow(parent: &File, name: &str) -> std::io::Result<File> {
    let file = fleet_core::win_fs::open_child_no_follow(
        parent,
        name.as_ref(),
        fleet_core::win_fs::FILE_READ_ATTRIBUTES,
        fleet_core::win_fs::SHARE_ALL,
        fleet_core::win_fs::ChildDisposition::OpenExisting,
        fleet_core::win_fs::ChildKind::File,
    )?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
    Ok(file)
}

/// Reads `path` as JSON (at most [`MAX_JSON_BYTES`]).
fn read_value(path: &Path) -> Result<Option<Value>, String> {
    #[cfg(windows)]
    let opened = open_regular_no_follow(path);
    #[cfg(not(windows))]
    let opened = File::open(path);
    let mut file = match opened {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::IsADirectory => {
            return Err("is not a regular file".into());
        }
        Err(e) => return Err(format!("could not be read ({})", e.kind())),
    };
    let meta = file
        .metadata()
        .map_err(|e| format!("could not be read ({})", e.kind()))?;
    if !meta.is_file() {
        return Err("is not a regular file".into());
    }
    if meta.len() > MAX_JSON_BYTES {
        return Err(format!(
            "is larger than {} MiB; skipped",
            MAX_JSON_BYTES >> 20
        ));
    }
    let mut text = String::new();
    file.by_ref()
        .take(MAX_JSON_BYTES)
        .read_to_string(&mut text)
        .map_err(|e| format!("could not be read ({})", e.kind()))?;
    serde_json::from_str(&text).map(Some).map_err(|e| {
        format!(
            "is not valid JSON (line {}, column {})",
            e.line(),
            e.column()
        )
    })
}

/// What is wrong with a file that is JSON but not the expected shape.
///
/// serde's own message quotes the offending value (`invalid type: string
/// "sk-...", expected ...`), and these files hold credentials, so only the
/// error's category and position are reported.
fn shape_problem(e: &serde_json::Error) -> String {
    use serde_json::error::Category;
    let kind = match e.classify() {
        Category::Data => "a value of the wrong type or a missing field",
        Category::Syntax => "invalid JSON",
        Category::Eof => "ends unexpectedly",
        Category::Io => "could not be read",
    };
    if e.line() > 0 {
        format!(
            "does not have the expected shape ({kind}, line {}, column {})",
            e.line(),
            e.column()
        )
    } else {
        format!("does not have the expected shape ({kind})")
    }
}

/// Reads a Canopy file whose top level carries `version`.
///
/// `rel` is the path shown in notes. A `version` outside `supported` is
/// reported and the file skipped, so a format this build has never seen cannot
/// be half-understood.
pub(super) fn read_versioned<T: DeserializeOwned>(
    path: &Path,
    rel: &str,
    supported: &[u64],
    notes: &mut Notes,
) -> Loaded<T> {
    let value = match read_value(path) {
        Ok(Some(value)) => value,
        Ok(None) => return Loaded::Missing,
        Err(problem) => {
            notes.warn(rel, problem);
            return Loaded::Unusable;
        }
    };
    let Some(version) = value.get("version").and_then(Value::as_u64) else {
        notes.warn(rel, "has no version; skipped");
        return Loaded::Unusable;
    };
    if !supported.contains(&version) {
        notes.warn(
            rel,
            format!("uses format version {version}, which this fleet does not read; skipped"),
        );
        return Loaded::Unusable;
    }
    match serde_json::from_value(value) {
        Ok(parsed) => Loaded::Found(parsed),
        Err(e) => {
            notes.warn(rel, shape_problem(&e));
            Loaded::Unusable
        }
    }
}

/// Reads a JSON file with no version requirement (`source.json`, the
/// preferences envelope).
pub(super) fn read_plain<T: DeserializeOwned>(
    path: &Path,
    rel: &str,
    notes: &mut Notes,
) -> Loaded<T> {
    let value = match read_value(path) {
        Ok(Some(value)) => value,
        Ok(None) => return Loaded::Missing,
        Err(problem) => {
            notes.warn(rel, problem);
            return Loaded::Unusable;
        }
    };
    match serde_json::from_value(value) {
        Ok(parsed) => Loaded::Found(parsed),
        Err(e) => {
            notes.warn(rel, shape_problem(&e));
            Loaded::Unusable
        }
    }
}

/// Reads the first `limit` bytes of a text file (front matter), lossily.
pub(super) fn read_head(path: &Path, limit: u64) -> std::io::Result<String> {
    #[cfg(windows)]
    let file = open_regular_no_follow(path)?;
    #[cfg(not(windows))]
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(limit).read_to_end(&mut bytes)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// Whether `path` is an existing directory (symlinks followed).
pub(super) fn is_dir(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_dir())
}

/// Whether `meta` describes a symbolic link or Windows reparse point.
pub(super) fn is_link_meta(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        meta.file_type().is_symlink()
            || (meta.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
}

/// Whether `name` is safe as one path segment taken from a data file.
pub(super) fn is_safe_segment(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 200
        && name != "."
        && name != ".."
        && !name.contains(['/', '\\', '\0'])
        && !name.chars().any(char::is_control)
}

/// Deserializes a list, dropping elements that do not have the expected shape
/// instead of failing the whole file.
pub(super) fn lenient_vec<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: DeserializeOwned,
{
    use serde::Deserialize as _;
    let raw = Option::<Vec<Value>>::deserialize(deserializer)?.unwrap_or_default();
    Ok(raw
        .into_iter()
        .filter_map(|v| serde_json::from_value(v).ok())
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct Doc {
        #[serde(default, deserialize_with = "lenient_vec")]
        items: Vec<u32>,
    }

    fn write(dir: &Path, name: &str, text: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn versions_are_checked_before_shapes() {
        let dir = tempfile::tempdir().unwrap();
        let mut notes = Notes::default();
        let ok = write(dir.path(), "a.json", r#"{"version":1,"items":[1,"x",3]}"#);
        let doc: Loaded<Doc> = read_versioned(&ok, "a.json", &[1], &mut notes);
        assert_eq!(doc.found().unwrap().items, [1, 3], "bad elements dropped");

        let future = write(dir.path(), "b.json", r#"{"version":9,"items":[]}"#);
        assert!(matches!(
            read_versioned::<Doc>(&future, "b.json", &[1], &mut notes),
            Loaded::Unusable
        ));
        let bare = write(dir.path(), "c.json", r#"{"items":[]}"#);
        assert!(matches!(
            read_versioned::<Doc>(&bare, "c.json", &[1], &mut notes),
            Loaded::Unusable
        ));
        let broken = write(dir.path(), "d.json", "{not json");
        assert!(matches!(
            read_versioned::<Doc>(&broken, "d.json", &[1], &mut notes),
            Loaded::Unusable
        ));
        assert!(matches!(
            read_versioned::<Doc>(&dir.path().join("none.json"), "none.json", &[1], &mut notes),
            Loaded::Missing
        ));
        let notes = notes.into_vec();
        assert_eq!(notes.len(), 3);
        assert!(notes[0].text.starts_with("b.json: uses format version 9"));
        assert!(notes[2].text.starts_with("d.json: is not valid JSON"));
    }

    #[test]
    fn shape_errors_never_quote_the_file() {
        #[derive(Debug, Deserialize)]
        #[allow(dead_code, reason = "only deserialized")]
        struct Strict {
            port: u32,
        }
        let dir = tempfile::tempdir().unwrap();
        let mut notes = Notes::default();
        let path = write(
            dir.path(),
            "s.json",
            r#"{"version":1,"port":"sk-live-0123456789abcdef"}"#,
        );
        assert!(matches!(
            read_versioned::<Strict>(&path, "s.json", &[1], &mut notes),
            Loaded::Unusable
        ));
        assert!(matches!(
            read_plain::<Strict>(&path, "s.json", &mut notes),
            Loaded::Unusable
        ));
        let notes = notes.into_vec();
        assert_eq!(notes.len(), 2);
        for note in &notes {
            assert!(
                note.text
                    .starts_with("s.json: does not have the expected shape")
            );
            assert!(!note.text.contains("sk-live"), "{}", note.text);
        }
    }

    #[test]
    fn segments_from_data_files_are_vetted() {
        for ok in ["alpha", "a.b-c_d", "x y"] {
            assert!(is_safe_segment(ok), "{ok}");
        }
        for bad in ["", ".", "..", "a/b", "a\\b", "a\0b", "a\nb"] {
            assert!(!is_safe_segment(bad), "{bad:?}");
        }
    }
}
