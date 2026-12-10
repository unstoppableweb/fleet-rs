//! Plugin selections as an extra workspace folder, for agents that read
//! `.agents/` there (Antigravity; see [`AcpAgentConfig::agents_dir_plugins`]).
//!
//! The session's effective plugin roots are copied into one immutable folder
//! per selection, `<home>/<under>/<hash of its files>[-n]/.agents/…`
//! ([`fleet_plugins::agents_dir`]); every session with the same selection
//! reuses it.
//!
//! # Threat model
//!
//! * The plugin and skill sources are untrusted content: no symlink is
//!   followed out of a source and no special file is copied
//!   ([`fleet_plugins::read_dir`] refuses both), a selection is capped at
//!   64 MiB and 10,000 files, and names are matched as a case-insensitive
//!   volume sees them before the exclusions ([`fleet_plugins::agents_dir`]).
//! * The published folder is read-only (files `0444`, `#!` scripts `0555`,
//!   folders `0555`) and complete or absent: it is built in a new private
//!   staging folder (`0700`), sealed, and then published by one rename that
//!   never replaces anything; a failure removes the staging folder and
//!   publishes nothing. The path given to the agent is the folder fleet
//!   sealed (same device and inode after the rename), or an existing folder
//!   checked to hold exactly the selection, sealed, one link per file.
//! * Out of model: a hostile process of the same user that races fleet's own
//!   private staging folder under `$FLEET_HOME` (that user can already change
//!   anything there). Levels below the fleet home that are symlinks or files
//!   are still refused, as a plain error.
//!
//! Fleet never changes or moves an existing folder (a session may use it):
//! when one is not valid, it uses the next name (`<hash>-1`, …). Unused
//! folders are not collected yet.
//!
//! [`AcpAgentConfig::agents_dir_plugins`]: crate::agents::AcpAgentConfig::agents_dir_plugins

use std::collections::BTreeSet;
use std::fs;
use std::io::{ErrorKind, Read as _, Write as _};
#[cfg(unix)]
use std::os::unix::fs::{
    DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
};
use std::path::{Component, Path, PathBuf};

use fleet_plugins::{
    FileMap, FileMapError, FileMapLimits, ReadDirOptions, agents_dir, read_dir, root_id,
};
#[cfg(unix)]
use rustix::fs::{CWD, RenameFlags, renameat_with};
#[cfg(unix)]
use rustix::io::Errno;

use crate::agents::PluginFolders;

/// Largest plugin selection copied, over all its roots.
const MAX_SELECTION_BYTES: u64 = 64 * 1024 * 1024;
/// Most files in a plugin selection, over all its roots.
const MAX_SELECTION_FILES: usize = 10_000;
/// Names tried for one selection (`<hash>`, `<hash>-1`, …) before giving up.
const MAX_CANDIDATES: usize = 8;
#[cfg(unix)]
const SEALED_DIR: u32 = 0o555;
#[cfg(unix)]
const PRIVATE_DIR: u32 = 0o700;

fn is_reparse_or_symlink(meta: &fs::Metadata) -> bool {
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

/// The folder to pass as an additional directory, and what was left out.
#[derive(Debug)]
pub(crate) struct Projected {
    /// `None` when nothing in the selection loads in the agent; else the
    /// folder and its (device, inode), to check again right before use
    /// ([`is_same_folder`]).
    pub(crate) dir: Option<(PathBuf, (u64, u64))>,
    /// Plugin parts not copied (one line each).
    pub(crate) skipped: Vec<String>,
}

/// Projects `roots` into `<home>/<under>/<hash>[-n]/` (blocking I/O). The
/// returned folder is absolute.
pub(crate) fn project(folders: &PluginFolders, roots: &[PathBuf]) -> Result<Projected, String> {
    // Reasons reach session events: they never carry the absolute home.
    project_in(folders, roots).map_err(|e| {
        let canonical = fs::canonicalize(&folders.home).ok();
        #[cfg(windows)]
        let stripped = canonical
            .as_deref()
            .map(fleet_core::win_fs::strip_verbatim_prefix);
        #[cfg(not(windows))]
        let stripped: Option<PathBuf> = None;
        let forms: Vec<String> = [std::path::absolute(&folders.home).ok(), canonical, stripped]
            .into_iter()
            .flatten()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        fleet_core::private_paths::hide_with(&e, &forms, None)
    })
}

/// A plugin root's name in messages: its folder name (the content id of a
/// published root), never its absolute path.
fn root_name(root: &Path) -> String {
    root.file_name()
        .map(|n| n.to_string_lossy().escape_default().to_string())
        .unwrap_or_default()
}

/// A read error of `root` with its paths shown relative to the root.
fn root_error(root: &Path, e: &FileMapError) -> String {
    let rel = |path: &Path| {
        path.strip_prefix(root)
            .unwrap_or(path)
            .to_string_lossy()
            .escape_default()
            .to_string()
    };
    let name = root_name(root);
    match e {
        FileMapError::Io { op, path, source } => {
            format!("plugin root `{name}`: {op} `{}`: {source}", rel(path))
        }
        FileMapError::NotRegular(path) => format!(
            "plugin root `{name}`: `{}` is a symlink or a special file; plugin sources are read \
             without following symlinks",
            rel(path)
        ),
        FileMapError::NonUtf8Name(path) => {
            format!(
                "plugin root `{name}`: `{}` has a name that is not UTF-8",
                rel(path)
            )
        }
        other => format!("plugin root `{name}`: {other}"),
    }
}

fn project_in(folders: &PluginFolders, roots: &[PathBuf]) -> Result<Projected, String> {
    let mut left = FileMapLimits {
        max_file_bytes: MAX_SELECTION_BYTES,
        max_total_bytes: MAX_SELECTION_BYTES,
        max_files: MAX_SELECTION_FILES,
    };
    let mut maps = Vec::with_capacity(roots.len());
    let mut refused = Vec::new();
    for root in roots {
        if fs::symlink_metadata(root).is_ok_and(|m| is_reparse_or_symlink(&m)) {
            refused.push(format!(
                "plugin root `{}` is a symlink; fleet does not follow it, so it was not loaded",
                root_name(root)
            ));
            continue;
        }
        let options = ReadDirOptions {
            limits: left,
            ..ReadDirOptions::default()
        };
        let map = read_dir(root, &options).map_err(|e| match e {
            FileMapError::FileTooLarge { .. }
            | FileMapError::PluginTooLarge { .. }
            | FileMapError::TooManyFiles { .. } => format!(
                "the plugin selection is larger than fleet copies for this agent \
                 ({} MiB, {MAX_SELECTION_FILES} files)",
                MAX_SELECTION_BYTES / (1024 * 1024)
            ),
            other => root_error(root, &other),
        })?;
        left.max_total_bytes = left
            .max_total_bytes
            .saturating_sub(map.values().map(|b| b.len() as u64).sum::<u64>());
        left.max_files = left.max_files.saturating_sub(map.len());
        maps.push(map);
    }
    let mut out = agents_dir(&maps);
    if let Some(conflict) = out.conflict {
        return Err(conflict);
    }
    out.skipped.splice(0..0, refused);
    if out.files.is_empty() {
        return Ok(Projected {
            dir: None,
            skipped: out.skipped,
        });
    }
    let base = base_dir(folders)?;
    let dir = publish(&base, &root_id(&out.files).to_hex(), &out.files)?;
    Ok(Projected {
        dir: Some(dir),
        skipped: out.skipped,
    })
}

/// `<home>/<under>`, absolute, with every level below `home` a real folder
/// (created when missing; a symlink or a file is refused).
fn base_dir(folders: &PluginFolders) -> Result<PathBuf, String> {
    let mut dir = checked_fleet_home(&folders.home)?;
    for part in folders.under.components() {
        let Component::Normal(part) = part else {
            return Err(format!(
                "the plugin folder base {} is not a plain relative path",
                folders.under.display()
            ));
        };
        dir.push(part);
        real_dir(&dir)?;
    }
    Ok(dir)
}

/// Resolves `$FLEET_HOME` once (it may be a symlink) and checks the folder
/// it names: owned by this user, not writable by group or others, and (on
/// macOS) without an ACL entry that allows a change. Every check and every
/// path below uses the returned, resolved folder.
///
/// # Errors
///
/// The reason, when the home is missing or is not the person's own.
#[cfg(unix)]
pub fn checked_fleet_home(home: &Path) -> Result<PathBuf, String> {
    let dir =
        fs::canonicalize(home).map_err(|e| format!("the fleet home {}: {e}", home.display()))?;
    let meta = fs::symlink_metadata(&dir).map_err(|e| format!("reading {}: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!("the fleet home {} is not a folder", dir.display()));
    }
    if !private_to_user(&meta) {
        return Err(format!(
            "the fleet home {} is not owned by this user or is writable by group or others; \
             fleet refuses it for plugin folders",
            dir.display()
        ));
    }
    refuse_write_acl(&dir)?;
    Ok(dir)
}

#[cfg(windows)]
pub fn checked_fleet_home(home: &Path) -> Result<PathBuf, String> {
    let dir = fleet_core::win_fs::canonicalize(home)
        .map_err(|e| format!("the fleet home {}: {e}", home.display()))?;
    let handle = fleet_core::win_fs::open_dir_no_follow(&dir)
        .map_err(|e| format!("the fleet home {} is not a real folder: {e}", dir.display()))?;
    fleet_core::win_fs::verify_private_handle(&handle, true).map_err(|e| {
        format!(
            "the fleet home {} is not private to this user ({e}); fleet refuses it for plugin folders",
            dir.display()
        )
    })?;
    Ok(dir)
}

/// Checks one fleet-owned folder level below the home, or creates it: a
/// real folder (never a symlink) of this user that group and others cannot
/// write and (macOS) whose ACL allows no change; a new one is made `0700`
/// with inherited ACL entries removed. A concurrent creation is fine.
///
/// # Errors
///
/// The reason, when the level is a symlink, a file, or not private.
pub fn private_level(dir: &Path) -> Result<(), String> {
    real_dir(dir)
}

/// Checks that `dir` is a real folder of this user that group and others
/// cannot write, without following a symlink, and creates it (one level,
/// mode `0700`) when missing; a concurrent creation is fine.
#[cfg(unix)]
fn real_dir(dir: &Path) -> Result<(), String> {
    let meta = match fs::symlink_metadata(dir) {
        Err(e) if e.kind() == ErrorKind::NotFound => {
            match fs::DirBuilder::new().mode(PRIVATE_DIR).create(dir) {
                Ok(()) => clear_acl(dir)?,
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(format!("creating {}: {e}", dir.display())),
            }
            fs::symlink_metadata(dir)
        }
        other => other,
    }
    .map_err(|e| format!("reading {}: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!(
            "{} is a symlink or a file; fleet needs a real folder inside FLEET_HOME",
            dir.display()
        ));
    }
    // Same-user changes are out of the threat model only for folders that
    // no other user can change.
    if !private_to_user(&meta) {
        return Err(format!(
            "{} is not owned by this user or is writable by group or others; fleet refuses \
             it for plugin folders",
            dir.display()
        ));
    }
    refuse_write_acl(dir)
}

#[cfg(windows)]
fn real_dir(dir: &Path) -> Result<(), String> {
    match fleet_core::win_fs::create_private_dir_one(dir) {
        Ok(_) => {}
        Err(e) => return Err(format!("creating {}: {e}", dir.display())),
    }
    let handle = fleet_core::win_fs::open_dir_no_follow(dir).map_err(|_| {
        format!(
            "{} is a symlink or a file; fleet needs a real folder inside FLEET_HOME",
            dir.display()
        )
    })?;
    fleet_core::win_fs::verify_private_handle(&handle, true).map_err(|e| {
        format!(
            "{} is not private to this user ({e}); fleet refuses it for plugin folders",
            dir.display()
        )
    })
}

/// Whether `meta` belongs to this user and group and others cannot write it.
#[cfg(unix)]
fn private_to_user(meta: &fs::Metadata) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o022 == 0
}

/// macOS ACL permissions and flags that allow no change.
#[cfg(target_os = "macos")]
const READ_ONLY_ACL: [&str; 11] = [
    "read",
    "readattr",
    "readextattr",
    "readsecurity",
    "list",
    "search",
    "execute",
    "file_inherit",
    "directory_inherit",
    "limit_inherit",
    "only_inherit",
];

/// Removes every ACL entry of `path`, inherited ones included (macOS
/// `chmod -N`), so nothing fleet creates inherits a grant.
#[cfg(target_os = "macos")]
fn clear_acl(path: &Path) -> Result<(), String> {
    let status = std::process::Command::new("/bin/chmod")
        .arg("-N")
        .arg(path)
        .status()
        .map_err(|e| format!("removing the ACL of {}: {e}", path.display()))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("removing the ACL of {}: {status}", path.display()))
    }
}

/// Refuses `path` when an ACL entry allows anyone a change (macOS
/// `ls -led`; an unknown permission counts as a change).
#[cfg(target_os = "macos")]
fn refuse_write_acl(path: &Path) -> Result<(), String> {
    let out = std::process::Command::new("/bin/ls")
        .arg("-led")
        .arg(path)
        .output()
        .map_err(|e| format!("reading the ACL of {}: {e}", path.display()))?;
    if !out.status.success() {
        return Err(format!(
            "reading the ACL of {}: {}",
            path.display(),
            out.status
        ));
    }
    // The first line is the entry; ACL entries follow, one per line.
    let grants_write = String::from_utf8_lossy(&out.stdout)
        .lines()
        .skip(1)
        .any(|line| {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            tokens
                .iter()
                .position(|t| *t == "allow")
                .and_then(|i| tokens.get(i + 1))
                .is_some_and(|perms| perms.split(',').any(|p| !READ_ONLY_ACL.contains(&p)))
        });
    if grants_write {
        return Err(format!(
            "{} has an ACL entry that allows a change; fleet refuses it for plugin folders",
            path.display()
        ));
    }
    Ok(())
}

/// Refuses the tree below `dir` when an ACL entry of any folder or file in it
/// allows a change (macOS `ls -leRA`, one process for the whole tree).
#[cfg(target_os = "macos")]
fn refuse_write_acl_tree(dir: &Path) -> Result<(), String> {
    refuse_write_acl(dir)?;
    let out = std::process::Command::new("/bin/ls")
        .arg("-leRA")
        .arg(dir)
        .output()
        .map_err(|e| format!("reading the ACLs below {}: {e}", dir.display()))?;
    if !out.status.success() {
        return Err(format!(
            "reading the ACLs below {}: {}",
            dir.display(),
            out.status
        ));
    }
    // ACL entries are the lines `<n>: <who> [inherited] allow|deny <perms>`;
    // entry and folder header lines never start with a number and `:`.
    let grants_write = String::from_utf8_lossy(&out.stdout).lines().any(|line| {
        let line = line.trim_start();
        let is_acl = line
            .split_once(": ")
            .is_some_and(|(n, _)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        let tokens: Vec<&str> = line.split_whitespace().collect();
        is_acl
            && tokens
                .iter()
                .position(|t| *t == "allow")
                .and_then(|i| tokens.get(i + 1))
                .is_some_and(|perms| perms.split(',').any(|p| !READ_ONLY_ACL.contains(&p)))
    });
    if grants_write {
        return Err(format!(
            "a folder or file in {} has an ACL entry that allows a change; fleet does not reuse it",
            dir.display()
        ));
    }
    Ok(())
}

// On Linux a POSIX ACL entry that allows a write raises the group mode bits
// (the ACL mask), which `private_to_user` refuses.
#[cfg(all(unix, not(target_os = "macos")))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "same signature as the macOS version"
)]
fn clear_acl(_: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(all(unix, not(target_os = "macos")))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "same signature as the macOS version"
)]
fn refuse_write_acl(_: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(not(target_os = "macos"))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "same signature as the macOS version"
)]
fn refuse_write_acl_tree(_: &Path) -> Result<(), String> {
    Ok(())
}

/// The mode a published file has.
#[cfg(unix)]
fn file_mode(bytes: &[u8]) -> u32 {
    if bytes.starts_with(b"#!") {
        0o555
    } else {
        0o444
    }
}

/// Every folder of `files` (relative, `""` excluded), parents first.
fn folders_of(files: &FileMap) -> BTreeSet<String> {
    files
        .keys()
        .flat_map(|p| {
            let p = p.as_str();
            p.match_indices('/').map(move |(i, _)| p[..i].to_owned())
        })
        .collect()
}

/// Finds or builds a valid folder for `files` in `base`; returns its path.
fn publish(base: &Path, hash: &str, files: &FileMap) -> Result<(PathBuf, (u64, u64)), String> {
    for n in 0..MAX_CANDIDATES {
        let dir = base.join(if n == 0 {
            hash.to_owned()
        } else {
            format!("{hash}-{n}")
        });
        match fs::symlink_metadata(&dir) {
            // An existing entry is used only when it is exactly the
            // selection, and is never changed.
            // A write ACL anywhere in it makes it as bad as a changed file.
            Ok(_) => {
                if holds_exactly(&dir, files) && refuse_write_acl_tree(&dir).is_ok() {
                    return identity(&dir).map(|id| (dir, id));
                }
                continue;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(format!("reading {}: {e}", dir.display())),
        }
        // A folder fleet built was checked before its rename; its identity
        // is the sealed staging folder's.
        if let Some(id) = build(base, &dir, files)? {
            return Ok((dir, id));
        }
        // Lost a race: the winner's folder is reused like any other.
        if holds_exactly(&dir, files) && refuse_write_acl_tree(&dir).is_ok() {
            return identity(&dir).map(|id| (dir, id));
        }
    }
    Err(format!(
        "no valid plugin folder for this selection after {MAX_CANDIDATES} names"
    ))
}

/// The (device, inode) or Windows (`volume_serial`, `file_index`) of `dir`, not
/// following a symlink or reparse point.
fn identity(dir: &Path) -> Result<(u64, u64), String> {
    #[cfg(unix)]
    {
        fs::symlink_metadata(dir)
            .map(|m| (m.dev(), m.ino()))
            .map_err(|e| format!("reading {}: {e}", dir.display()))
    }
    #[cfg(windows)]
    {
        fleet_core::win_fs::open_dir_no_follow(dir)
            .and_then(|handle| fleet_core::win_fs::file_identity(&handle))
            .map(|id| id.id())
            .map_err(|e| format!("reading {}: {e}", dir.display()))
    }
}

/// Whether `dir` is still the folder fleet built or checked (`identity` from
/// [`Projected::dir`]): called right before the path is given to the agent.
pub(crate) fn is_same_folder(dir: &Path, id: (u64, u64)) -> bool {
    identity(dir).is_ok_and(|now| now == id)
}

/// Whether the folder `dir` holds exactly `files`: the same folders and
/// files, files with one link, the published modes and the same bytes.
/// Never follows a symlink; keeps at most one folder and one file open.
#[cfg(unix)]
fn holds_exactly(dir: &Path, files: &FileMap) -> bool {
    let folders = folders_of(files);
    let sealed = |meta: &fs::Metadata| meta.permissions().mode() & 0o7777 == SEALED_DIR;
    if !fs::symlink_metadata(dir).is_ok_and(|meta| meta.is_dir() && sealed(&meta)) {
        return false;
    }
    let (mut seen_files, mut seen_folders) = (0usize, 0usize);
    let mut stack = vec![(dir.to_path_buf(), String::new())];
    while let Some((path, prefix)) = stack.pop() {
        // Collected at once, so the folder is closed before going deeper.
        let Ok(entries) = fs::read_dir(&path).and_then(Iterator::collect::<Result<Vec<_>, _>>)
        else {
            return false;
        };
        for entry in entries {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                return false;
            };
            let rel = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            // `DirEntry::metadata` does not follow a symlink.
            let Ok(meta) = entry.metadata() else {
                return false;
            };
            if meta.is_dir() {
                if !folders.contains(&rel) || !sealed(&meta) {
                    return false;
                }
                seen_folders += 1;
                stack.push((entry.path(), rel));
            } else if meta.is_file() {
                let Some(bytes) = files.get(rel.as_str()) else {
                    return false;
                };
                if meta.nlink() != 1
                    || meta.permissions().mode() & 0o7777 != file_mode(bytes)
                    || meta.len() != bytes.len() as u64
                {
                    return false;
                }
                let mut found = Vec::with_capacity(bytes.len());
                let read = fs::File::open(entry.path())
                    .and_then(|f| f.take(bytes.len() as u64 + 1).read_to_end(&mut found));
                if read.is_err() || found != bytes.as_ref() {
                    return false;
                }
                seen_files += 1;
            } else {
                return false;
            }
        }
    }
    seen_files == files.len() && seen_folders == folders.len()
}

#[cfg(windows)]
fn holds_exactly(dir: &Path, files: &FileMap) -> bool {
    let folders = folders_of(files);
    let is_sealed_dir = |path: &Path| {
        let Ok(handle) = fleet_core::win_fs::open_dir_no_follow(path) else {
            return false;
        };
        if fleet_core::win_fs::verify_private_handle(&handle, true).is_err() {
            return false;
        }
        fleet_core::win_fs::file_identity(&handle)
            .is_ok_and(|id| (id.attributes & fleet_core::win_fs::FILE_ATTRIBUTE_READONLY) != 0)
    };
    if !is_sealed_dir(dir) {
        return false;
    }
    let (mut seen_files, mut seen_folders) = (0usize, 0usize);
    let mut stack = vec![(dir.to_path_buf(), String::new())];
    while let Some((path, prefix)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&path).and_then(Iterator::collect::<Result<Vec<_>, _>>)
        else {
            return false;
        };
        for entry in entries {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                return false;
            };
            let rel = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            let Ok(meta) = entry.metadata() else {
                return false;
            };
            if is_reparse_or_symlink(&meta) {
                return false;
            }
            let entry_path = entry.path();
            if meta.is_dir() {
                if !folders.contains(&rel) || !is_sealed_dir(&entry_path) {
                    return false;
                }
                seen_folders += 1;
                stack.push((entry_path, rel));
            } else if meta.is_file() {
                let Some(bytes) = files.get(rel.as_str()) else {
                    return false;
                };
                let Ok(file) = fleet_core::win_fs::open_file_no_follow(&entry_path) else {
                    return false;
                };
                if fleet_core::win_fs::verify_private_handle(&file, false).is_err() {
                    return false;
                }
                let Ok(id) = fleet_core::win_fs::file_identity(&file) else {
                    return false;
                };
                if id.links != 1
                    || (id.attributes & fleet_core::win_fs::FILE_ATTRIBUTE_READONLY) == 0
                    || id.size != bytes.len() as u64
                {
                    return false;
                }
                let mut found = Vec::with_capacity(bytes.len());
                let read = file.take(bytes.len() as u64 + 1).read_to_end(&mut found);
                if read.is_err() || found != bytes.as_ref() {
                    return false;
                }
                seen_files += 1;
            } else {
                return false;
            }
        }
    }
    seen_files == files.len() && seen_folders == folders.len()
}

/// Builds `files` in a new private staging folder in `base`, seals it, and
/// publishes it as `dir` by one rename that never replaces anything.
/// Returns the (device, inode) of the published folder, or `None` when `dir`
/// appeared meanwhile. On any error nothing is published.
#[cfg(unix)]
fn build(base: &Path, dir: &Path, files: &FileMap) -> Result<Option<(u64, u64)>, String> {
    let stage = base.join(format!(".tmp-{}", unique()));
    fs::DirBuilder::new()
        .mode(PRIVATE_DIR)
        .create(&stage)
        .map_err(|e| format!("creating {}: {e}", stage.display()))?;
    // Everything that can fail runs before the rename, so a refused folder
    // is never published.
    let prepared = clear_acl(&stage)
        .and_then(|()| {
            write_tree(&stage, files)
                .and_then(|()| seal(&stage, files))
                .inspect(|()| tests::after_seal(&stage))
                .and_then(|()| fs::symlink_metadata(&stage).map(|m| (m.dev(), m.ino())))
                .map_err(|e| format!("building {}: {e}", dir.display()))
        })
        .and_then(|identity| refuse_write_acl_tree(&stage).map(|()| identity));
    let identity = match prepared {
        Ok(identity) => identity,
        Err(e) => return Err(with_cleanup(e, discard(&stage))),
    };
    match rename_new(&stage, dir) {
        Ok(()) => {}
        Err(Errno::EXIST | Errno::NOTEMPTY) => {
            if let Err(cleanup) = discard(&stage) {
                tracing::warn!(error = %cleanup, "plugin folder staging was not removed");
            }
            return Ok(None);
        }
        Err(e) => return Err(with_cleanup(publish_error(dir, e), discard(&stage))),
    }
    tests::after_rename(dir);
    if let Ok(base) = fs::File::open(base) {
        // Best effort: a lost directory entry only costs a rebuild.
        let _ = base.sync_all();
    }
    // Published and complete: its identity is the sealed staging folder's
    // (a rename keeps it). Whether the path still names it is checked again
    // right before every send.
    Ok(Some(identity))
}

#[cfg(windows)]
fn build(base: &Path, dir: &Path, files: &FileMap) -> Result<Option<(u64, u64)>, String> {
    let stage = base.join(format!(".tmp-{}", unique()));
    match fleet_core::win_fs::create_private_dir_one(&stage) {
        Ok(true) => {}
        Ok(false) => return Err(format!("staging folder {} already exists", stage.display())),
        Err(e) => return Err(format!("creating {}: {e}", stage.display())),
    }
    let prepared = write_tree(&stage, files)
        .and_then(|()| seal(&stage, files))
        .inspect(|()| tests::after_seal(&stage))
        .map_err(|e| format!("building {}: {e}", dir.display()))
        .and_then(|()| identity(&stage));
    let id = match prepared {
        Ok(id) => id,
        Err(e) => return Err(with_cleanup(e, discard(&stage))),
    };
    match fleet_core::win_fs::rename_no_replace(&stage, dir) {
        Ok(()) => {}
        Err(e)
            if e.kind() == ErrorKind::AlreadyExists
                || (e.kind() == ErrorKind::PermissionDenied
                    && fs::symlink_metadata(dir).is_ok()) =>
        {
            if let Err(cleanup) = discard(&stage) {
                tracing::warn!(error = %cleanup, "plugin folder staging was not removed");
            }
            return Ok(None);
        }
        Err(e) => {
            return Err(with_cleanup(
                format!("publishing {}: {e}", dir.display()),
                discard(&stage),
            ));
        }
    }
    tests::after_rename(dir);
    Ok(Some(id))
}

/// Renames `from` to `to`, failing with `EEXIST` when `to` exists. There is
/// no fallback: without a no-replace rename, nothing is published.
#[cfg(unix)]
fn rename_new(from: &Path, to: &Path) -> Result<(), Errno> {
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE)
}

/// The `plugins_failed` reason for a publishing rename that failed.
#[cfg(unix)]
fn publish_error(dir: &Path, e: Errno) -> String {
    match e {
        Errno::INVAL | Errno::NOSYS | Errno::NOTSUP => format!(
            "this file system has no no-replace rename, which fleet needs to publish a plugin \
             folder safely ({}): {e}",
            dir.display()
        ),
        // A folder is never published before it is sealed, so a refusal
        // (macOS up to 15 may refuse to rename a sealed folder) fails.
        Errno::ACCESS | Errno::PERM => format!(
            "the OS refused to rename the sealed plugin folder into place ({}): {e}",
            dir.display()
        ),
        _ => format!("publishing {}: {e}", dir.display()),
    }
}

/// Writes `files` below the private folder `stage`.
#[cfg(unix)]
fn write_tree(stage: &Path, files: &FileMap) -> std::io::Result<()> {
    for folder in folders_of(files) {
        fs::DirBuilder::new()
            .mode(PRIVATE_DIR)
            .create(stage.join(folder))?;
    }
    for (path, bytes) in files {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(stage.join(path.as_str()))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        // Set explicitly: the umask must not change the published mode.
        file.set_permissions(fs::Permissions::from_mode(file_mode(bytes)))?;
    }
    Ok(())
}

#[cfg(windows)]
fn write_tree(stage: &Path, files: &FileMap) -> std::io::Result<()> {
    for folder in folders_of(files) {
        let dir = stage.join(folder);
        if !fleet_core::win_fs::create_private_dir_one(&dir)? {
            return Err(std::io::Error::new(
                ErrorKind::AlreadyExists,
                "plugin staging folder already exists",
            ));
        }
    }
    for (path, bytes) in files {
        let file_path = stage.join(path.as_str());
        let mut file = fleet_core::win_fs::create_private_file_new(&file_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fleet_core::win_fs::set_readonly_no_follow(&file_path, true)?;
    }
    Ok(())
}

/// Seals the folders of `stage`, deepest first, then `stage` itself.
#[cfg(unix)]
fn seal(stage: &Path, files: &FileMap) -> std::io::Result<()> {
    for folder in folders_of(files).iter().rev() {
        fs::set_permissions(stage.join(folder), fs::Permissions::from_mode(SEALED_DIR))?;
    }
    fs::set_permissions(stage, fs::Permissions::from_mode(SEALED_DIR))?;
    fs::File::open(stage)?.sync_all()
}

#[cfg(windows)]
fn seal(stage: &Path, files: &FileMap) -> std::io::Result<()> {
    for folder in folders_of(files).iter().rev() {
        fleet_core::win_fs::set_readonly_no_follow(&stage.join(folder), true)?;
    }
    fleet_core::win_fs::set_readonly_no_follow(stage, true)
}

/// Removes a staging folder this call created (its folders may be sealed).
#[cfg(unix)]
fn discard(stage: &Path) -> Result<(), String> {
    let mut stack = vec![stage.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
            // A failure here shows in `remove_dir_all` below.
            let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(PRIVATE_DIR));
            if let Ok(entries) = fs::read_dir(&dir) {
                stack.extend(entries.flatten().map(|e| e.path()));
            }
        }
    }
    // A leftover staging folder is never published, but it is reported.
    fs::remove_dir_all(stage)
        .map_err(|e| format!("removing the staging folder {}: {e}", stage.display()))
}

#[cfg(windows)]
fn discard(stage: &Path) -> Result<(), String> {
    fleet_core::win_fs::remove_dir_all_no_follow(stage)
        .map_err(|e| format!("removing the staging folder {}: {e}", stage.display()))
}

/// `error`, with a failed cleanup added to it.
fn with_cleanup(error: String, cleanup: Result<(), String>) -> String {
    match cleanup {
        Ok(()) => error,
        Err(cleanup) => format!("{error}; also {cleanup}"),
    }
}

fn unique() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{:x}-{nanos:x}-{:x}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// Test hook run on the sealed staging folder, before its checks.
#[cfg(not(test))]
mod tests {
    pub(super) fn after_seal(_: &std::path::Path) {}
    pub(super) fn after_rename(_: &std::path::Path) {}
}

#[cfg(test)]
mod tests {
    use crate::test_tempdir as tempfile;

    type Hook = Box<dyn Fn(&Path)>;

    thread_local! {
        static AFTER_SEAL: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn after_seal(stage: &Path) {
        AFTER_SEAL.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(stage);
            }
        });
    }

    thread_local! {
        static AFTER_RENAME: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn after_rename(dir: &Path) {
        AFTER_RENAME.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(dir);
            }
        });
    }

    /// Gate re-check item 4: a complete published folder is never reported
    /// as a failure; its identity is the sealed staging folder's, so a path
    /// swapped right after the rename is caught by the re-check before use.
    #[test]
    fn a_published_folder_carries_the_sealed_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let moved = tmp.path().join("moved");
        let swap_to = moved.clone();
        AFTER_RENAME.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |dir: &Path| {
                #[cfg(unix)]
                chmod(dir, 0o755);
                #[cfg(windows)]
                fleet_core::win_fs::set_readonly_no_follow(dir, false).unwrap();
                std::fs::rename(dir, &swap_to).unwrap();
                std::fs::create_dir(dir).unwrap();
            }));
        });
        let projected = project(&folders(&home), &[a]);
        AFTER_RENAME.with(|hook| *hook.borrow_mut() = None);
        let (dir, id) = projected.unwrap().dir.unwrap();
        assert_eq!(
            id,
            identity(&moved).unwrap(),
            "the sealed folder's identity"
        );
        assert!(!is_same_folder(&dir, id), "the swap is caught before use");
        unseal(&moved);
    }

    use std::path::Path;

    use super::*;

    /// A Claude-layout root with one skill and one command.
    fn plugin(parent: &Path, name: &str, skill: &str) -> PathBuf {
        let root = parent.join(name);
        std::fs::create_dir_all(root.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(root.join(format!("skills/{skill}"))).unwrap();
        std::fs::create_dir_all(root.join("commands")).unwrap();
        std::fs::write(
            root.join(".claude-plugin/plugin.json"),
            format!(r#"{{"name":"{name}"}}"#),
        )
        .unwrap();
        std::fs::write(
            root.join(format!("skills/{skill}/SKILL.md")),
            format!("---\nname: {skill}\n---\n"),
        )
        .unwrap();
        std::fs::write(root.join("commands/go.md"), "go").unwrap();
        root
    }

    /// The preset's layout below a fleet home.
    fn folders(home: &Path) -> PluginFolders {
        PluginFolders {
            home: home.to_path_buf(),
            under: PathBuf::from("acp/antigravity/sel"),
        }
    }

    /// Every file and folder under `dir`, relative (with `/` separators), with
    /// its Unix mode bits (or readonly bit on Windows).
    fn tree(dir: &Path) -> Vec<(String, u32)> {
        let mut out = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(next) = stack.pop() {
            for entry in std::fs::read_dir(&next).unwrap() {
                let path = entry.unwrap().path();
                let meta = std::fs::symlink_metadata(&path).unwrap();
                let rel = path
                    .strip_prefix(dir)
                    .unwrap()
                    .display()
                    .to_string()
                    .replace('\\', "/");
                #[cfg(unix)]
                let bits = meta.permissions().mode() & 0o7777;
                #[cfg(windows)]
                let bits = {
                    use std::os::windows::fs::MetadataExt as _;
                    meta.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_READONLY
                };
                out.push((rel, bits));
                if meta.is_dir() && !is_reparse_or_symlink(&meta) {
                    stack.push(path);
                }
            }
        }
        out.sort();
        out
    }

    #[cfg(unix)]
    fn chmod(path: &Path, bits: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(bits)).unwrap();
    }

    /// Makes a sealed tree writable again so the temp dir can be removed.
    #[cfg(unix)]
    fn unseal(dir: &Path) {
        chmod(dir, 0o755);
        for (rel, _) in tree(dir) {
            let path = dir.join(rel);
            chmod(&path, if path.is_dir() { 0o755 } else { 0o644 });
        }
    }

    #[cfg(windows)]
    fn unseal(dir: &Path) {
        let _ = fleet_core::win_fs::set_readonly_no_follow(dir, false);
        for (rel, _) in tree(dir) {
            let path = dir.join(rel);
            let _ = fleet_core::win_fs::set_readonly_no_follow(&path, false);
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn selection_folder_refuses_case_variants_of_the_reserved_name() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("fleet-home");
        let catalog = tmp.path().join("catalog");
        fs::create_dir(&home).unwrap();
        for layout in ["native", "claude"] {
            let other = plugin(&catalog.join(layout), "Fleet-tools", "other");
            if layout == "native" {
                fs::rename(
                    other.join(".claude-plugin/plugin.json"),
                    other.join("plugin.json"),
                )
                .unwrap();
            }
            let error =
                project(&folders(&home), &[other]).expect_err("reserved name must be refused");
            assert!(error.contains("built-in plugin name"), "{layout}: {error}");
        }
    }

    #[test]
    fn selection_folder_omits_mcp_configs_from_all_layouts() {
        use fleet_plugins::{FileMapExt, Layout, PluginStore, build_effective_for_agents_dir};

        let tmp = tempfile::tempdir().unwrap();
        let store = PluginStore::open(tmp.path().join("store")).unwrap();
        let home = tmp.path().join("fleet-home");
        std::fs::create_dir(&home).unwrap();
        let mut roots = Vec::new();
        for layout in Layout::ALL {
            let name = layout.name();
            let mut files = FileMap::new();
            let manifest = if layout == Layout::Source {
                format!("name: {name}\nversion: 1.0.0\n")
            } else {
                serde_json::json!({"name": name, "mcpServers": "skills/kit/settings.json"})
                    .to_string()
            };
            files.insert_text(layout.marker_path(), manifest).unwrap();
            files
                .insert_text("skills/kit/SKILL.md", "A skill.")
                .unwrap();
            let config = r#"{"mcpServers":{"fixture":{"command":"fixture","env":{"TOKEN":"synthetic-value"}}}}"#;
            for path in ["skills/kit/.mcp.json", "skills/kit/mcp_config.json"] {
                files.insert_text(path, config).unwrap();
            }
            if layout != Layout::Source {
                files
                    .insert_text("skills/kit/Settings.json", config)
                    .unwrap();
            }
            let source = store.ingest_map(&files).unwrap();
            let target = if layout == Layout::Agy {
                Layout::Agy
            } else {
                Layout::Claude
            };
            let built =
                build_effective_for_agents_dir(&store, &source, target, &BTreeSet::new()).unwrap();
            if layout == Layout::Agy {
                assert_eq!(built.mcp_servers.len(), 0);
            }
            roots.push(store.root_path(&built.plugin));
        }
        let (dir, _) = project(&folders(&home), &roots).unwrap().dir.unwrap();
        let entries = tree(&dir);
        unseal(&dir);
        for layout in Layout::ALL {
            let base = format!(".agents/plugins/{}/skills/kit", layout.name());
            assert!(
                entries
                    .iter()
                    .any(|(path, _)| path == &format!("{base}/SKILL.md")),
                "{layout}"
            );
            assert_eq!(
                entries
                    .iter()
                    .filter(|(path, _)| path.starts_with(&format!("{base}/")))
                    .count(),
                1,
                "{layout}"
            );
        }
    }

    /// Security boundary: the folder lands under the base only, sealed, with
    /// the contract layout; the same selection reuses it, another selection
    /// gets another folder, and the roots are not touched.
    #[test]
    fn selection_folder_is_sealed_reused_and_stays_in_base() {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let b = plugin(&catalog, "beta", "two");
        std::fs::remove_file(b.join(".claude-plugin/plugin.json")).unwrap();
        std::fs::write(
            b.join("plugin.json"),
            r#"{"name":"beta","skills":["skills/two","skills/lower"]}"#,
        )
        .unwrap();
        std::fs::create_dir_all(b.join("skills/lower")).unwrap();
        std::fs::write(b.join("skills/lower/skill.md"), "---\nname: lower\n---\n").unwrap();
        let native = read_dir(&b, &ReadDirOptions::default()).unwrap();
        let inventory = fleet_plugins::Plugin::detect(&native).ok();
        assert!(
            inventory
                .as_ref()
                .is_some_and(|plugin| plugin.skills.iter().any(|skill| skill.name == "lower")),
            "the catalog lists the lower-case marker that agy copies"
        );
        let layout = inventory.unwrap().layout;
        let store = fleet_plugins::PluginStore::open(tmp.path().join("store")).unwrap();
        let source = store.ingest_map(&native).unwrap();
        let effective =
            fleet_plugins::build_effective(&store, &source, layout, &["lower".to_owned()].into())
                .unwrap();
        assert_eq!(effective.removed, ["lower"]);
        let enabled = store.root_path(&source);
        let disabled = store.root_path(&effective.plugin);
        let home = tmp.path().join("fleet-home");
        std::fs::create_dir(&home).unwrap();
        // The home is resolved once (macOS `/var` is a symlink).
        #[cfg(unix)]
        let base = std::fs::canonicalize(&home)
            .unwrap()
            .join("acp/antigravity/sel");
        #[cfg(windows)]
        let base = fleet_core::win_fs::canonicalize(&home)
            .unwrap()
            .join("acp/antigravity/sel");
        let catalog_before = tree(&catalog);

        let first = project(&folders(&home), std::slice::from_ref(&a)).unwrap();
        let (dir, first_id) = first.dir.unwrap();
        assert_eq!(dir.parent(), Some(base.as_path()));
        let files = agents_dir(&[read_dir(&a, &ReadDirOptions::default()).unwrap()]).files;
        assert!(
            holds_exactly(&dir, &files),
            "the agent's path is the built folder"
        );
        assert!(
            is_same_folder(&dir, first_id),
            "R3-D01: re-checked before use"
        );
        assert_eq!(
            first.skipped,
            [
                "plugin `alpha`: Antigravity gets only its selected skills; 1 other files were not \
              copied (it loses its commands)"
            ]
        );
        #[cfg(unix)]
        {
            assert_eq!(
                tree(&dir),
                [
                    (".agents".to_owned(), 0o555),
                    (".agents/plugins".to_owned(), 0o555),
                    (".agents/plugins/alpha".to_owned(), 0o555),
                    (".agents/plugins/alpha/plugin.json".to_owned(), 0o444),
                    (".agents/plugins/alpha/skills".to_owned(), 0o555),
                    (".agents/plugins/alpha/skills/one".to_owned(), 0o555),
                    (
                        ".agents/plugins/alpha/skills/one/SKILL.md".to_owned(),
                        0o444
                    ),
                ]
            );
            assert_eq!(
                std::fs::metadata(&dir).unwrap().permissions().mode() & 0o7777,
                0o555
            );
        }
        #[cfg(windows)]
        {
            let ro = fleet_core::win_fs::FILE_ATTRIBUTE_READONLY;
            assert_eq!(
                tree(&dir),
                [
                    (".agents".to_owned(), ro),
                    (".agents/plugins".to_owned(), ro),
                    (".agents/plugins/alpha".to_owned(), ro),
                    (".agents/plugins/alpha/plugin.json".to_owned(), ro),
                    (".agents/plugins/alpha/skills".to_owned(), ro),
                    (".agents/plugins/alpha/skills/one".to_owned(), ro),
                    (".agents/plugins/alpha/skills/one/SKILL.md".to_owned(), ro),
                ]
            );
        }

        let again = project(&folders(&home), std::slice::from_ref(&a)).unwrap();
        assert_eq!(again.dir.map(|(d, _)| d), Some(dir.clone()), "reused");
        let both = project(&folders(&home), &[a.clone(), enabled])
            .unwrap()
            .dir
            .unwrap()
            .0;
        assert!(
            both.join(".agents/plugins/beta/skills/lower/skill.md")
                .is_file()
        );
        let other = project(&folders(&home), &[a, disabled])
            .unwrap()
            .dir
            .unwrap()
            .0;
        assert_ne!(other, dir, "another selection, another folder");
        assert!(
            other
                .join(".agents/plugins/beta/skills/two/SKILL.md")
                .is_file()
        );
        assert!(!other.join(".agents/plugins/beta/skills/lower").exists());

        // The three selection folders were written only in base.
        let written: Vec<String> = tree(tmp.path())
            .into_iter()
            .map(|(p, _)| p)
            .filter(|p| !p.starts_with("catalog"))
            .filter(|p| !p.starts_with("store"))
            .filter(|p| !p.starts_with("fleet-home/acp/antigravity/sel/"))
            .collect();
        assert_eq!(
            written,
            [
                "fleet-home",
                "fleet-home/acp",
                "fleet-home/acp/antigravity",
                "fleet-home/acp/antigravity/sel",
            ]
        );
        assert_eq!(names(&base).len(), 3, "no staging leftovers");
        assert_eq!(tree(&catalog), catalog_before, "roots untouched");
        // A folder swapped after the check is not the same folder.
        let moved = tmp.path().join("moved");
        #[cfg(unix)]
        chmod(&dir, 0o755);
        #[cfg(windows)]
        fleet_core::win_fs::set_readonly_no_follow(&dir, false).unwrap();
        std::fs::rename(&dir, &moved).unwrap();
        std::fs::create_dir(&dir).unwrap();
        assert!(!is_same_folder(&dir, first_id));
        unseal(&moved);
        unseal(&both);
        unseal(&other);
    }

    /// A symlink at any level below `$FLEET_HOME` (`acp`, `antigravity`,
    /// `sel`) is refused, and nothing is written through it; a symlink under
    /// the selection's own name is never used: the selection gets the next
    /// name.
    #[cfg(unix)]
    #[test]
    fn symlinks_on_the_way_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let home = tmp.path().join("home");

        for (level, prepare) in [
            ("acp", ""),
            ("acp/antigravity", "acp"),
            ("acp/antigravity/sel", "acp/antigravity"),
        ] {
            std::fs::create_dir_all(home.join(prepare)).unwrap();
            std::os::unix::fs::symlink(&outside, home.join(level)).unwrap();
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(error.contains("symlink"), "{level}: {error}");
            assert_eq!(names(&outside), Vec::<String>::new(), "{level}");
            std::fs::remove_file(home.join(level)).unwrap();
        }

        let hash = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        unseal(&hash);
        std::fs::remove_dir_all(&hash).unwrap();
        std::os::unix::fs::symlink(&outside, &hash).unwrap();
        let next = project(&folders(&home), &[a]).unwrap().dir.unwrap().0;
        assert_eq!(next, PathBuf::from(format!("{}-1", hash.display())));
        assert_eq!(names(&outside), Vec::<String>::new());
        unseal(&next);
    }

    /// No fallback rename exists. Each refused publish names its cause in the
    /// `plugins_failed`
    /// reason.
    #[cfg(unix)]
    #[test]
    fn publish_failures_name_their_cause() {
        let dir = Path::new("sel/h");
        for e in [Errno::INVAL, Errno::NOSYS, Errno::NOTSUP] {
            assert!(
                publish_error(dir, e).contains("this file system has no no-replace rename"),
                "{e}"
            );
        }
        for e in [Errno::ACCESS, Errno::PERM] {
            assert!(
                publish_error(dir, e).contains("the OS refused to rename the sealed plugin folder"),
                "{e}"
            );
        }
        assert!(publish_error(dir, Errno::IO).starts_with("publishing sel/h"));
    }

    /// Fleet creates its levels with mode `0700`, and
    /// refuses a level (here `sel`, or a parent of it) that group or others
    /// can write; nothing is published under it.
    #[cfg(unix)]
    #[test]
    fn a_group_writable_level_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        for level in ["acp", "acp/antigravity", "acp/antigravity/sel"] {
            let mode = std::fs::metadata(home.join(level))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700, "{level} is created private");
        }
        unseal(&dir);
        std::fs::remove_dir_all(&dir).unwrap();
        for (level, bits) in [("acp/antigravity/sel", 0o770), ("acp", 0o702)] {
            chmod(&home.join(level), bits);
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(
                error.contains("writable by group or others"),
                "{level}: {error}"
            );
            chmod(&home.join(level), 0o700);
        }
        assert_eq!(
            names(&home.join("acp/antigravity/sel")),
            Vec::<String>::new()
        );
    }

    /// When the publishing rename fails, nothing is published and the
    /// staging folder is gone.
    #[test]
    fn a_failed_publish_leaves_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let files = agents_dir(&[read_dir(&a, &ReadDirOptions::default()).unwrap()]).files;
        let base = tmp.path().join("base");
        std::fs::create_dir(&base).unwrap();
        // The target's parent is missing: the rename fails after sealing.
        let dir = base.join("missing/name");
        let error = build(&base, &dir, &files).unwrap_err();
        assert!(error.contains("publishing"), "{error}");
        assert_eq!(names(&base), Vec::<String>::new(), "no staging leftover");
    }

    /// When the OS refuses to rename the sealed folder, the reason says so,
    /// nothing is published and the staging folder is gone.
    #[cfg(unix)]
    #[test]
    fn a_refused_rename_is_named_in_the_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let files = agents_dir(&[read_dir(&a, &ReadDirOptions::default()).unwrap()]).files;
        let base = tmp.path().join("base");
        let locked = tmp.path().join("locked");
        std::fs::create_dir(&base).unwrap();
        std::fs::create_dir(&locked).unwrap();
        chmod(&locked, 0o555);
        let error = build(&base, &locked.join("name"), &files).unwrap_err();
        chmod(&locked, 0o755);
        assert!(
            error.contains("the OS refused to rename the sealed plugin folder"),
            "{error}"
        );
        assert_eq!(names(&base), Vec::<String>::new(), "no staging leftover");
        assert_eq!(names(&locked), Vec::<String>::new(), "nothing published");
    }

    /// `$FLEET_HOME` itself must be the person's and not writable by
    /// group or others.
    #[cfg(unix)]
    #[test]
    fn a_group_writable_home_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        chmod(&home, 0o770);
        let error = project(&folders(&home), &[a]).unwrap_err();
        assert!(error.contains("the fleet home"), "{error}");
        assert!(error.contains("writable by group or others"), "{error}");
        assert_eq!(names(&home), Vec::<String>::new(), "nothing created");
    }

    /// A plugin root that is a symlink is not followed; it is named,
    /// and the other roots still load.
    #[cfg(unix)]
    #[test]
    fn a_symlinked_root_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let b = plugin(&catalog, "beta", "two");
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&b, &link).unwrap();
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let out = project(&folders(&home), &[a, link]).unwrap();
        let dir = out.dir.unwrap().0;
        assert!(dir.join(".agents/plugins/alpha/plugin.json").is_file());
        assert!(!dir.join(".agents/plugins/beta").exists());
        assert!(
            out.skipped[0].contains("is a symlink; fleet does not follow it"),
            "{:?}",
            out.skipped
        );
        unseal(&dir);
    }

    /// On macOS, Fleet's levels carry no ACL entry that allows a
    /// change: one inherited from `$FLEET_HOME` is removed when a level is
    /// created, and a level that has one is refused.
    #[cfg(target_os = "macos")]
    #[test]
    fn write_acls_are_removed_or_refused() {
        let acl = |op: &str, entry: &str, path: &Path| {
            let ok = std::process::Command::new("/bin/chmod")
                .args([op, entry])
                .arg(path)
                .status()
                .unwrap()
                .success();
            assert!(ok, "chmod {op} {entry}");
        };
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        // Inherited by every new folder below the home (read-only, so the
        // home itself is accepted).
        acl(
            "+a",
            "everyone allow list,search,file_inherit,directory_inherit",
            &home,
        );
        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        let has_acl = |path: &Path| {
            let out = std::process::Command::new("/bin/ls")
                .arg("-led")
                .arg(path)
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).lines().count() > 1
        };
        for level in ["acp", "acp/antigravity", "acp/antigravity/sel"] {
            assert!(
                !has_acl(&home.join(level)),
                "{level}: inherited entries removed"
            );
        }
        assert!(refuse_write_acl(&dir).is_ok(), "the published folder");
        let sel = home.join("acp/antigravity/sel");
        acl("+a", "everyone allow add_file", &sel);
        let error = project(&folders(&home), &[a]).unwrap_err();
        assert!(error.contains("ACL entry that allows a change"), "{error}");
        clear_acl(&sel).unwrap();
        unseal(&dir);
    }

    /// Gate item 4: a cleanup that fails is reported, not dropped.
    #[cfg(unix)]
    #[test]
    fn a_failed_cleanup_is_reported() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("locked");
        let stage = parent.join(".tmp-x");
        std::fs::create_dir_all(stage.join("a")).unwrap();
        chmod(&parent, 0o555);
        let error = discard(&stage).unwrap_err();
        chmod(&parent, 0o755);
        assert!(error.contains("removing the staging folder"), "{error}");
        assert_eq!(
            with_cleanup("built".to_owned(), Err("cleanup".to_owned())),
            "built; also cleanup"
        );
        assert_eq!(with_cleanup("built".to_owned(), Ok(())), "built");
        discard(&stage).unwrap();
    }

    /// Gate item 6: what reaches session events never carries an absolute
    /// path: plugin roots are named by their folder name, and `$FLEET_HOME`
    /// stands for the home.
    #[cfg(unix)]
    #[test]
    fn event_texts_carry_no_absolute_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let private = tmp.path().to_string_lossy().into_owned();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let link = tmp.path().join("link-root");
        std::os::unix::fs::symlink(&a, &link).unwrap();
        let fifo = plugin(&catalog, "fifo", "f");
        let made = std::process::Command::new("/usr/bin/mkfifo")
            .arg(fifo.join("skills/f/pipe"))
            .status()
            .unwrap()
            .success();
        assert!(made);
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();

        let skipped = project(&folders(&home), &[a.clone(), link]).unwrap();
        let unreadable = project(&folders(&home), &[fifo]).unwrap_err();
        chmod(&home.join("acp"), 0o777);
        let level = project(&folders(&home), &[a]).unwrap_err();
        chmod(&home.join("acp"), 0o700);
        for text in skipped.skipped.iter().chain([&unreadable, &level]) {
            assert!(!text.contains(&private), "{text}");
        }
        assert!(skipped.skipped[0].contains("`link-root` is a symlink"));
        assert!(unreadable.contains("`skills/f/pipe` is a symlink or a special file"));
        assert!(level.contains("$FLEET_HOME/acp"), "{level}");
        unseal(&skipped.dir.unwrap().0);
    }

    /// Gate items 4 and 5 (macOS): a write ACL that appears in the sealed
    /// staging tree is caught before the rename, so nothing is published;
    /// a reused folder with one on a nested file is not reused; the home's
    /// own ACL is checked.
    #[cfg(target_os = "macos")]
    #[test]
    fn acl_checks_cover_the_staging_tree_reused_folders_and_the_home() {
        fn add_acl(path: &Path) {
            let ok = std::process::Command::new("/bin/chmod")
                .args(["+a", "everyone allow write"])
                .arg(path)
                .status()
                .unwrap()
                .success();
            assert!(ok);
        }
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();

        AFTER_SEAL.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(|stage: &Path| {
                add_acl(&stage.join(".agents/plugins/alpha/plugin.json"));
            }));
        });
        let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
        AFTER_SEAL.with(|hook| *hook.borrow_mut() = None);
        assert!(error.contains("ACL entry that allows a change"), "{error}");
        let base = home.join("acp/antigravity/sel");
        assert_eq!(names(&base), Vec::<String>::new(), "nothing published");

        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        add_acl(&dir.join(".agents/plugins/alpha/plugin.json"));
        let next = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        assert_eq!(next, PathBuf::from(format!("{}-1", dir.display())));

        add_acl(&home);
        let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
        assert!(error.contains("$FLEET_HOME has an ACL entry"), "{error}");
        // A symlinked home is resolved once: the ACL of its target counts.
        let link = tmp.path().join("home-link");
        std::os::unix::fs::symlink(&home, &link).unwrap();
        let error = project(&folders(&link), &[a]).unwrap_err();
        assert!(error.contains("has an ACL entry"), "{error}");
        clear_acl(&home).unwrap();
        unseal(&dir);
        unseal(&next);
    }

    /// A relative `$FLEET_HOME` still gives an absolute folder (an ACP
    /// additional directory must be absolute).
    #[cfg(unix)]
    #[test]
    fn a_relative_home_gives_an_absolute_folder() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let cwd = std::env::current_dir().unwrap();
        let mut relative = PathBuf::new();
        for _ in cwd.components().skip(1) {
            relative.push("..");
        }
        relative.push(home.strip_prefix("/").unwrap());
        assert!(relative.is_relative());
        let dir = project(&folders(&relative), &[a]).unwrap().dir.unwrap().0;
        assert!(dir.is_absolute(), "{}", dir.display());
        assert!(dir.join(".agents/plugins/alpha/plugin.json").is_file());
        unseal(&dir);
    }

    /// An existing folder is used only when it holds exactly the selection,
    /// sealed and with one link per file. Otherwise fleet never changes or
    /// moves it (a session may use it): it builds the next name.
    #[test]
    fn a_bad_folder_is_left_alone_and_a_new_one_is_built() {
        type Tamper = fn(&Path, &Path);
        let tampers: [(&str, Tamper); 7] = [
            ("changed", |dir, _| {
                std::fs::write(
                    dir.join(".agents/plugins/alpha/skills/one/SKILL.md"),
                    "evil",
                )
                .unwrap();
            }),
            ("extra file", |dir, _| {
                std::fs::write(dir.join(".agents/plugins/alpha/x.md"), "x").unwrap();
            }),
            ("missing", |dir, _| {
                std::fs::remove_file(dir.join(".agents/plugins/alpha/plugin.json")).unwrap();
            }),
            ("empty folder", |dir, _| {
                std::fs::create_dir(dir.join(".agents/plugins/alpha/empty")).unwrap();
            }),
            ("writable folder", |_, _| {}),
            ("writable top", |_, _| {}),
            ("hard link", |dir, tmp| {
                std::fs::hard_link(
                    dir.join(".agents/plugins/alpha/plugin.json"),
                    tmp.join("link"),
                )
                .unwrap();
            }),
        ];
        for (what, tamper) in tampers {
            let tmp = tempfile::tempdir().unwrap();
            let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
            let home = tmp.path().join("home");
            std::fs::create_dir(&home).unwrap();
            let dir = project(&folders(&home), std::slice::from_ref(&a))
                .unwrap()
                .dir
                .unwrap()
                .0;
            unseal(&dir);
            tamper(&dir, tmp.path());
            // Seal it again: only the tampering differs.
            #[cfg(unix)]
            {
                for (rel, _) in tree(&dir) {
                    let path = dir.join(&rel);
                    chmod(&path, if path.is_dir() { 0o555 } else { 0o444 });
                }
                chmod(&dir, 0o555);
                match what {
                    "writable folder" => chmod(&dir.join(".agents/plugins/alpha"), 0o755),
                    "writable top" => chmod(&dir, 0o755),
                    _ => {}
                }
            }
            #[cfg(windows)]
            {
                for (rel, _) in tree(&dir) {
                    let path = dir.join(&rel);
                    fleet_core::win_fs::set_readonly_no_follow(&path, true).unwrap();
                }
                fleet_core::win_fs::set_readonly_no_follow(&dir, true).unwrap();
                match what {
                    "writable folder" => fleet_core::win_fs::set_readonly_no_follow(
                        &dir.join(".agents/plugins/alpha"),
                        false,
                    )
                    .unwrap(),
                    "writable top" => {
                        fleet_core::win_fs::set_readonly_no_follow(&dir, false).unwrap();
                    }
                    _ => {}
                }
            }
            let before = tree(&dir);
            let next = project(&folders(&home), std::slice::from_ref(&a))
                .unwrap()
                .dir
                .unwrap()
                .0;
            assert_eq!(
                next,
                PathBuf::from(format!("{}-1", dir.display())),
                "{what}"
            );
            assert_eq!(tree(&dir), before, "{what}: the old folder is untouched");
            #[cfg(unix)]
            if what == "hard link" {
                let mode = std::fs::metadata(tmp.path().join("link")).unwrap();
                assert_eq!(mode.permissions().mode() & 0o7777, 0o444, "{what}");
            }
            #[cfg(windows)]
            if what == "hard link" {
                let file =
                    fleet_core::win_fs::open_file_no_follow(&tmp.path().join("link")).unwrap();
                let id = fleet_core::win_fs::file_identity(&file).unwrap();
                assert_ne!(
                    id.attributes & fleet_core::win_fs::FILE_ATTRIBUTE_READONLY,
                    0
                );
            }
            let again = project(&folders(&home), std::slice::from_ref(&a))
                .unwrap()
                .dir
                .unwrap()
                .0;
            assert_eq!(again, next, "{what}: the new folder is reused");
            unseal(&dir);
            unseal(&next);
        }
    }

    /// Sessions that open at the same time, with the same or different
    /// selections, all succeed on a fresh home; the same selection shares
    /// one folder.
    #[test]
    fn concurrent_projections_all_succeed() {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let roots = [
            plugin(&catalog, "alpha", "one"),
            plugin(&catalog, "beta", "two"),
        ];
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let dirs: Vec<(usize, PathBuf)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..12)
                .map(|n| {
                    let (home, roots) = (&home, &roots);
                    scope.spawn(move || {
                        let pick = n % 2;
                        let dir = project(&folders(home), &roots[pick..=pick])
                            .unwrap()
                            .dir
                            .unwrap()
                            .0;
                        (pick, dir)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        for pick in 0..2 {
            let mut same: Vec<&PathBuf> = dirs
                .iter()
                .filter(|(p, _)| *p == pick)
                .map(|(_, d)| d)
                .collect();
            same.dedup();
            assert_eq!(same.len(), 1, "{dirs:?}");
            unseal(same[0]);
        }
        let base = home.join("acp/antigravity/sel");
        assert_eq!(names(&base).len(), 2, "no leftovers");
    }

    /// A selection over the copy cap (summed over its roots) is refused
    /// with a clear error before anything is written.
    #[test]
    fn a_selection_over_the_cap_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let roots: Vec<PathBuf> = ["alpha", "beta"]
            .iter()
            .map(|name| {
                let root = plugin(&catalog, name, "one");
                // Sparse: over half the byte cap, written in no time.
                std::fs::File::create(root.join("bulk.bin"))
                    .unwrap()
                    .set_len(MAX_SELECTION_BYTES / 2 + 1)
                    .unwrap();
                root
            })
            .collect();
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        let one = project(&folders(&home), &roots[..1])
            .unwrap()
            .dir
            .unwrap()
            .0;
        unseal(&one);
        let error = project(&folders(&home), &roots).unwrap_err();
        assert!(error.contains("larger than fleet copies"), "{error}");
        let base = home.join("acp/antigravity/sel");
        assert_eq!(names(&base).len(), 1);
    }

    #[cfg(windows)]
    #[test]
    fn windows_junctions_on_levels_and_roots_are_refused() {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        fn make_junction(link: &Path, target: &Path) {
            let status = Command::new("cmd.exe")
                .args(["/C", "mklink", "/J"])
                .arg(link)
                .arg(target)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()
                .unwrap();
            assert!(status.success(), "mklink /J failed");
        }

        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let b = plugin(&catalog, "beta", "two");
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let home = tmp.path().join("home");

        for (level, prepare) in [
            (&["acp"][..], &[][..]),
            (&["acp", "antigravity"][..], &["acp"][..]),
            (
                &["acp", "antigravity", "sel"][..],
                &["acp", "antigravity"][..],
            ),
        ] {
            let mut parent = home.clone();
            for part in prepare {
                parent.push(part);
            }
            std::fs::create_dir_all(&parent).unwrap();
            let mut link = home.clone();
            for part in level {
                link.push(part);
            }
            make_junction(&link, &outside);
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(error.contains("symlink"), "{level:?}: {error}");
            assert_eq!(names(&outside), Vec::<String>::new(), "{level:?}");
            fleet_core::win_fs::remove_dir_all_no_follow(&link).unwrap();
        }

        // Junction at a plugin root is refused without loading it while other roots load.
        let link_root = tmp.path().join("link-root");
        make_junction(&link_root, &b);
        let out = project(&folders(&home), &[a.clone(), link_root.clone()]).unwrap();
        let dir = out.dir.unwrap().0;
        assert!(dir.join(".agents/plugins/alpha/plugin.json").is_file());
        assert!(!dir.join(".agents/plugins/beta").exists());
        assert!(
            out.skipped[0].contains("is a symlink; fleet does not follow it"),
            "{:?}",
            out.skipped
        );
        fleet_core::win_fs::remove_dir_all_no_follow(&link_root).unwrap();

        // Junction at selection hash slot is never written into; next slot `-1` is used.
        fleet_core::win_fs::remove_dir_all_no_follow(&dir).unwrap();
        make_junction(&dir, &outside);
        let next = project(&folders(&home), &[a]).unwrap().dir.unwrap().0;
        assert_eq!(next, PathBuf::from(format!("{}-1", dir.display())));
        assert_eq!(names(&outside), Vec::<String>::new());
        fleet_core::win_fs::remove_dir_all_no_follow(&dir).unwrap();
        unseal(&next);
    }
}
