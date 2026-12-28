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
#[cfg(windows)]
const FILE_ATTRIBUTE_READONLY: u32 = 0x0001;
#[cfg(windows)]
const FILE_DELETE_CHILD: u32 = 0x0040;
#[cfg(windows)]
const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;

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
    project_in(folders, roots).map_err(|e| hide_home(&e, &folders.home))
}

#[cfg(unix)]
pub(crate) fn hide_home(error: &str, home: &Path) -> String {
    let forms: Vec<String> = [std::path::absolute(home).ok(), fs::canonicalize(home).ok()]
        .into_iter()
        .flatten()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    fleet_core::private_paths::hide_with(error, &forms, None)
}

#[cfg(all(windows, test))]
thread_local! {
    static HOME_FORMS_THREAD_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(all(windows, test))]
pub(crate) fn home_forms_thread_calls() -> usize {
    HOME_FORMS_THREAD_CALLS.with(std::cell::Cell::get)
}

#[cfg(all(windows, test))]
type SharingRetryHook = Box<dyn FnMut(usize)>;

#[cfg(all(windows, test))]
thread_local! {
    static SHARING_RETRY_HOOK: std::cell::RefCell<Option<SharingRetryHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(windows, test))]
pub(crate) fn with_sharing_retry_hook<R>(
    hook: impl FnMut(usize) + 'static,
    f: impl FnOnce() -> R,
) -> R {
    struct Reset(Option<SharingRetryHook>);
    impl Drop for Reset {
        fn drop(&mut self) {
            SHARING_RETRY_HOOK.with(|slot| *slot.borrow_mut() = self.0.take());
        }
    }
    let prev = SHARING_RETRY_HOOK.with(|slot| slot.borrow_mut().replace(Box::new(hook)));
    let _reset = Reset(prev);
    f()
}

#[cfg(windows)]
pub(crate) fn retry_sharing<T>(op: impl FnMut() -> std::io::Result<T>) -> std::io::Result<T> {
    let deadline = std::time::Instant::now() + fleet_core::win_ipc_acl::SHARING_RETRY_BUDGET;
    fleet_core::win_fs::retry_sharing_until(deadline, op, |attempt| {
        #[cfg(test)]
        SHARING_RETRY_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook(attempt);
            }
        });
        #[cfg(not(test))]
        let _ = attempt;
    })
}

#[cfg(windows)]
pub(crate) fn home_redaction_forms(home: &Path) -> Vec<String> {
    use fleet_core::win_fs as w;

    #[cfg(test)]
    HOME_FORMS_THREAD_CALLS.with(|c| c.set(c.get() + 1));

    // Always include the supplied home spelling lexically so non-local paths
    // (such as UNC shares) are masked without touching the network or filesystem.
    let mut paths = vec![home.to_path_buf()];
    if let Ok(drive) = extract_local_drive_letter(home) {
        if let Ok(abs) = std::path::absolute(home)
            && extract_local_drive_letter(&abs).is_ok()
        {
            paths.push(abs);
        }
        if let Some(final_path) = w::ensure_local_drive_letter(drive)
            .ok()
            .and_then(|()| w::open_dir_walk_no_follow(home).ok())
            .filter(|handle| w::ensure_handle_on_local_disk(handle).is_ok())
            .and_then(|handle| w::handle_final_path(&handle).ok())
            && extract_local_drive_letter(&final_path).is_ok()
        {
            paths.push(final_path);
        }
    }
    let mut forms: Vec<String> = paths
        .into_iter()
        .flat_map(|p| {
            let raw = p.to_string_lossy().into_owned();
            let stripped = w::strip_verbatim(&raw);
            [raw, stripped]
        })
        .map(|s| s.trim_end_matches(['\\', '/']).to_owned())
        .filter(|s| w::strip_verbatim(s).len() > 3)
        .collect();
    forms.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    forms.dedup();
    forms
}

#[cfg(windows)]
pub(crate) fn hide_home_forms(error: &str, forms: &[String]) -> String {
    forms.iter().fold(error.to_owned(), |acc, form| {
        replace_ascii_ci_bounded(&acc, form, "$FLEET_HOME")
    })
}

#[cfg(windows)]
pub(crate) fn hide_home(error: &str, home: &Path) -> String {
    hide_home_forms(error, &home_redaction_forms(home))
}

#[cfg(windows)]
fn replace_ascii_ci_bounded(text: &str, needle: &str, with: &str) -> String {
    if needle.is_empty() {
        return text.to_owned();
    }
    let norm = |s: &str| s.to_ascii_lowercase().replace('/', "\\");
    let (norm_text, norm_needle) = (norm(text), norm(needle));
    let (mut out, mut start) = (String::with_capacity(text.len()), 0);
    while let Some(rel) = norm_text[start..].find(&norm_needle) {
        let idx = start + rel;
        let end = idx + needle.len();
        let lead_ok = text[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_alphanumeric() && c != '_' && c != '-');
        let trail_ok = text[end..].chars().next().is_none_or(|c| {
            c.is_whitespace() || matches!(c, '\\' | '/' | ':' | '"' | '\'' | '`' | ')' | ',' | ';')
        });
        if lead_ok && trail_ok {
            out.push_str(&text[start..idx]);
            out.push_str(with);
            start = end;
        } else {
            let next = text[idx..]
                .chars()
                .next()
                .map_or(text.len(), |c| idx + c.len_utf8());
            out.push_str(&text[start..next]);
            start = next;
        }
    }
    out.push_str(&text[start..]);
    out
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
        if is_symlink_or_reparse(root) {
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

#[cfg(unix)]
fn is_symlink_or_reparse(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
}

#[cfg(windows)]
fn is_symlink_or_reparse(path: &Path) -> bool {
    use std::os::windows::fs::MetadataExt as _;
    fs::symlink_metadata(path).is_ok_and(|m| {
        m.file_type().is_symlink()
            || (m.file_attributes() & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0
    })
}

#[cfg(windows)]
struct CheckedBase(PathBuf, fleet_core::win_fs::PinnedParent, Vec<fs::File>);

#[cfg(windows)]
impl CheckedBase {
    fn dir(&self) -> &fs::File {
        self.2.last().unwrap_or_else(|| self.1.dir())
    }
}

#[cfg(windows)]
impl std::ops::Deref for CheckedBase {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

#[cfg(windows)]
type BaseDir = CheckedBase;
#[cfg(not(windows))]
type BaseDir = PathBuf;

/// `<home>/<under>`, absolute, with every level below `home` a real folder
/// (created when missing; a symlink or a file is refused).
fn base_dir(folders: &PluginFolders) -> Result<BaseDir, String> {
    #[cfg(not(windows))]
    let mut dir = checked_fleet_home(&folders.home)?;
    #[cfg(windows)]
    let ((mut dir, home), mut levels) = (checked_fleet_home_pinned(&folders.home)?, Vec::new());
    for part in folders.under.components() {
        let Component::Normal(part) = part else {
            return Err(format!(
                "the plugin folder base {} is not a plain relative path",
                folders.under.display()
            ));
        };
        #[cfg(windows)]
        if part
            .to_str()
            .is_none_or(fleet_core::file_uri::is_invalid_windows_component)
        {
            return Err(format!(
                "the plugin folder base {} has an invalid component",
                folders.under.display()
            ));
        }
        dir.push(part);
        #[cfg(not(windows))]
        real_dir(&dir)?;
        #[cfg(windows)]
        {
            use fleet_core::{win_fs as w, win_ipc_acl as acl};
            tests::before_create_level(&dir);
            let parent = levels.last().unwrap_or_else(|| home.dir());
            let child = acl::create_or_verify_private_child_dir_pinned(parent, part)
                .map_err(|e| map_level_err(&dir, &e))?;
            w::ensure_handle_on_local_disk(&child)
                .map_err(|e| format!("reading {}: {e}", dir.display()))?;
            levels.push(child);
        }
    }
    #[cfg(not(windows))]
    return Ok(dir);
    #[cfg(windows)]
    Ok(CheckedBase(dir, home, levels))
}

/// Resolves `$FLEET_HOME` once and checks the folder it names: owned by this
/// user, private to this user, and without an ACL entry that grants foreign
/// changes. Every check and every path below uses the returned folder.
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

/// Checks `$FLEET_HOME` on Windows without following reparse points: requires
/// an absolute local drive path, local disk volume, real folder, and an
/// owner-only protected DACL.
///
/// # Errors
///
/// The reason, when the home is missing, invalid, remote, a reparse point, or
/// not private to this user.
#[cfg(windows)]
fn checked_fleet_home_pinned(
    home: &Path,
) -> Result<(PathBuf, fleet_core::win_fs::PinnedParent), String> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let drive = extract_local_drive_letter(home)?;
    w::ensure_local_drive_letter(drive)
        .map_err(|e| format!("the fleet home {}: {e}", home.display()))?;
    let pinned =
        w::open_dir_walk_pinned_no_follow(home).map_err(|e| map_home_open_err(home, &e))?;
    let dir_handle = pinned.dir();
    w::ensure_handle_on_local_disk(dir_handle)
        .map_err(|e| format!("the fleet home {}: {e}", home.display()))?;
    acl::verify_private_handle(dir_handle, true).map_err(|e| {
        format!(
            "the fleet home {} is not private to this user ({e}); fleet refuses it for plugin \
             folders",
            home.display()
        )
    })?;
    let final_path =
        w::handle_final_path(dir_handle).map_err(|e| format!("reading {}: {e}", home.display()))?;
    let path = PathBuf::from(w::strip_verbatim(&final_path.to_string_lossy()));
    Ok((path, pinned))
}

#[cfg(windows)]
pub fn checked_fleet_home(home: &Path) -> Result<PathBuf, String> {
    checked_fleet_home_pinned(home).map(|(path, _)| path)
}

/// Checks one fleet-owned folder level below the home, or creates it: a
/// real folder (never a symlink) private to this user. A concurrent creation
/// is fine.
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
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let drive = extract_local_drive_letter(dir)?;
    w::ensure_local_drive_letter(drive).map_err(|e| format!("reading {}: {e}", dir.display()))?;
    let (parent, leaf) =
        w::open_parent_and_leaf_no_follow(dir).map_err(|e| map_level_err(dir, &e))?;
    let parent_ro = w::reopen_dir_handle_no_follow(parent.dir(), w::DIR_READ_ACCESS, w::SHARE_ALL)
        .map_err(|e| map_level_err(dir, &e))?;
    w::ensure_handle_on_local_disk(&parent_ro)
        .map_err(|e| format!("reading {}: {e}", dir.display()))?;
    acl::verify_private_handle(&parent_ro, true).map_err(|e| {
        format!(
            "{} parent is not private to this user ({e}); fleet refuses it for plugin folders",
            dir.display()
        )
    })?;
    drop(parent_ro);
    tests::before_create_level(dir);
    let child = acl::create_or_verify_private_child_dir(parent.dir(), &leaf)
        .map_err(|e| map_level_err(dir, &e))?;
    w::ensure_handle_on_local_disk(&child)
        .map_err(|e| format!("reading {}: {e}", dir.display()))?;
    drop(parent);
    Ok(())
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

#[cfg(target_os = "macos")]
fn acl_command(program: &str) -> std::process::Command {
    let mut command = std::process::Command::new(program);
    command.env_clear();
    command
}

/// Removes every ACL entry of `path`, inherited ones included (macOS
/// `chmod -N`), so nothing fleet creates inherits a grant.
#[cfg(target_os = "macos")]
pub(crate) fn clear_acl(path: &Path) -> Result<(), String> {
    let status = acl_command("/bin/chmod")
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
    let out = acl_command("/bin/ls")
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
pub(crate) fn clear_acl(_: &Path) -> Result<(), String> {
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

#[cfg(all(unix, not(target_os = "macos")))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "same signature as the macOS version"
)]
fn refuse_write_acl_tree(_: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(windows)]
fn extract_local_drive_letter(path: &Path) -> Result<u8, String> {
    let err = || {
        format!(
            "the fleet home {} must be an absolute local drive path",
            path.display()
        )
    };
    let raw = path
        .to_str()
        .filter(|s| !s.contains('\0'))
        .ok_or_else(err)?;
    let body = match raw.strip_prefix(r"\\?\") {
        Some(rest) if rest.contains('/') => return Err(err()),
        Some(rest) => rest,
        None => raw,
    };
    fleet_core::file_uri::is_windows_drive_path(body)
        .then(|| body.as_bytes()[0])
        .ok_or_else(err)
}

#[cfg(windows)]
fn is_reparse_err(err: &std::io::Error) -> bool {
    err.kind() == ErrorKind::PermissionDenied
        && err
            .get_ref()
            .is_some_and(|src| src.to_string() == "reparse point")
}

#[cfg(windows)]
fn map_home_open_err(home: &Path, err: &std::io::Error) -> String {
    if is_reparse_err(err) {
        format!(
            "the fleet home {} is a symlink or crosses a reparse point; fleet refuses it for \
             plugin folders",
            home.display()
        )
    } else if err.kind() == ErrorKind::NotADirectory {
        format!("the fleet home {} is not a folder", home.display())
    } else {
        format!("the fleet home {}: {err}", home.display())
    }
}

#[cfg(windows)]
fn map_level_err(dir: &Path, err: &std::io::Error) -> String {
    if is_reparse_err(err) || err.kind() == ErrorKind::NotADirectory {
        format!(
            "{} is a symlink or a file; fleet needs a real folder inside FLEET_HOME",
            dir.display()
        )
    } else if err.kind() == ErrorKind::PermissionDenied {
        format!(
            "{} is not private to this user ({err}); fleet refuses it for plugin folders",
            dir.display()
        )
    } else {
        format!("reading {}: {err}", dir.display())
    }
}

#[cfg(windows)]
fn validate_file_map(files: &FileMap) -> Result<(), String> {
    let mut seen: std::collections::BTreeMap<String, (&str, bool)> =
        std::collections::BTreeMap::new();
    for path in files.keys() {
        let raw = path.as_str();
        if let Some(bad) = raw
            .split('/')
            .find(|seg| fleet_core::file_uri::is_invalid_windows_component(seg))
        {
            return Err(format!("invalid Windows path component `{bad}` in `{raw}`"));
        }
        for (idx, _) in raw.match_indices('/') {
            let dir_rel = &raw[..idx];
            let key = dir_rel.to_uppercase();
            if let Some(&(other, is_dir)) = seen.get(&key) {
                if !is_dir || other != dir_rel {
                    return Err(format!(
                        "case-insensitive path collision between `{other}` and `{raw}`"
                    ));
                }
            } else {
                seen.insert(key, (dir_rel, true));
            }
        }
        let key = raw.to_uppercase();
        if let Some((other, _)) = seen.insert(key, (raw, false)) {
            return Err(format!(
                "case-insensitive path collision between `{other}` and `{raw}`"
            ));
        }
    }
    Ok(())
}

#[cfg(windows)]
fn open_sealed_dir(dir: &Path) -> std::io::Result<fs::File> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};
    let handle = retry_sharing(|| w::open_dir_walk_no_follow(dir))?;
    w::ensure_handle_on_local_disk(&handle)?;
    acl::verify_sealed_dir_handle(&handle)?;
    Ok(handle)
}

#[cfg(windows)]
fn walk_private_tree_handle(
    root: &fs::File,
    label: &Path,
    mut visit: impl FnMut(&fs::File, &str, bool) -> Result<(), String>,
) -> Result<(), String> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let acl_err = |e: std::io::Error| {
        format!(
            "a folder or file in {} has an ACL entry that allows a change ({e}); fleet does not \
             reuse it",
            label.display()
        )
    };
    w::ensure_handle_on_local_disk(root).map_err(acl_err)?;
    acl::verify_sealed_dir_handle(root).map_err(acl_err)?;
    visit(root, "", true)?;

    let mut stack: Vec<(fs::File, String)> = Vec::new();
    let mut step_dir = |dir_h: &fs::File,
                        base_rel: &str,
                        push: &mut Vec<(fs::File, String)>|
     -> Result<(), String> {
        let mut entries = Vec::new();
        w::visit_dir_entries(dir_h, |name, attrs| {
            entries.push((name, attrs));
            true
        })
        .map_err(acl_err)?;
        for (os_name, attrs) in entries {
            let Some(name) = os_name.to_str() else {
                return Err(format!("non-UTF-8 entry in {}", label.display()));
            };
            if fleet_core::file_uri::is_invalid_windows_component(name)
                || (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0
            {
                return Err(format!(
                    "a folder or file in {} is a symlink or reparse point; fleet does not reuse it",
                    label.display()
                ));
            }
            let rel = if base_rel.is_empty() {
                name.to_owned()
            } else {
                format!("{base_rel}/{name}")
            };
            let is_dir = (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0;
            let (acc, kind) = if is_dir {
                (w::DIR_READ_ACCESS, w::ChildKind::Directory)
            } else {
                (w::FILE_GENERIC_READ | w::READ_CONTROL, w::ChildKind::File)
            };
            let child = w::open_child_no_follow(
                dir_h,
                &os_name,
                acc,
                w::SHARE_ALL,
                w::ChildDisposition::OpenExisting,
                kind,
            )
            .map_err(acl_err)?;
            if is_dir {
                acl::verify_sealed_dir_handle(&child).map_err(acl_err)?;
            } else {
                acl::verify_sealed_file_handle(&child).map_err(acl_err)?;
            }
            visit(&child, &rel, is_dir)?;
            if is_dir {
                push.push((child, rel));
            }
        }
        Ok(())
    };

    step_dir(root, "", &mut stack)?;
    while let Some((dir_h, base_rel)) = stack.pop() {
        step_dir(&dir_h, &base_rel, &mut stack)?;
    }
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

/// Checks whether an existing folder can be reused directly.
#[cfg(unix)]
fn reusable_folder(dir: &Path, files: &FileMap) -> bool {
    holds_exactly(dir, files) && refuse_write_acl_tree(dir).is_ok()
}

#[cfg(windows)]
enum Candidate {
    Reuse((u64, u64)),
    Skip,
    Missing,
}

/// Checks content and ACLs in one pass on Windows.
#[cfg(windows)]
fn check_candidate(base: &CheckedBase, dir: &Path, files: &FileMap) -> Result<Candidate, String> {
    use ErrorKind as K;
    use fleet_core::win_fs::{self as w, ChildDisposition::OpenExisting, ChildKind::Directory};
    let Some(name) = dir.file_name() else {
        return Ok(Candidate::Skip);
    };
    let (acc, sh) = (w::DIR_READ_ACCESS, w::SHARE_ALL);
    match retry_sharing(|| {
        w::open_child_no_follow(base.dir(), name, acc, sh, OpenExisting, Directory)
    }) {
        Ok(h) if holds_exactly_handle(&h, dir, files) => {
            identity_from_handle(&h, dir).map(Candidate::Reuse)
        }
        Ok(_) => Ok(Candidate::Skip),
        Err(e) if e.raw_os_error() == Some(32) => Ok(Candidate::Skip),
        Err(e) => match e.kind() {
            K::NotFound => Ok(Candidate::Missing),
            K::NotADirectory | K::InvalidInput | K::PermissionDenied => Ok(Candidate::Skip),
            _ => Err(format!("reading {}: {e}", dir.display())),
        },
    }
}

/// Finds or builds a valid folder for `files` in `base`; returns its path.
fn publish(base: &BaseDir, hash: &str, files: &FileMap) -> Result<(PathBuf, (u64, u64)), String> {
    for n in 0..MAX_CANDIDATES {
        let dir = base.join(if n == 0 {
            hash.to_owned()
        } else {
            format!("{hash}-{n}")
        });
        #[cfg(windows)]
        match check_candidate(base, &dir, files)? {
            Candidate::Reuse(id) => return Ok((dir, id)),
            Candidate::Skip => continue,
            Candidate::Missing => {}
        }
        #[cfg(not(windows))]
        match fs::symlink_metadata(&dir) {
            // An existing entry is used only when it is exactly the
            // selection, and is never changed.
            // A write ACL anywhere in it makes it as bad as a changed file.
            Ok(_) => {
                if reusable_folder(&dir, files) {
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
        #[cfg(windows)]
        if let Ok(Candidate::Reuse(id)) = check_candidate(base, &dir, files) {
            return Ok((dir, id));
        }
        #[cfg(not(windows))]
        if reusable_folder(&dir, files) {
            return identity(&dir).map(|id| (dir, id));
        }
    }
    Err(format!(
        "no valid plugin folder for this selection after {MAX_CANDIDATES} names"
    ))
}

/// The (device, inode) of `dir`, not following a symlink.
#[cfg(unix)]
fn identity(dir: &Path) -> Result<(u64, u64), String> {
    fs::symlink_metadata(dir)
        .map(|m| (m.dev(), m.ino()))
        .map_err(|e| format!("reading {}: {e}", dir.display()))
}

#[cfg(windows)]
fn identity_from_handle(handle: &fs::File, label: &Path) -> Result<(u64, u64), String> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};
    use sha2::{Digest as _, Sha256};

    let read_err = |e: std::io::Error| format!("reading {}: {e}", label.display());
    w::ensure_handle_on_local_disk(handle).map_err(read_err)?;
    acl::verify_sealed_dir_handle(handle).map_err(read_err)?;
    let (vol, fid) = w::file_identity(handle)
        .and_then(|info| info.stable_id())
        .map_err(read_err)?;
    let d = Sha256::new()
        .chain_update(vol.to_le_bytes())
        .chain_update(fid.to_le_bytes())
        .finalize();
    let (mut lo, mut hi) = ([0u8; 8], [0u8; 8]);
    lo.copy_from_slice(&d[..8]);
    hi.copy_from_slice(&d[8..16]);
    Ok((u64::from_le_bytes(lo), u64::from_le_bytes(hi)))
}

#[cfg(windows)]
fn identity(dir: &Path) -> Result<(u64, u64), String> {
    let read_err = |e: std::io::Error| format!("reading {}: {e}", dir.display());
    let handle = open_sealed_dir(dir).map_err(read_err)?;
    identity_from_handle(&handle, dir)
}

#[cfg(test)]
pub(crate) static SAME_FOLDER_TIDS: std::sync::Mutex<Vec<(PathBuf, std::thread::ThreadId)>> =
    std::sync::Mutex::new(Vec::new());

/// Whether `dir` is still the folder fleet built or checked (`identity` from
/// [`Projected::dir`]): called right before the path is given to the agent.
pub(crate) fn is_same_folder(dir: &Path, id: (u64, u64)) -> bool {
    #[cfg(test)]
    if let Ok(mut log) = SAME_FOLDER_TIDS.lock() {
        log.push((dir.to_path_buf(), std::thread::current().id()));
    }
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

#[cfg(all(windows, test))]
fn holds_exactly(dir: &Path, files: &FileMap) -> bool {
    open_sealed_dir(dir).is_ok_and(|h| holds_exactly_handle(&h, dir, files))
}

#[cfg(windows)]
fn holds_exactly_handle(root: &fs::File, dir: &Path, files: &FileMap) -> bool {
    let folders = folders_of(files);
    let (mut seen_files, mut seen_folders) = (0usize, 0usize);
    let ok = walk_private_tree_handle(root, dir, |handle, rel, is_dir| {
        let info = fleet_core::win_fs::file_identity(handle).map_err(|_| String::new())?;
        if (info.attributes & FILE_ATTRIBUTE_READONLY) == 0 {
            return Err(String::new());
        }
        if is_dir {
            if !rel.is_empty() {
                if !folders.contains(rel) {
                    return Err(String::new());
                }
                seen_folders += 1;
            }
            return Ok(());
        }
        let Some(bytes) = files.get(rel) else {
            return Err(String::new());
        };
        if info.links != 1 || info.size != bytes.len() as u64 {
            return Err(String::new());
        }
        let mut found = Vec::with_capacity(bytes.len());
        if handle
            .take(bytes.len() as u64 + 1)
            .read_to_end(&mut found)
            .is_err()
            || found != bytes.as_ref()
        {
            return Err(String::new());
        }
        seen_files += 1;
        Ok(())
    });
    ok.is_ok() && seen_files == files.len() && seen_folders == folders.len()
}

struct StagingDir {
    path: PathBuf,
    #[cfg(windows)]
    stage_h: fs::File,
    #[cfg(windows)]
    id: fleet_core::win_fs::StableFileId,
}

/// Builds `files` in a new private staging folder in `base`, seals it, and
/// publishes it as `dir` by one rename that never replaces anything.
/// Returns the folder identity, or `None` when `dir` appeared meanwhile.
/// On any error nothing is published.
#[cfg(unix)]
fn build(base: &Path, dir: &Path, files: &FileMap) -> Result<Option<(u64, u64)>, String> {
    let stage = create_staging_dir(base)?;
    // Everything that can fail runs before the rename, so a refused folder
    // is never published.
    let prepared = prepare_stage(&stage.path)
        .and_then(|()| {
            write_tree(&stage.path, files)
                .and_then(|()| seal(&stage.path, files))
                .inspect(|()| tests::after_seal(&stage.path))
                .map_err(|e| format!("building {}: {e}", dir.display()))
        })
        .and_then(|()| identity(&stage.path))
        .and_then(|id| refuse_write_acl_tree(&stage.path).map(|()| id));
    let id = match prepared {
        Ok(id) => id,
        Err(e) => return Err(with_cleanup(e, discard_stage(stage))),
    };
    match publish_rename(&stage.path, dir) {
        Ok(true) => {}
        Ok(false) => {
            if let Err(cleanup) = discard_stage(stage) {
                tracing::warn!(error = %cleanup, "plugin folder staging was not removed");
            }
            return Ok(None);
        }
        Err(reason) => return Err(with_cleanup(reason, discard_stage(stage))),
    }
    tests::after_rename(dir);
    if let Ok(base) = fs::File::open(base) {
        // Best effort: a lost directory entry only costs a rebuild.
        let _ = base.sync_all();
    }
    // Published and complete: its identity is the sealed staging folder's
    // (a rename keeps it). Whether the path still names it is checked again
    // right before every send.
    Ok(Some(id))
}

#[cfg(windows)]
fn build(base: &CheckedBase, dir: &Path, files: &FileMap) -> Result<Option<(u64, u64)>, String> {
    validate_file_map(files)?;
    let stage = create_staging_dir(base)?;
    // Everything that can fail runs on the exclusive staging handle before
    // publish, so a refused folder is never published.
    let prepared = write_and_seal_stage(&stage, files)
        .inspect(|()| tests::after_seal(&stage.path))
        .map_err(|e| format!("building {}: {e}", dir.display()))
        .and_then(|()| identity_from_handle(&stage.stage_h, &stage.path))
        .and_then(|id| {
            walk_private_tree_handle(&stage.stage_h, &stage.path, |_, _, _| Ok(())).map(|()| id)
        });
    let id = match prepared {
        Ok(id) => id,
        Err(e) => return Err(with_cleanup(e, discard_stage(stage))),
    };
    match publish_rename_stage(&stage, base, dir) {
        Ok(true) => drop(stage),
        Ok(false) => {
            if let Err(cleanup) = discard_stage(stage) {
                tracing::warn!(error = %cleanup, "plugin folder staging was not removed");
            }
            return Ok(None);
        }
        Err(reason) => return Err(with_cleanup(reason, discard_stage(stage))),
    }
    tests::after_rename(dir);
    Ok(Some(id))
}

#[cfg(unix)]
fn create_staging_dir(base: &Path) -> Result<StagingDir, String> {
    let stage = base.join(format!(".tmp-{}", unique()));
    fs::DirBuilder::new()
        .mode(PRIVATE_DIR)
        .create(&stage)
        .map_err(|e| format!("creating {}: {e}", stage.display()))?;
    Ok(StagingDir { path: stage })
}

#[cfg(windows)]
fn create_staging_dir(base: &CheckedBase) -> Result<StagingDir, String> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let stage_name = format!(".tmp-{}", unique());
    let stage = base.join(&stage_name);
    tests::before_create_stage(&stage);
    let stage_h =
        acl::create_sealable_private_child_dir_new(base.dir(), std::ffi::OsStr::new(&stage_name))
            .map_err(|e| format!("creating {}: {e}", stage.display()))?;
    let id = w::file_identity(&stage_h)
        .and_then(|info| info.stable_id())
        .map_err(|e| {
            let err = w::delete_handle_on_error(&stage_h, e);
            format!("creating {}: {err}", stage.display())
        })?;
    Ok(StagingDir {
        path: stage,
        stage_h,
        id,
    })
}

#[cfg(unix)]
#[allow(
    clippy::needless_pass_by_value,
    reason = "matches the Windows signature, which consumes the staging handle"
)]
fn discard_stage(stage: StagingDir) -> Result<(), String> {
    discard(&stage.path)
}

#[cfg(windows)]
fn discard_stage(stage: StagingDir) -> Result<(), String> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let rm_err = |e: std::io::Error| format!("removing the staging folder: {e}");
    let info = w::file_identity(&stage.stage_h).map_err(rm_err)?;
    let actual = info.stable_id().map_err(rm_err)?;
    if info.is_reparse_point() || !info.is_dir() || actual != stage.id {
        return Err("removing the staging folder: staging folder identity changed".to_owned());
    }
    acl::unseal_private_dir_handle(&stage.stage_h).map_err(rm_err)?;
    discard_open_dir_handle(stage.stage_h).map_err(rm_err)
}

#[cfg(unix)]
fn prepare_stage(stage: &Path) -> Result<(), String> {
    clear_acl(stage)
}

#[cfg(unix)]
fn publish_rename(stage: &Path, dir: &Path) -> Result<bool, String> {
    match rename_new(stage, dir) {
        Ok(()) => Ok(true),
        Err(Errno::EXIST | Errno::NOTEMPTY) => Ok(false),
        Err(e) => Err(publish_error(dir, e)),
    }
}

#[cfg(windows)]
fn publish_rename_stage(
    stage: &StagingDir,
    base: &CheckedBase,
    dir: &Path,
) -> Result<bool, String> {
    use fleet_core::win_fs as w;

    if dir.parent() != Some(base.0.as_path()) {
        return Err(format!("publishing {}: unexpected parent", dir.display()));
    }
    let Some(target_leaf) = dir.file_name() else {
        return Err(format!("publishing {}: missing target name", dir.display()));
    };
    let res = w::retry_sharing_with(
        || w::rename_handle_to(&stage.stage_h, base.dir(), target_leaf, false),
        |_| {},
    );
    match res {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(publish_error(dir, &e)),
    }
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

#[cfg(windows)]
fn publish_error(dir: &Path, e: &std::io::Error) -> String {
    match e.kind() {
        ErrorKind::Unsupported => format!(
            "this file system has no no-replace rename, which fleet needs to publish a plugin \
             folder safely ({}): {e}",
            dir.display()
        ),
        ErrorKind::PermissionDenied => format!(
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
fn seal_open_handle(handle: &fs::File, is_dir: bool) -> std::io::Result<()> {
    use fleet_core::win_ipc_acl as acl;

    acl::verify_seal_target_handle(handle, is_dir)?;
    let mut perms = handle.metadata()?.permissions();
    perms.set_readonly(true);
    handle.set_permissions(perms)?;
    if is_dir {
        acl::seal_private_dir_handle(handle)
    } else {
        acl::seal_private_file_handle(handle)
    }
}

#[cfg(windows)]
fn write_and_seal_stage(stage: &StagingDir, files: &FileMap) -> std::io::Result<()> {
    use fleet_core::win_ipc_acl as acl;

    let folders = folders_of(files);
    let mut dirs: std::collections::BTreeMap<String, fs::File> = std::collections::BTreeMap::new();
    for folder in &folders {
        let (parent_h, leaf) = match folder.rsplit_once('/') {
            Some((parent_rel, leaf)) => (
                dirs.get(parent_rel).ok_or_else(|| {
                    std::io::Error::new(ErrorKind::NotFound, "missing parent staging folder")
                })?,
                leaf,
            ),
            None => (&stage.stage_h, folder.as_str()),
        };
        let dir_h =
            acl::create_sealable_private_child_dir_new(parent_h, std::ffi::OsStr::new(leaf))?;
        dirs.insert(folder.clone(), dir_h);
    }
    for (path, bytes) in files {
        let rel = path.as_str();
        let (parent_h, leaf) = match rel.rsplit_once('/') {
            Some((parent_rel, leaf)) => (
                dirs.get(parent_rel).ok_or_else(|| {
                    std::io::Error::new(ErrorKind::NotFound, "missing parent staging folder")
                })?,
                leaf,
            ),
            None => (&stage.stage_h, rel),
        };
        let mut file_h =
            acl::create_sealable_private_file_new_in(parent_h, std::ffi::OsStr::new(leaf))?;
        file_h.write_all(bytes)?;
        file_h.sync_all()?;
        seal_open_handle(&file_h, false)?;
        drop(file_h);
    }
    for folder in folders.iter().rev() {
        if let Some(dir_h) = dirs.remove(folder) {
            seal_open_handle(&dir_h, true)?;
            drop(dir_h);
        }
    }
    seal_open_handle(&stage.stage_h, true)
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

#[cfg(all(windows, test))]
fn seal_file(path: &Path) -> std::io::Result<()> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let (parent, leaf) = w::open_parent_and_leaf_no_follow(path)?;
    let handle = w::open_child_no_follow(
        parent.dir(),
        &leaf,
        w::FILE_GENERIC_READ | FILE_WRITE_ATTRIBUTES | acl::WRITE_DAC,
        w::SHARE_ALL,
        w::ChildDisposition::OpenExisting,
        w::ChildKind::File,
    )?;
    seal_open_handle(&handle, false)
}

#[cfg(all(windows, test))]
fn seal_dir(dir: &Path) -> std::io::Result<()> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let (parent, leaf) = w::open_parent_and_leaf_no_follow(dir)?;
    let handle = w::open_child_no_follow(
        parent.dir(),
        &leaf,
        w::DIR_READ_ACCESS | FILE_WRITE_ATTRIBUTES | acl::WRITE_DAC,
        w::SHARE_ALL,
        w::ChildDisposition::OpenExisting,
        w::ChildKind::Directory,
    )?;
    seal_open_handle(&handle, true)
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
fn clear_readonly_handle(handle: &fs::File) -> std::io::Result<()> {
    let info = fleet_core::win_fs::file_identity(handle)?;
    if (info.attributes & FILE_ATTRIBUTE_READONLY) != 0 {
        if !info.is_dir() && info.links > 1 {
            return Err(std::io::Error::new(
                ErrorKind::PermissionDenied,
                "staged file has multiple links",
            ));
        }
        let mut perms = handle.metadata()?.permissions();
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "Windows-only: clears FILE_ATTRIBUTE_READONLY on a single-link non-reparse handle"
        )]
        perms.set_readonly(false);
        handle.set_permissions(perms)?;
    }
    Ok(())
}

#[cfg(windows)]
fn open_unsealed_dir_for_discard(
    parent: &fs::File,
    leaf: &std::ffi::OsStr,
    expected_id: Option<fleet_core::win_fs::StableFileId>,
) -> std::io::Result<fs::File> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let dir_acc = w::DIR_READ_ACCESS | w::DELETE | FILE_WRITE_ATTRIBUTES;
    let probe_acc = dir_acc | FILE_DELETE_CHILD;
    let handle = w::retry_sharing_with(
        || {
            w::open_child_no_follow(
                parent,
                leaf,
                w::DIR_READ_ACCESS | acl::WRITE_DAC,
                w::SHARE_ALL,
                w::ChildDisposition::OpenExisting,
                w::ChildKind::Directory,
            )
        },
        |_| {},
    )?;
    if let Some(expected) = expected_id
        && w::file_identity(&handle)?.stable_id()? != expected
    {
        return Err(std::io::Error::new(
            ErrorKind::PermissionDenied,
            "staging folder identity changed",
        ));
    }
    match w::retry_sharing_with(
        || w::reopen_dir_handle_no_follow(&handle, probe_acc, w::SHARE_ALL),
        |_| {},
    ) {
        Ok(rw) => Ok(rw),
        Err(e) if e.kind() == ErrorKind::PermissionDenied => {
            acl::unseal_private_dir_handle(&handle)?;
            w::retry_sharing_with(
                || w::reopen_dir_handle_no_follow(&handle, dir_acc, w::SHARE_ALL),
                |_| {},
            )
        }
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
fn open_unsealed_file_for_discard(
    parent: &fs::File,
    leaf: &std::ffi::OsStr,
) -> std::io::Result<fs::File> {
    use fleet_core::{win_fs as w, win_ipc_acl as acl};

    let file_acc = w::DELETE | FILE_WRITE_ATTRIBUTES | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    match w::retry_sharing_with(
        || {
            w::open_child_no_follow(
                parent,
                leaf,
                file_acc,
                w::SHARE_ALL,
                w::ChildDisposition::OpenExisting,
                w::ChildKind::File,
            )
        },
        |_| {},
    ) {
        Ok(file_h) => Ok(file_h),
        Err(e) if e.kind() == ErrorKind::PermissionDenied => {
            let dac_h = w::retry_sharing_with(
                || {
                    w::open_child_no_follow(
                        parent,
                        leaf,
                        w::FILE_READ_ATTRIBUTES | w::READ_CONTROL | acl::WRITE_DAC | w::SYNCHRONIZE,
                        w::SHARE_ALL,
                        w::ChildDisposition::OpenExisting,
                        w::ChildKind::File,
                    )
                },
                |_| {},
            )?;
            acl::unseal_private_file_handle(&dac_h)?;
            drop(dac_h);
            w::retry_sharing_with(
                || {
                    w::open_child_no_follow(
                        parent,
                        leaf,
                        file_acc,
                        w::SHARE_ALL,
                        w::ChildDisposition::OpenExisting,
                        w::ChildKind::File,
                    )
                },
                |_| {},
            )
        }
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
fn unlink_reparse_child(dir_h: &fs::File, name: &std::ffi::OsStr) -> std::io::Result<()> {
    use fleet_core::win_fs as w;

    let link_h = w::retry_sharing_with(
        || {
            w::open_child_no_follow_raw(
                dir_h,
                name,
                (
                    w::DELETE | w::SYNCHRONIZE,
                    w::SHARE_ALL,
                    w::ChildDisposition::OpenExisting,
                    w::ChildKind::Any,
                ),
            )
        },
        |_| {},
    )?;
    w::retry_sharing_with(|| w::delete_handle(&link_h), |_| {})
}

#[cfg(windows)]
fn discard_open_dir_handle(root_h: fs::File) -> std::io::Result<()> {
    use fleet_core::win_fs as w;

    let mut stack = vec![(root_h, false)];
    while let Some((dir_h, expanded)) = stack.pop() {
        if expanded {
            clear_readonly_handle(&dir_h)?;
            w::retry_sharing_with(|| w::delete_handle(&dir_h), |_| {})?;
            continue;
        }
        let mut entries = Vec::new();
        w::visit_dir_entries(&dir_h, |name, attrs| {
            entries.push((name, attrs));
            true
        })?;
        let mut subdirs = Vec::new();
        for (name, attrs) in entries {
            if (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                unlink_reparse_child(&dir_h, &name)?;
            } else if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
                let child = open_unsealed_dir_for_discard(&dir_h, &name, None)?;
                subdirs.push((child, false));
            } else {
                let file_h = open_unsealed_file_for_discard(&dir_h, &name)?;
                clear_readonly_handle(&file_h)?;
                w::retry_sharing_with(|| w::delete_handle(&file_h), |_| {})?;
            }
        }
        stack.push((dir_h, true));
        stack.extend(subdirs);
    }
    Ok(())
}

#[cfg(all(windows, test))]
fn discard(stage: &Path) -> Result<(), String> {
    discard_checked(stage, None)
}

#[cfg(all(windows, test))]
fn discard_checked(
    stage: &Path,
    expected_id: Option<fleet_core::win_fs::StableFileId>,
) -> Result<(), String> {
    use fleet_core::win_fs as w;

    let rm_err = |e: std::io::Error| format!("removing the staging folder: {e}");
    let (parent, leaf) = w::open_parent_and_leaf_no_follow(stage).map_err(rm_err)?;
    let meta_h = match w::retry_sharing_with(
        || w::open_child_metadata_allow_reparse(parent.dir(), &leaf),
        |_| {},
    ) {
        Ok(h) => h,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(rm_err(e)),
    };
    let root_info = w::file_identity(&meta_h).map_err(rm_err)?;
    drop(meta_h);
    if let Some(expected) = expected_id {
        let actual = root_info.stable_id().map_err(rm_err)?;
        if root_info.is_reparse_point() || !root_info.is_dir() || actual != expected {
            return Err("removing the staging folder: staging folder identity changed".to_owned());
        }
    }
    if root_info.is_reparse_point() {
        return unlink_reparse_child(parent.dir(), &leaf).map_err(rm_err);
    }
    if !root_info.is_dir() {
        let file_h = open_unsealed_file_for_discard(parent.dir(), &leaf).map_err(rm_err)?;
        clear_readonly_handle(&file_h).map_err(rm_err)?;
        return w::retry_sharing_with(|| w::delete_handle(&file_h), |_| {}).map_err(rm_err);
    }
    let root_h = open_unsealed_dir_for_discard(parent.dir(), &leaf, expected_id).map_err(rm_err)?;
    drop(parent);
    discard_open_dir_handle(root_h).map_err(rm_err)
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
    #[cfg(windows)]
    pub(super) fn before_create_level(_: &std::path::Path) {}
    #[cfg(windows)]
    pub(super) fn before_create_stage(_: &std::path::Path) {}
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

    #[cfg(windows)]
    thread_local! {
        static BEFORE_CREATE_LEVEL: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    #[cfg(windows)]
    pub(super) fn before_create_level(dir: &Path) {
        BEFORE_CREATE_LEVEL.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(dir);
            }
        });
    }

    #[cfg(windows)]
    thread_local! {
        static BEFORE_CREATE_STAGE: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    #[cfg(windows)]
    pub(super) fn before_create_stage(stage: &Path) {
        BEFORE_CREATE_STAGE.with(|hook| {
            if let Some(hook) = hook.borrow().as_ref() {
                hook(stage);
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
        make_home(&home);
        let moved = tmp.path().join("moved");
        let swap_to = moved.clone();
        AFTER_RENAME.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |dir: &Path| {
                #[cfg(unix)]
                make_writable(dir);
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

    #[cfg(unix)]
    fn make_home(path: &Path) {
        std::fs::create_dir(path).unwrap();
    }

    #[cfg(windows)]
    fn make_home(path: &Path) {
        fleet_core::win_ipc_acl::ensure_private_dir(path).unwrap();
    }

    #[cfg(unix)]
    fn make_writable(path: &Path) {
        chmod(path, 0o755);
    }

    #[cfg(windows)]
    fn unseal_dir_dacl(dir: &Path) {
        use fleet_core::{win_fs as w, win_ipc_acl as acl};
        let Ok((parent, leaf)) = w::open_parent_and_leaf_no_follow(dir) else {
            return;
        };
        let Ok(handle) = w::open_child_no_follow(
            parent.dir(),
            &leaf,
            w::DIR_READ_ACCESS | acl::WRITE_DAC,
            w::SHARE_ALL,
            w::ChildDisposition::OpenExisting,
            w::ChildKind::Directory,
        ) else {
            return;
        };
        if acl::verify_sealed_dir_handle(&handle).is_ok() {
            acl::unseal_private_dir_handle(&handle).unwrap();
        }
    }

    #[cfg(windows)]
    fn make_writable(path: &Path) {
        if std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir()) {
            unseal_dir_dacl(path);
        }
        set_readonly(path, false);
    }

    #[cfg(windows)]
    fn hidden_cmd(program: &str) -> std::process::Command {
        use std::os::windows::process::CommandExt as _;
        let mut cmd = std::process::Command::new(program);
        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(0x0800_0000);
        cmd
    }

    #[cfg(windows)]
    fn run_icacls(path: &Path, args: &[&str]) {
        let status = hidden_cmd("icacls").arg(path).args(args).status().unwrap();
        assert!(status.success(), "icacls {args:?} failed: {status}");
    }

    #[cfg(windows)]
    struct IcaclsGuard(PathBuf, &'static str);

    #[cfg(windows)]
    impl Drop for IcaclsGuard {
        fn drop(&mut self) {
            let _ = hidden_cmd("icacls")
                .arg(&self.0)
                .args([self.1, "*S-1-1-0"])
                .status();
        }
    }

    #[cfg(unix)]
    fn create_dir_link(target: &Path, link: &Path) {
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    #[cfg(windows)]
    fn create_dir_link(target: &Path, link: &Path) {
        let status = hidden_cmd("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:J_LINK -Target $env:J_TARGET | Out-Null",
            ])
            .env("J_LINK", link)
            .env("J_TARGET", target)
            .status()
            .unwrap();
        assert!(status.success(), "New-Item Junction failed: {status}");
    }

    #[cfg(unix)]
    fn remove_dir_link(link: &Path) {
        std::fs::remove_file(link).unwrap();
    }

    #[cfg(windows)]
    fn remove_dir_link(link: &Path) {
        std::fs::remove_dir(link).unwrap();
    }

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

    /// Every file and folder under `dir`, relative, with its permission bits.
    #[cfg(unix)]
    fn tree(dir: &Path) -> Vec<(String, u32)> {
        let mut out = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(next) = stack.pop() {
            for entry in std::fs::read_dir(&next).unwrap() {
                let path = entry.unwrap().path();
                let meta = std::fs::symlink_metadata(&path).unwrap();
                let rel = path.strip_prefix(dir).unwrap().display().to_string();
                out.push((rel, meta.permissions().mode() & 0o7777));
                if meta.is_dir() {
                    stack.push(path);
                }
            }
        }
        out.sort();
        out
    }

    #[cfg(windows)]
    fn tree(dir: &Path) -> Vec<(String, bool)> {
        use std::os::windows::fs::MetadataExt as _;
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
                let attrs = meta.file_attributes();
                let reparse = (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
                out.push((rel, meta.permissions().readonly()));
                if meta.is_dir() && !reparse {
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

    #[cfg(windows)]
    fn set_readonly(path: &Path, readonly: bool) {
        let mut perms = std::fs::symlink_metadata(path).unwrap().permissions();
        perms.set_readonly(readonly);
        std::fs::set_permissions(path, perms).unwrap();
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
    fn unseal_file_dacl(path: &Path) {
        use fleet_core::{win_fs as w, win_ipc_acl as acl};
        let Ok((parent, leaf)) = w::open_parent_and_leaf_no_follow(path) else {
            return;
        };
        let Ok(handle) = w::open_child_no_follow(
            parent.dir(),
            &leaf,
            w::FILE_GENERIC_READ | acl::WRITE_DAC,
            w::SHARE_ALL,
            w::ChildDisposition::OpenExisting,
            w::ChildKind::File,
        ) else {
            return;
        };
        if acl::verify_sealed_file_handle(&handle).is_ok() {
            acl::unseal_private_file_handle(&handle).unwrap();
        }
    }

    #[cfg(windows)]
    fn unseal(dir: &Path) {
        let Ok(meta) = std::fs::symlink_metadata(dir) else {
            return;
        };
        if is_symlink_or_reparse(dir) {
            return;
        }
        if meta.is_dir() {
            unseal_dir_dacl(dir);
        } else {
            unseal_file_dacl(dir);
        }
        set_readonly(dir, false);
        if meta.is_dir() {
            for (rel, _) in tree(dir) {
                let path = dir.join(rel);
                if !is_symlink_or_reparse(&path) {
                    if std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir()) {
                        unseal_dir_dacl(&path);
                    } else {
                        unseal_file_dacl(&path);
                    }
                }
                set_readonly(&path, false);
            }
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
        make_home(&home);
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
        make_home(&home);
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
        #[cfg(windows)]
        unseal(&tmp.path().join("store"));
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
        make_home(&home);
        let base = checked_fleet_home(&home)
            .unwrap()
            .join("acp")
            .join("antigravity")
            .join("sel");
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
            assert_eq!(
                tree(&dir),
                [
                    (".agents".to_owned(), true),
                    (".agents/plugins".to_owned(), true),
                    (".agents/plugins/alpha".to_owned(), true),
                    (".agents/plugins/alpha/plugin.json".to_owned(), true),
                    (".agents/plugins/alpha/skills".to_owned(), true),
                    (".agents/plugins/alpha/skills/one".to_owned(), true),
                    (".agents/plugins/alpha/skills/one/SKILL.md".to_owned(), true),
                ]
            );
            assert!(std::fs::metadata(&dir).unwrap().permissions().readonly());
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
        make_writable(&dir);
        std::fs::rename(&dir, &moved).unwrap();
        std::fs::create_dir(&dir).unwrap();
        assert!(!is_same_folder(&dir, first_id));
        unseal(&moved);
        unseal(&both);
        unseal(&other);
        #[cfg(windows)]
        unseal(&tmp.path().join("store"));
    }

    /// A symlink at any level below `$FLEET_HOME` (`acp`, `antigravity`,
    /// `sel`) is refused, and nothing is written through it; a symlink under
    /// the selection's own name is never used: the selection gets the next
    /// name.
    #[test]
    fn symlinks_on_the_way_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let outside = tmp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let home = tmp.path().join("home");
        make_home(&home);

        for (level, prepare) in [
            ("acp", &[][..]),
            ("acp/antigravity", &["acp"][..]),
            ("acp/antigravity/sel", &["acp", "acp/antigravity"][..]),
        ] {
            for parent in prepare {
                private_level(&home.join(parent)).unwrap();
            }
            create_dir_link(&outside, &home.join(level));
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(error.contains("symlink"), "{level}: {error}");
            assert_eq!(names(&outside), Vec::<String>::new(), "{level}");
            remove_dir_link(&home.join(level));
        }

        let hash = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        unseal(&hash);
        std::fs::remove_dir_all(&hash).unwrap();
        create_dir_link(&outside, &hash);
        let next = project(&folders(&home), &[a]).unwrap().dir.unwrap().0;
        assert_eq!(next, PathBuf::from(format!("{}-1", hash.display())));
        assert_eq!(names(&outside), Vec::<String>::new());
        remove_dir_link(&hash);
        unseal(&next);
    }

    /// No fallback rename exists. Each refused publish names its cause in the
    /// `plugins_failed`
    /// reason.
    #[test]
    fn publish_failures_name_their_cause() {
        let dir = Path::new("sel/h");
        #[cfg(unix)]
        {
            for e in [Errno::INVAL, Errno::NOSYS, Errno::NOTSUP] {
                assert!(
                    publish_error(dir, e).contains("this file system has no no-replace rename"),
                    "{e}"
                );
            }
            for e in [Errno::ACCESS, Errno::PERM] {
                assert!(
                    publish_error(dir, e)
                        .contains("the OS refused to rename the sealed plugin folder"),
                    "{e}"
                );
            }
            assert!(publish_error(dir, Errno::IO).starts_with("publishing sel/h"));
        }
        #[cfg(windows)]
        {
            assert!(
                publish_error(dir, &std::io::Error::from(ErrorKind::Unsupported))
                    .contains("this file system has no no-replace rename")
            );
            assert!(
                publish_error(dir, &std::io::Error::from(ErrorKind::PermissionDenied))
                    .contains("the OS refused to rename the sealed plugin folder")
            );
            assert!(
                publish_error(dir, &std::io::Error::other("io")).starts_with("publishing sel/h")
            );
        }
    }

    /// Fleet creates its levels with mode `0700`, and
    /// refuses a level (here `sel`, or a parent of it) that group or others
    /// can write; nothing is published under it.
    #[test]
    fn a_group_writable_level_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        make_home(&home);
        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        for level in ["acp", "acp/antigravity", "acp/antigravity/sel"] {
            #[cfg(unix)]
            {
                let mode = std::fs::metadata(home.join(level))
                    .unwrap()
                    .permissions()
                    .mode();
                assert_eq!(mode & 0o777, 0o700, "{level} is created private");
            }
            #[cfg(windows)]
            {
                let h = fleet_core::win_fs::open_dir_walk_no_follow(&home.join(level)).unwrap();
                fleet_core::win_ipc_acl::verify_private_handle(&h, true).unwrap();
            }
        }
        unseal(&dir);
        std::fs::remove_dir_all(&dir).unwrap();
        #[cfg(unix)]
        for (level, bits) in [("acp/antigravity/sel", 0o770), ("acp", 0o702)] {
            chmod(&home.join(level), bits);
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(
                error.contains("writable by group or others"),
                "{level}: {error}"
            );
            chmod(&home.join(level), 0o700);
        }
        #[cfg(windows)]
        for level in ["acp/antigravity/sel", "acp"] {
            let target = home.join(level);
            let _guard = IcaclsGuard(target.clone(), "/remove:g");
            run_icacls(&target, &["/grant", "*S-1-1-0:(OI)(CI)(W)"]);
            let error = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
            assert!(
                error.contains("not private to this user"),
                "{level}: {error}"
            );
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
        make_home(&base);
        #[cfg(windows)]
        let base = checked_base_for(&base);
        // The target's parent is missing: the rename fails after sealing.
        let dir = base.join("missing/name");
        let error = build(&base, &dir, &files).unwrap_err();
        assert!(error.contains("publishing"), "{error}");
        assert_eq!(names(&base), Vec::<String>::new(), "no staging leftover");
    }

    /// When the OS refuses to rename the sealed folder, the reason says so,
    /// nothing is published and the staging folder is gone.
    #[test]
    fn a_refused_rename_is_named_in_the_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let files = agents_dir(&[read_dir(&a, &ReadDirOptions::default()).unwrap()]).files;
        let base = tmp.path().join("base");
        let locked = tmp.path().join("locked");
        make_home(&base);
        make_home(&locked);
        #[cfg(unix)]
        let error = {
            chmod(&locked, 0o555);
            let err = build(&base, &locked.join("name"), &files).unwrap_err();
            chmod(&locked, 0o755);
            err
        };
        #[cfg(windows)]
        let error = {
            let (base, deny) = (checked_base_for(&base), base.clone());
            let _guard = IcaclsGuard(deny.clone(), "/remove:d");
            let hook = move |_: &Path| run_icacls(&deny, &["/deny", "*S-1-1-0:(WD,AD)"]);
            AFTER_SEAL.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
            let err = build(&base, &base.join("name"), &files).unwrap_err();
            AFTER_SEAL.with(|h| *h.borrow_mut() = None);
            err
        };
        assert!(
            error.contains("the OS refused to rename the sealed plugin folder"),
            "{error}"
        );
        assert_eq!(names(&base), Vec::<String>::new(), "no staging leftover");
        assert_eq!(names(&locked), Vec::<String>::new(), "nothing published");
    }

    /// `$FLEET_HOME` itself must be the person's and not writable by
    /// group or others.
    #[test]
    fn a_group_writable_home_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        std::fs::create_dir(&home).unwrap();
        #[cfg(unix)]
        chmod(&home, 0o770);
        let error = project(&folders(&home), &[a]).unwrap_err();
        assert!(error.contains("the fleet home"), "{error}");
        #[cfg(unix)]
        assert!(error.contains("writable by group or others"), "{error}");
        #[cfg(windows)]
        assert!(error.contains("not private to this user"), "{error}");
        assert_eq!(names(&home), Vec::<String>::new(), "nothing created");
    }

    /// A plugin root that is a symlink is not followed; it is named,
    /// and the other roots still load.
    #[test]
    fn a_symlinked_root_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let b = plugin(&catalog, "beta", "two");
        let link = tmp.path().join("link");
        create_dir_link(&b, &link);
        let home = tmp.path().join("home");
        make_home(&home);
        let out = project(&folders(&home), &[a, link.clone()]).unwrap();
        let dir = out.dir.unwrap().0;
        assert!(dir.join(".agents/plugins/alpha/plugin.json").is_file());
        assert!(!dir.join(".agents/plugins/beta").exists());
        assert!(
            out.skipped[0].contains("is a symlink; fleet does not follow it"),
            "{:?}",
            out.skipped
        );
        remove_dir_link(&link);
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
    #[test]
    fn a_failed_cleanup_is_reported() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("locked");
        let stage = parent.join(".tmp-x");
        std::fs::create_dir_all(stage.join("a")).unwrap();
        #[cfg(unix)]
        let error = {
            chmod(&parent, 0o555);
            let err = discard(&stage).unwrap_err();
            chmod(&parent, 0o755);
            err
        };
        #[cfg(windows)]
        let error = {
            let held =
                fleet_core::win_fs::open_dir_walk_pinned_no_follow(&stage.join("a")).unwrap();
            let err = discard(&stage).unwrap_err();
            drop(held);
            err
        };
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
    #[test]
    fn event_texts_carry_no_absolute_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let private = tmp.path().to_string_lossy().into_owned();
        let catalog = tmp.path().join("catalog");
        let a = plugin(&catalog, "alpha", "one");
        let link = tmp.path().join("link-root");
        create_dir_link(&a, &link);
        let special = plugin(&catalog, "fifo", "f");
        #[cfg(unix)]
        {
            let made = std::process::Command::new("/usr/bin/mkfifo")
                .arg(special.join("skills/f/pipe"))
                .status()
                .unwrap()
                .success();
            assert!(made);
        }
        #[cfg(windows)]
        create_dir_link(&a, &special.join("skills/f/pipe"));
        let home = tmp.path().join("home");
        make_home(&home);

        let skipped = project(&folders(&home), &[a.clone(), link.clone()]).unwrap();
        let unreadable = project(&folders(&home), std::slice::from_ref(&special)).unwrap_err();
        #[cfg(unix)]
        let level = {
            chmod(&home.join("acp"), 0o777);
            let err = project(&folders(&home), &[a]).unwrap_err();
            chmod(&home.join("acp"), 0o700);
            err
        };
        #[cfg(windows)]
        let level = {
            let acp = home.join("acp");
            let _guard = IcaclsGuard(acp.clone(), "/remove:g");
            run_icacls(&acp, &["/grant", "*S-1-1-0:(OI)(CI)(W)"]);
            project(&folders(&home), &[a]).unwrap_err()
        };
        for text in skipped.skipped.iter().chain([&unreadable, &level]) {
            assert!(!text.contains(&private), "{text}");
        }
        assert!(skipped.skipped[0].contains("`link-root` is a symlink"));
        assert!(
            unreadable.contains("`skills/f/pipe` is a symlink or a special file")
                || unreadable.contains(r"`skills\\f\\pipe` is a symlink or a special file"),
            "{unreadable}"
        );
        assert!(
            level.contains("$FLEET_HOME/acp") || level.contains(r"$FLEET_HOME\acp"),
            "{level}"
        );
        remove_dir_link(&link);
        #[cfg(windows)]
        remove_dir_link(&special.join("skills/f/pipe"));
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
            make_home(&home);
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
                let mut dirs = Vec::new();
                for (rel, _) in tree(&dir) {
                    let path = dir.join(&rel);
                    if path.is_dir() {
                        dirs.push(path);
                    } else if what == "hard link" && rel == ".agents/plugins/alpha/plugin.json" {
                        set_readonly(&path, true);
                    } else {
                        seal_file(&path).unwrap();
                    }
                }
                for path in dirs.into_iter().rev() {
                    seal_dir(&path).unwrap();
                }
                seal_dir(&dir).unwrap();
                match what {
                    "writable folder" => make_writable(&dir.join(".agents/plugins/alpha")),
                    "writable top" => make_writable(&dir),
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
            if what == "hard link" {
                let mode = std::fs::metadata(tmp.path().join("link")).unwrap();
                #[cfg(unix)]
                assert_eq!(mode.permissions().mode() & 0o7777, 0o444, "{what}");
                #[cfg(windows)]
                {
                    assert!(mode.permissions().readonly(), "{what}");
                    set_readonly(&tmp.path().join("link"), false);
                }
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
        make_home(&home);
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
        make_home(&home);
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
    fn windows_home_rejects_relative_unc_device_and_reparse_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let real_home = tmp.path().join("real-home");
        make_home(&real_home);
        let file_home = tmp.path().join("file-home");
        std::fs::write(&file_home, "x").unwrap();

        for bad in [
            Path::new("relative-home"),
            Path::new(r".\relative-home"),
            Path::new(r"..\relative-home"),
            Path::new(r"\rooted-no-drive"),
            Path::new(r"C:drive-relative"),
            Path::new(r"\\server\share\fleet"),
            Path::new(r"\\?\UNC\server\share\fleet"),
            Path::new(r"\\.\C:\fleet"),
            Path::new(r"\\?\Volume{00000000-0000-0000-0000-000000000000}\fleet"),
            Path::new(r"\\?\C:/fleet"),
            file_home.as_path(),
        ] {
            assert!(
                checked_fleet_home(bad).is_err(),
                "expected refusal for {}",
                bad.display()
            );
        }

        // Junction as home and junction as ancestor are both refused.
        let junc_home = tmp.path().join("junc-home");
        create_dir_link(&real_home, &junc_home);
        assert!(checked_fleet_home(&junc_home).is_err());
        let nested = real_home.join("child");
        make_home(&nested);
        assert!(checked_fleet_home(&junc_home.join("child")).is_err());
        remove_dir_link(&junc_home);

        // Optional dir and file symlink checks; skip cleanly when unprivileged (1314).
        let sym_home = tmp.path().join("sym-home");
        match std::os::windows::fs::symlink_dir(&real_home, &sym_home) {
            Ok(()) => {
                assert!(checked_fleet_home(&sym_home).is_err());
                std::fs::remove_dir(&sym_home).unwrap();
            }
            Err(e) if e.raw_os_error() == Some(1314) => {
                eprintln!("skipping Windows symlink_dir check (OS error 1314)");
            }
            Err(e) => panic!("unexpected symlink_dir error: {e}"),
        }
        let target_file = tmp.path().join("target.txt");
        std::fs::write(&target_file, "x").unwrap();
        let sym_plugin = plugin(&tmp.path().join("catalog"), "sym", "s");
        let sym_file = sym_plugin.join("skills").join("s").join("extra.txt");
        match std::os::windows::fs::symlink_file(&target_file, &sym_file) {
            Ok(()) => {
                let err = project(&folders(&real_home), &[sym_plugin]).unwrap_err();
                assert!(err.contains("is a symlink or a special file"), "{err}");
                std::fs::remove_file(&sym_file).unwrap();
            }
            Err(e) if e.raw_os_error() == Some(1314) => {
                eprintln!("skipping Windows symlink_file check (OS error 1314)");
            }
            Err(e) => panic!("unexpected symlink_file error: {e}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_refuses_reserved_names_and_untrusted_staging_acls() {
        use fleet_plugins::FileMapExt as _;

        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        make_home(&home);

        // Reserved Windows device names are refused in `under` and in file maps.
        let bad_folders = PluginFolders {
            home: home.clone(),
            under: PathBuf::from("acp/CON/sel"),
        };
        let err = project(&bad_folders, std::slice::from_ref(&a)).unwrap_err();
        assert!(err.contains("invalid component"), "{err}");

        let base = tmp.path().join("base");
        make_home(&base);
        let base = checked_base_for(&base);
        let mut reserved = FileMap::new();
        reserved.insert_text("skills/nul.txt", "x").unwrap();
        let err = build(&base, &base.join("out"), &reserved).unwrap_err();
        assert!(err.contains("invalid Windows path component"), "{err}");
        assert_eq!(names(&base), Vec::<String>::new());

        let mut collided = FileMap::new();
        collided.insert_text("skills/Alpha/a.md", "a").unwrap();
        collided.insert_text("skills/alpha/b.md", "b").unwrap();
        let err = build(&base, &base.join("out"), &collided).unwrap_err();
        assert!(err.contains("case-insensitive path collision"), "{err}");
        assert_eq!(names(&base), Vec::<String>::new());

        // An untrusted ACL added in staging is caught before rename and cleaned up.
        AFTER_SEAL.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(|stage: &Path| {
                let target = stage.join(".agents/plugins/alpha/plugin.json");
                run_icacls(&target, &["/grant", "*S-1-1-0:(W)"]);
            }));
        });
        let err = project(&folders(&home), std::slice::from_ref(&a)).unwrap_err();
        AFTER_SEAL.with(|hook| *hook.borrow_mut() = None);
        assert!(err.contains("ACL entry that allows a change"), "{err}");
        let sel = home.join("acp/antigravity/sel");
        assert_eq!(names(&sel), Vec::<String>::new(), "nothing published");

        // An existing published folder with an untrusted nested ACL is not reused.
        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        let nested_file = dir.join(".agents/plugins/alpha/plugin.json");
        let _guard = IcaclsGuard(nested_file.clone(), "/remove:g");
        run_icacls(&nested_file, &["/grant", "*S-1-1-0:(W)"]);
        let next = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        assert_eq!(next, PathBuf::from(format!("{}-1", dir.display())));
        unseal(&dir);
        unseal(&next);
    }

    #[cfg(windows)]
    #[test]
    fn windows_hide_home_respects_boundaries_and_avoids_reparse_traversal() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        make_home(&home);
        let home_s = home.to_string_lossy();
        let sibling_num = format!("{home_s}2\\x");
        let sibling_dash = format!("{home_s}-other\\x");
        let text = format!(
            "inside {home_s}\\acp; exact {home_s}: err; siblings {sibling_num} and {sibling_dash}"
        );
        let hidden = hide_home(&text, &home);
        assert!(hidden.contains(r"inside $FLEET_HOME\acp;"), "{hidden}");
        assert!(hidden.contains("exact $FLEET_HOME: err;"), "{hidden}");
        assert!(hidden.contains(&sibling_num), "{hidden}");
        assert!(hidden.contains(&sibling_dash), "{hidden}");
        assert!(!hidden.contains("$FLEET_HOME2"), "{hidden}");
        assert!(!hidden.contains("$FLEET_HOME-other"), "{hidden}");

        // Refused UNC and junction home paths are masked lexically without traversing targets.
        let unc = Path::new(r"\\server\share\home");
        assert_eq!(
            hide_home(r"the fleet home \\server\share\home: refused", unc),
            r"the fleet home $FLEET_HOME: refused"
        );
        let junc = tmp.path().join("home-junc");
        create_dir_link(&home, &junc);
        let msg = format!("junc {}\\acp target {home_s}\\keep", junc.display());
        let junc_hidden = hide_home(&msg, &junc);
        assert!(
            junc_hidden.contains(r"junc $FLEET_HOME\acp"),
            "{junc_hidden}"
        );
        assert!(
            junc_hidden.contains(&format!("{home_s}\\keep")),
            "junction target must not be resolved: {junc_hidden}"
        );
        remove_dir_link(&junc);
    }

    #[cfg(windows)]
    #[test]
    fn windows_private_level_refuses_existing_unprotected_dir_without_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        make_home(&home);
        let acp = home.join("acp");
        std::fs::create_dir(&acp).unwrap();

        let acl_snapshot = |path: &Path| {
            let out = hidden_cmd("icacls")
                .arg(path)
                .stdout(std::process::Stdio::piped())
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).into_owned()
        };
        let before = acl_snapshot(&acp);
        let err = private_level(&acp).unwrap_err();
        assert!(err.contains("not private to this user"), "{err}");
        assert_eq!(acl_snapshot(&acp), before, "existing DACL must not change");
        let h = fleet_core::win_fs::open_dir_walk_no_follow(&acp).unwrap();
        assert!(fleet_core::win_ipc_acl::verify_private_handle(&h, true).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_discard_unseals_staged_files_without_touching_junction_target() {
        let tmp = tempfile::tempdir().unwrap();
        let external = tmp.path().join("external");
        std::fs::create_dir(&external).unwrap();
        let ext_file = external.join("keep.txt");
        std::fs::write(&ext_file, "keep").unwrap();
        set_readonly(&ext_file, true);
        set_readonly(&external, true);

        let stage = tmp.path().join(".tmp-stage");
        let sub = stage.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let staged_file = sub.join("sealed.txt");
        std::fs::write(&staged_file, "x").unwrap();
        set_readonly(&staged_file, true);
        set_readonly(&sub, true);
        create_dir_link(&external, &stage.join("ext-link"));
        set_readonly(&stage, true);

        discard(&stage).unwrap();

        assert!(!stage.exists(), "staging tree must be removed");
        assert!(external.is_dir(), "junction target folder must remain");
        assert_eq!(std::fs::read_to_string(&ext_file).unwrap(), "keep");
        assert!(
            std::fs::metadata(&external)
                .unwrap()
                .permissions()
                .readonly(),
            "junction target readonly bit must remain set"
        );
        assert!(
            std::fs::metadata(&ext_file)
                .unwrap()
                .permissions()
                .readonly(),
            "junction target file readonly bit must remain set"
        );
        unseal(&external);
    }

    #[cfg(windows)]
    #[test]
    fn windows_sealed_dir_blocks_child_creation_rejects_unsealed_reuse_and_discards() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        make_home(&home);

        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        let nested = dir.join(".agents/plugins/alpha");
        for sealed in [&dir, &nested] {
            let file_err = std::fs::File::create(sealed.join("extra.txt")).unwrap_err();
            assert_eq!(
                file_err.kind(),
                ErrorKind::PermissionDenied,
                "creating file in {}: {file_err}",
                sealed.display()
            );
            let dir_err = std::fs::create_dir(sealed.join("extra-dir")).unwrap_err();
            assert_eq!(
                dir_err.kind(),
                ErrorKind::PermissionDenied,
                "creating subdir in {}: {dir_err}",
                sealed.display()
            );
        }

        // Restoring full owner access while keeping FILE_ATTRIBUTE_READONLY prevents reuse.
        unseal_dir_dacl(&nested);
        assert!(
            std::fs::metadata(&nested).unwrap().permissions().readonly(),
            "readonly attribute stays set"
        );
        let next = project(&folders(&home), &[a]).unwrap().dir.unwrap().0;
        assert_eq!(next, PathBuf::from(format!("{}-1", dir.display())));

        // Cleanup removes a sealed directory tree without prior manual unsealing.
        discard(&next).unwrap();
        assert!(!next.exists(), "sealed directory must be removed cleanly");
        unseal(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn windows_unc_home_error_masks_unc_path() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");

        for unc in [
            Path::new(r"\\server\share\fleet-home"),
            Path::new(r"\\?\UNC\server\share\fleet-home"),
        ] {
            let err = project(&folders(unc), std::slice::from_ref(&a)).unwrap_err();
            assert!(err.contains("$FLEET_HOME"), "{err}");
            assert!(!err.contains("server"), "{err}");
            assert!(!err.contains("share"), "{err}");
            assert!(!err.contains("fleet-home"), "{err}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_discard_keeps_readonly_on_multi_link_file() {
        let tmp = tempfile::tempdir().unwrap();
        let external = tmp.path().join("external");
        std::fs::create_dir(&external).unwrap();
        let ext_link = external.join("linked.txt");

        let stage = tmp.path().join(".tmp-multi-link");
        std::fs::create_dir(&stage).unwrap();
        let staged_file = stage.join("item.txt");
        std::fs::write(&staged_file, "data").unwrap();
        std::fs::hard_link(&staged_file, &ext_link).unwrap();
        set_readonly(&staged_file, true);

        let err = discard(&stage).unwrap_err();
        assert!(err.contains("removing the staging folder"), "{err}");
        assert!(
            std::fs::metadata(&ext_link)
                .unwrap()
                .permissions()
                .readonly(),
            "surviving link must keep readonly attribute"
        );

        set_readonly(&ext_link, false);
        std::fs::remove_file(&ext_link).unwrap();
        discard(&stage).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_private_level_refuses_concurrent_unprotected_dir_without_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        make_home(&home);
        let acp = home.join("acp");

        let acl_snapshot = |path: &Path| {
            let out = hidden_cmd("icacls")
                .arg(path)
                .stdout(std::process::Stdio::piped())
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).into_owned()
        };

        let captured = std::sync::Arc::new(std::sync::Mutex::new(None));
        let slot = std::sync::Arc::clone(&captured);
        BEFORE_CREATE_LEVEL.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |dir: &Path| {
                std::fs::create_dir(dir).unwrap();
                *slot.lock().unwrap() = Some(acl_snapshot(dir));
            }));
        });
        let result = private_level(&acp);
        BEFORE_CREATE_LEVEL.with(|hook| *hook.borrow_mut() = None);

        let err = result.unwrap_err();
        assert!(err.contains("not private to this user"), "{err}");
        let before = captured.lock().unwrap().take().unwrap();
        assert_eq!(acl_snapshot(&acp), before, "existing DACL must not change");
        let h = fleet_core::win_fs::open_dir_walk_no_follow(&acp).unwrap();
        assert!(fleet_core::win_ipc_acl::verify_private_handle(&h, true).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_sealed_file_denies_rename_delete_rejects_unsealed_reuse_and_discards() {
        let tmp = tempfile::tempdir().unwrap();
        let a = plugin(&tmp.path().join("catalog"), "alpha", "one");
        let home = tmp.path().join("home");
        make_home(&home);

        let dir = project(&folders(&home), std::slice::from_ref(&a))
            .unwrap()
            .dir
            .unwrap()
            .0;
        let published_file = dir.join(".agents/plugins/alpha/plugin.json");
        let moved_file = tmp.path().join("moved-plugin.json");

        let rename_err = std::fs::rename(&published_file, &moved_file).unwrap_err();
        assert_eq!(
            rename_err.kind(),
            ErrorKind::PermissionDenied,
            "rename of sealed file must fail: {rename_err}"
        );
        let remove_err = std::fs::remove_file(&published_file).unwrap_err();
        assert_eq!(
            remove_err.kind(),
            ErrorKind::PermissionDenied,
            "delete of sealed file must fail: {remove_err}"
        );

        // Unsealing the file DACL while keeping FILE_ATTRIBUTE_READONLY prevents reuse.
        unseal_file_dacl(&published_file);
        assert!(
            std::fs::metadata(&published_file)
                .unwrap()
                .permissions()
                .readonly()
        );
        let next = project(&folders(&home), &[a]).unwrap().dir.unwrap().0;
        assert_eq!(next, PathBuf::from(format!("{}-1", dir.display())));

        // Cleanup removes sealed directories and sealed files with zero leftovers.
        discard(&next).unwrap();
        assert!(!next.exists(), "sealed tree must be removed cleanly");
        unseal(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn windows_discard_error_omits_absolute_staging_path() {
        let tmp = tempfile::tempdir().unwrap();
        let tmp_str = tmp.path().to_string_lossy().into_owned();
        let home = tmp.path().join("home");
        make_home(&home);
        let stage = home.join("acp/antigravity/sel/.tmp-stage");
        std::fs::create_dir_all(stage.join("a")).unwrap();

        let held = fleet_core::win_fs::open_dir_walk_pinned_no_follow(&stage.join("a")).unwrap();
        let err = discard(&stage).unwrap_err();
        drop(held);

        assert!(err.contains("removing the staging folder"), "{err}");
        assert!(!err.contains(&tmp_str), "{err}");
        assert!(!err.contains(home.to_string_lossy().as_ref()), "{err}");
        assert!(!err.contains(stage.to_string_lossy().as_ref()), "{err}");
        discard(&stage).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_staging_create_refuses_concurrent_dir_and_binds_cleanup_id() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().join("base");
        make_home(&base);
        let base = checked_base_for(&base);

        // Concurrent private directory at the staging path is never adopted.
        let created = std::sync::Arc::new(std::sync::Mutex::new(None));
        let slot = std::sync::Arc::clone(&created);
        BEFORE_CREATE_STAGE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |stage: &Path| {
                fleet_core::win_ipc_acl::ensure_private_dir(stage).unwrap();
                std::fs::write(stage.join("keep.txt"), "existing").unwrap();
                *slot.lock().unwrap() = Some(stage.to_path_buf());
            }));
        });
        let res = create_staging_dir(&base);
        BEFORE_CREATE_STAGE.with(|hook| *hook.borrow_mut() = None);
        assert!(res.is_err(), "pre-existing staging path must be refused");
        let existing_stage = created.lock().unwrap().take().unwrap();
        assert_eq!(
            std::fs::read_to_string(existing_stage.join("keep.txt")).unwrap(),
            "existing"
        );
        discard(&existing_stage).unwrap();

        // Exclusive staging handle blocks concurrent rename or delete, and
        // discard_stage removes the created directory directly by handle.
        let stage = create_staging_dir(&base).unwrap();
        let moved = tmp.path().join("moved-stage");
        assert!(
            std::fs::rename(&stage.path, &moved).is_err(),
            "pinned staging directory must deny rename"
        );
        assert!(
            std::fs::remove_dir(&stage.path).is_err(),
            "pinned staging directory must deny delete"
        );
        let stage_path = stage.path.clone();
        discard_stage(stage).unwrap();
        assert!(!stage_path.exists(), "staging directory must be removed");
    }

    #[cfg(windows)]
    #[test]
    fn windows_staging_handle_pins_through_publish_and_discard_skips_reparse() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().join("base");
        make_home(&base);
        let base = checked_base_for(&base);
        let mut files = FileMap::new();
        fleet_plugins::FileMapExt::insert_text(&mut files, ".agents/skills/a/SKILL.md", "hi")
            .unwrap();

        // Part 1: During AFTER_SEAL, the exclusive staging handle blocks rename/delete
        // and build publishes the exact sealed handle cleanly.
        let hook_ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_ran_clone = std::sync::Arc::clone(&hook_ran);
        let swap_target = tmp.path().join("swap-stage");
        let swap_clone = swap_target.clone();
        AFTER_SEAL.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |stage: &Path| {
                assert!(
                    std::fs::rename(stage, &swap_clone).is_err(),
                    "staging directory must deny rename while sealed handle is held"
                );
                assert!(
                    std::fs::remove_dir(stage).is_err(),
                    "staging directory must deny delete while sealed handle is held"
                );
                hook_ran_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            }));
        });
        let target = base.join("published");
        let pub_id = build(&base, &target, &files).unwrap().unwrap();
        AFTER_SEAL.with(|hook| *hook.borrow_mut() = None);
        assert!(hook_ran.load(std::sync::atomic::Ordering::SeqCst));
        assert!(is_same_folder(&target, pub_id));
        assert_eq!(names(&base), vec!["published"]);

        // Part 2: AlreadyExists collision during publish keeps the exclusive handle
        // straight into discard_stage and leaves no staging directory behind.
        let collision_target = base.join("collided");
        let collision_clone = collision_target.clone();
        AFTER_SEAL.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_: &Path| {
                make_home(&collision_clone);
            }));
        });
        let collided = build(&base, &collision_target, &files).unwrap();
        AFTER_SEAL.with(|hook| *hook.borrow_mut() = None);
        assert!(collided.is_none());
        assert_eq!(names(&base), vec!["collided", "published"]);
        unseal(&target);
        discard(&target).unwrap();
        discard(&collision_target).unwrap();

        // Part 3: Staging discard unlinks a child junction without following it
        // or mutating the outside target directory/file.
        let external = tmp.path().join("external-target");
        std::fs::create_dir(&external).unwrap();
        let ext_file = external.join("keep.txt");
        std::fs::write(&ext_file, "keep").unwrap();
        set_readonly(&ext_file, true);
        set_readonly(&external, true);

        let stage = create_staging_dir(&base).unwrap();
        create_dir_link(&external, &stage.path.join("ext-junction"));
        let stage_path = stage.path.clone();
        discard_stage(stage).unwrap();

        assert!(!stage_path.exists(), "staging folder must be removed");
        assert!(external.is_dir(), "junction target folder must remain");
        assert_eq!(std::fs::read_to_string(&ext_file).unwrap(), "keep");
        assert!(
            std::fs::metadata(&ext_file)
                .unwrap()
                .permissions()
                .readonly(),
            "junction target file readonly bit must remain set"
        );
        set_readonly(&ext_file, false);
        set_readonly(&external, false);
    }

    #[cfg(windows)]
    #[test]
    fn windows_seal_file_rejects_multi_link_without_setting_readonly() {
        let tmp = tempfile::tempdir().unwrap();
        let stage = tmp.path().join("stage");
        make_home(&stage);
        let staged_file = stage.join("item.txt");
        let mut f = fleet_core::win_ipc_acl::create_private_file_new(&staged_file).unwrap();
        f.write_all(b"content").unwrap();
        drop(f);

        let external = tmp.path().join("outside.txt");
        std::fs::hard_link(&staged_file, &external).unwrap();
        assert!(
            !std::fs::metadata(&external)
                .unwrap()
                .permissions()
                .readonly()
        );

        let err = seal_file(&staged_file).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(
            !std::fs::metadata(&external)
                .unwrap()
                .permissions()
                .readonly(),
            "surviving hard link must not become read-only"
        );
    }

    #[cfg(windows)]
    fn checked_base_for(base: &Path) -> CheckedBase {
        let (path, home) = checked_fleet_home_pinned(base).unwrap();
        CheckedBase(path, home, vec![])
    }

    #[cfg(windows)]
    #[test]
    fn windows_publish_retries_sharing_violation_on_candidate() {
        let (tmp, hash) = (tempfile::tempdir().unwrap(), "0123456789abcdef");
        let base = tmp.path().join("base");
        make_home(&base);
        let base = checked_base_for(&base);
        let mut files = FileMap::new();
        fleet_plugins::FileMapExt::insert_text(&mut files, ".agents/skills/a/SKILL.md", "hi")
            .unwrap();
        let target = base.join(hash);
        let stage = create_staging_dir(&base).unwrap();
        write_and_seal_stage(&stage, &files).unwrap();
        let expected_id = identity_from_handle(&stage.stage_h, &stage.path).unwrap();
        assert!(publish_rename_stage(&stage, &base, &target).unwrap());
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let retries = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let retries_hook = std::sync::Arc::clone(&retries);
        let releaser = std::thread::spawn(move || {
            let _ = rx.recv_timeout(std::time::Duration::from_secs(5));
            drop(stage);
        });
        let (reused_dir, reused_id) = with_sharing_retry_hook(
            move |_| {
                if retries_hook.fetch_add(1, std::sync::atomic::Ordering::AcqRel) == 0 {
                    let _ = tx.send(());
                }
            },
            || publish(&base, hash, &files),
        )
        .unwrap();
        releaser.join().unwrap();
        assert!(retries.load(std::sync::atomic::Ordering::Acquire) >= 1);
        assert_eq!((reused_dir, reused_id), (target.clone(), expected_id));
        assert_eq!(names(&base), vec![hash]);
        unseal(&target);
        discard(&target).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_checked_base_pins_ancestors_and_handles_concurrent_starts() {
        use std::sync::{Arc, Barrier, atomic::AtomicUsize, atomic::Ordering};
        let tmp = tempfile::tempdir().unwrap();
        let root = [plugin(tmp.path(), "alpha", "hello")];
        let (h1, h2) = (tmp.path().join("h1"), tmp.path().join("h2"));
        make_home(&h1);
        make_home(&h2);
        let (f1, hits) = (folders(&h1), Arc::new(AtomicUsize::new(0)));
        let (b1, p1) = (h1.join("acp/antigravity/sel"), h1.join("acp/antigravity"));
        let mv = tmp.path().to_path_buf();
        let hook = || -> Box<dyn Fn(&Path)> {
            let (b, p, n, mv) = (b1.clone(), p1.clone(), Arc::clone(&hits), mv.clone());
            Box::new(move |_| {
                assert!(std::fs::rename(&b, mv.join("mv-b")).is_err());
                assert!(std::fs::rename(&p, mv.join("mv-p")).is_err());
                n.fetch_add(1, Ordering::AcqRel);
            })
        };
        BEFORE_CREATE_STAGE.with(|h| *h.borrow_mut() = Some(hook()));
        AFTER_SEAL.with(|h| *h.borrow_mut() = Some(hook()));
        let (pub_dir, pub_id) = project_in(&f1, &root).unwrap().dir.unwrap();
        BEFORE_CREATE_STAGE.with(|h| *h.borrow_mut() = None);
        AFTER_SEAL.with(|h| *h.borrow_mut() = None);
        assert!(hits.load(Ordering::Acquire) == 2 && is_same_folder(&pub_dir, pub_id));
        unseal(&pub_dir);
        discard(&pub_dir).unwrap();
        let (f2, bar) = (folders(&h2), Barrier::new(2));
        let (r1, r2) = std::thread::scope(|s| {
            let t = || s.spawn(|| (bar.wait(), project_in(&f2, &root).unwrap().dir).1);
            let (a, b) = (t(), t());
            (a.join().unwrap(), b.join().unwrap())
        });
        assert!(r1.is_some() && r1 == r2);
        let (c_dir, _) = r1.unwrap();
        unseal(&c_dir);
        discard(&c_dir).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn windows_publish_skips_candidate_held_open_past_sharing_retry() {
        let (tmp, hash) = (tempfile::tempdir().unwrap(), "fedcba9876543210");
        let base_path = tmp.path().join("base");
        make_home(&base_path);
        let base = checked_base_for(&base_path);
        let mut files = FileMap::new();
        fleet_plugins::FileMapExt::insert_text(&mut files, ".agents/skills/a/SKILL.md", "hi")
            .unwrap();
        let busy = base.join(hash);
        let stage = create_staging_dir(&base).unwrap();
        write_and_seal_stage(&stage, &files).unwrap();
        assert!(publish_rename_stage(&stage, &base, &busy).unwrap());
        let (next_dir, next_id) = publish(&base, hash, &files).unwrap();
        drop(stage);
        let expected = base.join(format!("{hash}-1"));
        assert_eq!(next_dir, expected);
        assert!(is_same_folder(&next_dir, next_id));
        for dir in [&busy, &next_dir] {
            unseal(dir);
            discard(dir).unwrap();
        }
    }
}
