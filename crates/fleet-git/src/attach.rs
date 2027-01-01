//! Read-only primitives for the user's own repository: discovering its
//! worktrees and validating that a path is one of them.
//!
//! Nothing here (or anywhere that uses it) mutates the user's repository:
//! every call is a query run with `GIT_OPTIONAL_LOCKS=0`, and repository
//! discovery is fenced with `GIT_CEILING_DIRECTORIES` so a directory that is
//! not itself a checkout never resolves to an enclosing repository.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use compact_str::CompactString;

use crate::error::GitError;
use crate::parse::{WorktreeEntry, parse_worktree_list};
use crate::runner::{GitCall, GitRunner, Priority};
use crate::watch::MAIN_CHECKOUT;

/// Where a checkout keeps its git state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    /// Canonical root of the work tree.
    pub toplevel: PathBuf,
    /// Canonical git dir of this checkout: the common dir itself for the main
    /// checkout, `<common>/worktrees/<name>` for a linked worktree.
    pub git_dir: PathBuf,
    /// Canonical common dir shared by all worktrees of the repository.
    pub common_dir: PathBuf,
}

impl Probe {
    /// Name under which the user repository's watcher reports this checkout:
    /// the admin directory name, or [`MAIN_CHECKOUT`] for the main checkout.
    #[must_use]
    pub fn admin_name(&self) -> CompactString {
        #[cfg(windows)]
        let is_main = fleet_core::win_fs::path_eq_ci(&self.git_dir, &self.common_dir);
        #[cfg(not(windows))]
        let is_main = self.git_dir == self.common_dir;
        if is_main {
            return CompactString::from(MAIN_CHECKOUT);
        }
        self.git_dir.file_name().map_or_else(
            || CompactString::from(MAIN_CHECKOUT),
            |n| CompactString::from(n.to_string_lossy()),
        )
    }
}

/// The git dir of the checkout registered as `admin` in the repository whose
/// common dir is `common`: the common dir itself for [`MAIN_CHECKOUT`],
/// `<common>/worktrees/<admin>` for a linked worktree. No I/O.
#[must_use]
pub fn admin_dir(common: &Path, admin: &str) -> PathBuf {
    if admin == MAIN_CHECKOUT {
        common.to_owned()
    } else {
        common.join("worktrees").join(admin)
    }
}

/// Parsed local branches from one repository's packed refs. The caller owns
/// one cache per common dir; loose refs are always read afresh.
#[derive(Debug, Default)]
pub struct PackedRefsCache {
    stamp: Option<PackedRefsStamp>,
    refs: HashMap<CompactString, CompactString>,
    malformed: HashSet<CompactString>,
    #[cfg(test)]
    parses: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct PackedRefsStamp {
    #[cfg(not(windows))]
    mtime_ns: u128,
    size: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(windows)]
    last_write_time: i64,
    #[cfg(windows)]
    change_time: i64,
    #[cfg(windows)]
    volume_serial: u64,
    #[cfg(windows)]
    file_id: u128,
}

impl PackedRefsStamp {
    #[cfg(not(windows))]
    fn read(metadata: &std::fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;
        metadata.is_file().then_some(Self {
            mtime_ns: metadata
                .modified()
                .ok()?
                .duration_since(std::time::UNIX_EPOCH)
                .ok()?
                .as_nanos(),
            size: metadata.len(),
            #[cfg(unix)]
            inode: metadata.ino(),
            #[cfg(unix)]
            device: metadata.dev(),
        })
    }

    #[cfg(windows)]
    fn read_file(file: &std::fs::File) -> Option<Self> {
        let basic = crate::win_job::file_basic_info(file).ok()?;
        let id = fleet_core::win_fs::file_identity(file).ok()?;
        let (volume_serial, file_id) = id.stable_id().ok()?;
        let reparse = id.is_reparse_point()
            || (basic.file_attributes & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        (!id.is_dir() && !reparse).then_some(Self {
            size: id.size,
            last_write_time: basic.last_write_time,
            change_time: basic.change_time,
            volume_serial,
            file_id,
        })
    }
}

#[cfg(windows)]
fn open_packed_refs_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt as _;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

/// Outcome of resolving a local branch ref without starting git.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalRefState {
    /// Verified local branch ref resolved to a full object id.
    Present(CompactString),
    /// No loose ref exists and `packed-refs` is absent or verified without
    /// this branch.
    Absent,
    /// Ref state could not be verified (such as a Windows reparse point,
    /// directory, or unreadable entry).
    Unknown,
}

#[cfg(windows)]
fn read_windows_packed_ref(
    packed: &Path,
    reference: &str,
    cache: &mut PackedRefsCache,
) -> LocalRefState {
    let file = match open_packed_refs_no_follow(packed) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            cache.stamp = None;
            cache.refs.clear();
            cache.malformed.clear();
            return LocalRefState::Absent;
        }
        Err(_) => {
            cache.stamp = None;
            cache.refs.clear();
            cache.malformed.clear();
            return LocalRefState::Unknown;
        }
    };
    let Some(stamp) = PackedRefsStamp::read_file(&file) else {
        cache.stamp = None;
        cache.refs.clear();
        cache.malformed.clear();
        return LocalRefState::Unknown;
    };
    if cache.stamp.as_ref() != Some(&stamp) {
        #[cfg(test)]
        {
            cache.parses += 1;
        }
        let Some((refs, malformed)) = read_packed_local_refs_file(file, &stamp) else {
            cache.stamp = None;
            cache.refs.clear();
            cache.malformed.clear();
            return LocalRefState::Unknown;
        };
        cache.refs = refs;
        cache.malformed = malformed;
        cache.stamp = Some(stamp);
    }
    if cache.malformed.contains(reference) {
        return LocalRefState::Unknown;
    }
    cache
        .refs
        .get(reference)
        .cloned()
        .map_or(LocalRefState::Absent, LocalRefState::Present)
}

#[cfg(windows)]
fn read_windows_loose_ref(loose: &Path) -> Option<LocalRefState> {
    use std::io::Read as _;

    let file = match open_packed_refs_no_follow(loose) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(_) => return Some(LocalRefState::Unknown),
    };
    let Ok(id) = fleet_core::win_fs::file_identity(&file) else {
        return Some(LocalRefState::Unknown);
    };
    let Ok(basic) = crate::win_job::file_basic_info(&file) else {
        return Some(LocalRefState::Unknown);
    };
    let reparse = id.is_reparse_point()
        || (basic.file_attributes & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) != 0;
    if reparse {
        return Some(LocalRefState::Unknown);
    }
    if id.is_dir() {
        // An ordinary directory at a former branch name (such as
        // `refs/heads/release` holding `release/v2`) is not a loose ref; fall
        // through to `packed-refs` so an absent branch resolves as `Absent`.
        return None;
    }
    if id.size > MAX_GITFILE_BYTES {
        return Some(LocalRefState::Unknown);
    }
    let mut bytes = Vec::new();
    if file
        .take(MAX_GITFILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || !u64::try_from(bytes.len()).is_ok_and(|len| len <= MAX_GITFILE_BYTES)
    {
        return Some(LocalRefState::Unknown);
    }
    Some(parse_ref_oid(bytes.trim_ascii()).map_or(LocalRefState::Unknown, LocalRefState::Present))
}

/// Reads a local branch's state without starting git, distinguishing verified
/// absence from unverifiable Windows ref entries.
#[must_use]
pub fn read_local_ref_state(
    common: &Path,
    reference: &str,
    cache: &mut PackedRefsCache,
) -> LocalRefState {
    let Some(branch) = reference.strip_prefix("refs/heads/") else {
        return LocalRefState::Absent;
    };
    if branch.is_empty()
        || !Path::new(reference)
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        return LocalRefState::Absent;
    }
    let loose = common.join(reference);
    #[cfg(not(windows))]
    match std::fs::symlink_metadata(&loose) {
        Ok(_) => {
            let Some(bytes) = read_small_file(&loose) else {
                return LocalRefState::Absent;
            };
            return parse_ref_oid(bytes.trim_ascii())
                .map_or(LocalRefState::Absent, LocalRefState::Present);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return LocalRefState::Absent,
    }
    #[cfg(windows)]
    if let Some(state) = read_windows_loose_ref(&loose) {
        return state;
    }
    let packed = common.join("packed-refs");
    #[cfg(not(windows))]
    {
        let metadata = match std::fs::metadata(&packed) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                cache.stamp = None;
                cache.refs.clear();
                cache.malformed.clear();
                return LocalRefState::Absent;
            }
            Err(_) => return LocalRefState::Absent,
        };
        let Some(stamp) = PackedRefsStamp::read(&metadata) else {
            return LocalRefState::Absent;
        };
        if cache.stamp.as_ref() != Some(&stamp) {
            #[cfg(test)]
            {
                cache.parses += 1;
            }
            let Some((refs, malformed)) = read_packed_local_refs(&packed, &stamp) else {
                return LocalRefState::Absent;
            };
            cache.refs = refs;
            cache.malformed = malformed;
            cache.stamp = Some(stamp);
        }
        if cache.malformed.contains(reference) {
            return LocalRefState::Unknown;
        }
        cache
            .refs
            .get(reference)
            .cloned()
            .map_or(LocalRefState::Absent, LocalRefState::Present)
    }
    #[cfg(windows)]
    {
        read_windows_packed_ref(&packed, reference, cache)
    }
}

/// Reads a local branch's oid without starting git. A loose ref is checked
/// every time; packed refs are parsed once per (mtime, size, inode) change.
/// `reference` must be a full `refs/heads/...` name. Blocking; call off the
/// async workers, with a cache dedicated to this repository's common dir.
/// A malformed loose ref returns `None` rather than a stale packed oid.
#[must_use]
pub fn read_local_ref_oid(
    common: &Path,
    reference: &str,
    cache: &mut PackedRefsCache,
) -> Option<CompactString> {
    match read_local_ref_state(common, reference, cache) {
        LocalRefState::Present(oid) => Some(oid),
        LocalRefState::Absent | LocalRefState::Unknown => None,
    }
}

type ParsedPackedRefs = (
    HashMap<CompactString, CompactString>,
    HashSet<CompactString>,
);

#[cfg(not(windows))]
fn read_packed_local_refs(path: &Path, stamp: &PackedRefsStamp) -> Option<ParsedPackedRefs> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(i32::try_from(rustix::fs::OFlags::NONBLOCK.bits()).ok()?);
    }
    let packed = options.open(path).ok()?;
    if PackedRefsStamp::read(&packed.metadata().ok()?).as_ref() != Some(stamp) {
        return None;
    }
    read_packed_local_refs_inner(packed, stamp)
}

#[cfg(windows)]
fn read_packed_local_refs_file(
    packed: std::fs::File,
    stamp: &PackedRefsStamp,
) -> Option<ParsedPackedRefs> {
    read_packed_local_refs_inner(packed, stamp)
}

fn read_packed_local_refs_inner(
    packed: std::fs::File,
    stamp: &PackedRefsStamp,
) -> Option<ParsedPackedRefs> {
    use std::io::{BufRead as _, Read as _};
    let mut reader = std::io::BufReader::new(packed);
    let mut refs = HashMap::new();
    let mut malformed = HashSet::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = (&mut reader)
            .take(MAX_GITFILE_BYTES + 1)
            .read_until(b'\n', &mut line)
            .ok()?;
        if read == 0 {
            break;
        }
        if u64::try_from(read).ok()? > MAX_GITFILE_BYTES {
            return None;
        }
        let trimmed = line.trim_ascii();
        if trimmed.is_empty() || matches!(trimmed[0], b'#' | b'^') {
            continue;
        }
        let (oid_raw, ref_raw, space_sep) = match trimmed.iter().position(u8::is_ascii_whitespace) {
            Some(idx) => {
                let rest = &trimmed[idx..];
                let ref_raw = rest.trim_ascii_start();
                let space_sep = trimmed[idx] == b' ' && rest.len() == ref_raw.len() + 1;
                (Some(&trimmed[..idx]), ref_raw, space_sep)
            }
            None => (None, trimmed, false),
        };
        if ref_raw.starts_with(b"refs/heads/")
            && let Ok(name) = std::str::from_utf8(ref_raw)
        {
            if let Some(oid) = oid_raw.filter(|_| space_sep).and_then(parse_ref_oid) {
                if !malformed.contains(name) {
                    refs.insert(CompactString::from(name), oid);
                }
            } else {
                refs.remove(name);
                malformed.insert(CompactString::from(name));
            }
        }
    }
    #[cfg(not(windows))]
    let still_matches =
        PackedRefsStamp::read(&reader.get_ref().metadata().ok()?).as_ref() == Some(stamp);
    #[cfg(windows)]
    let still_matches = PackedRefsStamp::read_file(reader.get_ref()).as_ref() == Some(stamp);
    still_matches.then_some((refs, malformed))
}

fn parse_ref_oid(bytes: &[u8]) -> Option<CompactString> {
    crate::parse::is_full_oid(bytes)
        .then(|| std::str::from_utf8(bytes).ok().map(CompactString::from))
        .flatten()
}

/// What a checkout's `.git` entry says about where its git state lives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckoutLink {
    /// No `.git` entry: the checkout (or its `.git`) is gone.
    Missing,
    /// There is a `.git` entry but it does not lead to an existing git dir
    /// (unreadable, malformed, or pointing at a directory that was removed).
    Broken,
    /// The canonical git dir the checkout uses: its own `.git` directory (a
    /// main checkout), or the one a `.git` *file* names (a linked worktree,
    /// or a main checkout with a separate git dir).
    GitDir(PathBuf),
}

/// Most bytes of a `.git` *file* that are read. A real one is a single short
/// line (`gitdir: <path>`); anything bigger is not one.
const MAX_GITFILE_BYTES: u64 = 4096;

#[cfg(windows)]
fn canonicalize_local_git(path: &Path) -> std::io::Result<PathBuf> {
    use fleet_core::win_fs as w;
    let mut ok = |d| w::ensure_fixed_local_drive_letter(d).is_ok();
    let f = w::resolve_local_reparse_handle_with(path, &mut ok)?;
    w::ensure_handle_on_local_disk(&f)?;
    w::handle_final_path(&f)
}

/// Reads the `.git` entry of the checkout at `checkout` without running git:
/// metadata checks (and on Windows handle-based local-disk canonicalisation
/// of `.git`), plus for a linked worktree one small file read and
/// canonicalisation of the target. Blocking; call it off the async workers.
///
/// The checkout is the user's, so the entry is untrusted. Like git it accepts
/// a directory or a regular file (also through a symlink) and nothing else:
/// a FIFO, a device or a socket is [`CheckoutLink::Broken`] without being
/// opened for reading, the file is read through a bound of
/// [`MAX_GITFILE_BYTES`], and only its first line is looked at.
///
/// This is how the daemon revalidates a recorded `(common dir, admin name)`
/// cheaply: [`admin_dir`] of the record must equal the returned git dir.
#[must_use]
pub fn resolve_link(checkout: &Path) -> CheckoutLink {
    let dot_git = checkout.join(".git");
    match std::fs::symlink_metadata(&dot_git) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return CheckoutLink::Missing,
        Err(_) => return CheckoutLink::Broken,
    }
    #[cfg(windows)]
    let Ok(dot_git) = canonicalize_local_git(&dot_git) else {
        return CheckoutLink::Broken;
    };
    // Follows a symlink; a dangling one is an entry that leads nowhere.
    let Ok(meta) = std::fs::metadata(&dot_git) else {
        return CheckoutLink::Broken;
    };
    let target = if meta.is_dir() {
        dot_git
    } else if meta.is_file() {
        let Some(raw) = read_gitdir(&dot_git) else {
            return CheckoutLink::Broken;
        };
        let raw = Path::new(&raw);
        if raw.is_absolute() {
            raw.to_owned()
        } else {
            // `worktree.useRelativePaths` writes the path relative to the
            // checkout.
            #[cfg(windows)]
            let checkout = crate::strip_verbatim_path(checkout);
            checkout.join(raw)
        }
    } else {
        return CheckoutLink::Broken;
    };
    #[cfg(windows)]
    return canonicalize_local_git(&target).map_or(CheckoutLink::Broken, CheckoutLink::GitDir);
    #[cfg(not(windows))]
    std::fs::canonicalize(&target).map_or(CheckoutLink::Broken, CheckoutLink::GitDir)
}

/// The path named by the first line of the `.git` file at `path`
/// (`gitdir: <path>`), or `None` when it is not a small regular file with
/// such a line.
pub(crate) fn read_gitdir(path: &Path) -> Option<String> {
    let bytes = read_small_file(path)?;
    // Git reads the first line only.
    let line = bytes.split(|b| *b == b'\n').next()?;
    let raw = std::str::from_utf8(line.strip_prefix(b"gitdir:")?)
        .ok()?
        .trim();
    (!raw.is_empty()).then(|| raw.to_owned())
}

/// The contents of the regular file at `path` when it holds at most
/// [`MAX_GITFILE_BYTES`]; `None` for anything else (missing, too big, not a
/// regular file). For the small state files git keeps in a repository the
/// user owns: a FIFO is never waited on and a huge file is never read.
pub(crate) fn read_small_file(path: &Path) -> Option<Vec<u8>> {
    try_read_small_file(path).ok()
}

fn try_read_small_file(path: &Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read as _;

    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        // If the entry turned into a FIFO since it was checked, opening it
        // must not wait for a writer.
        options.custom_flags(i32::try_from(rustix::fs::OFlags::NONBLOCK.bits()).unwrap_or(0));
    }
    let file = options.open(path)?;
    // Judge what was actually opened, not what the path was a moment ago.
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() > MAX_GITFILE_BYTES {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    let mut bytes = Vec::new();
    file.take(MAX_GITFILE_BYTES + 1).read_to_end(&mut bytes)?;
    let fits = bytes.len() as u64 <= MAX_GITFILE_BYTES;
    fits.then_some(bytes)
        .ok_or(std::io::ErrorKind::InvalidData.into())
}

pub async fn read_git_file(path: PathBuf) -> std::io::Result<Vec<u8>> {
    tokio::task::spawn_blocking(move || try_read_small_file(&path)).await?
}

async fn canon(path: &str, what: &str) -> Result<PathBuf, GitError> {
    tokio::fs::canonicalize(Path::new(path))
        .await
        .map_err(|e| GitError::io(format!("canonicalize {what} {path}"), e))
}

fn ceiling_dir(path: &Path) -> Option<PathBuf> {
    let parent = path.parent()?;
    #[cfg(windows)]
    {
        Some(crate::strip_verbatim_path(parent))
    }
    #[cfg(not(windows))]
    {
        Some(parent.to_owned())
    }
}

/// Resolves the checkout rooted at `path` (which must be the root of a work
/// tree, not a subdirectory or a bare repository).
///
/// # Errors
///
/// [`GitError::InvalidInput`] when `path` is not the root of a work tree;
/// other variants when git cannot be run.
pub async fn probe(runner: &GitRunner, path: &Path, priority: Priority) -> Result<Probe, GitError> {
    let mut call = GitCall::new([
        "rev-parse",
        "--path-format=absolute",
        "--git-common-dir",
        "--git-dir",
        "--show-toplevel",
    ])
    .cwd(path)
    .priority(priority)
    .check(false);
    if let Some(parent) = ceiling_dir(path) {
        call = call.env("GIT_CEILING_DIRECTORIES", parent);
    }
    let out = runner.run(call).await?;
    let not_a_worktree = || {
        GitError::InvalidInput(format!(
            "{} is not the root of a git worktree",
            path.display()
        ))
    };
    if out.code != 0 {
        return Err(not_a_worktree());
    }
    let text = out.stdout_lossy();
    let mut lines = text.lines();
    let (Some(common), Some(git_dir), Some(top), None) =
        (lines.next(), lines.next(), lines.next(), lines.next())
    else {
        return Err(not_a_worktree());
    };
    let toplevel = canon(top, "work tree").await?;
    let want = tokio::fs::canonicalize(path)
        .await
        .map_err(|e| GitError::io(format!("canonicalize {}", path.display()), e))?;
    #[cfg(windows)]
    let matches = fleet_core::win_fs::path_eq_ci(&toplevel, &want);
    #[cfg(not(windows))]
    let matches = toplevel == want;
    if !matches {
        return Err(not_a_worktree());
    }
    Ok(Probe {
        toplevel,
        git_dir: canon(git_dir, "git dir").await?,
        common_dir: canon(common, "common dir").await?,
    })
}

/// `git -C <repo> worktree list --porcelain -z`. The first entry is the main
/// checkout (or the bare repository, flagged `bare`).
///
/// # Errors
///
/// Git could not be run in `repo` (not a repository, timeout, ...).
pub async fn list(
    runner: &GitRunner,
    repo: &Path,
    priority: Priority,
) -> Result<Vec<WorktreeEntry>, GitError> {
    let mut call = GitCall::new(["worktree", "list", "--porcelain", "-z"])
        .cwd(repo)
        .priority(priority);
    if let Some(parent) = ceiling_dir(repo) {
        call = call.env("GIT_CEILING_DIRECTORIES", parent);
    }
    let out = runner.run(call).await?;
    Ok(parse_worktree_list(&out.stdout)?)
}

/// The common dir of the repository `repo` belongs to (canonical), for a
/// work tree or a bare repository.
///
/// # Errors
///
/// `repo` is not a git repository.
pub async fn common_dir(
    runner: &GitRunner,
    repo: &Path,
    priority: Priority,
) -> Result<PathBuf, GitError> {
    let mut call = GitCall::new(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        .cwd(repo)
        .priority(priority);
    if let Some(parent) = ceiling_dir(repo) {
        call = call.env("GIT_CEILING_DIRECTORIES", parent);
    }
    let out = runner.run(call).await?;
    canon(out.stdout_trimmed().as_str(), "common dir").await
}

/// `remote.origin.url` of the repository at `path`, if configured.
///
/// # Errors
///
/// Git could not be run.
pub async fn origin_url(
    runner: &GitRunner,
    path: &Path,
    priority: Priority,
) -> Result<Option<String>, GitError> {
    let mut call = GitCall::new(["config", "--get", "remote.origin.url"])
        .cwd(path)
        .priority(priority)
        .check(false);
    if let Some(parent) = path.parent() {
        call = call.env("GIT_CEILING_DIRECTORIES", parent);
    }
    let out = runner.run(call).await?;
    let url = out.stdout_trimmed();
    Ok((out.code == 0 && !url.is_empty()).then_some(url))
}

/// What a checkout's own config files say about `remote.origin.url`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginRead {
    /// The (last) `remote.origin.url` of the repository config.
    Url(String),
    /// The config was read in full and has none.
    NoOrigin,
    /// Not decided without git: the config has includes, a value written in
    /// a way this reader does not interpret (quotes, escapes, comments), or
    /// the checkout does not resolve to a readable config.
    NeedsGit,
}

/// Most bytes of a repository config that are read.
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

/// `remote.origin.url` of the checkout at `checkout`, read from its config
/// file instead of by running `git config --get` (35-60 ms a process; an
/// import of hundreds of projects asks for each). Blocking: a few small
/// reads, so call it off the async workers.
///
/// It answers only what it is sure of: anything it does not interpret
/// ([`OriginRead::NeedsGit`]) is for [`origin_url`] to decide. The config is
/// the common dir's (`commondir` of a linked worktree), as git's is.
#[must_use]
pub fn read_origin_url(checkout: &Path) -> OriginRead {
    use std::io::Read as _;

    let CheckoutLink::GitDir(git_dir) = resolve_link(checkout) else {
        return OriginRead::NeedsGit;
    };
    let common = match std::fs::read_to_string(git_dir.join("commondir")) {
        Ok(text) => {
            let rel = text.lines().next().unwrap_or_default().trim();
            if rel.is_empty() {
                return OriginRead::NeedsGit;
            }
            match std::fs::canonicalize(git_dir.join(rel)) {
                Ok(common) => common,
                Err(_) => return OriginRead::NeedsGit,
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => git_dir,
        Err(_) => return OriginRead::NeedsGit,
    };
    let Ok(file) = std::fs::File::open(common.join("config")) else {
        return OriginRead::NeedsGit;
    };
    let mut bytes = Vec::new();
    if file
        .take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() as u64 > MAX_CONFIG_BYTES
    {
        return OriginRead::NeedsGit;
    }
    std::str::from_utf8(&bytes).map_or(OriginRead::NeedsGit, origin_from_config)
}

/// Extracts `remote.origin.url` from Git config `text`, for plain shapes only.
#[must_use]
pub fn origin_from_config(text: &str) -> OriginRead {
    let mut in_origin = false;
    let mut url = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', ';']) {
            continue;
        }
        if let Some(header) = line.strip_prefix('[') {
            // A header with something after it, or an include, is not for us.
            let Some(header) = header.strip_suffix(']') else {
                return OriginRead::NeedsGit;
            };
            let header = header.trim();
            let (section, subsection) = header
                .split_once(char::is_whitespace)
                .map_or((header, ""), |(s, sub)| (s, sub.trim()));
            if section.to_ascii_lowercase().starts_with("include") || section.contains('.') {
                return OriginRead::NeedsGit;
            }
            in_origin = section.eq_ignore_ascii_case("remote") && subsection == "\"origin\"";
            continue;
        }
        if !in_origin {
            continue;
        }
        let (key, value) = line.split_once('=').unwrap_or((line, ""));
        if !key.trim().eq_ignore_ascii_case("url") {
            continue;
        }
        let value = value.trim();
        if value.is_empty() || value.contains(['"', '\\', '#', ';']) || !line.contains('=') {
            return OriginRead::NeedsGit;
        }
        url = Some(value.to_owned());
    }
    url.map_or(OriginRead::NoOrigin, OriginRead::Url)
}

/// Reduces a git remote URL to `host/path` so `https://GitHub.com/o/r.git`,
/// `git@github.com:o/r` and `ssh://git@github.com/o/r.git/` compare equal.
/// Local paths and `file://` URLs reduce to the path. Credentials, scheme,
/// port, a trailing `.git` and trailing slashes are dropped; host and path
/// are lowercased.
#[must_use]
pub fn normalize_url(url: &str) -> String {
    let url = url.trim();
    let (host, path) = if let Some((_, rest)) = url.split_once("://") {
        let rest = rest.rsplit_once('@').map_or(rest, |(_, r)| r);
        let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
        let host = host.rsplit_once(':').map_or(host, |(h, _)| h);
        (host, path)
    } else if let Some((front, path)) = url.split_once(':')
        && !url.starts_with('/')
        && !front.contains('/')
    {
        // scp-like `[user@]host:path`
        (front.rsplit_once('@').map_or(front, |(_, h)| h), path)
    } else {
        ("", url)
    };
    let path = path.trim_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path).trim_matches('/');
    let mut out = String::with_capacity(host.len() + path.len() + 1);
    out.push_str(&host.to_ascii_lowercase());
    if !host.is_empty() || url.starts_with('/') {
        out.push('/');
    }
    out.push_str(&path.to_ascii_lowercase());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_ref_reader_handles_loose_packed_and_invalid_refs() -> std::io::Result<()> {
        use std::fmt::Write as _;

        let temporary = tempfile::tempdir()?;
        let common = temporary.path();
        let mut cache = PackedRefsCache::default();
        std::fs::create_dir_all(common.join("refs/heads"))?;
        let packed_oid = "a".repeat(40);
        let loose_oid = "b".repeat(40);
        let mut packed = String::from("# pack-refs with: peeled fully-peeled sorted\n");
        for i in 0..200 {
            writeln!(packed, "{packed_oid} refs/heads/branch-{i}").unwrap();
        }
        writeln!(packed, "{packed_oid} refs/heads/main\n^{loose_oid}").unwrap();
        std::fs::write(common.join("packed-refs"), packed)?;
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(packed_oid.as_str())
        );
        std::fs::write(common.join("refs/heads/main"), format!("{loose_oid}\n"))?;
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(loose_oid.as_str())
        );
        std::fs::write(common.join("refs/heads/main"), "not an oid\n")?;
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache),
            None
        );
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/../../packed-refs", &mut cache),
            None
        );
        assert_eq!(
            read_local_ref_oid(common, "refs/remotes/origin/main", &mut cache),
            None
        );
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/missing", &mut cache),
            None
        );
        Ok(())
    }

    #[test]
    fn unchanged_packed_refs_are_parsed_once_and_replacements_invalidate_the_cache()
    -> std::io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let common = temporary.path();
        let packed = common.join("packed-refs");
        let first = "a".repeat(40);
        let second = "b".repeat(40);
        let contents = format!("{first} refs/heads/main\n{first} refs/heads/other\n");
        std::fs::write(&packed, &contents)?;
        let mut cache = PackedRefsCache::default();
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(first.as_str())
        );
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(first.as_str())
        );
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/other", &mut cache).as_deref(),
            Some(first.as_str())
        );
        assert_eq!(
            cache.parses, 1,
            "all worktree/base lookups share one packed parse"
        );

        std::fs::create_dir_all(common.join("refs/heads"))?;
        std::fs::write(common.join("refs/heads/main"), &second)?;
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(second.as_str())
        );
        assert_eq!(cache.parses, 1, "loose refs bypass packed refs entirely");
        std::fs::remove_file(common.join("refs/heads/main"))?;

        // Atomic replacement with the SAME mtime and size must still be
        // detected by inode, as with a repack that preserves timestamps.
        let modified = std::fs::metadata(&packed)?.modified()?;
        let replacement = common.join("replacement");
        std::fs::write(&replacement, contents.replace(&first, &second))?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&replacement)?
            .set_times(std::fs::FileTimes::new().set_modified(modified))?;
        std::fs::rename(&replacement, &packed)?;
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(second.as_str())
        );
        assert_eq!(cache.parses, 2);
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/other", &mut cache).as_deref(),
            Some(second.as_str())
        );
        assert_eq!(cache.parses, 2);
        Ok(())
    }

    #[test]
    fn urls_normalize_across_forms() {
        let want = "github.com/org/repo";
        for u in [
            "https://github.com/org/repo.git",
            "https://GitHub.com/Org/Repo",
            "https://user:token@github.com/org/repo.git/",
            "git@github.com:org/repo.git",
            "ssh://git@github.com:22/org/repo",
            "ssh://git@github.com/org/repo.git",
            "github.com:org/repo",
        ] {
            assert_eq!(normalize_url(u), want, "{u}");
        }
        assert_ne!(
            normalize_url("https://github.com/org/other"),
            normalize_url("https://github.com/org/repo")
        );
    }

    #[test]
    fn the_origin_is_read_from_plain_config_text() {
        let url = |text: &str| origin_from_config(text);
        let plain = "[core]\n\tbare = false\n[remote \"origin\"]\n\turl = https://h.test/o/r.git\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n[remote \"other\"]\n\turl = https://o.test/x\n";
        assert_eq!(url(plain), OriginRead::Url("https://h.test/o/r.git".into()));
        // The last value wins, as with `git config --get`.
        let twice = "[remote \"origin\"]\nurl = a\nURL = b\n";
        assert_eq!(url(twice), OriginRead::Url("b".into()));
        // Only another remote has a url.
        assert_eq!(url("[remote \"up\"]\nurl = u\n"), OriginRead::NoOrigin);
        assert_eq!(url(""), OriginRead::NoOrigin);
        // Anything not plain is for git to decide.
        for hard in [
            "[include]\npath = x\n",
            "[includeIf \"gitdir:/a/\"]\npath = x\n[remote \"origin\"]\nurl = u\n",
            "[remote.origin]\nurl = u\n",
            "[remote \"origin\"] url = u\n",
            "[remote \"origin\"]\nurl = \"a b\"\n",
            "[remote \"origin\"]\nurl = a\\\nb\n",
            "[remote \"origin\"]\nurl = a # comment\n",
            "[remote \"origin\"]\nurl\n",
            "[remote \"origin\"]\nurl =\n",
        ] {
            assert_eq!(origin_from_config(hard), OriginRead::NeedsGit, "{hard:?}");
        }
    }

    #[test]
    fn local_urls_reduce_to_paths() {
        assert_eq!(normalize_url("/srv/git/repo.git"), "/srv/git/repo");
        assert_eq!(normalize_url("file:///srv/git/repo.git"), "srv/git/repo");
    }

    #[test]
    fn admin_dir_of_main_and_linked() {
        let common = Path::new("/r/.git");
        assert_eq!(admin_dir(common, MAIN_CHECKOUT), common);
        assert_eq!(
            admin_dir(common, "feat2"),
            Path::new("/r/.git/worktrees/feat2")
        );
    }

    #[test]
    fn checkout_links_resolve_without_git() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let admin = root
            .join("repo")
            .join(".git")
            .join("worktrees")
            .join("feat");
        std::fs::create_dir_all(&admin).unwrap();
        // A main checkout: `.git` is a directory.
        assert_eq!(
            resolve_link(&root.join("repo")),
            CheckoutLink::GitDir(root.join("repo").join(".git"))
        );
        // A linked worktree: `.git` is a file naming the admin dir.
        let linked = root.join("feat");
        std::fs::create_dir_all(&linked).unwrap();
        std::fs::write(
            linked.join(".git"),
            format!("gitdir: {}\n", admin.display()),
        )
        .unwrap();
        assert_eq!(resolve_link(&linked), CheckoutLink::GitDir(admin.clone()));
        // A relative gitdir (git's `worktree.useRelativePaths`).
        std::fs::write(linked.join(".git"), "gitdir: ../repo/.git/worktrees/feat\n").unwrap();
        assert_eq!(resolve_link(&linked), CheckoutLink::GitDir(admin));
        // The admin dir pruned away, a malformed file, no checkout at all.
        std::fs::write(linked.join(".git"), "gitdir: /nowhere/at/all\n").unwrap();
        assert_eq!(resolve_link(&linked), CheckoutLink::Broken);
        std::fs::write(linked.join(".git"), "garbage").unwrap();
        assert_eq!(resolve_link(&linked), CheckoutLink::Broken);
        assert_eq!(resolve_link(&root.join("gone")), CheckoutLink::Missing);
    }

    /// Runs `resolve_link` on its own thread: a hang is a test failure, not a
    /// stuck test run.
    fn resolve_within(checkout: &Path, limit: std::time::Duration) -> Option<CheckoutLink> {
        let (tx, rx) = std::sync::mpsc::channel();
        let checkout = checkout.to_owned();
        std::thread::spawn(move || {
            let _ = tx.send(resolve_link(&checkout));
        });
        rx.recv_timeout(limit).ok()
    }

    #[test]
    fn the_git_entry_of_a_checkout_is_untrusted() {
        let limit = std::time::Duration::from_secs(5);
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let admin = root
            .join("repo")
            .join(".git")
            .join("worktrees")
            .join("feat");
        std::fs::create_dir_all(&admin).unwrap();
        let checkout = root.join("feat");
        std::fs::create_dir_all(&checkout).unwrap();
        let dot_git = checkout.join(".git");
        let good = format!("gitdir: {}\n", admin.display());

        // Git reads the first line only: a `gitdir:` further down is not one.
        std::fs::write(&dot_git, format!("not a gitfile\n{good}")).unwrap();
        assert_eq!(
            resolve_within(&checkout, limit),
            Some(CheckoutLink::Broken),
            "only the first line counts"
        );
        // CRLF and padding around the path are fine.
        std::fs::write(&dot_git, format!("gitdir:   {}  \r\n", admin.display())).unwrap();
        assert_eq!(
            resolve_within(&checkout, limit),
            Some(CheckoutLink::GitDir(admin.clone()))
        );

        // A file too big to be a gitfile is refused, not read to the end.
        let mut huge = good.clone().into_bytes();
        huge.resize(1 << 20, b' ');
        std::fs::write(&dot_git, &huge).unwrap();
        assert_eq!(resolve_within(&checkout, limit), Some(CheckoutLink::Broken));
        std::fs::remove_file(&dot_git).unwrap();

        #[cfg(unix)]
        {
            // A symlink to a file that never ends, and to a device, is refused.
            std::os::unix::fs::symlink("/dev/zero", &dot_git).unwrap();
            assert_eq!(resolve_within(&checkout, limit), Some(CheckoutLink::Broken));
            std::fs::remove_file(&dot_git).unwrap();
            // A symlink that leads nowhere is not "no checkout".
            std::os::unix::fs::symlink(root.join("nowhere"), &dot_git).unwrap();
            assert_eq!(resolve_within(&checkout, limit), Some(CheckoutLink::Broken));
            std::fs::remove_file(&dot_git).unwrap();
            // A symlink to a regular gitfile still works (git accepts it).
            let real = root.join("real-gitfile");
            std::fs::write(&real, &good).unwrap();
            std::os::unix::fs::symlink(&real, &dot_git).unwrap();
            assert_eq!(
                resolve_within(&checkout, limit),
                Some(CheckoutLink::GitDir(admin))
            );
            std::fs::remove_file(&dot_git).unwrap();

            // A FIFO is never opened for reading: it would block until a writer
            // shows up, and one bad checkout must not stall everything else.
            let made = std::process::Command::new("mkfifo")
                .arg(&dot_git)
                .status()
                .unwrap();
            assert!(made.success(), "mkfifo failed");
            assert_eq!(
                resolve_within(&checkout, limit),
                Some(CheckoutLink::Broken),
                "a FIFO named .git must not block"
            );
        }
    }

    #[test]
    fn admin_name_of_main_and_linked() {
        let main = Probe {
            toplevel: "/r".into(),
            git_dir: "/r/.git".into(),
            common_dir: "/r/.git".into(),
        };
        assert_eq!(main.admin_name(), MAIN_CHECKOUT);
        let linked = Probe {
            toplevel: "/w/feat".into(),
            git_dir: "/r/.git/worktrees/feat2".into(),
            common_dir: "/r/.git".into(),
        };
        assert_eq!(linked.admin_name(), "feat2");
    }

    #[cfg(windows)]
    #[test]
    fn resolve_link_matches_canonical_verbatim_admin_path() {
        use std::os::windows::process::CommandExt as _;
        let tmp = tempfile::tempdir().unwrap();
        let mirror = tmp.path().join("mirror.git");
        let admin_plain = mirror.join("worktrees").join("wt1");
        let foreign_admin = tmp.path().join("other.git").join("worktrees").join("wt1");
        let linked = tmp.path().join("wt1");
        let foreign = tmp.path().join("foreign");
        std::fs::create_dir_all(&admin_plain).unwrap();
        std::fs::create_dir_all(&foreign_admin).unwrap();
        std::fs::create_dir_all(&linked).unwrap();
        std::fs::create_dir_all(&foreign).unwrap();

        let expected = std::fs::canonicalize(&mirror)
            .unwrap()
            .join("worktrees")
            .join("wt1");
        assert!(expected.to_string_lossy().starts_with(r"\\?\"));

        let stripped_admin = crate::strip_verbatim_path(&expected);
        std::fs::write(
            linked.join(".git"),
            format!("gitdir: {}\n", stripped_admin.display()),
        )
        .unwrap();
        assert_eq!(
            resolve_link(&linked),
            CheckoutLink::GitDir(expected.clone())
        );

        let p = stripped_admin.to_string_lossy();
        let mut cmd = std::process::Command::new("mountvol");
        cmd.args([&p[..3], "/L"]).creation_flags(0x0800_0000);
        let out = String::from_utf8(cmd.output().unwrap().stdout).unwrap();
        let (vol, g) = (&out.trim()[4..], linked.join(".git"));
        let [j, jl] = ["j", "jl"].map(|s| tmp.path().join(s));
        let lc = linked.canonicalize().unwrap();
        let nt_l = format!(r"\??\{vol}{}", &lc.to_str().unwrap()[7..]);
        crate::win_test_util::create_raw_ntfs_junction(&jl, &nt_l, &nt_l).unwrap();
        assert_eq!(resolve_link(&jl), CheckoutLink::Broken);
        std::fs::write(&g, "gitdir: ../mirror.git/worktrees/wt1\n").unwrap();
        assert_eq!(resolve_link(&lc), CheckoutLink::GitDir(expected.clone()));
        let nt = format!(r"\??\{vol}{}", &p[3..]);
        std::fs::write(&g, format!(r"gitdir: \\?\{}", &nt[4..])).unwrap();
        assert_eq!(resolve_link(&linked), CheckoutLink::Broken);
        std::fs::create_dir(&j).unwrap();
        crate::win_test_util::create_raw_ntfs_junction(&j.join(".git"), &nt, &nt).unwrap();
        assert_eq!(resolve_link(&j), CheckoutLink::Broken);

        std::fs::write(
            foreign.join(".git"),
            format!("gitdir: {}\n", foreign_admin.display()),
        )
        .unwrap();
        assert_ne!(resolve_link(&foreign), CheckoutLink::GitDir(expected));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn probe_keeps_canonical_verbatim_common_dir_matching_protected_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let fleet_home = tmp.path().join("fleet-home");
        let repo = fleet_home.join("worktrees").join("internal");
        std::fs::create_dir_all(&repo).unwrap();
        let runner = GitRunner::new(crate::RunnerConfig::default());
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            runner.run(GitCall::new(["init", "-q"]).cwd(&repo)),
        )
        .await
        .expect("git init timed out")
        .unwrap();

        let protected_root = std::fs::canonicalize(&fleet_home).unwrap();
        assert!(protected_root.to_string_lossy().starts_with(r"\\?\"));

        let probed = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            probe(&runner, &repo, Priority::Interactive),
        )
        .await
        .expect("probe timed out")
        .unwrap();
        assert!(probed.common_dir.to_string_lossy().starts_with(r"\\?\"));
        assert!(probed.common_dir.starts_with(&protected_root));
        assert!(fleet_core::win_fs::strip_prefix_ci(&probed.common_dir, &protected_root).is_some());
    }

    #[cfg(windows)]
    #[test]
    fn packed_refs_rejects_reparse_point_without_following() -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let common = tmp.path().join("common");
        std::fs::create_dir_all(&common)?;
        let target = tmp.path().join("external-packed-refs");
        let oid = "c".repeat(40);
        std::fs::write(&target, format!("{oid} refs/heads/main\n"))?;
        let packed = common.join("packed-refs");
        match std::os::windows::fs::symlink_file(&target, &packed) {
            Ok(()) => {}
            Err(err) if err.raw_os_error() == Some(1314) => {
                eprintln!("skipping packed-refs symlink check: OS error 1314 (privilege not held)");
                return Ok(());
            }
            Err(err) => return Err(err),
        }

        let mut cache = PackedRefsCache::default();
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Unknown
        );
        assert_eq!(
            read_local_ref_oid(&common, "refs/heads/main", &mut cache),
            None
        );
        assert_eq!(cache.parses, 0);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn packed_refs_classifies_reparse_point_as_unknown_distinct_from_absent() -> std::io::Result<()>
    {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let tmp = tempfile::tempdir()?;
        let common = tmp.path().join("common");
        std::fs::create_dir_all(&common)?;
        let packed = common.join("packed-refs");
        let mut cache = PackedRefsCache::default();

        // Missing packed-refs classifies as Absent.
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Absent
        );
        assert_eq!(cache.parses, 0);

        // Regular packed-refs classifies as Present and populates the cache.
        let oid = "d".repeat(40);
        std::fs::write(&packed, format!("{oid} refs/heads/main\n"))?;
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Present(CompactString::from(oid.as_str()))
        );
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/other", &mut cache),
            LocalRefState::Absent
        );
        assert_eq!(cache.parses, 1);

        // Replace packed-refs with an unprivileged NTFS junction (reparse point).
        std::fs::remove_file(&packed)?;
        let target_dir = tmp.path().join("target-dir");
        std::fs::create_dir_all(&target_dir)?;
        let status = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ])
            .env("FLEET_TEST_LINK", &packed)
            .env("FLEET_TEST_TARGET", &target_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "junction creation failed: {status}");

        // Reparse point must classify as Unknown (never Absent) and clear cache
        // without parsing.
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Unknown
        );
        assert_eq!(
            read_local_ref_oid(&common, "refs/heads/main", &mut cache),
            None
        );
        assert_eq!(cache.parses, 1);
        assert!(cache.stamp.is_none());
        assert!(cache.refs.is_empty());

        // Dangling junction also classifies as Unknown rather than Absent.
        std::fs::remove_dir(&target_dir)?;
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Unknown
        );
        std::fs::remove_dir(&packed)?;

        // A regular directory named packed-refs also classifies as Unknown.
        std::fs::create_dir(&packed)?;
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Unknown
        );
        std::fs::remove_dir(&packed)?;

        assert_eq!(
            read_local_ref_state(&common, "refs/heads/main", &mut cache),
            LocalRefState::Absent
        );

        // Ordinary nested branch directory (`refs/heads/release` holding
        // `release/v2`) resolves the deleted exact branch as Absent.
        let nested_dir = common.join("refs").join("heads").join("release");
        std::fs::create_dir_all(&nested_dir)?;
        std::fs::write(nested_dir.join("v2"), format!("{oid}\n"))?;
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/release", &mut cache),
            LocalRefState::Absent
        );
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/release/v2", &mut cache),
            LocalRefState::Present(CompactString::from(oid.as_str()))
        );

        // A junction at the loose-ref directory path classifies as Unknown.
        std::fs::remove_dir_all(&nested_dir)?;
        let loose_target = tmp.path().join("loose-target");
        std::fs::create_dir_all(&loose_target)?;
        let status = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ])
            .env("FLEET_TEST_LINK", &nested_dir)
            .env("FLEET_TEST_TARGET", &loose_target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "loose junction creation failed: {status}");
        assert_eq!(
            read_local_ref_state(&common, "refs/heads/release", &mut cache),
            LocalRefState::Unknown
        );
        std::fs::remove_dir(&nested_dir)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn packed_refs_change_time_invalidates_same_file_id_and_mtime() -> std::io::Result<()> {
        use std::io::Write as _;

        let tmp = tempfile::tempdir()?;
        let common = tmp.path();
        let packed = common.join("packed-refs");
        let first = "a".repeat(40);
        let second = "b".repeat(40);
        std::fs::write(&packed, format!("{first} refs/heads/main\n"))?;

        let orig_file = open_packed_refs_no_follow(&packed)?;
        let orig_id = fleet_core::win_fs::file_identity(&orig_file)?;
        let orig_basic = crate::win_job::file_basic_info(&orig_file)?;
        drop(orig_file);

        let mut cache = PackedRefsCache::default();
        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(first.as_str())
        );
        assert_eq!(cache.parses, 1);

        // Overwrite in place with identical byte length, keeping the same FileId
        // and keeping LastWriteTime equal while advancing ChangeTime.
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&packed)?;
        writer.write_all(format!("{second} refs/heads/main\n").as_bytes())?;
        writer.flush()?;
        let updated_basic = crate::win_job::FileBasicInfo {
            last_write_time: orig_basic.last_write_time,
            change_time: orig_basic.change_time.saturating_add(10_000_000),
            ..orig_basic
        };
        crate::win_job::set_file_basic_info(&writer, &updated_basic)?;
        drop(writer);

        let after_file = open_packed_refs_no_follow(&packed)?;
        let after_id = fleet_core::win_fs::file_identity(&after_file)?;
        let after_basic = crate::win_job::file_basic_info(&after_file)?;
        drop(after_file);
        assert_eq!(after_id.stable_id()?, orig_id.stable_id()?);
        assert_eq!(after_id.size, orig_id.size);
        assert_eq!(after_basic.last_write_time, orig_basic.last_write_time);
        assert_ne!(after_basic.change_time, orig_basic.change_time);

        assert_eq!(
            read_local_ref_oid(common, "refs/heads/main", &mut cache).as_deref(),
            Some(second.as_str())
        );
        assert_eq!(cache.parses, 2);
        Ok(())
    }

    #[test]
    fn malformed_packed_ref_returns_unknown_and_keeps_cache() -> std::io::Result<()> {
        let (tmp, oid) = (tempfile::tempdir()?, "c".repeat(40));
        let packed = tmp.path().join("packed-refs");
        let data = format!(
            "#\n{oid} refs/heads/other\nbad refs/heads/main\n{oid} refs/heads/main\nrefs/heads/no-oid\nbad\trefs/heads/tab-bad\n{oid}\trefs/heads/tab-oid\n{oid} \trefs/heads/space-tab\n{oid}  refs/heads/double-space\n"
        );
        std::fs::write(&packed, data)?;
        let (mut c, st) = (PackedRefsCache::default(), |r, c: &mut _| {
            read_local_ref_state(tmp.path(), r, c)
        });
        assert_eq!(
            st("refs/heads/other", &mut c),
            LocalRefState::Present(oid.clone().into())
        );
        assert_eq!(c.parses, 1);
        for bad in [
            "refs/heads/main",
            "refs/heads/tab-bad",
            "refs/heads/tab-oid",
            "refs/heads/space-tab",
            "refs/heads/double-space",
        ] {
            assert_eq!(st(bad, &mut c), LocalRefState::Unknown, "{bad}");
        }
        assert!(c.stamp.is_some() && c.refs.contains_key("refs/heads/other"));
        assert!(c.malformed.contains("refs/heads/main"));
        assert_eq!(
            read_local_ref_oid(tmp.path(), "refs/heads/no-oid", &mut c),
            None
        );
        assert_eq!(c.parses, 1);
        std::fs::write(&packed, format!("{oid} refs/heads/main\n"))?;
        assert_eq!(
            st("refs/heads/main", &mut c),
            LocalRefState::Present(oid.into())
        );
        assert_eq!(c.parses, 2);
        Ok(())
    }
}
