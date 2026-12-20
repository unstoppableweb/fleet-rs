//! Bounded, no-follow line estimates for untracked files.

#[cfg(unix)]
use std::fs::OpenOptions;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::io::Read as _;
use std::path::Path;
use std::time::UNIX_EPOCH;

use compact_str::CompactString;
use fleet_core::model::LineDelta;

use crate::parse::{MAX_STATUS_CACHE_PATHS, ParseError, path_from_bytes, status_paths};

const MAX_UNTRACKED_FILES: usize = 200;
/// About 200 POSIX `PATH_MAX` values (4 KiB each) for a NUL-delimited
/// `ls-files` listing. The runner stops the process at this byte limit.
pub(crate) const MAX_UNTRACKED_LISTING_BYTES: usize = 200 * 4096;
const MAX_UNTRACKED_FILE_SIZE: u64 = 512_000;
const BINARY_PROBE_BYTES: usize = 8_000;
const MAX_UNTRACKED_LINES: u32 = 100_000;

#[derive(Debug)]
pub(crate) struct UntrackedSummary {
    pub(crate) delta: LineDelta,
    pub(crate) capped: bool,
}

/// Returns `None` when the raw status paths are too broad, a collapsed
/// untracked directory lacks a complete expanded listing, the combined
/// metadata set exceeds its bound, or metadata could not be read reliably.
/// Such a scan remains correct but will not be cached.
pub(crate) fn fingerprint(
    worktree: &Path,
    head: Option<&CompactString>,
    porcelain: &[u8],
    expanded_untracked: Option<&[u8]>,
) -> Result<Option<u64>, ParseError> {
    let paths = status_paths(porcelain)?;
    if paths.overflow {
        return Ok(None);
    }
    if paths.collapsed_untracked_directory
        && expanded_untracked
            .is_none_or(|listing| !listing.is_empty() && listing.last() != Some(&0))
    {
        return Ok(None);
    }
    let listed_untracked = if paths.collapsed_untracked_directory {
        expanded_untracked.unwrap_or_default()
    } else {
        &[]
    };
    let contributing_paths = listed_untracked
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty())
        .take(MAX_UNTRACKED_FILES)
        .count();
    if paths.paths.len() + contributing_paths > MAX_STATUS_CACHE_PATHS {
        return Ok(None);
    }

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    head.hash(&mut hasher);
    porcelain.hash(&mut hasher);
    for relative in paths.paths {
        relative.hash(&mut hasher);
        if !hash_path_metadata(&mut hasher, worktree, &relative) {
            return Ok(None);
        }
    }
    if paths.collapsed_untracked_directory {
        listed_untracked.hash(&mut hasher);
        for relative in listed_untracked
            .split(|&byte| byte == 0)
            .filter(|path| !path.is_empty())
            .take(MAX_UNTRACKED_FILES)
        {
            let relative = path_from_bytes(relative);
            if !hash_path_metadata(&mut hasher, worktree, &relative) {
                return Ok(None);
            }
        }
    }
    Ok(Some(hasher.finish()))
}

fn hash_path_metadata(hasher: &mut impl Hasher, worktree: &Path, relative: &Path) -> bool {
    match fs::symlink_metadata(worktree.join(relative)) {
        Ok(metadata) => {
            true.hash(hasher);
            metadata.len().hash(hasher);
            let Some(mtime_ns) = metadata
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_nanos())
            else {
                return false;
            };
            mtime_ns.hash(hasher);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt as _;
                metadata.mode().hash(hasher);
                metadata.ctime().hash(hasher);
                metadata.ctime_nsec().hash(hasher);
            }
            #[cfg(not(unix))]
            metadata.permissions().readonly().hash(hasher);
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            false.hash(hasher);
            true
        }
        Err(_) => false,
    }
}

pub(crate) fn count_untracked(worktree: &Path, paths: &[u8]) -> UntrackedSummary {
    let mut summary = UntrackedSummary {
        delta: LineDelta::default(),
        capped: false,
    };
    let mut paths = paths
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty());
    for path in paths.by_ref().take(MAX_UNTRACKED_FILES) {
        let relative = path_from_bytes(path);
        let file = count_file(&worktree.join(relative));
        summary.delta.files = summary.delta.files.saturating_add(file.delta.files);
        summary.capped |= file.capped;
        let lines = file.delta.added;
        let remaining = MAX_UNTRACKED_LINES.saturating_sub(summary.delta.added);
        if lines >= remaining {
            summary.delta.added = MAX_UNTRACKED_LINES;
            summary.capped = true;
        } else {
            summary.delta.added = summary.delta.added.saturating_add(lines);
        }
    }
    if paths.next().is_some() {
        summary.capped = true;
    }
    summary
}

fn count_file(path: &Path) -> UntrackedSummary {
    let before = fs::symlink_metadata(path).ok();
    let regular = before.as_ref().is_some_and(fs::Metadata::is_file);
    let mut summary = UntrackedSummary {
        delta: LineDelta {
            files: u32::from(regular),
            ..LineDelta::default()
        },
        capped: true,
    };
    if let Some(before) =
        before.filter(|metadata| regular && metadata.len() <= MAX_UNTRACKED_FILE_SIZE)
        && let Ok(lines) = read_regular_file(path, &before)
    {
        summary.delta.added = lines;
        summary.capped = false;
    }
    summary
}

fn read_regular_file(path: &Path, before: &fs::Metadata) -> std::io::Result<u32> {
    let mut file = open_nofollow(path)?;
    let opened_metadata = file.metadata()?;
    if !opened_metadata.file_type().is_file() || !same_file(before, &opened_metadata) {
        return Err(std::io::Error::other(
            "untracked file changed identity before reading",
        ));
    }
    #[cfg(windows)]
    let opened_id = fleet_core::win_fs::file_identity(&file)?;

    let mut contents = Vec::new();
    (&mut file)
        .take(MAX_UNTRACKED_FILE_SIZE.saturating_add(1))
        .read_to_end(&mut contents)?;
    let after = fs::symlink_metadata(path)?;
    let opened_after = file.metadata()?;
    if !same_file(&opened_metadata, &opened_after) || !same_file(&after, &opened_after) {
        return Err(std::io::Error::other(
            "untracked file changed identity while reading",
        ));
    }
    #[cfg(windows)]
    {
        let after_file = open_nofollow(path)?;
        let after_id = fleet_core::win_fs::file_identity(&after_file)?;
        if after_id.stable_id()? != opened_id.stable_id()? {
            return Err(std::io::Error::other(
                "untracked file changed identity while reading",
            ));
        }
    }
    if opened_after.len() > MAX_UNTRACKED_FILE_SIZE
        || u64::try_from(contents.len()).unwrap_or(u64::MAX) > MAX_UNTRACKED_FILE_SIZE
    {
        return Err(std::io::Error::other(
            "untracked file grew past the size limit",
        ));
    }

    let binary_probe = &contents[..contents.len().min(BINARY_PROBE_BYTES)];
    if binary_probe.contains(&0) {
        return Ok(0);
    }
    let newlines = u32::try_from(
        contents
            .split(|&byte| byte == b'\n')
            .count()
            .saturating_sub(1),
    )
    .unwrap_or(u32::MAX);
    let lines = if contents.is_empty() || contents.last() == Some(&b'\n') {
        newlines
    } else {
        newlines.saturating_add(1)
    };
    Ok(lines)
}

#[cfg(unix)]
fn open_nofollow(path: &Path) -> std::io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    let mut options = OpenOptions::new();
    options.read(true).custom_flags(
        i32::try_from((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits())
            .unwrap_or_default(),
    );
    options.open(path)
}

#[cfg(windows)]
fn open_nofollow(path: &Path) -> std::io::Result<File> {
    let abs = std::path::absolute(path)?;
    fleet_core::win_fs::open_file_walk_no_follow(
        &abs,
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
    )
}

#[cfg(not(any(unix, windows)))]
fn open_nofollow(_path: &Path) -> std::io::Result<File> {
    // shortcut: platforms without O_NOFOLLOW report unreadable untracked
    // files as a capped lower bound; upgrade when a no-follow opener with file-identity
    // verification is available, rather than risking a symlink-swap read.
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "no-follow file reads are unavailable on this platform",
    ))
}

#[cfg(unix)]
fn same_file(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_file(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    left.len() == right.len() && left.modified().ok() == right.modified().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn ctime_invalidates_a_fingerprint_even_after_permissions_are_restored() -> std::io::Result<()>
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("dir");
        fs::create_dir(&dir)?;
        let path = dir.join("file");
        fs::write(&path, "unchanged\n")?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        let before = fs::metadata(&path)?;
        let initial = fingerprint(tmp.path(), None, b"? dir/\0", Some(b"dir/file\0"))
            .expect("valid porcelain");
        assert!(
            fingerprint(tmp.path(), None, b"? dir/\0", None)
                .expect("valid porcelain")
                .is_none()
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            fs::set_permissions(&path, fs::Permissions::from_mode(0o000))?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
            let after = fs::metadata(&path)?;
            if (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec()) {
                assert_eq!(
                    (
                        before.mode(),
                        before.len(),
                        before.mtime(),
                        before.mtime_nsec()
                    ),
                    (after.mode(), after.len(), after.mtime(), after.mtime_nsec())
                );
                assert_ne!(
                    initial,
                    fingerprint(tmp.path(), None, b"? dir/\0", Some(b"dir/file\0"),)
                        .expect("valid porcelain")
                );
                return Ok(());
            }
            assert!(
                std::time::Instant::now() < deadline,
                "filesystem did not advance ctime"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[test]
    fn collapsed_listing_hashes_all_paths_but_stats_only_counted_paths() -> std::io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let directory = temporary.path().join("dir");
        fs::create_dir(&directory)?;
        let mut listing = Vec::new();
        for index in 0..=MAX_UNTRACKED_FILES {
            let name = format!("file-{index:03}");
            fs::write(directory.join(&name), "original\n")?;
            listing.extend_from_slice(b"dir/");
            listing.extend_from_slice(name.as_bytes());
            listing.push(0);
        }

        let fingerprint = |listing: &[u8]| {
            super::fingerprint(temporary.path(), None, b"? dir/\0", Some(listing))
                .expect("valid collapsed status")
                .expect("bounded metadata set")
        };
        let initial = fingerprint(&listing);

        // The 201st path cannot affect the capped line estimate, so its
        // metadata is not read. The listing itself still fingerprints path
        // additions and removals.
        fs::write(directory.join("file-200"), "changed!\n")?;
        assert_eq!(fingerprint(&listing), initial);

        fs::write(directory.join("file-000"), "changed content\n")?;
        assert_ne!(fingerprint(&listing), initial);

        fs::write(directory.join("file-201"), "new\n")?;
        listing.extend_from_slice(b"dir/file-201\0");
        assert_ne!(fingerprint(&listing), initial);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn nofollow_open_also_sets_nonblock() -> std::io::Result<()> {
        let temporary = tempfile::NamedTempFile::new()?;
        let file = open_nofollow(temporary.path())?;
        assert!(rustix::fs::fcntl_getfl(&file)?.contains(rustix::fs::OFlags::NONBLOCK));
        Ok(())
    }

    #[test]
    fn vanished_and_nonregular_paths_are_capped_without_counting_files() -> std::io::Result<()> {
        let temporary = tempfile::tempdir()?;
        std::fs::create_dir(temporary.path().join("directory"))?;
        std::fs::write(temporary.path().join("good"), "one\ntwo\n")?;
        let count = count_untracked(temporary.path(), b"missing\0directory\0good\0");
        assert_eq!((count.delta.added, count.delta.files), (2, 1));
        assert!(count.capped);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn fifo_replacement_after_lstat_is_rejected_without_blocking() -> std::io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let path = temporary.path().join("file");
        std::fs::write(&path, "before\n")?;
        let before = std::fs::symlink_metadata(&path)?;
        assert!(
            rustix::fs::fcntl_getfl(open_nofollow(&path)?)?.contains(rustix::fs::OFlags::NONBLOCK)
        );
        std::fs::remove_file(&path)?;
        // Exercise the actual lstat/open race with a FIFO: NONBLOCK makes
        // the open complete and fstat rejects the new file type/identity.
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()?
                .success()
        );
        assert!(read_regular_file(&path, &before).is_err());
        Ok(())
    }
}
