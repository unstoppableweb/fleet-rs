//! Bounded, no-follow line estimates for untracked files.

#[cfg(unix)]
use std::fs::OpenOptions;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::io::{self, Read as _};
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
    pub(crate) cacheable: bool,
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

#[cfg(not(windows))]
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

#[cfg(windows)]
fn hash_windows_entry(
    hasher: &mut impl Hasher,
    id: fleet_core::win_fs::FileIdentity,
    stable_id: fleet_core::win_fs::StableFileId,
    basic: crate::win_job::FileBasicInfo,
    mtime_ns: u128,
    readonly: bool,
) {
    true.hash(hasher);
    id.size.hash(hasher);
    mtime_ns.hash(hasher);
    stable_id.hash(hasher);
    id.links.hash(hasher);
    id.attributes.hash(hasher);
    basic.creation_time.hash(hasher);
    basic.last_write_time.hash(hasher);
    basic.change_time.hash(hasher);
    basic.file_attributes.hash(hasher);
    readonly.hash(hasher);
}

#[cfg(windows)]
fn hash_path_metadata(hasher: &mut impl Hasher, worktree: &Path, relative: &Path) -> bool {
    let dir_hint = relative
        .as_os_str()
        .as_encoded_bytes()
        .last()
        .is_some_and(|&b| b == b'/' || b == b'\\');
    let norm_rel: std::path::PathBuf = relative.components().collect();
    let Ok(abs) = std::path::absolute(worktree.join(norm_rel)) else {
        return false;
    };
    let file = match fleet_core::win_fs::open_parent_and_leaf_no_follow(&abs) {
        Ok((parent, leaf)) => {
            match fleet_core::win_fs::open_child_metadata_allow_reparse(parent.dir(), &leaf) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    false.hash(hasher);
                    return true;
                }
                Err(_) => return false,
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            false.hash(hasher);
            return true;
        }
        Err(_) => return false,
    };
    let Ok(id) = fleet_core::win_fs::file_identity(&file) else {
        return false;
    };
    if id.is_reparse_point() || (dir_hint && !id.is_dir()) {
        return false;
    }
    let Ok(stable_id) = id.stable_id() else {
        return false;
    };
    let Ok(basic) = crate::win_job::file_basic_info(&file) else {
        return false;
    };
    if basic.change_time == 0 {
        return false;
    }
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    let Some(mtime_ns) = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
    else {
        return false;
    };
    hash_windows_entry(
        hasher,
        id,
        stable_id,
        basic,
        mtime_ns,
        metadata.permissions().readonly(),
    );
    true
}

pub(crate) fn count_untracked(worktree: &Path, paths: &[u8]) -> UntrackedSummary {
    let mut summary = UntrackedSummary {
        delta: LineDelta::default(),
        capped: false,
        cacheable: true,
    };
    let mut paths = paths
        .split(|&byte| byte == 0)
        .filter(|path| !path.is_empty());
    for path in paths.by_ref().take(MAX_UNTRACKED_FILES) {
        let relative = path_from_bytes(path);
        let file = count_file(&worktree.join(relative));
        summary.delta.files = summary.delta.files.saturating_add(file.delta.files);
        summary.capped |= file.capped;
        summary.cacheable &= file.cacheable;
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

fn is_transient_read_error(err: &io::Error) -> bool {
    #[cfg(unix)]
    {
        use rustix::io::Errno;
        if matches!(
            Errno::from_io_error(err),
            Some(Errno::MFILE | Errno::NFILE | Errno::STALE)
        ) {
            return true;
        }
    }
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(32 | 33)) {
        return true;
    }
    matches!(
        err.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::Interrupted
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ResourceBusy
    )
}

fn count_file(path: &Path) -> UntrackedSummary {
    let before = match fs::symlink_metadata(path) {
        Ok(before) => before,
        Err(err) => {
            return UntrackedSummary {
                delta: LineDelta::default(),
                capped: true,
                cacheable: !is_transient_read_error(&err),
            };
        }
    };
    if !before.is_file() {
        return UntrackedSummary {
            delta: LineDelta::default(),
            capped: true,
            cacheable: true,
        };
    }
    let mut summary = UntrackedSummary {
        delta: LineDelta {
            files: 1,
            ..LineDelta::default()
        },
        capped: true,
        cacheable: true,
    };
    if before.len() <= MAX_UNTRACKED_FILE_SIZE {
        match read_regular_file(path, &before) {
            Ok(lines) => {
                summary.delta.added = lines;
                summary.capped = false;
            }
            Err(err) => {
                if is_transient_read_error(&err) {
                    summary.cacheable = false;
                }
            }
        }
    }
    summary
}

fn read_regular_file(path: &Path, before: &fs::Metadata) -> std::io::Result<u32> {
    let mut file = open_nofollow(path)?;
    let opened_metadata = file.metadata()?;
    if !opened_metadata.file_type().is_file() || !same_file(before, &opened_metadata) {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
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
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "untracked file changed identity while reading",
        ));
    }
    #[cfg(windows)]
    {
        let after_file = open_nofollow(path)?;
        let after_id = fleet_core::win_fs::file_identity(&after_file)?;
        if after_id.stable_id()? != opened_id.stable_id()? {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "untracked file changed identity while reading",
            ));
        }
    }
    if opened_after.len() > MAX_UNTRACKED_FILE_SIZE
        || u64::try_from(contents.len()).unwrap_or(u64::MAX) > MAX_UNTRACKED_FILE_SIZE
    {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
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

    #[cfg(windows)]
    #[test]
    fn windows_fingerprint_invalidates_same_size_same_mtime_replacement() -> std::io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("note.txt");
        fs::write(&path, b"a\nb\nc")?;
        let orig_meta = fs::metadata(&path)?;
        let orig_mtime = orig_meta.modified()?;
        let orig_ro = orig_meta.permissions().readonly();

        let mut cached: Option<(u64, u32)> = None;
        let cached_lines = |cached: &mut Option<(u64, u32)>| -> u32 {
            let fp = fingerprint(tmp.path(), None, b"? note.txt\0", None).unwrap();
            if let (Some(fp), Some((prev_fp, prev_lines))) = (fp, *cached)
                && fp == prev_fp
            {
                return prev_lines;
            }
            let lines = count_untracked(tmp.path(), b"note.txt\0").delta.added;
            *cached = fp.map(|fp| (fp, lines));
            lines
        };

        assert_eq!(cached_lines(&mut cached), 3);
        assert!(cached.is_some());

        // Replace file with different line count while matching size, mtime, and read-only bit.
        fs::remove_file(&path)?;
        fs::write(&path, b"abcde")?;
        File::options()
            .write(true)
            .open(&path)?
            .set_modified(orig_mtime)?;
        let after_replace = fs::metadata(&path)?;
        assert_eq!(after_replace.len(), orig_meta.len());
        assert_eq!(after_replace.modified()?, orig_mtime);
        assert_eq!(after_replace.permissions().readonly(), orig_ro);
        assert_eq!(cached_lines(&mut cached), 1);

        // Atomic rename replacement with identical size, mtime, and read-only bit also invalidates.
        let staged = tmp.path().join("staged.tmp");
        fs::write(&staged, b"x\ny\nz")?;
        File::options()
            .write(true)
            .open(&staged)?
            .set_modified(orig_mtime)?;
        fs::rename(&staged, &path)?;
        let after_rename = fs::metadata(&path)?;
        assert_eq!(after_rename.len(), orig_meta.len());
        assert_eq!(after_rename.modified()?, orig_mtime);
        assert_eq!(after_rename.permissions().readonly(), orig_ro);
        assert_eq!(cached_lines(&mut cached), 3);

        // ChangeTime changes invalidate the hash even when FileId, size, mtime, and readonly match.
        let opened = open_nofollow(&path)?;
        let id = fleet_core::win_fs::file_identity(&opened)?;
        let stable_id = id.stable_id()?;
        let basic = crate::win_job::file_basic_info(&opened)?;
        assert_ne!(basic.change_time, 0);
        let mtime_ns = orig_mtime.duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let mut h1 = std::collections::hash_map::DefaultHasher::new();
        hash_windows_entry(&mut h1, id, stable_id, basic, mtime_ns, orig_ro);
        let mut h2 = std::collections::hash_map::DefaultHasher::new();
        let bumped = crate::win_job::FileBasicInfo {
            change_time: basic.change_time.wrapping_add(1),
            ..basic
        };
        hash_windows_entry(&mut h2, id, stable_id, bumped, mtime_ns, orig_ro);
        assert_ne!(h1.finish(), h2.finish());

        // Reparse points fail safe and refuse to produce a cacheable fingerprint.
        let ext = tempfile::tempdir()?;
        fs::write(ext.path().join("x"), b"hello")?;
        let junc = tmp.path().join("junc");
        let st = std::process::Command::new("cmd.exe")
            .args([
                "/c",
                "mklink",
                "/J",
                junc.to_str().unwrap(),
                ext.path().to_str().unwrap(),
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(st.success(), "mklink /J failed");
        assert!(
            fingerprint(tmp.path(), None, b"? junc/\0", Some(b"junc/x\0"))
                .unwrap()
                .is_none()
        );
        fs::remove_dir(&junc)?;
        Ok(())
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_sharing_violation_does_not_cache_partial_untracked_count()
    -> std::io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let tmp = tempfile::tempdir()?;
        let git = |args: &[&str]| -> std::io::Result<()> {
            let status = std::process::Command::new("git")
                .args(args)
                .current_dir(tmp.path())
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()?;
            assert!(status.success(), "git {args:?} failed");
            Ok(())
        };
        git(&["init"])?;
        git(&["commit", "--allow-empty", "-m", "init"])?;

        let path = tmp.path().join("note.txt");
        fs::write(&path, b"a\nb\nc")?;

        let runner = crate::GitRunner::new(crate::RunnerConfig::default());
        let exclusive = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&path)?;

        // Metadata fingerprint succeeds via FILE_READ_ATTRIBUTES while content open hits sharing violation.
        assert!(
            fingerprint(tmp.path(), None, b"? note.txt\0", None)
                .expect("valid porcelain")
                .is_some()
        );
        let (first, cache1) = crate::status::status_with_diff(
            &runner,
            tmp.path(),
            crate::Priority::Interactive,
            crate::diffstat::DiffInputs {
                base: None,
                previous_diff: None,
                cache: crate::diffstat::DiffCache::default(),
            },
        )
        .await
        .expect("first scan");
        let first_diff = first.diff.expect("first diff");
        assert_eq!(first_diff.uncommitted.added, 0);
        assert!(first_diff.untracked_capped);
        assert!(cache1.uncommitted.is_none());

        drop(exclusive);

        let (second, cache2) = crate::status::status_with_diff(
            &runner,
            tmp.path(),
            crate::Priority::Interactive,
            crate::diffstat::DiffInputs {
                base: None,
                previous_diff: Some(first_diff),
                cache: cache1,
            },
        )
        .await
        .expect("second scan");
        let second_diff = second.diff.expect("second diff");
        assert_eq!(second_diff.uncommitted.added, 3);
        assert!(!second_diff.untracked_capped);
        assert!(cache2.uncommitted.is_some());

        // Intentional size limits remain capped and cacheable.
        let big = tmp.path().join("big.bin");
        fs::write(
            &big,
            vec![b'x'; usize::try_from(MAX_UNTRACKED_FILE_SIZE).unwrap() + 1],
        )?;
        let big_summary = count_untracked(tmp.path(), b"big.bin\0");
        assert!(big_summary.capped);
        assert!(big_summary.cacheable);
        Ok(())
    }

    #[test]
    fn transient_read_error_classification() {
        assert!(!is_transient_read_error(&io::Error::from(
            io::ErrorKind::PermissionDenied
        )));
        assert!(!is_transient_read_error(&io::Error::from(
            io::ErrorKind::NotFound
        )));
        assert!(is_transient_read_error(&io::Error::from(
            io::ErrorKind::WouldBlock
        )));
        assert!(is_transient_read_error(&io::Error::from(
            io::ErrorKind::Interrupted
        )));
        assert!(is_transient_read_error(&io::Error::from(
            io::ErrorKind::TimedOut
        )));
        #[cfg(windows)]
        {
            assert!(is_transient_read_error(&io::Error::from_raw_os_error(32)));
            assert!(is_transient_read_error(&io::Error::from_raw_os_error(33)));
            assert!(!is_transient_read_error(&io::Error::from_raw_os_error(5)));
        }
    }
}
