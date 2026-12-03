//! Filesystem boundaries for local attachments and references.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The literal path used by adapters that convert a file part to a mention.
#[must_use]
pub fn literal_reference(part: &str) -> Option<&str> {
    part.strip_prefix("file://")
}

/// Whether Claude must receive the text without native mention expansion.
#[must_use]
pub fn requires_composed_text(text: &str) -> bool {
    text.as_bytes()
        .windows(2)
        .any(|pair| pair[0] == b'@' && !pair[1].is_ascii_whitespace())
}

const PROTECTED_HOME_PATHS: &[&str] = &[
    ".claude",
    ".claude.json",
    ".codex",
    ".gemini",
    ".config/agy",
    "Library/Keychains",
    ".local/share/keyrings",
    ".fleet",
    ".fleet-board",
    ".ssh",
    ".aws",
    ".config/gh",
    ".netrc",
    ".docker/config.json",
    ".kube",
];

/// Validates an absolute attachment or reference path without reading file contents.
///
/// # Errors
/// Refuses an unresolved path or home, and any path into a protected store.
pub fn checked_path(path: &Path, fleet_home: &Path) -> io::Result<PathBuf> {
    let home = std::env::home_dir().ok_or_else(|| io::Error::other("user home unavailable"))?;
    check_in_home(path, fleet_home, &home, None)
}

/// Checks a reference for the checkout selected by the session registry.
///
/// # Errors
/// Returns an error for unresolved paths, protected stores, and unsupported mounts.
pub fn checked_reference(
    path: &Path,
    fleet_home: &Path,
    checkout: Option<&Path>,
) -> io::Result<PathBuf> {
    let home = std::env::home_dir().ok_or_else(|| io::Error::other("user home unavailable"))?;
    let real = check_in_home(path, fleet_home, &home, checkout)?;
    #[cfg(unix)]
    if ["/dev", "/proc", "/sys"]
        .iter()
        .any(|root| real.starts_with(root))
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    #[cfg(target_os = "macos")]
    {
        let name = rustix::fs::statfs(&real)?
            .f_fstypename
            .map(|byte| byte.to_ne_bytes()[0]);
        if matches!(
            name.split(|byte| *byte == 0).next(),
            Some(b"devfs" | b"fdesc" | b"procfs" | b"kernfs")
        ) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::OFlags;
        let file = open_without_links(&real, OFlags::PATH)?;
        if file.metadata()?.file_type().is_symlink() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        check_filesystem(&file)?;
    }
    Ok(real)
}

fn check_in_home(
    path: &Path,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
) -> io::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path must be absolute",
        ));
    }
    let fleet_home = fleet_home.canonicalize().map_err(|_| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "protected store unavailable",
        )
    })?;
    let real = path.canonicalize()?;
    let own = checkout.is_some_and(|root| {
        root.strip_prefix(fleet_home.join("worktrees"))
            .is_ok_and(|suffix| suffix.components().count() == 2)
            && real.starts_with(root)
    });
    let default_home = home.join(".fleet");
    let inside_default = own
        && default_home
            .canonicalize()
            .is_ok_and(|default| fleet_home.starts_with(default));
    let overrides = [
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "AGY_CONFIG_DIR",
        "GH_CONFIG_DIR",
    ]
    .into_iter()
    .filter_map(std::env::var_os)
    .filter(|value| !value.is_empty())
    .map(PathBuf::from);
    let keyrings = std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(|dir| PathBuf::from(dir).join("keyrings"));
    let roots = (!own)
        .then_some(fleet_home)
        .into_iter()
        .chain(
            PROTECTED_HOME_PATHS
                .iter()
                .copied()
                .filter(|name| !(inside_default && *name == ".fleet"))
                .map(|name| home.join(name)),
        )
        .chain(overrides)
        .chain(keyrings);
    #[cfg(target_os = "macos")]
    let roots = roots.chain([
        PathBuf::from("/Library/Keychains"),
        PathBuf::from("/System/Library/Keychains"),
    ]);
    check_against(real, roots)
}

fn check_against(real: PathBuf, roots: impl Iterator<Item = PathBuf>) -> io::Result<PathBuf> {
    #[cfg(unix)]
    let ancestors: Vec<_> = real
        .ancestors()
        .map(|ancestor| fs::metadata(ancestor).map(|meta| identity(&meta)))
        .collect::<io::Result<_>>()?;
    for root in roots {
        if !root.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "protected store location is not absolute",
            ));
        }
        let protected = match fs::canonicalize(root) {
            Ok(protected) => protected,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let inside = real.starts_with(&protected);
        #[cfg(unix)]
        let inside = inside || ancestors.contains(&identity(&fs::metadata(protected)?));
        if inside {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the path is in a protected store",
            ));
        }
    }
    Ok(real)
}

#[cfg(unix)]
fn identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt as _;
    (meta.dev(), meta.ino())
}
#[cfg(unix)]
fn open_without_links(path: &Path, leaf: rustix::fs::OFlags) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open, openat};
    use std::path::Component;
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC;
    #[cfg(target_os = "linux")]
    let search = OFlags::PATH;
    #[cfg(target_os = "macos")]
    let search = OFlags::from_bits_retain(libc::O_SEARCH.cast_unsigned());
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let search = OFlags::RDONLY;
    let directory = flags | search | OFlags::DIRECTORY;
    let mut fd = open("/", directory, Mode::empty())?;
    let mut parts = path.components().peekable();
    while let Some(part) = parts.next() {
        if let Component::Normal(name) = part {
            let mode = if parts.peek().is_some() {
                directory
            } else {
                flags | leaf
            };
            fd = openat(&fd, name, mode, Mode::empty())?;
        }
    }
    Ok(fs::File::from(fd))
}
/// Opens a file for attachment without following replacement links.
///
/// # Errors
/// Refuses unresolved paths, protected stores and non-regular files.
pub fn open_attachment(path: &Path, fleet_home: &Path) -> io::Result<fs::File> {
    let real = checked_path(path, fleet_home)?;
    open_regular(&real)
}

/// Opens a canonical path and checks the open file before a caller can read it.
///
/// # Errors
/// Returns an error for links, non-regular files and Linux kernel filesystems.
pub fn open_regular(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let expected = fs::symlink_metadata(path)?;
    if expected.is_dir() {
        return Err(io::Error::from(io::ErrorKind::IsADirectory));
    }
    if !expected.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        let file = open_without_links(path, OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY)?;
        if identity(&file.metadata()?) != identity(&expected) {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "secure attachment open unavailable",
        ))
    }
}

#[cfg(target_os = "linux")]
fn check_filesystem(file: &fs::File) -> io::Result<()> {
    use rustix::fs::{AtFlags, StatxFlags, statx};
    check_mount(file, || {
        statx(file, "", AtFlags::EMPTY_PATH, StatxFlags::MNT_ID)
            .ok()
            .filter(|stat| stat.stx_mask & StatxFlags::MNT_ID.bits() != 0)
            .map(|stat| stat.stx_mnt_id)
    })
}

#[cfg(target_os = "linux")]
fn check_mount(file: &fs::File, modern_id: impl FnOnce() -> Option<u64>) -> io::Result<()> {
    use rustix::fs::{PROC_SUPER_MAGIC, fstatfs};
    use std::io::BufRead as _;
    use std::os::fd::AsRawFd as _;

    let refused = || {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment filesystem not permitted",
        )
    };
    let magic = fstatfs(file)?.f_type;
    if magic == PROC_SUPER_MAGIC {
        return Err(refused());
    }
    let bytes = magic.to_le_bytes();
    let mut word = [0; 8];
    word[..bytes.len()].copy_from_slice(&bytes);
    let id = descriptor_mount_id(modern_id(), || {
        let info = fs::File::open(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
        if fstatfs(&info)?.f_type != PROC_SUPER_MAGIC {
            return Err(refused());
        }
        Ok(io::BufReader::new(info))
    })
    .ok()
    .map(|id| id.to_string());
    mount_evidence(u64::from_le_bytes(word), |name| {
        let table = fs::File::open(name)?;
        if fstatfs(&table)?.f_type != PROC_SUPER_MAGIC {
            return Ok(None);
        }
        let Some(id) = &id else { return Ok(None) };
        for line in io::BufReader::new(table).split(b'\n') {
            let line = line?;
            let mut fields = line.split(|byte| *byte == b' ');
            if fields.next() == Some(id.as_bytes()) {
                return Ok(fields
                    .skip_while(|field| *field != b"-")
                    .nth(1)
                    .map(<[u8]>::to_vec));
            }
        }
        Ok(None)
    })
}

#[cfg(any(target_os = "linux", test))]
fn mount_evidence(
    magic: u64,
    mut read: impl FnMut(&str) -> io::Result<Option<Vec<u8>>>,
) -> io::Result<()> {
    for path in ["/proc/thread-self/mountinfo", "/proc/self/mountinfo"] {
        if let Ok(record) = read(path) {
            let kind = record.ok_or(io::ErrorKind::PermissionDenied)?;
            return check_mount_type(&kind);
        }
    }
    let kind: &[u8] = match magic {
        0xef53 => b"ext4",
        0x9123_683e => b"btrfs",
        0xca45_1a4e => b"bcachefs",
        0x5846_5342 => b"xfs",
        0xf2f5_2010 => b"f2fs",
        0x2fc1_2fc1 => b"zfs",
        0x3153_464a => b"jfs",
        0x5265_4973 => b"reiserfs",
        0x3434 => b"nilfs2",
        0x2405_1905 => b"ubifs",
        0x72b6 => b"jffs2",
        0x794c_7630 => b"overlay",
        0xe0f5_e1e2 => b"erofs",
        0x7371_7368 => b"squashfs",
        0x9660 => b"iso9660",
        0x1501_3346 => b"udf",
        0x4d44 => b"msdos",
        0x2011_bab0 => b"exfat",
        0x5346_544e => b"ntfs",
        0x7366_746e => b"ntfs3",
        0x4244 => b"hfs",
        0x482b => b"hfsplus",
        0x6969 => b"nfs",
        0xff53_4d42 | 0xfe53_4d42 => b"cifs",
        0xf15f => b"ecryptfs",
        0x786f_4256 => b"vboxsf",
        0x0102_1997 => b"9p",
        0x00c3_6400 => b"ceph",
        0x6573_5546 => b"fuse",
        _ => {
            let reason = if matches!(magic, 0x0102_1994 | 0x8584_58f6) {
                "ambiguous"
            } else {
                "unknown or not allowlisted"
            };
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                RefusedFilesystem(format!("{reason} ({magic:#x})")),
            ));
        }
    };
    check_mount_type(kind)
}

#[cfg(any(target_os = "linux", test))]
fn descriptor_mount_id<R: io::BufRead>(
    modern: Option<u64>,
    info: impl FnOnce() -> io::Result<R>,
) -> io::Result<u64> {
    if let Some(id) = modern {
        return Ok(id);
    }
    for line in info()?.lines() {
        if let Some(value) = line?.strip_prefix("mnt_id:") {
            return value
                .trim()
                .parse()
                .map_err(|_| io::ErrorKind::PermissionDenied.into());
        }
    }
    Err(io::ErrorKind::PermissionDenied.into())
}

#[cfg(any(target_os = "linux", test))]
fn check_mount_type(kind: &[u8]) -> io::Result<()> {
    if attachment_mount(kind) {
        Ok(())
    } else {
        let name = std::str::from_utf8(kind)
            .ok()
            .filter(|name| {
                (1..=64).contains(&name.len())
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
            })
            .unwrap_or("unknown");
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            RefusedFilesystem(name.to_owned()),
        ))
    }
}

/// A filesystem refusal safe to display without a source or resolved path.
#[derive(Debug, thiserror::Error)]
#[error("attachment filesystem type is not permitted: {0}")]
pub struct RefusedFilesystem(String);

#[cfg(any(target_os = "linux", test))]
fn attachment_mount(kind: &[u8]) -> bool {
    matches!(
        kind,
        b"ext2"
            | b"ext3"
            | b"ext4"
            | b"btrfs"
            | b"bcachefs"
            | b"xfs"
            | b"f2fs"
            | b"zfs"
            | b"jfs"
            | b"reiserfs"
            | b"nilfs2"
            | b"ubifs"
            | b"jffs2"
            | b"tmpfs"
            | b"ramfs"
            | b"overlay"
            | b"erofs"
            | b"squashfs"
            | b"iso9660"
            | b"udf"
            | b"vfat"
            | b"msdos"
            | b"exfat"
            | b"ntfs"
            | b"ntfs3"
            | b"hfs"
            | b"hfsplus"
            | b"nfs"
            | b"nfs4"
            | b"cifs"
            | b"smb3"
            | b"ecryptfs"
            | b"vboxsf"
            | b"9p"
            | b"virtiofs"
            | b"ceph"
            | b"fuse"
            | b"fuseblk"
    ) || kind.starts_with(b"fuse.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn traversal_needs_search_but_not_read_access_to_the_parent() -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir()?;
        let parent = dir.path().join("parent");
        fs::create_dir(&parent)?;
        let file = parent.join("note");
        fs::write(&file, b"synthetic")?;
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o100))?;
        let opened = open_regular(&file.canonicalize()?);
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        assert_eq!(opened?.metadata()?.len(), 9);
        Ok(())
    }

    #[test]
    fn relative_configuration_does_not_make_client_paths_relative() -> io::Result<()> {
        let dir = tempfile::tempdir_in(".")?;
        let absolute = dir.path().canonicalize()?;
        let cwd = std::env::current_dir()?.canonicalize()?;
        let home = absolute.strip_prefix(cwd).map_err(io::Error::other)?;
        let data = tempfile::tempdir()?;
        let file = data.path().join("note");
        fs::write(&file, b"fixture")?;
        assert_eq!(checked_path(&file, home)?, file.canonicalize()?);
        assert!(checked_path(Path::new("note"), home).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn references_exclude_system_devices() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        assert!(
            checked_reference(Path::new("/dev/null"), home.path(), None)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn refuses_the_open_process_descriptor_before_reading() -> io::Result<()> {
        use std::io::Seek as _;
        let mut source = fs::File::open("/proc/self/comm")?;
        assert!(
            check_filesystem(&source)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(source.stream_position()?, 0);
        let dir = tempfile::tempdir()?;
        let ordinary = fs::File::create(dir.path().join("ordinary"))?;
        check_filesystem(&ordinary)?;
        check_mount(&ordinary, || None)?;
        assert!(checked_reference(Path::new("/proc/self/comm"), dir.path(), None).is_err());
        Ok(())
    }

    #[test]
    fn device_and_process_mounts_are_not_file_sources() {
        for kind in [
            "proc", "sysfs", "devtmpfs", "devfs", "cgroup2", "tracefs", "debugfs",
        ] {
            assert!(!attachment_mount(kind.as_bytes()));
        }
        assert!(attachment_mount(b"tmpfs"));
        assert!(attachment_mount(b"ext4"));
    }

    #[test]
    fn shared_and_encrypted_data_mounts_are_supported() {
        for kind in ["ecryptfs", "vboxsf", "virtiofs", "9p"] {
            check_mount_type(kind.as_bytes())
                .unwrap_or_else(|_| panic!("expected a data mount: {kind}"));
        }
    }

    #[test]
    fn unknown_mount_refusal_names_only_the_type() {
        let error = check_mount_type(b"fixturefs").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(
            error.to_string(),
            "attachment filesystem type is not permitted: fixturefs"
        );
    }

    #[test]
    fn descriptor_id_falls_back_to_the_kernel_record() -> io::Result<()> {
        let info = || Ok(&b"pos:\t0\nmnt_id:\t144\n"[..]);
        assert_eq!(descriptor_mount_id(None, info)?, 144);
        assert!(descriptor_mount_id(None, || Ok(&b"pos:\t0\n"[..])).is_err());
        Ok(())
    }

    #[test]
    fn ambiguous_and_unknown_magic_need_a_mount_table() {
        for (magic, reason) in [(0x0102_1994, "ambiguous"), (0xfeed_1201, "unknown")] {
            let error =
                mount_evidence(magic, |_| Err(io::ErrorKind::PermissionDenied.into())).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert!(error.to_string().contains(reason), "{error}");
            assert!(
                error.to_string().contains(&format!("{magic:#x}")),
                "{error}"
            );
        }
        mount_evidence(0x0102_1994, |_| Ok(Some(b"tmpfs".to_vec()))).unwrap();
        assert!(mount_evidence(0xef53, |_| Ok(Some(b"devtmpfs".to_vec()))).is_err());
        assert!(mount_evidence(0xef53, |_| Ok(None)).is_err());
    }

    #[test]
    fn ordinary_descriptor_with_unreadable_mount_tables() {
        let mut requests = Vec::new();
        let decision = mount_evidence(0xef53, |path| {
            requests.push(path.to_owned());
            Err(io::ErrorKind::PermissionDenied.into())
        });
        assert!(
            decision.is_ok(),
            "expected ext-family descriptor evidence, got {decision:?}"
        );
        assert_eq!(
            requests,
            ["/proc/thread-self/mountinfo", "/proc/self/mountinfo"]
        );
    }

    #[test]
    fn claude_settings_are_not_an_attachment_source() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let settings = home.path().join(".claude.json");
        fs::create_dir(home.path().join("fleet"))?;
        fs::write(&settings, b"synthetic settings")?;
        assert!(
            check_in_home(
                &settings,
                &fs::canonicalize(home.path())?.join("fleet"),
                home.path(),
                None
            )
            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }
}
