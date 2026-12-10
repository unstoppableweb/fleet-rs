//! Filesystem boundaries for local attachments and references.

use std::borrow::Cow;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The literal path used by adapters that convert a file part to a mention.
#[must_use]
pub fn literal_reference(part: &str) -> Option<Cow<'_, str>> {
    #[cfg(windows)]
    {
        crate::file_uri::strip_literal_uri(part)
    }
    #[cfg(not(windows))]
    {
        part.strip_prefix("file://").map(Cow::Borrowed)
    }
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
    "Library/Keychains",
    ".local/share/keyrings",
    ".fleet",
    ".fleet-board",
    ".ssh",
    ".aws",
    ".gnupg",
    ".git-credentials",
    ".azure",
    ".cargo/credentials",
    ".cargo/credentials.toml",
    ".npmrc",
    ".netrc",
    ".docker/config.json",
    ".kube",
];

const CONFIG_STORES: &[&str] = &["agy", "gh", "gcloud", "git/credentials"];

fn configured(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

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
    SourceLocation::resolve(path)?
        .reference(fleet_home, checkout)?
        .ok_or_else(|| io::ErrorKind::NotFound.into())
}

#[cfg_attr(
    not(unix),
    expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix signature while non-Unix mount checks are unimplemented"
    )
)]
fn reference_mount(real: &Path) -> io::Result<()> {
    #[cfg(not(unix))]
    let _ = real;
    #[cfg(unix)]
    if ["/dev", "/proc", "/sys"]
        .iter()
        .any(|root| real.starts_with(root))
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    #[cfg(target_os = "macos")]
    {
        let name = rustix::fs::statfs(real)?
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
        let file = open_without_links(real, OFlags::PATH)?;
        if file.metadata()?.file_type().is_symlink() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        check_filesystem(&file)?;
    }
    Ok(())
}

fn check_in_home(
    path: &Path,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
) -> io::Result<PathBuf> {
    let location = SourceLocation::resolve(path)?;
    source_policy(&location, fleet_home, home, checkout, None)?;
    let real = location.existing()?;
    #[cfg(unix)]
    check_link_count(&fs::metadata(&real)?)?;
    #[cfg(windows)]
    check_windows_link_count(&real)?;
    Ok(real)
}

/// A candidate location for attachment source policy.
#[derive(Debug)]
pub struct SourceLocation<'a> {
    original: &'a Path,
    real: PathBuf,
    missing: Option<(PathBuf, io::Error)>,
}

impl<'a> SourceLocation<'a> {
    /// Resolves a name or its existing prefix.
    ///
    /// # Errors
    /// Returns an error if the location is uncertain.
    pub fn resolve(path: &'a Path) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the path must be absolute",
            ));
        }
        let (real, missing) = match path.canonicalize() {
            Ok(real) => (real, None),
            Err(error) if unresolved(&error) => {
                let (base, name) =
                    missing_location(path, is_loop(&error)).map_err(|_| protected())?;
                (name, Some((base, error)))
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            original: path,
            real,
            missing,
        })
    }

    /// The candidate for receiving-checkout selection.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.real
    }

    fn existing(self) -> io::Result<PathBuf> {
        self.missing.map_or(Ok(self.real), |(_, error)| Err(error))
    }

    /// Applies source policy for an attachment request.
    ///
    /// # Errors
    /// Returns an error if the source cannot be admitted.
    pub fn attachment(self, fleet_home: &Path, session: crate::SessionId) -> io::Result<PathBuf> {
        let home = std::env::home_dir().ok_or_else(protected)?;
        source_policy(&self, fleet_home, &home, None, Some(session)).map_err(|_| protected())?;
        self.existing()
    }

    /// Returns the admitted reference or none for an authorized literal.
    ///
    /// # Errors
    /// Returns an error when source policy refuses the location.
    pub fn reference(
        self,
        fleet_home: &Path,
        checkout: Option<&Path>,
    ) -> io::Result<Option<PathBuf>> {
        let home = std::env::home_dir().ok_or_else(protected)?;
        source_policy(&self, fleet_home, &home, checkout, None)?;
        if let Some((base, _)) = &self.missing {
            reference_mount(base)?;
            return Ok(None);
        }
        #[cfg(unix)]
        check_link_count(&fs::metadata(&self.real)?)?;
        #[cfg(windows)]
        check_windows_link_count(&self.real)?;
        reference_mount(&self.real)?;
        Ok(Some(self.real))
    }
}

fn source_policy(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
) -> io::Result<()> {
    let real = &location.real;
    let fleet_home = fleet_home.canonicalize().map_err(|_| protected())?;
    let own = checkout.is_some_and(|root| {
        strip_prefix_host(root, &fleet_home.join("worktrees"))
            .is_some_and(|suffix| suffix.components().count() == 2)
            && path_starts_with(real, root)
    }) || session.is_some_and(|id| {
        let dir = fleet_home.join("attachments").join(id.to_string());
        real.parent()
            .is_some_and(|parent| path_eq(parent, &dir) || path_eq(parent, &dir.join("staged")))
    });
    let default_home = home.join(".fleet");
    let inside_default = own
        && default_home
            .canonicalize()
            .is_ok_and(|default| path_starts_with(&fleet_home, &default));
    let overrides = [
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
        "AGY_CONFIG_DIR",
        "GH_CONFIG_DIR",
        "GNUPGHOME",
        "CLOUDSDK_CONFIG",
        "AZURE_CONFIG_DIR",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_CONFIG_FILE",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_CREDENTIAL_FILE",
        "NPM_CONFIG_USERCONFIG",
        "npm_config_userconfig",
    ]
    .into_iter()
    .filter_map(configured);
    let config = std::iter::once(home.join(".config"))
        .chain(configured("XDG_CONFIG_HOME"))
        .flat_map(|base| CONFIG_STORES.iter().map(move |name| base.join(name)));
    let cargo = configured("CARGO_HOME")
        .into_iter()
        .flat_map(|base| [base.join("credentials"), base.join("credentials.toml")]);
    let kube = std::env::var_os("KUBECONFIG").map(|value| {
        std::env::split_paths(&value)
            .filter(|path| !path.as_os_str().is_empty())
            .collect::<Vec<_>>()
    });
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
        .chain(config)
        .chain(cargo)
        .chain(kube.into_iter().flatten())
        .chain(configured("DOCKER_CONFIG").map(|dir| dir.join("config.json")))
        .chain(configured("XDG_DATA_HOME").map(|dir| dir.join("keyrings")));
    #[cfg(target_os = "macos")]
    let roots = roots.chain([
        PathBuf::from("/Library/Keychains"),
        PathBuf::from("/System/Library/Keychains"),
    ]);
    #[cfg(windows)]
    let roots = {
        let win_sets: [(&str, &str, &[&str]); 2] = [
            (
                "APPDATA",
                r"AppData\Roaming",
                &[
                    r"Microsoft\Credentials",
                    r"Microsoft\Protect",
                    "GitHub CLI",
                    "gcloud",
                ],
            ),
            (
                "LOCALAPPDATA",
                r"AppData\Local",
                &[r"Microsoft\Credentials", r"Microsoft\Vault", "agy"],
            ),
        ];
        let win_roots = win_sets.into_iter().flat_map(|(env, rel, subs)| {
            std::iter::once(home.join(rel))
                .chain(configured(env))
                .flat_map(move |dir| subs.iter().map(move |sub| dir.join(sub)))
        });
        roots.chain(win_roots)
    };
    check_against(
        location.original,
        real,
        location.missing.as_ref().map(|(base, _)| base.as_path()),
        roots,
    )
}

fn unresolved(error: &io::Error) -> bool {
    absent(error) || error.kind() == io::ErrorKind::InvalidFilename || is_loop(error)
}

fn is_loop(error: &io::Error) -> bool {
    #[cfg(unix)]
    {
        error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error())
    }
    #[cfg(not(unix))]
    {
        let _ = error;
        false
    }
}

fn absent(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    )
}

fn protected() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "the path is in a protected store",
    )
}

fn missing_location(path: &Path, self_link: bool) -> io::Result<(PathBuf, PathBuf)> {
    for ancestor in path.ancestors().skip(1) {
        let base = match ancestor.canonicalize() {
            Ok(base) => base,
            Err(error) if absent(&error) => continue,
            Err(error) => return Err(error),
        };
        let suffix = path.strip_prefix(ancestor).map_err(io::Error::other)?;
        if suffix
            .components()
            .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return Err(protected());
        }
        let first = suffix
            .components()
            .next()
            .ok_or_else(protected)?
            .as_os_str();
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, OFlags, readlinkat, statat};
            match open_without_links(&base, search_flags() | OFlags::DIRECTORY) {
                Ok(parent) => match statat(&parent, first, AtFlags::SYMLINK_NOFOLLOW) {
                    Err(rustix::io::Errno::NOENT | rustix::io::Errno::NAMETOOLONG) => (),
                    Ok(stat)
                        if self_link
                            && FileType::from_raw_mode(stat.st_mode) == FileType::Symlink
                            && readlinkat(&parent, first, Vec::new())?.to_bytes()
                                == first.as_encoded_bytes() => {}
                    _ => return Err(protected()),
                },
                Err(error) if error.kind() == io::ErrorKind::NotADirectory => {
                    let parent = open_without_links(
                        base.parent().ok_or_else(protected)?,
                        search_flags() | OFlags::DIRECTORY,
                    )?;
                    let entry = statat(
                        parent,
                        base.file_name().ok_or_else(protected)?,
                        AtFlags::SYMLINK_NOFOLLOW,
                    )?;
                    if FileType::from_raw_mode(entry.st_mode) != FileType::RegularFile {
                        return Err(protected());
                    }
                }
                Err(error) => return Err(error),
            }
            let name = base.join(suffix);
            return Ok((base, name));
        }
        #[cfg(windows)]
        {
            let _ = self_link;
            match crate::win_fs::open_dir_no_follow(&base) {
                Ok(_dir) => match fs::symlink_metadata(base.join(first)) {
                    Err(error) if absent(&error) => {}
                    _ => return Err(protected()),
                },
                Err(error) if error.kind() == io::ErrorKind::NotADirectory => {
                    let _file =
                        crate::win_fs::open_file_no_follow(&base).map_err(|_| protected())?;
                }
                Err(_) => return Err(protected()),
            }
            return Ok((base.clone(), base.join(suffix)));
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (base, first, self_link);
            return Err(protected());
        }
    }
    Err(protected())
}

#[cfg(windows)]
fn windows_path_identity(path: &Path) -> Option<(u64, u64)> {
    let file = crate::win_fs::open_dir_no_follow(path)
        .or_else(|_| crate::win_fs::open_file_no_follow(path))
        .ok()?;
    crate::win_fs::file_identity(&file).ok().map(|id| id.id())
}

#[cfg(windows)]
fn check_windows_link_count(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.is_dir() {
        return Ok(());
    }
    let file = crate::win_fs::open_file_no_follow(path)?;
    let id = crate::win_fs::file_identity(&file)?;
    if id.links != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "a file source must have one link",
        ));
    }
    Ok(())
}

fn path_starts_with(path: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    {
        crate::win_fs::path_starts_with_ci(path, root)
    }
    #[cfg(not(windows))]
    {
        path.starts_with(root)
    }
}

fn path_eq(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        crate::win_fs::path_eq_ci(a, b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

fn strip_prefix_host(path: &Path, root: &Path) -> Option<PathBuf> {
    #[cfg(windows)]
    {
        crate::win_fs::strip_prefix_ci(path, root)
    }
    #[cfg(not(windows))]
    {
        path.strip_prefix(root).ok().map(Path::to_path_buf)
    }
}

fn check_against(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    roots: impl Iterator<Item = PathBuf>,
) -> io::Result<()> {
    #[cfg(unix)]
    let ancestors: Vec<_> = existing
        .unwrap_or(real)
        .ancestors()
        .map(|ancestor| fs::metadata(ancestor).map(|meta| identity(&meta)))
        .collect::<io::Result<_>>()?;
    #[cfg(windows)]
    let ancestors: Vec<_> = existing
        .unwrap_or(real)
        .ancestors()
        .filter_map(windows_path_identity)
        .collect();
    for root in roots {
        if !root.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "protected store location is not absolute",
            ));
        }
        if path_starts_with(path, &root) || path_starts_with(real, &root) {
            return Err(protected());
        }
        let protected_root = match fs::canonicalize(&root) {
            Ok(protected) => protected,
            Err(error) if absent(&error) => {
                if existing.is_some() {
                    let (_, missing) = missing_location(&root, false)?;
                    if path_starts_with(real, &missing) {
                        return Err(protected());
                    }
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        let inside = path_starts_with(real, &protected_root);
        #[cfg(windows)]
        let inside = inside
            || windows_path_identity(&protected_root)
                .is_some_and(|root_id| ancestors.contains(&root_id));
        #[cfg(unix)]
        let inside = inside || ancestors.contains(&identity(&fs::metadata(protected_root)?));
        if inside {
            return Err(protected());
        }
    }
    Ok(())
}

#[cfg(unix)]
fn check_link_count(metadata: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt as _;
    if metadata.is_file() && metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "a file source must have one link",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt as _;
    (meta.dev(), meta.ino())
}
#[cfg(unix)]
fn search_flags() -> rustix::fs::OFlags {
    use rustix::fs::OFlags;
    #[cfg(target_os = "linux")]
    let search = OFlags::PATH;
    #[cfg(target_os = "macos")]
    let search = OFlags::from_bits_retain(libc::O_SEARCH.cast_unsigned());
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let search = OFlags::RDONLY;
    search
}

#[cfg(unix)]
fn open_without_links(path: &Path, leaf: rustix::fs::OFlags) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open, openat};
    use std::path::Component;
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = flags | search_flags() | OFlags::DIRECTORY;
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

/// Opens a canonical absolute directory without following links in its ancestry.
///
/// # Errors
/// Refuses a missing directory or a non-canonical component.
#[cfg(unix)]
pub fn open_directory(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    open_without_links(
        path,
        rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::RDONLY,
    )
}

/// Opens an absolute directory without following a reparse point on the final
/// component.
///
/// # Errors
/// Refuses a missing directory, reparse point, or non-canonical component.
#[cfg(windows)]
pub fn open_directory(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    crate::win_fs::open_dir_no_follow(path)
}

/// An open sent file, held from daemon preparation through adapter delivery.
///
/// Keeps the canonical native filesystem path (`path`) separate from the
/// transport `file://` URI (`uri`) so OS handle checks use the canonical native
/// path while wire delivery uses the validated transport URI.
#[derive(Clone, Debug)]
pub struct PreparedAttachment {
    session: crate::SessionId,
    path: PathBuf,
    uri: String,
    file: Arc<fs::File>,
    #[cfg(feature = "test-support")]
    before_read: Option<fn(&Path) -> io::Result<()>>,
}

impl PartialEq for PreparedAttachment {
    fn eq(&self, other: &Self) -> bool {
        self.session == other.session
            && self.path == other.path
            && self.uri == other.uri
            && Arc::ptr_eq(&self.file, &other.file)
    }
}

impl Eq for PreparedAttachment {}

impl PreparedAttachment {
    /// Pins the descriptor that Fleet wrote or moved from this session's staging area.
    ///
    /// # Errors
    /// The named file must still be that descriptor in the owning session's directory.
    pub fn bind(
        home: &Path,
        session: crate::SessionId,
        path: &Path,
        file: impl Into<Arc<fs::File>>,
    ) -> io::Result<Self> {
        let expected_dir = home
            .canonicalize()?
            .join("attachments")
            .join(session.to_string());
        if !path.is_absolute()
            || !path
                .parent()
                .is_some_and(|parent| path_eq(parent, &expected_dir))
        {
            return Err(invalid_copy());
        }
        let canonical_path = expected_dir.join(path.file_name().ok_or_else(invalid_copy)?);
        let uri = canonical_path
            .to_str()
            .and_then(crate::file_uri::try_path_to_literal_uri)
            .ok_or_else(invalid_copy)?;
        let file = file.into();
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        let copy = Self {
            session,
            path: canonical_path,
            uri,
            file,
            #[cfg(feature = "test-support")]
            before_read: None,
        };
        copy.verified_size()?;
        Ok(copy)
    }

    /// The canonical native path for this prepared copy.
    #[must_use]
    pub fn native_path(&self) -> &Path {
        &self.path
    }

    /// The validated transport `file://` URI for this prepared copy.
    #[must_use]
    pub fn transport_uri(&self) -> &str {
        &self.uri
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_before_read(&mut self, hook: fn(&Path) -> io::Result<()>) {
        self.before_read = Some(hook);
    }

    /// Whether this delivery names exactly this copy and its owning session.
    #[must_use]
    pub fn matches(&self, session: crate::SessionId, path: &Path) -> bool {
        self.session == session && path_eq(&self.path, path)
    }

    /// Whether this delivery's transport URI matches this copy and owning session.
    #[must_use]
    pub fn matches_uri(&self, session: crate::SessionId, uri: &str) -> bool {
        self.session == session && self.uri == uri
    }

    /// Checks the name against the pinned descriptor without opening the file again.
    ///
    /// # Errors
    /// A missing, replaced, linked, or non-regular file is not a delivery.
    pub fn verified_size(&self) -> io::Result<u64> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, FileType, fstat, statat};
            let parent = open_directory(self.path.parent().ok_or_else(invalid_copy)?)?;
            let entry = statat(
                parent,
                self.path.file_name().ok_or_else(invalid_copy)?,
                AtFlags::SYMLINK_NOFOLLOW,
            )?;
            let pinned = fstat(self.file.as_ref())?;
            if FileType::from_raw_mode(pinned.st_mode) != FileType::RegularFile
                || pinned.st_nlink != 1
                || entry.st_ino != pinned.st_ino
                || entry.st_dev != pinned.st_dev
            {
                return Err(invalid_copy());
            }
            u64::try_from(pinned.st_size).map_err(|_| invalid_copy())
        }
        #[cfg(windows)]
        {
            use crate::win_fs as wfs;
            let inv = |_| invalid_copy();
            let _parent =
                wfs::open_dir_pinned_no_follow(self.path.parent().ok_or_else(invalid_copy)?)
                    .map_err(inv)?;
            let entry = wfs::open_file_no_follow(&self.path).map_err(inv)?;
            let (entry_id, pinned) = (
                wfs::file_identity(&entry).map_err(inv)?,
                wfs::file_identity(&self.file).map_err(inv)?,
            );
            if pinned.is_dir()
                || pinned.is_reparse_point()
                || pinned.links != 1
                || entry_id.id() != pinned.id()
            {
                return Err(invalid_copy());
            }
            Ok(pinned.size)
        }
        #[cfg(not(any(unix, windows)))]
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Reads at most `limit` bytes at offset zero without sharing a seek position.
    ///
    /// # Errors
    /// The copy must remain verified and readable.
    pub fn prefix(&self, limit: usize) -> io::Result<(u64, Vec<u8>)> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            let size = self.verified_size()?;
            let mut bytes = vec![0; usize::try_from(size).unwrap_or(usize::MAX).min(limit)];
            #[cfg(feature = "test-support")]
            if let Some(hook) = self.before_read {
                hook(&self.path)?;
            }
            self.file.read_exact_at(&mut bytes, 0)?;
            if self.file.metadata()?.len() != size {
                return Err(invalid_copy());
            }
            Ok((size, bytes))
        }
        #[cfg(windows)]
        {
            let size = self.verified_size()?;
            let mut bytes = vec![0; usize::try_from(size).unwrap_or(usize::MAX).min(limit)];
            #[cfg(feature = "test-support")]
            if let Some(hook) = self.before_read {
                hook(&self.path)?;
            }
            crate::win_fs::read_exact_at(&self.file, &mut bytes, 0)?;
            if crate::win_fs::file_identity(&self.file)?.size != size {
                return Err(invalid_copy());
            }
            Ok((size, bytes))
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = limit;
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}

fn invalid_copy() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "attachment is not this session's stored copy",
    )
}

/// Opens a canonical attachment source without following replacement links.
///
/// # Errors
/// Refuses unresolved paths, protected stores and non-regular files.
pub fn open_attachment(path: &Path, fleet_home: &Path) -> io::Result<fs::File> {
    let real = checked_path(path, fleet_home)?;
    if real != path {
        return Err(io::Error::other("attachment changed before it was opened"));
    }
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
    if !expected.is_dir() && !expected.is_file() {
        return Err(protected());
    }
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        let file = open_without_links(path, OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY)?;
        let opened = file.metadata()?;
        check_link_count(&opened)?;
        if identity(&opened) != identity(&expected) {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        if opened.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        if !opened.is_file() {
            return Err(protected());
        }
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        Ok(file)
    }
    #[cfg(windows)]
    {
        use crate::win_fs as wfs;
        use std::os::windows::fs::MetadataExt as _;
        if (expected.file_attributes() & wfs::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "reparse point",
            ));
        }
        if expected.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        let _parent =
            wfs::open_dir_pinned_no_follow(path.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
        let file = wfs::open_file_no_follow(path)?;
        let opened = wfs::file_identity(&file)?;
        if opened.links != 1 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "a file source must have one link",
            ));
        }
        if wfs::file_identity(&wfs::open_file_no_follow(path)?)?.id() != opened.id() {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        Ok(file)
    }
    #[cfg(not(any(unix, windows)))]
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
        return check_mount_type(b"proc");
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
    fn file_sources_require_a_single_link() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = tempfile::tempdir()?;
        let file = dir.path().canonicalize()?.join("sample");
        fs::write(&file, b"sample")?;
        open_attachment(&file, home.path())?;
        checked_reference(&file, home.path(), None)?;
        fs::hard_link(&file, dir.path().join("second-name"))?;
        assert!(
            open_regular(&file).is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert!(
            checked_reference(&file, home.path(), None)
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        Ok(())
    }

    #[test]
    fn credential_stores_are_not_attachment_or_reference_sources() -> io::Result<()> {
        const CASE: &str = "FLEET_TEST_ATTACHMENT_STORE_LAYOUT";
        let files = [
            ".gnupg/key",
            ".git-credentials",
            ".config/git/credentials",
            ".config/gcloud/profile",
            ".azure/profile",
            ".cargo/credentials.toml",
            ".cargo/credentials",
            ".npmrc",
            "xdg/gh/config",
            "xdg/git/credentials",
            "xdg/gcloud/profile",
            "docker/config.json",
            "kube-one",
            "kube-two",
            "aws-credentials",
            "aws-config",
            "web-token",
        ];
        #[cfg(windows)]
        let win_files = [
            "appdata/Microsoft/Credentials/cred",
            "appdata/Microsoft/Protect/key",
            "appdata/GitHub CLI/hosts.yml",
            "appdata/gcloud/creds",
            "localappdata/Microsoft/Credentials/cred",
            "localappdata/Microsoft/Vault/vault",
            "localappdata/agy/cfg",
        ];
        if let Some(root) = std::env::var_os(CASE) {
            let root = PathBuf::from(root);
            let fleet = root.join("fleet");
            #[cfg(not(windows))]
            let all_files = files.into_iter();
            #[cfg(windows)]
            let all_files = files.into_iter().chain(win_files);
            for name in all_files {
                let file = root.join(name);
                assert!(
                    checked_path(&file, &fleet)
                        .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                    "{name}"
                );
                assert!(
                    checked_reference(&file, &fleet, None)
                        .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                    "{name}"
                );
            }
            checked_path(&root.join("xdg/ordinary"), &fleet)?;
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        fs::create_dir(root.join("fleet"))?;
        #[cfg(not(windows))]
        let setup_files = files.into_iter().chain(["xdg/ordinary"]);
        #[cfg(windows)]
        let setup_files = files.into_iter().chain(win_files).chain(["xdg/ordinary"]);
        for name in setup_files {
            let file = root.join(name);
            fs::create_dir_all(file.parent().unwrap())?;
            fs::write(file, b"fixture")?;
        }
        let mut cmd = std::process::Command::new(std::env::current_exe()?);
        cmd.args([
            "--exact",
            "attachment::paths::tests::credential_stores_are_not_attachment_or_reference_sources",
        ])
        .env(CASE, &root)
        .env("HOME", &root)
        .env("USERPROFILE", &root)
        .env("APPDATA", root.join("appdata"))
        .env("LOCALAPPDATA", root.join("localappdata"))
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("DOCKER_CONFIG", root.join("docker"))
        .env(
            "KUBECONFIG",
            std::env::join_paths([root.join("kube-one"), root.join("kube-two")]).unwrap(),
        )
        .env("AWS_SHARED_CREDENTIALS_FILE", root.join("aws-credentials"))
        .env("AWS_CONFIG_FILE", root.join("aws-config"))
        .env("AWS_WEB_IDENTITY_TOKEN_FILE", root.join("web-token"));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt as _;
            cmd.creation_flags(0x0800_0000);
        }
        let status = cmd.status()?;
        assert!(status.success());
        Ok(())
    }

    #[test]
    fn prepared_attachment_separates_native_identity_from_transport_uri() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let stored_dir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&stored_dir)?;
        let stored = stored_dir.join("note.txt");
        fs::write(&stored, b"hello")?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, open_regular(&stored)?)?;
        let meta = crate::attachment::Attachment {
            name: "note.txt".into(),
            kind: crate::attachment::AttachmentKind::File,
            mime: "text/plain".into(),
            size: 5,
        };
        let block =
            crate::event::ContentBlock::attached(copy.native_path().to_str().unwrap(), meta);
        let (decoded, dm) = block.as_attachment().unwrap();
        assert!(copy.matches(sid, Path::new(decoded.as_ref())));
        assert!(
            copy.matches(sid, copy.native_path()) && copy.matches_uri(sid, copy.transport_uri())
        );
        assert!(!copy.matches(crate::SessionId::new(), Path::new(decoded.as_ref())));
        assert_eq!(copy.verified_size()?, 5);
        #[cfg(windows)]
        {
            let stripped = crate::win_fs::strip_verbatim_prefix(&stored);
            let alt = PathBuf::from(
                stripped
                    .to_string_lossy()
                    .to_ascii_uppercase()
                    .replace('\\', "/"),
            );
            assert!(copy.matches(sid, &stripped) && copy.matches(sid, &alt));
            let unc = crate::event::ContentBlock::attached(
                r"\\?\UNC\s\sh\attachments\s\a.png",
                dm.clone(),
            );
            assert_eq!(
                unc.as_attachment().map(|(p, _)| p.into_owned()).as_deref(),
                Some(r"\\s\sh\attachments\s\a.png")
            );
        }
        #[cfg(not(windows))]
        let _ = dm;
        Ok(())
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
