//! Filesystem boundaries for local attachments and references.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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

fn configured_with(
    env_var: &dyn Fn(&str) -> Option<std::ffi::OsString>,
    name: &str,
) -> Option<PathBuf> {
    env_var(name)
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
    location.verify_existing()
}

/// A policy-admitted attachment or reference source retaining Windows handle identity.
#[derive(Debug)]
pub struct AdmittedSource {
    path: PathBuf,
    #[cfg(windows)]
    _handle: fs::File,
    #[cfg(windows)]
    id: crate::win_fs::StableFileId,
}

impl AdmittedSource {
    /// The canonical path admitted by source policy.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Consumes the admitted source and returns its canonical path.
    #[must_use]
    pub fn into_path(self) -> PathBuf {
        self.path
    }

    /// Verifies that an opened handle matches the admitted file identity on Windows.
    /// On non-Windows platforms this checks only that the admitted path is absolute.
    ///
    /// # Errors
    /// Returns an error if the handle no longer matches the admitted file identity.
    pub fn verify_file(&self, file: &fs::File) -> io::Result<()> {
        if !self.path.is_absolute() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(windows)]
        {
            let opened_id = crate::win_fs::file_identity(file)?
                .stable_id()
                .map_err(|_| io::Error::other("attachment changed before it was opened"))?;
            if opened_id != self.id {
                return Err(io::Error::other("attachment changed before it was opened"));
            }
        }
        #[cfg(not(windows))]
        let _ = file;
        Ok(())
    }

    /// Opens the admitted regular file and verifies its identity before returning.
    ///
    /// # Errors
    /// Returns an error for links, non-regular files, identity changes, or OS errors.
    pub fn open_regular(&self) -> io::Result<fs::File> {
        let file = open_regular(&self.path)?;
        self.verify_file(&file)?;
        Ok(file)
    }
}

/// A candidate location for attachment source policy.
#[derive(Debug)]
pub struct SourceLocation<'a> {
    original: &'a Path,
    real: PathBuf,
    missing: Option<(PathBuf, io::Error)>,
    #[cfg(windows)]
    handle: Option<fs::File>,
    #[cfg(windows)]
    deferred_error: Option<io::Error>,
    #[cfg(windows)]
    traversed_dirs: Vec<(PathBuf, fs::File)>,
}

/// Rejects relative paths and, on Windows, UNC, device, non-disk verbatim, and non-local drives.
///
/// # Errors
/// Returns `InvalidInput` for non-absolute paths or non-local Windows path prefixes.
pub fn reject_unc_or_device(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path must be absolute",
        ));
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        let raw = path.as_os_str().as_encoded_bytes();
        let double_sep =
            raw.len() >= 2 && matches!(raw[0], b'/' | b'\\') && matches!(raw[1], b'/' | b'\\');
        let non_local = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "attachment path must be on a local drive",
            )
        };
        let Some(Component::Prefix(prefix)) = path.components().next() else {
            return Err(non_local());
        };
        let drive = match prefix.kind() {
            Prefix::Disk(drive) if !double_sep => drive,
            Prefix::VerbatimDisk(drive) if raw.starts_with(br"\\?\") => drive,
            _ => return Err(non_local()),
        };
        crate::win_fs::ensure_local_drive_letter(drive).map_err(|_| non_local())?;
    }
    Ok(())
}

impl<'a> SourceLocation<'a> {
    /// Resolves a name or its existing prefix.
    ///
    /// # Errors
    /// Returns an error if the location is uncertain.
    pub fn resolve(path: &'a Path) -> io::Result<Self> {
        reject_unc_or_device(path)?;
        #[cfg(windows)]
        let (mut handle, mut deferred_error, mut traversed_dirs) = (None, None, Vec::new());
        #[cfg(windows)]
        let resolved = open_source_for_location(path).map(|opened| {
            handle = Some(opened.file);
            deferred_error = opened.deferred;
            traversed_dirs = opened.traversed_dirs;
            opened.real
        });
        #[cfg(not(windows))]
        let resolved = path.canonicalize();
        let (real, missing) = match resolved {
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
            #[cfg(windows)]
            handle,
            #[cfg(windows)]
            deferred_error,
            #[cfg(windows)]
            traversed_dirs,
        })
    }

    /// The candidate for receiving-checkout selection.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.real
    }

    fn into_admitted(self, check_single_link: bool) -> io::Result<AdmittedSource> {
        #[cfg(windows)]
        if let Some(error) = self.deferred_error {
            return Err(error);
        }
        if let Some((_, error)) = self.missing {
            return Err(error);
        }
        #[cfg(not(windows))]
        {
            if check_single_link {
                check_link_count_path(&self.real)?;
            }
            Ok(AdmittedSource { path: self.real })
        }
        #[cfg(windows)]
        {
            let handle = self.handle.ok_or_else(|| {
                io::Error::new(io::ErrorKind::PermissionDenied, "missing source handle")
            })?;
            check_handle_identity(&handle, check_single_link)?;
            if !is_unnamed_source_stream(&handle, &self.real)? {
                return Err(protected());
            }
            let id = crate::win_fs::file_identity(&handle)?.stable_id()?;
            Ok(AdmittedSource {
                path: self.real,
                _handle: handle,
                id,
            })
        }
    }

    fn verify_existing(self) -> io::Result<PathBuf> {
        self.into_admitted(true).map(AdmittedSource::into_path)
    }

    /// Applies source policy for an attachment request and retains handle identity.
    ///
    /// # Errors
    /// Returns an error if the source cannot be admitted.
    pub fn admit_attachment(
        self,
        fleet_home: &Path,
        session: crate::SessionId,
    ) -> io::Result<AdmittedSource> {
        let home = std::env::home_dir().ok_or_else(protected)?;
        self.admit_attachment_in(fleet_home, &home, session, &PolicyOps::system())
    }

    fn admit_attachment_in(
        self,
        fleet_home: &Path,
        home: &Path,
        session: crate::SessionId,
        ops: &PolicyOps<'_>,
    ) -> io::Result<AdmittedSource> {
        let policy = source_policy_with(&self, fleet_home, home, None, Some(session), ops);
        map_attachment_policy_error(policy, cfg!(windows))?;
        self.into_admitted(false)
    }

    /// Applies source policy for an attachment request.
    ///
    /// # Errors
    /// Returns an error if the source cannot be admitted.
    pub fn attachment(self, fleet_home: &Path, session: crate::SessionId) -> io::Result<PathBuf> {
        self.admit_attachment(fleet_home, session)
            .map(AdmittedSource::into_path)
    }

    /// Returns the admitted reference retaining handle identity, or none for an authorized literal.
    ///
    /// # Errors
    /// Returns an error when source policy refuses the location.
    pub fn admit_reference(
        self,
        fleet_home: &Path,
        checkout: Option<&Path>,
    ) -> io::Result<Option<AdmittedSource>> {
        let home = std::env::home_dir().ok_or_else(protected)?;
        source_policy(&self, fleet_home, &home, checkout, None)?;
        if let Some((base, _)) = &self.missing {
            reference_mount(base)?;
            return Ok(None);
        }
        let admitted = self.into_admitted(true)?;
        reference_mount(admitted.path())?;
        Ok(Some(admitted))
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
        Ok(self
            .admit_reference(fleet_home, checkout)?
            .map(AdmittedSource::into_path))
    }
}

fn map_attachment_policy_error(result: io::Result<()>, keep_native: bool) -> io::Result<()> {
    if keep_native {
        result
    } else {
        result.map_err(|_| protected())
    }
}

#[cfg(windows)]
type AncestorLookupFn<'a> =
    &'a dyn Fn(&Path, Option<&fs::File>) -> io::Result<Vec<crate::win_fs::StableFileId>>;

struct PolicyOps<'a> {
    env_var: &'a dyn Fn(&str) -> Option<std::ffi::OsString>,
    canonicalize: &'a dyn Fn(&Path) -> io::Result<PathBuf>,
    #[cfg(windows)]
    plainly_absent: &'a dyn Fn(&Path) -> Option<PathBuf>,
    #[cfg(windows)]
    lookup_entry: &'a dyn Fn(&Path) -> io::Result<(bool, crate::win_fs::StableFileId)>,
    #[cfg(windows)]
    lookup_ancestors: AncestorLookupFn<'a>,
}

impl PolicyOps<'static> {
    fn system() -> Self {
        Self {
            env_var: &|name| std::env::var_os(name),
            canonicalize: &|p| fs::canonicalize(p),
            #[cfg(windows)]
            plainly_absent: &resolve_plainly_absent_root,
            #[cfg(windows)]
            lookup_entry: &windows_lookup_entry,
            #[cfg(windows)]
            lookup_ancestors: &windows_lookup_ancestors,
        }
    }
}

fn source_policy(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
) -> io::Result<()> {
    source_policy_with(
        location,
        fleet_home,
        home,
        checkout,
        session,
        &PolicyOps::system(),
    )
}

fn source_policy_with(
    location: &SourceLocation<'_>,
    fleet_home: &Path,
    home: &Path,
    checkout: Option<&Path>,
    session: Option<crate::SessionId>,
    ops: &PolicyOps<'_>,
) -> io::Result<()> {
    let env_var = ops.env_var;
    let real = &location.real;
    let fleet_home = fleet_home.canonicalize().map_err(|_| protected())?;
    let own_checkout = checkout.filter(|root| {
        root.strip_prefix(fleet_home.join("worktrees"))
            .is_ok_and(|suffix| suffix.components().count() == 2)
    });
    let own = own_checkout.is_some_and(|root| real.starts_with(root))
        || session.is_some_and(|id| {
            let dir = fleet_home.join("attachments").join(id.to_string());
            real.parent()
                .is_some_and(|parent| parent == dir || parent == dir.join("staged"))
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
    .filter_map(|name| configured_with(env_var, name));
    let config = std::iter::once(home.join(".config"))
        .chain(configured_with(env_var, "XDG_CONFIG_HOME"))
        .flat_map(|base| CONFIG_STORES.iter().map(move |name| base.join(name)));
    let cargo = configured_with(env_var, "CARGO_HOME")
        .into_iter()
        .flat_map(|base| [base.join("credentials"), base.join("credentials.toml")]);
    let kube = env_var("KUBECONFIG").map(|value| {
        std::env::split_paths(&value)
            .filter(|path| !path.as_os_str().is_empty())
            .collect::<Vec<_>>()
    });
    #[cfg(windows)]
    let (extra_roots, alt_default_fleet): (Vec<PathBuf>, Option<PathBuf>) = {
        let appdata_for = |base: &Path| {
            let roaming = base.join("AppData").join("Roaming");
            let local = base.join("AppData").join("Local");
            [
                roaming.join("Microsoft").join("Credentials"),
                roaming.join("Microsoft").join("Protect"),
                roaming.join("GitHub CLI"),
                roaming.join("gcloud"),
                local.join("Microsoft").join("Credentials"),
                local.join("agy"),
            ]
        };
        let env_roaming = configured_with(env_var, "APPDATA")
            .filter(|p| p.is_absolute())
            .into_iter()
            .flat_map(|roaming| {
                [
                    roaming.join("Microsoft").join("Credentials"),
                    roaming.join("Microsoft").join("Protect"),
                    roaming.join("GitHub CLI"),
                    roaming.join("gcloud"),
                ]
            });
        let env_local = configured_with(env_var, "LOCALAPPDATA")
            .filter(|p| p.is_absolute())
            .into_iter()
            .flat_map(|local| {
                [
                    local.join("Microsoft").join("Credentials"),
                    local.join("agy"),
                ]
            });
        let alt_dir = configured_with(env_var, "HOME")
            .filter(|path| path.is_absolute() && !crate::session_credential::same_dir(path, home));
        let alt_default_fleet =
            alt_dir
                .as_ref()
                .map(|alt| alt.join(".fleet"))
                .filter(|alt_fleet| {
                    own && alt_fleet
                        .canonicalize()
                        .is_ok_and(|default| fleet_home.starts_with(default))
                });
        let inside_alt = alt_default_fleet.is_some();
        let alt_home = alt_dir.into_iter().flat_map(|alt| {
            let base = alt.clone();
            let protected = PROTECTED_HOME_PATHS
                .iter()
                .copied()
                .filter(move |name| !(inside_alt && *name == ".fleet"))
                .map(move |name| base.join(name));
            let appdata = appdata_for(&alt);
            let cfg = CONFIG_STORES
                .iter()
                .map(move |name| alt.join(".config").join(name));
            protected.chain(cfg).chain(appdata)
        });
        (
            appdata_for(home)
                .into_iter()
                .chain(env_roaming)
                .chain(env_local)
                .chain(alt_home)
                .collect(),
            alt_default_fleet,
        )
    };
    let roots = (!own)
        .then(|| fleet_home.clone())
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
        .chain(configured_with(env_var, "DOCKER_CONFIG").map(|dir| dir.join("config.json")))
        .chain(configured_with(env_var, "XDG_DATA_HOME").map(|dir| dir.join("keyrings")));
    #[cfg(windows)]
    let roots = roots.chain(extra_roots);
    #[cfg(target_os = "macos")]
    let roots = roots.chain([
        PathBuf::from("/Library/Keychains"),
        PathBuf::from("/System/Library/Keychains"),
    ]);
    #[cfg(windows)]
    if !location.traversed_dirs.is_empty() {
        let roots: Vec<PathBuf> = roots.collect();
        check_against_with_ops(
            location.original,
            real,
            location.missing.as_ref().map(|(base, _)| base.as_path()),
            location.handle.as_ref(),
            roots.iter().cloned(),
            ops,
        )?;
        for (dir_real, dir_handle) in &location.traversed_dirs {
            let own_dir = own
                && (own_checkout.is_some_and(|root| dir_real.starts_with(root))
                    || session.is_some_and(|id| {
                        let dir = fleet_home.join("attachments").join(id.to_string());
                        dir_real == &dir || dir_real == &dir.join("staged")
                    }));
            let extra_fleet = (own && !own_dir)
                .then(|| {
                    std::iter::once(fleet_home.clone())
                        .chain(inside_default.then(|| default_home.clone()))
                        .chain(alt_default_fleet.clone())
                })
                .into_iter()
                .flatten();
            check_against_with_ops(
                dir_real,
                dir_real,
                None,
                Some(dir_handle),
                roots.iter().cloned().chain(extra_fleet),
                ops,
            )?;
        }
        return Ok(());
    }
    check_against_with_ops(
        location.original,
        real,
        location.missing.as_ref().map(|(base, _)| base.as_path()),
        #[cfg(windows)]
        location.handle.as_ref(),
        roots,
        ops,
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
    #[cfg(windows)]
    {
        const ERROR_CANT_RESOLVE_FILENAME: i32 = 1921;
        error.raw_os_error() == Some(ERROR_CANT_RESOLVE_FILENAME)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = error;
        false
    }
}

fn absent(error: &io::Error) -> bool {
    #[cfg(windows)]
    if matches!(error.raw_os_error(), Some(53 | 67)) {
        return false;
    }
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
    #[cfg(windows)]
    {
        let _ = self_link;
        missing_location_windows(path)
    }
    #[cfg(not(windows))]
    missing_location_non_windows(path, self_link)
}

#[cfg(not(windows))]
fn missing_location_non_windows(path: &Path, self_link: bool) -> io::Result<(PathBuf, PathBuf)> {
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
        #[cfg(not(unix))]
        {
            let _ = (base, first, self_link);
            return Err(protected());
        }
    }
    Err(protected())
}

#[cfg(windows)]
fn normalize_ordinary_curdir(path: &Path) -> io::Result<PathBuf> {
    if path.as_os_str().as_encoded_bytes().starts_with(br"\\?\") {
        return Ok(path.to_path_buf());
    }
    if path
        .components()
        .any(|p| matches!(p, std::path::Component::ParentDir))
    {
        return Err(protected());
    }
    Ok(path.components().collect())
}

#[cfg(windows)]
fn missing_location_windows(path: &Path) -> io::Result<(PathBuf, PathBuf)> {
    let path = normalize_ordinary_curdir(path)?;
    match crate::win_fs::walk_existing_prefix_pinned_no_follow_short(&path) {
        Ok((pinned, tail)) => {
            let parent = pinned.last().ok_or_else(protected)?;
            let first = tail.first().ok_or_else(protected)?;
            match crate::win_fs::open_child_metadata_allow_reparse(parent, first) {
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::InvalidFilename
                    ) => {}
                _ => return Err(protected()),
            }
            let base = crate::win_fs::handle_final_path(parent)?;
            let mut name = base.clone();
            for part in &tail {
                name.push(part);
            }
            Ok((base, name))
        }
        Err(error) if error.kind() == io::ErrorKind::NotADirectory => {
            for ancestor in path.ancestors().skip(1) {
                match open_source_no_follow(ancestor) {
                    Ok((file, base)) => {
                        if !file.metadata()?.is_file() {
                            return Err(protected());
                        }
                        let suffix = path.strip_prefix(ancestor).map_err(|_| protected())?;
                        if suffix.as_os_str().is_empty()
                            || suffix
                                .components()
                                .any(|part| !matches!(part, std::path::Component::Normal(_)))
                        {
                            return Err(protected());
                        }
                        let name = base.join(suffix);
                        return Ok((base, name));
                    }
                    Err(err) if absent(&err) => {}
                    Err(_) => return Err(protected()),
                }
            }
            Err(protected())
        }
        Err(_) => Err(protected()),
    }
}

fn path_within(path: &Path, root: &Path) -> bool {
    #[cfg(windows)]
    {
        path_within_windows(path, root)
    }
    #[cfg(not(windows))]
    {
        path.starts_with(root)
    }
}

#[cfg(windows)]
fn path_within_windows(path: &Path, root: &Path) -> bool {
    use std::path::Component;
    if path.starts_with(root) {
        return true;
    }
    if !crate::win_fs::path_starts_with_ci(path, root) {
        return false;
    }
    let root_parts: Vec<_> = root.components().collect();
    let cand_parts: Vec<_> = path.components().take(root_parts.len()).collect();
    let mut distinct_prefix = false;
    for (idx, (c, r)) in cand_parts.iter().zip(&root_parts).enumerate() {
        if matches!((c, r), (Component::Normal(a), Component::Normal(b)) if a != b) {
            let cand_prefix: PathBuf = cand_parts[..=idx].iter().collect();
            let root_prefix: PathBuf = root_parts[..=idx].iter().collect();
            if distinct_case_sensitive_entries(&cand_prefix, &root_prefix) {
                distinct_prefix = true;
                break;
            }
        }
    }
    if !distinct_prefix {
        return true;
    }
    !protected_root_allows_sibling_exception(path, root)
}

#[cfg(windows)]
fn handle_proven_distinct(
    cf: &fs::File,
    csid: crate::win_fs::StableFileId,
    rf: &fs::File,
    rid: crate::win_fs::FileIdentity,
    rsid: crate::win_fs::StableFileId,
) -> bool {
    if csid == rsid {
        return false;
    }
    if rid.is_dir() {
        matches!(
            crate::win_fs::is_proven_outside_dir_handle(cf, rf),
            Ok(true)
        )
    } else {
        matches!(
            crate::win_fs::is_proven_distinct_file_handle(cf, rf),
            Ok(true)
        )
    }
}

#[cfg(windows)]
fn open_candidate_anchor_no_follow(
    path: &Path,
) -> io::Result<(fs::File, crate::win_fs::StableFileId)> {
    match open_source_no_follow(path) {
        Ok((f, _)) => {
            let id = crate::win_fs::file_identity(&f)?.stable_id()?;
            Ok((f, id))
        }
        Err(err) if absent(&err) => {
            let norm = normalize_ordinary_curdir(path)?;
            let (mut pinned, _) =
                crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry(&norm)?;
            let anc = pinned.pop().ok_or_else(protected)?;
            let id = crate::win_fs::file_identity(&anc)?.stable_id()?;
            Ok((anc, id))
        }
        Err(err) => Err(err),
    }
}

#[cfg(windows)]
fn resolve_blocking_regular_file_ancestor(norm: &Path) -> Option<PathBuf> {
    for ancestor in norm.ancestors().skip(1) {
        let suffix = norm.strip_prefix(ancestor).ok()?;
        if suffix.as_os_str().is_empty()
            || suffix
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return None;
        }
        match crate::win_fs::open_entry_walk_pinned_no_follow(ancestor, true) {
            Ok((_pin, entry)) => {
                let id = crate::win_fs::file_identity(&entry).ok()?;
                if id.is_reparse_point() || id.is_dir() || id.stable_id().is_err() {
                    return None;
                }
                let base = crate::win_fs::handle_final_path(&entry).ok()?;
                return Some(base.join(suffix));
            }
            Err(err) if absent(&err) => {}
            Err(_) => return None,
        }
    }
    None
}

#[cfg(windows)]
fn resolve_plainly_absent_root(root: &Path) -> Option<PathBuf> {
    let norm = normalize_ordinary_curdir(root).ok()?;
    match crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_allow_short(&norm) {
        Ok((pinned, tail)) => {
            let (Some(parent), Some(first)) = (pinned.last(), tail.first()) else {
                return None;
            };
            if !matches!(
                crate::win_fs::open_child_metadata_allow_reparse(parent, first),
                Err(err) if absent(&err)
            ) {
                return None;
            }
            let mut resolved = crate::win_fs::handle_final_path(parent).ok()?;
            for part in &tail {
                resolved.push(part);
            }
            return Some(resolved);
        }
        Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
            return resolve_blocking_regular_file_ancestor(&norm);
        }
        Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {}
        Err(_) => return None,
    }
    for ancestor in norm.ancestors().skip(1) {
        let suffix = norm.strip_prefix(ancestor).ok()?;
        if suffix.as_os_str().is_empty()
            || suffix
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
        {
            return None;
        }
        let canonical_parent = match fs::canonicalize(ancestor) {
            Ok(dir) => dir,
            Err(err) if absent(&err) => continue,
            Err(_) => return None,
        };
        let parent_pin = match crate::win_fs::open_dir_walk_pinned_traverse_no_follow(
            &canonical_parent,
            false,
        ) {
            Ok(pin) => pin,
            Err(err) if err.kind() == io::ErrorKind::NotADirectory => {
                let (_pin, entry) =
                    crate::win_fs::open_entry_walk_pinned_no_follow(&canonical_parent, true)
                        .ok()?;
                let id = crate::win_fs::file_identity(&entry).ok()?;
                if id.is_reparse_point() || id.is_dir() || id.stable_id().is_err() {
                    return None;
                }
                let base = crate::win_fs::handle_final_path(&entry).ok()?;
                return Some(base.join(suffix));
            }
            Err(_) => return None,
        };
        let _ = crate::win_fs::file_identity(parent_pin.dir())
            .and_then(|id| id.stable_id())
            .ok()?;
        let first = suffix.components().next()?.as_os_str();
        if !matches!(
            crate::win_fs::open_child_metadata_allow_reparse(parent_pin.dir(), first),
            Err(err) if absent(&err)
        ) {
            return None;
        }
        let base = crate::win_fs::handle_final_path(parent_pin.dir()).ok()?;
        return Some(base.join(suffix));
    }
    None
}

#[cfg(windows)]
fn protected_root_allows_sibling_exception(cand_path: &Path, root: &Path) -> bool {
    let Ok((cf, csid)) = open_candidate_anchor_no_follow(cand_path) else {
        return false;
    };
    let check_resolved = || {
        let Ok(dest) = fs::canonicalize(root) else {
            return false;
        };
        let Ok((df, _)) = open_source_no_follow(&dest) else {
            return false;
        };
        let Ok(did) = crate::win_fs::file_identity(&df) else {
            return false;
        };
        let Ok(dsid) = did.stable_id() else {
            return false;
        };
        handle_proven_distinct(&cf, csid, &df, did, dsid)
    };
    let check_handle = |rf: &fs::File| {
        let Ok(rid) = crate::win_fs::file_identity(rf) else {
            return false;
        };
        rid.stable_id()
            .is_ok_and(|rsid| handle_proven_distinct(&cf, csid, rf, rid, rsid))
    };
    let Ok(norm_root) = normalize_ordinary_curdir(root) else {
        return false;
    };
    match crate::win_fs::inspect_walk_no_follow(&norm_root) {
        Ok(
            crate::win_fs::WalkProbe::Entry(rf)
            | crate::win_fs::WalkProbe::BlockedByRegularFile(rf),
        ) => check_handle(&rf),
        Ok(crate::win_fs::WalkProbe::ReparseEntry(rf)) => {
            crate::win_fs::file_identity(&rf)
                .and_then(|id| id.stable_id())
                .is_ok_and(|rsid| csid != rsid)
                && check_resolved()
        }
        Ok(crate::win_fs::WalkProbe::IntermediateReparse) => check_resolved(),
        Ok(crate::win_fs::WalkProbe::AbsentOrdinary) => true,
        Err(_) => false,
    }
}

#[cfg(windows)]
fn distinct_case_sensitive_entries(cand_prefix: &Path, root_prefix: &Path) -> bool {
    let open_id = |p: &Path| -> io::Result<_> {
        let (f, final_path) = open_source_no_follow(p)?;
        let id = crate::win_fs::file_identity(&f)?;
        Ok((f, final_path, id, id.stable_id()?))
    };
    let Ok((cf, cand_final, _, csid)) = open_id(cand_prefix) else {
        return false;
    };
    let Ok(norm_root) = normalize_ordinary_curdir(root_prefix) else {
        return false;
    };
    match crate::win_fs::open_entry_walk_pinned_no_follow(&norm_root, true) {
        Ok((_pin, rf)) => {
            let Ok(rid) = crate::win_fs::file_identity(&rf) else {
                return false;
            };
            let Ok(rsid) = rid.stable_id() else {
                return false;
            };
            if !rid.is_reparse_point() {
                return handle_proven_distinct(&cf, csid, &rf, rid, rsid);
            }
            if csid == rsid {
                return false;
            }
            let Ok(dest) = fs::canonicalize(root_prefix) else {
                return false;
            };
            open_id(&dest)
                .is_ok_and(|(df, _, did, dsid)| handle_proven_distinct(&cf, csid, &df, did, dsid))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cand_final.file_name() != cand_prefix.file_name() {
                return false;
            }
            let (Some(cp), Some(rp)) = (cand_prefix.parent(), root_prefix.parent()) else {
                return false;
            };
            matches!(
                (open_id(cp), open_id(rp)),
                (Ok((_, _, ci, c_id)), Ok((_, _, ri, r_id))) if ci.is_dir() && ri.is_dir() && c_id == r_id
            )
        }
        Err(_) => false,
    }
}

#[cfg(all(test, windows))]
fn check_against(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    roots: impl Iterator<Item = PathBuf>,
) -> io::Result<()> {
    check_against_inner(path, real, existing, None, roots)
}

#[cfg(windows)]
enum CachedFileId {
    Pending,
    Known(crate::win_fs::StableFileId),
    Unavailable,
}

#[cfg(windows)]
enum CachedAncestors {
    Pending,
    Known(Vec<crate::win_fs::StableFileId>),
    Unavailable,
}

#[cfg(windows)]
fn windows_lookup_entry(path: &Path) -> io::Result<(bool, crate::win_fs::StableFileId)> {
    let (_pin, file) = crate::win_fs::open_entry_walk_pinned_no_follow(path, false)?;
    let id = crate::win_fs::file_identity(&file)?;
    Ok((id.is_dir(), id.stable_id()?))
}

#[cfg(windows)]
fn windows_lookup_ancestors(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
) -> io::Result<Vec<crate::win_fs::StableFileId>> {
    windows_lookup_ancestors_counted(anchor, candidate_handle).map(|(ids, _)| ids)
}

#[cfg(windows)]
fn windows_lookup_ancestors_counted(
    anchor: &Path,
    candidate_handle: Option<&fs::File>,
) -> io::Result<(Vec<crate::win_fs::StableFileId>, usize)> {
    let norm = normalize_ordinary_curdir(anchor)?;
    if norm.parent().is_none() {
        let (id, opens) = if let Some(handle) = candidate_handle {
            (crate::win_fs::file_identity(handle)?.stable_id()?, 0)
        } else {
            (windows_lookup_entry(&norm)?.1, 1)
        };
        return Ok((vec![id], opens));
    }
    let mut open_attempts = 0usize;
    let (pinned, tail) =
        crate::win_fs::walk_existing_prefix_pinned_no_follow_no_retry_allow_short_counted(
            &norm,
            || open_attempts += 1,
        )?;
    if tail.len() != 1 {
        return Err(io::ErrorKind::NotFound.into());
    }
    let mut ids = Vec::with_capacity(pinned.len() + 1);
    for dir in &pinned {
        ids.push(crate::win_fs::file_identity(dir)?.stable_id()?);
    }
    let leaf_id = if let Some(handle) = candidate_handle {
        crate::win_fs::file_identity(handle)?.stable_id()?
    } else {
        let parent = pinned.last().ok_or_else(protected)?;
        open_attempts += 1;
        let leaf = crate::win_fs::open_child_no_follow(
            parent,
            &tail[0],
            crate::win_fs::FILE_READ_ATTRIBUTES | crate::win_fs::SYNCHRONIZE,
            crate::win_fs::SHARE_ALL,
            crate::win_fs::ChildDisposition::OpenExisting,
            crate::win_fs::ChildKind::Any,
        )?;
        crate::win_fs::file_identity(&leaf)?.stable_id()?
    };
    ids.push(leaf_id);
    Ok((ids, open_attempts))
}

#[cfg(all(test, windows))]
fn check_against_inner(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
) -> io::Result<()> {
    check_against_with_ops(
        path,
        real,
        existing,
        candidate_handle,
        roots,
        &PolicyOps::system(),
    )
}

#[cfg(all(test, windows))]
fn check_against_with(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    canonicalize: &dyn Fn(&Path) -> io::Result<PathBuf>,
) -> io::Result<()> {
    let ops = PolicyOps {
        canonicalize,
        ..PolicyOps::system()
    };
    check_against_with_ops(path, real, existing, candidate_handle, roots, &ops)
}

fn check_against_with_ops(
    path: &Path,
    real: &Path,
    existing: Option<&Path>,
    #[cfg(windows)] candidate_handle: Option<&fs::File>,
    roots: impl Iterator<Item = PathBuf>,
    ops: &PolicyOps<'_>,
) -> io::Result<()> {
    #[cfg(unix)]
    let ancestors: Vec<_> = existing
        .unwrap_or(real)
        .ancestors()
        .map(|ancestor| fs::metadata(ancestor).map(|meta| identity(&meta)))
        .collect::<io::Result<_>>()?;
    #[cfg(windows)]
    let mut candidate_id = CachedFileId::Pending;
    #[cfg(windows)]
    let mut candidate_ancestors = CachedAncestors::Pending;
    for root in roots {
        if !root.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "protected store location is not absolute",
            ));
        }
        if path_within(path, &root) || path_within(real, &root) {
            return Err(protected());
        }
        let protected_root = match (ops.canonicalize)(&root) {
            Ok(protected) => protected,
            Err(error) if absent(&error) => {
                #[cfg(windows)]
                {
                    let missing_root = (ops.plainly_absent)(&root).ok_or_else(protected)?;
                    if existing.is_some() {
                        if needs_cross_authority_handle_check(real, &missing_root) {
                            let missing_base = missing_location_windows(&missing_root)
                                .map_or_else(|_| missing_root.clone(), |(base, _)| base);
                            if windows_matches_protected_handle(real, existing, &missing_base) {
                                return Err(protected());
                            }
                        }
                        if path_within(real, &missing_root) {
                            return Err(protected());
                        }
                    }
                }
                #[cfg(not(windows))]
                if existing.is_some() && path_within(real, &missing_location(&root, false)?.1) {
                    return Err(protected());
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        let inside = path_within(real, &protected_root);
        #[cfg(unix)]
        let inside = inside || ancestors.contains(&identity(&fs::metadata(protected_root)?));
        #[cfg(windows)]
        let inside = inside
            || windows_matches_protected_root(
                real,
                existing,
                candidate_handle,
                &mut candidate_id,
                &mut candidate_ancestors,
                &protected_root,
                ops,
            )?
            || (needs_cross_authority_handle_check(real, &protected_root)
                && windows_matches_protected_handle(real, existing, &protected_root));
        if inside {
            return Err(protected());
        }
    }
    Ok(())
}

#[cfg(not(windows))]
#[cfg_attr(
    not(any(unix, windows)),
    expect(
        clippy::unnecessary_wraps,
        reason = "matches the Unix and Windows signature on other platforms"
    )
)]
fn check_link_count_path(real: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        check_link_count(&fs::metadata(real)?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = real;
        Ok(())
    }
}

#[cfg(windows)]
fn windows_matches_protected_root(
    real: &Path,
    existing: Option<&Path>,
    candidate_handle: Option<&fs::File>,
    candidate_id: &mut CachedFileId,
    candidate_ancestors: &mut CachedAncestors,
    protected_root: &Path,
    ops: &PolicyOps<'_>,
) -> io::Result<bool> {
    let (is_dir, psid) = match (ops.lookup_entry)(protected_root) {
        Ok(info) => info,
        Err(err) if absent(&err) => {
            if (ops.plainly_absent)(protected_root).is_some() {
                return Ok(false);
            }
            return Err(protected());
        }
        Err(err) => return Err(err),
    };
    if !is_dir {
        if existing.is_some() {
            return Ok(false);
        }
        if matches!(candidate_id, CachedFileId::Pending) {
            let resolved = if let Some(handle) = candidate_handle {
                crate::win_fs::file_identity(handle)
                    .and_then(|cid| cid.stable_id())
                    .ok()
            } else {
                (ops.lookup_entry)(real).map(|(_, id)| id).ok()
            };
            *candidate_id = resolved.map_or(CachedFileId::Unavailable, CachedFileId::Known);
        }
        return match *candidate_id {
            CachedFileId::Known(id) => Ok(id == psid),
            CachedFileId::Pending | CachedFileId::Unavailable => Err(protected()),
        };
    }
    if matches!(candidate_ancestors, CachedAncestors::Pending) {
        let anchor = existing.unwrap_or(real);
        let anchor_handle = existing.is_none().then_some(candidate_handle).flatten();
        *candidate_ancestors = match (ops.lookup_ancestors)(anchor, anchor_handle) {
            Ok(ids) => CachedAncestors::Known(ids),
            Err(_) => CachedAncestors::Unavailable,
        };
    }
    match candidate_ancestors {
        CachedAncestors::Known(ids) => Ok(ids.contains(&psid)),
        CachedAncestors::Pending | CachedAncestors::Unavailable => Err(protected()),
    }
}

#[cfg(windows)]
fn needs_cross_authority_handle_check(real: &Path, other: &Path) -> bool {
    !crate::win_fs::same_authority(real, other)
        && (!crate::win_fs::is_local_drive_path(real) || crate::win_fs::is_local_drive_path(other))
}

#[cfg(windows)]
fn open_cross_authority_candidate(
    real: &Path,
    existing: Option<&Path>,
) -> io::Result<(fs::File, crate::win_fs::StableFileId)> {
    open_candidate_anchor_no_follow(existing.unwrap_or(real))
}

#[cfg(windows)]
fn windows_matches_protected_handle(
    real: &Path,
    existing: Option<&Path>,
    protected_root: &Path,
) -> bool {
    let same_auth = crate::win_fs::same_authority(real, protected_root);
    if same_auth && existing.is_some() {
        return false;
    }
    let Ok((_p, pf)) = crate::win_fs::open_entry_walk_pinned_no_follow(protected_root, false)
    else {
        return !same_auth;
    };
    let Ok(pid) = crate::win_fs::file_identity(&pf) else {
        return !same_auth;
    };
    if same_auth && pid.is_dir() {
        return false;
    }
    let Ok(psid) = pid.stable_id() else {
        return !same_auth;
    };
    let Ok((cf, csid)) = open_cross_authority_candidate(real, existing) else {
        return true;
    };
    !handle_proven_distinct(&cf, csid, &pf, pid, psid)
}

#[cfg(windows)]
fn is_unnamed_source_stream(handle: &fs::File, final_path: &Path) -> io::Result<bool> {
    if is_unnamed_data_stream(final_path) {
        return Ok(true);
    }
    Ok(final_path.file_name().is_none() && crate::win_fs::file_identity(handle)?.is_dir())
}

#[cfg(windows)]
fn has_trailing_sep(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    path.as_os_str()
        .encode_wide()
        .last()
        .is_some_and(|u| u == u16::from(b'\\') || u == u16::from(b'/'))
}

#[cfg(windows)]
struct OpenedSource {
    file: fs::File,
    real: PathBuf,
    deferred: Option<io::Error>,
    traversed_dirs: Vec<(PathBuf, fs::File)>,
}

#[cfg(windows)]
fn open_source_no_follow(path: &Path) -> io::Result<(fs::File, PathBuf)> {
    let opened = open_source_for_location(path)?;
    if let Some(error) = opened.deferred {
        return Err(error);
    }
    Ok((opened.file, opened.real))
}

#[cfg(windows)]
fn open_source_for_location(path: &Path) -> io::Result<OpenedSource> {
    let trailing_sep = has_trailing_sep(path);
    let (_parent, file, popped_dirs) = crate::win_fs::open_source_walk_pinned_no_follow(path)?;
    check_handle_identity(&file, false)?;
    let not_a_dir = trailing_sep && !crate::win_fs::file_identity(&file)?.is_dir();
    let real = crate::win_fs::handle_final_path(&file)?;
    if !is_unnamed_source_stream(&file, &real)? {
        return Err(protected());
    }
    let mut traversed_dirs = Vec::with_capacity(popped_dirs.len());
    for dir in popped_dirs {
        check_handle_identity(&dir, false)?;
        let dir_real = crate::win_fs::handle_final_path(&dir)?;
        if !is_unnamed_source_stream(&dir, &dir_real)? {
            return Err(protected());
        }
        traversed_dirs.push((dir_real, dir));
    }
    let deferred = not_a_dir.then(|| io::ErrorKind::NotADirectory.into());
    Ok(OpenedSource {
        file,
        real,
        deferred,
        traversed_dirs,
    })
}

#[cfg(windows)]
fn check_handle_identity(file: &fs::File, single_link: bool) -> io::Result<()> {
    let denied = |msg| io::Error::new(io::ErrorKind::PermissionDenied, msg);
    let id = crate::win_fs::file_identity(file)?;
    if id.is_reparse_point() {
        return Err(denied("reparse point"));
    }
    let _ = id.stable_id()?;
    if single_link && !id.is_dir() && id.links != 1 {
        return Err(denied("a file source must have one link"));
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

/// An open sent file, held from daemon preparation through adapter delivery.
#[derive(Clone, Debug)]
pub struct PreparedAttachment {
    session: crate::SessionId,
    path: PathBuf,
    file: Arc<fs::File>,
    #[cfg(windows)]
    parent_id: crate::win_fs::StableFileId,
    #[cfg(windows)]
    parent_canonical: PathBuf,
    #[cfg(windows)]
    entry_canonical: PathBuf,
    #[cfg(feature = "test-support")]
    before_read: Option<fn(&Path) -> io::Result<()>>,
}

#[cfg(windows)]
struct PreparedGuard {
    parent: crate::win_fs::PinnedParent,
    entry: fs::File,
    size: u64,
    parent_path: PathBuf,
    entry_path: PathBuf,
}

impl PartialEq for PreparedAttachment {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(windows)]
        if self.parent_id != other.parent_id
            || self.parent_canonical != other.parent_canonical
            || self.entry_canonical != other.entry_canonical
        {
            return false;
        }
        self.session == other.session
            && self.path == other.path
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
        #[cfg(not(windows))]
        if !path.is_absolute()
            || path.parent()
                != Some(
                    home.canonicalize()?
                        .join("attachments")
                        .join(session.to_string())
                        .as_path(),
                )
        {
            return Err(invalid_copy());
        }
        #[cfg(windows)]
        let (parent_id, parent_canonical) = {
            if !path.is_absolute() {
                return Err(invalid_copy());
            }
            let session_name = session.to_string();
            bind_expected_parent_id(home, &session_name, path)?
        };
        let file = file.into();
        #[cfg(windows)]
        let file = match Arc::try_unwrap(file) {
            Ok(owned) => {
                if crate::win_fs::file_identity(&owned)
                    .map_err(map_copy_open_err)?
                    .is_dir()
                {
                    return Err(invalid_copy());
                }
                Arc::new(crate::win_fs::reopen_read_handle(&owned).map_err(map_copy_open_err)?)
            }
            Err(shared) => shared,
        };
        #[cfg(target_os = "linux")]
        check_filesystem(&file)?;
        #[cfg(windows)]
        let mut copy = Self {
            session,
            path: path.to_owned(),
            file,
            parent_id,
            parent_canonical,
            entry_canonical: PathBuf::new(),
            #[cfg(feature = "test-support")]
            before_read: None,
        };
        #[cfg(windows)]
        {
            let guard = copy.verify_windows(false)?;
            copy.parent_canonical = guard.parent_path;
            copy.entry_canonical = guard.entry_path;
            Ok(copy)
        }
        #[cfg(not(windows))]
        {
            let copy = Self {
                session,
                path: path.to_owned(),
                file,
                #[cfg(feature = "test-support")]
                before_read: None,
            };
            copy.verified_size()?;
            Ok(copy)
        }
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_before_read(&mut self, hook: fn(&Path) -> io::Result<()>) {
        self.before_read = Some(hook);
    }

    /// Whether this delivery names exactly this copy and its owning session.
    #[must_use]
    pub fn matches(&self, session: crate::SessionId, path: &Path) -> bool {
        self.session == session && self.path == path
    }

    /// Checks the named entry against the pinned descriptor without reading file bytes.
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
            self.verify_windows(true).map(|guard| guard.size)
        }
        #[cfg(not(any(unix, windows)))]
        Err(io::ErrorKind::Unsupported.into())
    }

    #[cfg(windows)]
    fn verify_windows(&self, check_exact_canonical: bool) -> io::Result<PreparedGuard> {
        let (parent, leaf) = crate::win_fs::open_parent_and_leaf_traverse_no_follow(&self.path)
            .map_err(map_copy_open_err)?;
        let parent_id = crate::win_fs::file_identity(parent.dir())?
            .stable_id()
            .map_err(|_| invalid_copy())?;
        if parent_id != self.parent_id {
            return Err(invalid_copy());
        }
        let access = crate::win_fs::FILE_READ_DATA
            | crate::win_fs::FILE_READ_ATTRIBUTES
            | crate::win_fs::SYNCHRONIZE;
        let entry_file = crate::win_fs::open_child_no_follow(
            parent.dir(),
            &leaf,
            access,
            crate::win_fs::SHARE_NO_DELETE,
            crate::win_fs::ChildDisposition::OpenExisting,
            crate::win_fs::ChildKind::File,
        )
        .map_err(map_copy_open_err)?;
        let (size, parent_path, entry_path) =
            self.validate_handles_windows(parent.dir(), &entry_file, check_exact_canonical, None)?;
        Ok(PreparedGuard {
            parent,
            entry: entry_file,
            size,
            parent_path,
            entry_path,
        })
    }

    #[cfg(windows)]
    fn validate_handles_windows(
        &self,
        parent_dir: &fs::File,
        entry_file: &fs::File,
        check_exact_canonical: bool,
        expected_size: Option<u64>,
    ) -> io::Result<(u64, PathBuf, PathBuf)> {
        let parent_id = crate::win_fs::file_identity(parent_dir)?
            .stable_id()
            .map_err(|_| invalid_copy())?;
        if parent_id != self.parent_id {
            return Err(invalid_copy());
        }
        let entry = crate::win_fs::file_identity(entry_file)?;
        let pinned = crate::win_fs::file_identity(self.file.as_ref())?;
        if entry.is_reparse_point()
            || entry.is_dir()
            || entry.links != 1
            || pinned.is_reparse_point()
            || pinned.is_dir()
            || pinned.links != 1
            || !self.file.metadata()?.is_file()
        {
            return Err(invalid_copy());
        }
        if entry.stable_id().map_err(|_| invalid_copy())?
            != pinned.stable_id().map_err(|_| invalid_copy())?
        {
            return Err(invalid_copy());
        }
        if let Some(size) = expected_size
            && (entry.size != size || pinned.size != size)
        {
            return Err(invalid_copy());
        }
        let parent_path = crate::win_fs::handle_final_path(parent_dir)?;
        let entry_path = crate::win_fs::handle_final_path(entry_file)?;
        let pinned_path = crate::win_fs::handle_final_path(self.file.as_ref())?;
        if !is_unnamed_data_stream(&entry_path)
            || !is_unnamed_data_stream(&pinned_path)
            || pinned_path != entry_path
            || entry_path.parent() != Some(parent_path.as_path())
            || parent_path != self.parent_canonical
            || (check_exact_canonical && entry_path != self.entry_canonical)
        {
            return Err(invalid_copy());
        }
        Ok((pinned.size, parent_path, entry_path))
    }

    #[cfg(windows)]
    fn prefix_windows_with_hook(
        &self,
        limit: usize,
        hook: impl FnOnce(&Path) -> io::Result<()>,
    ) -> io::Result<(u64, Vec<u8>)> {
        let guard = self.verify_windows(true)?;
        let size = guard.size;
        let mut bytes = vec![0; usize::try_from(size).unwrap_or(usize::MAX).min(limit)];
        hook(&self.path)?;
        crate::win_fs::read_exact_at(self.file.as_ref(), &mut bytes, 0)?;
        self.validate_handles_windows(guard.parent.dir(), &guard.entry, true, Some(size))?;
        let recheck = self.verify_windows(true)?;
        if recheck.size != size {
            return Err(invalid_copy());
        }
        drop(recheck);
        drop(guard);
        Ok((size, bytes))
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
            self.prefix_windows_with_hook(limit, |path| {
                #[cfg(feature = "test-support")]
                if let Some(hook) = self.before_read {
                    return hook(path);
                }
                let _ = path;
                Ok(())
            })
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = limit;
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}

#[cfg(windows)]
fn map_copy_open_err(err: io::Error) -> io::Error {
    if err.raw_os_error().is_some() {
        return err;
    }
    match err.kind() {
        io::ErrorKind::PermissionDenied if err.get_ref().is_some() => invalid_copy(),
        io::ErrorKind::InvalidInput
        | io::ErrorKind::NotADirectory
        | io::ErrorKind::IsADirectory => invalid_copy(),
        _ => err,
    }
}

#[cfg(windows)]
fn resolve_bind_home(home: &Path) -> io::Result<PathBuf> {
    if home.as_os_str().is_empty() {
        return Err(invalid_copy());
    }
    let raw = home.as_os_str().as_encoded_bytes();
    let prefixed = raw.starts_with(br"\\")
        || raw.starts_with(b"//")
        || matches!(
            home.components().next(),
            Some(std::path::Component::Prefix(_))
        );
    let candidate = if !home.is_absolute() && !prefixed {
        if home
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
        {
            return Err(invalid_copy());
        }
        std::path::absolute(home).map_err(map_copy_open_err)?
    } else {
        home.to_path_buf()
    };
    normalize_ordinary_curdir(&candidate).map_err(|_| invalid_copy())
}

#[cfg(windows)]
fn bind_expected_parent_id(
    home: &Path,
    session_name: &str,
    path: &Path,
) -> io::Result<(crate::win_fs::StableFileId, PathBuf)> {
    if path.file_name().is_none()
        || path.components().any(|part| {
            matches!(
                part,
                std::path::Component::CurDir | std::path::Component::ParentDir
            )
        })
    {
        return Err(invalid_copy());
    }
    let map_missing_copy = |err: io::Error| {
        if err.kind() == io::ErrorKind::NotFound {
            invalid_copy()
        } else {
            map_copy_open_err(err)
        }
    };
    let norm_home = resolve_bind_home(home)?;
    let pinned_home = crate::win_fs::open_dir_walk_pinned_traverse_no_follow(&norm_home, false)
        .map_err(map_copy_open_err)?;
    let traverse_access = crate::win_fs::FILE_TRAVERSE
        | crate::win_fs::FILE_READ_ATTRIBUTES
        | crate::win_fs::SYNCHRONIZE;
    let attachments_dir = crate::win_fs::open_child_no_follow(
        pinned_home.dir(),
        std::ffi::OsStr::new("attachments"),
        traverse_access,
        crate::win_fs::SHARE_NO_DELETE,
        crate::win_fs::ChildDisposition::OpenExisting,
        crate::win_fs::ChildKind::Directory,
    )
    .map_err(map_missing_copy)?;
    let expected_dir = crate::win_fs::open_child_no_follow(
        &attachments_dir,
        std::ffi::OsStr::new(session_name),
        traverse_access,
        crate::win_fs::SHARE_NO_DELETE,
        crate::win_fs::ChildDisposition::OpenExisting,
        crate::win_fs::ChildKind::Directory,
    )
    .map_err(map_missing_copy)?;
    let expected_final = crate::win_fs::handle_final_path(&expected_dir)?;
    let session_ok = expected_final
        .file_name()
        .is_some_and(|n| crate::win_fs::path_eq_ci(Path::new(n), Path::new(session_name)));
    let attachments_ok = expected_final
        .parent()
        .and_then(Path::file_name)
        .is_some_and(|n| crate::win_fs::path_eq_ci(Path::new(n), Path::new("attachments")));
    if !session_ok || !attachments_ok {
        return Err(invalid_copy());
    }
    let expected_id = crate::win_fs::file_identity(&expected_dir)?
        .stable_id()
        .map_err(|_| invalid_copy())?;
    let (pinned_parent, _leaf) =
        crate::win_fs::open_parent_and_leaf_traverse_no_follow(path).map_err(map_missing_copy)?;
    let actual_id = crate::win_fs::file_identity(pinned_parent.dir())?
        .stable_id()
        .map_err(|_| invalid_copy())?;
    let actual_final = crate::win_fs::handle_final_path(pinned_parent.dir())?;
    if actual_id != expected_id || !crate::win_fs::path_eq_ci(&actual_final, &expected_final) {
        return Err(invalid_copy());
    }
    Ok((expected_id, expected_final))
}

#[cfg(windows)]
fn is_unnamed_data_stream(final_path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    final_path
        .file_name()
        .is_some_and(|name| !name.encode_wide().any(|unit| unit == u16::from(b':')))
}

fn invalid_copy() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "attachment is not this session's stored copy",
    )
}

fn open_attachment_inner(
    path: &Path,
    fleet_home: &Path,
    before_open: impl FnOnce() -> io::Result<()>,
) -> io::Result<fs::File> {
    let home = std::env::home_dir().ok_or_else(|| io::Error::other("user home unavailable"))?;
    let location = SourceLocation::resolve(path)?;
    source_policy(&location, fleet_home, &home, None, None)?;
    let admitted = location.into_admitted(true)?;
    if admitted.path() != path {
        return Err(io::Error::other("attachment changed before it was opened"));
    }
    before_open()?;
    admitted.open_regular()
}

/// Opens a canonical attachment source without following replacement links.
///
/// # Errors
/// Refuses unresolved paths, protected stores and non-regular files.
pub fn open_attachment(path: &Path, fleet_home: &Path) -> io::Result<fs::File> {
    open_attachment_inner(path, fleet_home, || Ok(()))
}

/// Opens a canonical path and checks the open file before a caller can read it.
///
/// # Errors
/// Returns an error for links, non-regular files and Linux kernel filesystems.
pub fn open_regular(path: &Path) -> io::Result<fs::File> {
    if !path.is_absolute() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        let expected = fs::symlink_metadata(path)?;
        if !expected.is_dir() && !expected.is_file() {
            return Err(protected());
        }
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
        if crate::win_fs::is_directory_spelling(path)? {
            let (_parent, entry) = crate::win_fs::open_entry_walk_pinned_no_follow(path, false)?;
            check_handle_identity(&entry, false)?;
            if crate::win_fs::file_identity(&entry)?.is_dir() {
                return Err(io::ErrorKind::IsADirectory.into());
            }
            return Err(io::ErrorKind::NotADirectory.into());
        }
        let file = crate::win_fs::open_file_walk_no_follow(
            path,
            crate::win_fs::FILE_GENERIC_READ,
            crate::win_fs::SHARE_ALL,
        )?;
        check_handle_identity(&file, true)?;
        let opened = file.metadata()?;
        if opened.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
        if !opened.is_file() {
            return Err(protected());
        }
        let final_path = crate::win_fs::handle_final_path(&file)?;
        if !is_unnamed_data_stream(&final_path) {
            return Err(protected());
        }
        if !crate::win_fs::path_eq_ci(&final_path, path) {
            return Err(io::Error::other("attachment changed before it was opened"));
        }
        Ok(file)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let expected = fs::symlink_metadata(path)?;
        if !expected.is_dir() && !expected.is_file() {
            return Err(protected());
        }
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
    fn file_refuses_swapped_parent() -> io::Result<()> {
        let base = tempfile::tempdir()?;
        let parent = tempfile::tempdir_in(base.path())?;
        let other = tempfile::tempdir()?;
        let path = parent.path().join("task");
        fs::write(&path, "first")?;
        fs::write(other.path().join("task"), "second")?;
        let real = checked_path(&path, other.path())?;
        drop(parent);
        std::os::unix::fs::symlink(other.path(), real.parent().unwrap())?;
        assert!(open_regular(&real).is_err());
        Ok(())
    }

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
        let root = dir.path().canonicalize()?;
        let file = root.join("sample");
        let sub = root.join("folder");
        fs::write(&file, b"sample")?;
        fs::create_dir(&sub)?;
        checked_path(&file, home.path())?;
        checked_reference(&file, home.path(), None)?;
        checked_path(&sub, home.path())?;
        checked_reference(&sub, home.path(), None)?;
        #[cfg(any(unix, windows))]
        open_attachment(&file, home.path())?;
        #[cfg(windows)]
        {
            let dir_loc = SourceLocation::resolve(&sub)?;
            assert!(dir_loc.handle.is_some() && dir_loc.verify_existing()? == sub);
            let junc = root.join("junc");
            crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
            let err = SourceLocation::resolve(&junc).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
            for candidate in [junc.as_path(), junc.join("").as_path()] {
                assert!(
                    checked_path(candidate, home.path())
                        .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
                );
                assert!(
                    checked_reference(candidate, home.path(), None)
                        .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
                );
            }
            fs::remove_dir(&junc)?;
            let pinned = SourceLocation::resolve(&file)?;
            fs::hard_link(&file, root.join("second-name"))?;
            let err = pinned.verify_existing().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        }
        #[cfg(not(windows))]
        fs::hard_link(&file, root.join("second-name"))?;
        #[cfg(any(unix, windows))]
        assert!(
            open_regular(&file).is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
        );
        assert!(
            checked_path(&file, home.path())
                .is_err_and(|error| error.kind() == io::ErrorKind::PermissionDenied)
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
        #[cfg(windows)]
        const ALT: &str = "FLEET_TEST_ATTACHMENT_ALT_HOME";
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
        if let Some(root) = std::env::var_os(CASE) {
            let root = PathBuf::from(root);
            let fleet = root.join("fleet");
            for name in files {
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
            #[cfg(windows)]
            if let Some(alt) = std::env::var_os(ALT) {
                let alt = PathBuf::from(alt);
                for name in [".gnupg/key", ".config/git/credentials"] {
                    let file = alt.join(name);
                    assert!(
                        checked_path(&file, &fleet)
                            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                        "alt {name}"
                    );
                    assert!(
                        checked_reference(&file, &fleet, None)
                            .is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied),
                        "alt {name}"
                    );
                }
                checked_path(&alt.join("ordinary"), &fleet)?;
            }
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        fs::create_dir(root.join("fleet"))?;
        for name in files.into_iter().chain(["xdg/ordinary"]) {
            let file = root.join(name);
            fs::create_dir_all(file.parent().unwrap())?;
            fs::write(file, b"fixture")?;
        }
        let run_child = |home_env: &Path,
                         profile: &Path,
                         alt_env: Option<&Path>|
         -> io::Result<()> {
            let mut cmd = std::process::Command::new(std::env::current_exe()?);
            cmd.args([
                "--exact",
                "attachment::paths::tests::credential_stores_are_not_attachment_or_reference_sources",
            ])
            .env(CASE, &root)
            .env("HOME", home_env)
            .env("USERPROFILE", profile)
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
            if let Some(alt) = alt_env {
                cmd.env(ALT, alt);
            } else {
                cmd.env_remove(ALT);
            }
            #[cfg(not(windows))]
            let _ = alt_env;
            assert!(cmd.status()?.success());
            Ok(())
        };
        run_child(&root, &root, None)?;
        #[cfg(windows)]
        {
            let alt_dir = tempfile::tempdir()?;
            let alt = alt_dir.path().canonicalize()?;
            for name in [".gnupg/key", ".config/git/credentials", "ordinary"] {
                let file = alt.join(name);
                fs::create_dir_all(file.parent().unwrap())?;
                fs::write(file, b"fixture")?;
            }
            let sv = crate::win_fs::strip_verbatim;
            let plain_root = PathBuf::from(sv(&root.to_string_lossy()).to_ascii_uppercase());
            let plain_alt = sv(&alt.to_string_lossy());
            let mixed_alt = PathBuf::from(plain_alt.to_ascii_lowercase());
            run_child(&alt, &root, Some(&alt))?;
            run_child(&mixed_alt, &plain_root, Some(&alt))?;
            run_child(&mixed_alt, &plain_root, Some(Path::new(&plain_alt)))?;
            run_child(Path::new("relative-home"), &root, None)?;
        }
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

    #[cfg(windows)]
    #[test]
    fn windows_open_regular_accepts_files_and_refuses_dirs_and_junctions() -> io::Result<()> {
        use std::io::Read as _;
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let file = sub.join("note.txt");
        fs::write(&file, b"hello world")?;
        let plain = PathBuf::from(crate::win_fs::strip_verbatim(&file.to_string_lossy()));
        for candidate in [&file, &plain] {
            let mut content = Vec::new();
            open_regular(candidate)?.read_to_end(&mut content)?;
            assert_eq!(content, b"hello world");
        }
        assert_eq!(
            open_regular(Path::new("rel.txt")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            open_regular(&root.join("missing.txt")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            open_regular(&sub).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let junc = root.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
        for bad in [junc.as_path(), junc.join("note.txt").as_path()] {
            assert_eq!(
                open_regular(bad).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::remove_dir(&junc)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_bind_size_and_prefix_keep_cursor() -> io::Result<()> {
        use std::io::Seek as _;
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;
        let file_path = session_dir.join("payload.bin");
        fs::write(&file_path, b"0123456789abcdef")?;
        let mut handle = fs::File::open(&file_path)?;
        assert_eq!(handle.seek(io::SeekFrom::Start(4))?, 4);
        let shared = Arc::new(handle);
        let sv = crate::win_fs::strip_verbatim;
        let plain = PathBuf::from(sv(&file_path.to_string_lossy()));
        let mixed = PathBuf::from(sv(&session_dir.to_string_lossy()).to_ascii_uppercase())
            .join("PAYLOAD.BIN");
        for candidate in [&file_path, &plain, &mixed] {
            let copy = PreparedAttachment::bind(&home, session, candidate, Arc::clone(&shared))?;
            assert!(copy.matches(session, candidate));
            assert_eq!(copy.verified_size()?, 16);
            assert_eq!(copy.prefix(6)?, (16, b"012345".to_vec()));
            assert_eq!(copy.prefix(32)?, (16, b"0123456789abcdef".to_vec()));
            assert_eq!(copy.prefix(0)?, (16, Vec::new()));
        }
        let copy = PreparedAttachment::bind(&home, session, &file_path, Arc::clone(&shared))?;
        std::thread::scope(|scope| {
            let tasks: Vec<_> = (0..4)
                .map(|_| {
                    let c = copy.clone();
                    scope.spawn(move || c.prefix(6))
                })
                .collect();
            for task in tasks {
                assert_eq!(task.join().unwrap().unwrap(), (16, b"012345".to_vec()));
            }
        });
        assert_eq!(shared.as_ref().stream_position()?, 4);
        let empty_path = session_dir.join("empty.bin");
        fs::write(&empty_path, b"")?;
        let empty =
            PreparedAttachment::bind(&home, session, &empty_path, fs::File::open(&empty_path)?)?;
        assert_eq!(
            (empty.verified_size()?, empty.prefix(8)?),
            (0, (0, Vec::new()))
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_refuses_escape_swap_and_junctions() -> io::Result<()> {
        let denied = |res: io::Result<PreparedAttachment>| {
            assert_eq!(res.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        };
        let (home_dir, other_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, other) = (
            home_dir.path().canonicalize()?,
            other_dir.path().canonicalize()?,
        );
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;
        let (stored, outside) = (session_dir.join("a.txt"), other.join("outside.txt"));
        fs::write(&stored, b"alpha")?;
        fs::write(&outside, b"omega")?;
        let plain_sdir = PathBuf::from(crate::win_fs::strip_verbatim(
            &session_dir.to_string_lossy(),
        ));
        let dotdot = plain_sdir
            .join("..")
            .join(session.to_string())
            .join("a.txt");
        denied(PreparedAttachment::bind(
            &home,
            session,
            Path::new("a.txt"),
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &dotdot,
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &outside,
            fs::File::open(&outside)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            crate::SessionId::new(),
            &stored,
            fs::File::open(&stored)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &stored,
            fs::File::open(&outside)?,
        ));
        denied(PreparedAttachment::bind(
            &home,
            session,
            &session_dir,
            crate::win_fs::open_dir_walk_no_follow(&session_dir)?,
        ));
        let copy = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&stored)?)?;
        let link = session_dir.join("hardlink.txt");
        fs::hard_link(&stored, &link)?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::remove_file(&link)?;
        assert_eq!(copy.verified_size()?, 5);
        fs::rename(&stored, session_dir.join("moved.txt"))?;
        fs::write(&stored, b"replaced")?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            copy.prefix(4).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let junc_session = crate::SessionId::new();
        let junc_dir = home.join("attachments").join(junc_session.to_string());
        crate::win_fs::tests::create_ntfs_junction(&junc_dir, &other)?;
        denied(PreparedAttachment::bind(
            &home,
            junc_session,
            &junc_dir.join("outside.txt"),
            fs::File::open(&outside)?,
        ));
        fs::remove_dir(&junc_dir)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_is_loop_and_missing_location_handle_valid_and_junction_parents() -> io::Result<()> {
        assert!(is_loop(&io::Error::from_raw_os_error(1921)));
        assert!(!is_loop(&io::Error::from_raw_os_error(2)));
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let existing_file = sub.join("exists.txt");
        fs::write(&existing_file, b"ok")?;
        assert_eq!(
            missing_location(&sub.join("absent.txt"), false)?,
            (sub.clone(), sub.join("absent.txt"))
        );
        assert_eq!(
            missing_location(&sub.join("deep").join("leaf"), false)?,
            (sub.clone(), sub.join("deep").join("leaf"))
        );
        assert_eq!(
            missing_location(&existing_file.join("child"), false)?,
            (existing_file.clone(), existing_file.join("child"))
        );
        let plain_sub = PathBuf::from(crate::win_fs::strip_verbatim(&sub.to_string_lossy()));
        let raw_dotdot = PathBuf::from(format!(r"{}\..\absent.txt", sub.display()));
        let junc = root.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &sub)?;
        for (bad, loop_flag) in [
            (existing_file.as_path(), false),
            (plain_sub.join("..").join("absent.txt").as_path(), false),
            (raw_dotdot.as_path(), false),
            (junc.as_path(), false),
            (junc.join("absent.txt").as_path(), false),
            (junc.join("absent.txt").as_path(), true),
        ] {
            assert_eq!(
                missing_location(bad, loop_flag).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::remove_dir(&junc)?;
        let home = tempfile::tempdir()?;
        assert_eq!(
            checked_reference(&sub.join("absent.txt"), home.path(), None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            check_in_home(
                &root.join(".SSH").join("id_rsa"),
                &home.path().canonicalize()?,
                &root,
                None
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[test]
    fn bind_refuses_relative_path_before_checking_missing_home() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("sample.txt");
        fs::write(&file, b"x")?;
        let missing_home = dir.path().join("absent-home");
        let err = PreparedAttachment::bind(
            &missing_home,
            crate::SessionId::new(),
            Path::new("relative.txt"),
            fs::File::open(&file)?,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_attachment_refuses_swapped_parent_and_ads_stream() -> io::Result<()> {
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let session = crate::SessionId::new();
        let session_dir = home.join("attachments").join(session.to_string());
        fs::create_dir_all(&session_dir)?;

        let stored = session_dir.join("copy.txt");
        fs::write(&stored, b"main")?;
        let ads_path = PathBuf::from(format!("{}:extra", stored.display()));
        fs::write(&ads_path, b"alternate")?;

        let ads_err = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&ads_path)?)
            .unwrap_err();
        assert_eq!(ads_err.kind(), io::ErrorKind::PermissionDenied);
        assert!(matches!(
            open_regular(&ads_path).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));

        let copy = PreparedAttachment::bind(&home, session, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.prefix(16)?, (4, b"main".to_vec()));

        let parked = home.join("attachments").join("parked-copy.txt");
        let moved_dir = home.join("attachments").join(format!("{session}-old"));
        fs::rename(&stored, &parked)?;
        fs::rename(&session_dir, &moved_dir)?;
        fs::create_dir(&session_dir)?;
        fs::rename(&parked, &stored)?;
        let parent_err = copy.verified_size().unwrap_err();
        assert_eq!(parent_err.kind(), io::ErrorKind::PermissionDenied);
        let prefix_err = copy.prefix(4).unwrap_err();
        assert_eq!(prefix_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_missing_location_normalizes_ordinary_curdir_only() -> io::Result<()> {
        let (dir, home) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (root, h) = (dir.path().canonicalize()?, home.path().canonicalize()?);
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let sv = crate::win_fs::strip_verbatim;
        let cur = PathBuf::from(format!(r"{}\.\absent.txt", sv(&sub.to_string_lossy())));
        assert_eq!(
            missing_location(&cur, false)?,
            (sub.clone(), sub.join("absent.txt"))
        );
        assert_eq!(
            checked_reference(&cur, &h, None).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let prot = PathBuf::from(format!(r"{}\.ssh\.\id", sv(&root.to_string_lossy())));
        let denied = io::ErrorKind::PermissionDenied;
        assert_eq!(
            check_in_home(&prot, &h, &root, None).unwrap_err().kind(),
            denied
        );
        let verb = PathBuf::from(format!(r"{}\.\absent.txt", sub.display()));
        assert_eq!(missing_location(&verb, false).unwrap_err().kind(), denied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_allows_distinct_case_sensitive_sibling() -> io::Result<()> {
        let (dir, ci_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let home = dir.path().canonicalize()?;
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (fleet, lo, hi) = (home.join("fleet"), home.join(".ssh"), home.join(".SSH"));
        for d in [&fleet, &lo, &hi] {
            fs::create_dir(d)?;
        }
        let (secret, public) = (lo.join("id_ed25519"), hi.join("note.txt"));
        fs::write(&secret, b"secret")?;
        fs::write(&public, b"public")?;
        let denied = io::ErrorKind::PermissionDenied;
        let lower_home = PathBuf::from(
            crate::win_fs::strip_verbatim(&home.to_string_lossy()).to_ascii_lowercase(),
        );
        for candidate_home in [&home, &lower_home] {
            assert_eq!(
                check_in_home(&secret, &fleet, candidate_home, None)
                    .unwrap_err()
                    .kind(),
                denied
            );
            assert_eq!(
                check_in_home(&public, &fleet, candidate_home, None)?,
                public
            );
        }
        let ci_home = ci_dir.path().canonicalize()?;
        let ci_fleet = ci_home.join("fleet");
        fs::create_dir(&ci_fleet)?;
        fs::create_dir(ci_home.join(".ssh"))?;
        fs::write(ci_home.join(".ssh").join("id"), b"secret")?;
        let ci_cand = ci_home.join(".SSH").join("id");
        assert_eq!(
            check_in_home(&ci_cand, &ci_fleet, &ci_home, None)
                .unwrap_err()
                .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_junction_allows_distinct_case_sensitive_sibling() -> io::Result<()> {
        let mk_junc = crate::win_fs::tests::create_ntfs_junction;
        let assert_denied = |p: &Path, f: &Path, h: &Path| {
            assert_eq!(
                check_in_home(p, f, h, None).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        };
        let (dir, target_dir, anc_dir, ci_dir) = (
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        );
        let (home, target) = (
            dir.path().canonicalize()?,
            target_dir.path().canonicalize()?,
        );
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (fleet, hi_ssh, hi_gnupg, hi_aws) = (
            home.join("fleet"),
            home.join(".SSH"),
            home.join(".GNUPG"),
            home.join(".AWS"),
        );
        for d in [&fleet, &hi_ssh, &hi_gnupg, &hi_aws] {
            fs::create_dir(d)?;
        }
        let absent_target = target_dir.path().join("absent");
        fs::create_dir(&absent_target)?;
        mk_junc(&home.join(".ssh"), &target)?;
        mk_junc(&home.join(".gnupg"), &hi_gnupg)?;

        let (public, secret, direct, alias_secret, dangling_sib) = (
            hi_ssh.join("note.txt"),
            home.join(".ssh").join("id_ed25519"),
            target.join("id_ed25519"),
            hi_gnupg.join("sec.key"),
            hi_aws.join("config"),
        );
        for p in [&public, &direct, &alias_secret, &dangling_sib] {
            fs::write(p, b"data")?;
        }
        let lower_home = PathBuf::from(
            crate::win_fs::strip_verbatim(&home.to_string_lossy()).to_ascii_lowercase(),
        );
        for candidate_home in [&home, &lower_home] {
            assert_eq!(
                check_in_home(&public, &fleet, candidate_home, None)?,
                public
            );
            for refused in [&secret, &direct, &alias_secret] {
                assert_denied(refused, &fleet, candidate_home);
            }
        }
        mk_junc(&home.join(".aws"), &absent_target)?;
        fs::remove_dir(&absent_target)?;
        for candidate_home in [&home, &lower_home] {
            assert_denied(&dangling_sib, &fleet, candidate_home);
            assert_denied(&public, &fleet, candidate_home);
        }
        let anc_home = anc_dir.path().canonicalize()?;
        crate::win_fs::tests::enable_case_sensitive_dir(&anc_home)?;
        let (anc_fleet, anc_sib) = (anc_home.join("fleet"), anc_home.join(".SSH"));
        for d in [&anc_fleet, &anc_sib] {
            fs::create_dir(d)?;
        }
        mk_junc(&anc_home.join(".ssh"), &anc_home)?;
        let anc_file = anc_sib.join("note.txt");
        fs::write(&anc_file, b"data")?;
        assert!(!distinct_case_sensitive_entries(
            &anc_sib,
            &anc_home.join(".ssh")
        ));
        assert_denied(&anc_file, &anc_fleet, &anc_home);
        let ci_home = ci_dir.path().canonicalize()?;
        let ci_fleet = ci_home.join("fleet");
        fs::create_dir(&ci_fleet)?;
        mk_junc(&ci_home.join(".ssh"), &target)?;
        assert_denied(
            &ci_home.join(".SSH").join("id_ed25519"),
            &ci_fleet,
            &ci_home,
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_rejects_later_dangling_junction_and_inconclusive_check()
    -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let (dir, tgt) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, real_tgt) = (dir.path().canonicalize()?, tgt.path().canonicalize()?);
        crate::win_fs::tests::enable_case_sensitive_dir(&home)?;
        let (upper, lower) = (home.join("Sub"), home.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        let gone = real_tgt.join("gone");
        fs::create_dir(&gone)?;
        let dangling_root = upper.join("Dangling");
        crate::win_fs::tests::create_ntfs_junction(&dangling_root, &gone)?;
        fs::remove_dir(&gone)?;
        let valid_root = upper.join("Valid");
        crate::win_fs::tests::create_ntfs_junction(&valid_root, &real_tgt)?;
        let (sib_dang, sib_valid, sib_absent) = (
            lower.join("Dangling"),
            lower.join("Valid"),
            lower.join("Absent"),
        );
        for d in [&sib_dang, &sib_valid, &sib_absent] {
            fs::create_dir(d)?;
        }
        let (f_dang, f_valid, f_absent, f_tgt) = (
            sib_dang.join("ok.txt"),
            sib_valid.join("ok.txt"),
            sib_absent.join("ok.txt"),
            real_tgt.join("secret.txt"),
        );
        for f in [&f_dang, &f_valid, &f_absent, &f_tgt] {
            fs::write(f, b"ok")?;
        }
        let denied = io::ErrorKind::PermissionDenied;
        assert_eq!(
            check_against(
                &f_dang,
                &f_dang.canonicalize()?,
                None,
                [dangling_root.clone()].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        let f_dang_nested = sib_dang.join("nested").join("ok.txt");
        fs::create_dir(sib_dang.join("nested"))?;
        fs::write(&f_dang_nested, b"ok")?;
        assert_eq!(
            check_against(
                &f_dang_nested,
                &f_dang_nested.canonicalize()?,
                None,
                [dangling_root.join("nested")].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        assert!(resolve_plainly_absent_root(&dangling_root).is_none());
        assert!(resolve_plainly_absent_root(&dangling_root.join("nested")).is_none());
        assert!(resolve_plainly_absent_root(&upper.join("Absent")).is_some());
        check_against(
            &f_valid,
            &f_valid.canonicalize()?,
            None,
            [valid_root.clone()].into_iter(),
        )?;
        assert_eq!(
            check_against(
                &f_tgt,
                &f_tgt.canonicalize()?,
                None,
                [valid_root].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        check_against(
            &f_absent,
            &f_absent.canonicalize()?,
            None,
            [upper.join("Absent")].into_iter(),
        )?;
        let _del_lock = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&upper)?;
        let (_, cf) = crate::win_fs::open_entry_walk_pinned_no_follow(&lower, false)?;
        let (_, rf) = crate::win_fs::open_entry_walk_pinned_no_follow(&upper, false)?;
        assert!(crate::win_fs::is_proven_outside_dir_handle(&cf, &rf).is_err());
        assert_eq!(
            check_against(
                &f_absent,
                &f_absent.canonicalize()?,
                None,
                [upper].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_admission_refuses_intermediate_junction_and_same_path_swap() -> io::Result<()>
    {
        let (dir, out, fleet_dir) = (
            tempfile::tempdir()?,
            tempfile::tempdir()?,
            tempfile::tempdir()?,
        );
        let (root, target, fleet) = (
            dir.path().canonicalize()?,
            out.path().canonicalize()?,
            fleet_dir.path().canonicalize()?,
        );
        fs::write(target.join("note.txt"), b"hello")?;
        let link = root.join("link");
        crate::win_fs::tests::create_ntfs_junction(&link, &target)?;
        assert_eq!(
            SourceLocation::resolve(&link.join("note.txt"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let file = root.join("swap.txt");
        fs::write(&file, b"original")?;
        let sid = crate::SessionId::new();
        let admitted_att = SourceLocation::resolve(&file)?.admit_attachment(&fleet, sid)?;
        let admitted_ref = SourceLocation::resolve(&file)?
            .admit_reference(&fleet, None)?
            .expect("existing reference");
        let aside = root.join("swap-aside.txt");
        fs::rename(&file, &aside)?;
        fs::write(&file, b"replaced")?;
        assert_eq!(fs::read(&file)?, b"replaced");
        let att_err = admitted_att.open_regular().unwrap_err();
        let ref_err = admitted_ref.open_regular().unwrap_err();
        assert_eq!(att_err.kind(), io::ErrorKind::Other);
        assert_eq!(ref_err.kind(), io::ErrorKind::Other);
        assert!(att_err.to_string().contains("changed before it was opened"));
        assert!(ref_err.to_string().contains("changed before it was opened"));
        let aside2 = root.join("swap-aside-2.txt");
        let mut replaced = false;
        let swapped = open_attachment_inner(&file, &fleet, || {
            fs::rename(&file, &aside2)?;
            fs::write(&file, b"swapped2")?;
            assert_eq!(fs::read(&file)?, b"swapped2");
            replaced = true;
            Ok(())
        });
        assert!(replaced);
        let swap_err = swapped.unwrap_err();
        assert_eq!(swap_err.kind(), io::ErrorKind::Other);
        assert!(
            swap_err
                .to_string()
                .contains("changed before it was opened")
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepared_prefix_rejects_case_rename_and_in_interval_mutation() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let parked = sdir.join("parked.txt");
        let (size, bytes) = copy.prefix_windows_with_hook(5, |p| {
            assert_eq!(fs::rename(p, &parked).unwrap_err().raw_os_error(), Some(32));
            Ok(())
        })?;
        assert_eq!((size, bytes), (5, b"hello".to_vec()));
        let parked_dir = home.join("attachments").join("parked-dir");
        let (size, bytes) = copy.prefix_windows_with_hook(5, |_| {
            assert_eq!(
                fs::rename(&sdir, &parked_dir).unwrap_err().raw_os_error(),
                Some(32)
            );
            Ok(())
        })?;
        assert_eq!((size, bytes), (5, b"hello".to_vec()));
        let extra = sdir.join("extra.txt");
        let link_err = copy
            .prefix_windows_with_hook(5, |p| fs::hard_link(p, &extra))
            .unwrap_err();
        assert_eq!(link_err.kind(), io::ErrorKind::PermissionDenied);
        fs::remove_file(&extra)?;
        let grow_err = copy
            .prefix_windows_with_hook(5, |p| fs::write(p, b"hello!"))
            .unwrap_err();
        assert_eq!(grow_err.kind(), io::ErrorKind::PermissionDenied);
        fs::write(&stored, b"hello")?;
        let upper = sdir.join("NOTE.txt");
        fs::rename(&stored, &upper)?;
        assert_eq!(
            copy.verified_size().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            copy.prefix(5).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_location_rejects_unc_device_and_remote_drives_before_open() -> io::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let local = dir.path().join("ok.txt");
        fs::write(&local, b"ok")?;
        reject_unc_or_device(&local)?;
        let canon = local.canonicalize()?;
        reject_unc_or_device(&canon)?;

        let non_local = (b'D'..=b'Z')
            .rev()
            .find(|&d| crate::win_fs::ensure_local_drive_letter(d).is_err())
            .unwrap() as char;
        let remote_disk = format!(r"{non_local}:\file.txt");
        let remote_verbatim = format!(r"\\?\{non_local}:\file.txt");
        for bad in [
            r"\\192.0.2.1\share\file.txt",
            r"\\?\UNC\192.0.2.1\share\file.txt",
            "//192.0.2.1/share/file.txt",
            r"\/192.0.2.1/share/file.txt",
            r"/\192.0.2.1\share\file.txt",
            r"\\.\pipe\fleet-test",
            "//./pipe/fleet-test",
            r"\\?\GLOBALROOT\Device\HarddiskVolume1\a",
            "//?/C:/a",
            remote_disk.as_str(),
            remote_verbatim.as_str(),
        ] {
            let p = Path::new(bad);
            assert_eq!(
                reject_unc_or_device(p).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{bad}"
            );
            assert_eq!(
                SourceLocation::resolve(p).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "{bad}"
            );
        }
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_appdata_credential_roots_are_refused() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let protected_rel = [
            r"AppData\Roaming\Microsoft\Credentials\cred.bin",
            r"AppData\Roaming\Microsoft\Protect\key.bin",
            r"AppData\Roaming\GitHub CLI\hosts.yml",
            r"AppData\Roaming\gcloud\credentials.db",
            r"AppData\Local\Microsoft\Credentials\local.bin",
            r"AppData\Local\agy\token.json",
        ];
        for rel in protected_rel {
            let p = home.join(rel);
            fs::create_dir_all(p.parent().unwrap())?;
            fs::write(&p, b"secret")?;
            assert_eq!(
                check_in_home(&p, &fleet, &home, None).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied,
                "expected refusal for {rel}"
            );
        }
        let ok = home.join(r"AppData\Roaming\Ordinary\note.txt");
        fs::create_dir_all(ok.parent().unwrap())?;
        fs::write(&ok, b"ok")?;
        assert_eq!(check_in_home(&ok, &fleet, &home, None)?, ok);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_file_rejects_ads_and_hardlink_identity() -> io::Result<()> {
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, outside) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let npmrc = home.join(".npmrc");
        fs::write(&npmrc, b"//registry/:_authToken=x")?;
        let ads = PathBuf::from(format!("{}:secret", npmrc.display()));
        fs::write(&ads, b"ads")?;
        assert!(matches!(
            SourceLocation::resolve(&ads).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        assert!(matches!(
            check_in_home(&ads, &fleet, &home, None).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        assert!(matches!(
            open_regular(&ads).unwrap_err().kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
        ));
        let alias = outside.join("alias.txt");
        fs::hard_link(&npmrc, &alias)?;
        let alias_real = alias.canonicalize()?;
        assert_eq!(
            check_against(&alias, &alias_real, None, [npmrc].into_iter())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_verbatim_forward_slash_is_refused() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let file = sub.join("note.txt");
        fs::write(&file, b"hello")?;
        let canon = file.canonicalize()?;
        let bad_leaf = PathBuf::from(format!("{}/note.txt", sub.display()));
        let bad_root = PathBuf::from(canon.to_string_lossy().replacen(r":\", ":/", 1));
        assert!(!crate::win_fs::path_eq_ci(&bad_leaf, &canon));
        assert!(!crate::win_fs::path_eq_ci(&bad_root, &canon));
        assert_eq!(
            open_regular(&bad_leaf).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            open_regular(&bad_root).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            SourceLocation::resolve(&bad_leaf).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_refuses_reparse_data_root() -> io::Result<()> {
        let (real_dir, link_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (real_home, link_root) = (
            real_dir.path().canonicalize()?,
            link_dir.path().canonicalize()?,
        );
        let sid = crate::SessionId::new();
        let sdir = real_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;
        let direct_junc = link_root.join("home_link");
        crate::win_fs::tests::create_ntfs_junction(&direct_junc, &real_home)?;
        assert_eq!(
            PreparedAttachment::bind(&direct_junc, sid, &stored, fs::File::open(&stored)?)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let nested_home = real_home.join("nested");
        let nested_sdir = nested_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&nested_sdir)?;
        let nested_file = nested_sdir.join("note.txt");
        fs::write(&nested_file, b"hello")?;
        let below_junc = direct_junc.join("nested");
        assert_eq!(
            PreparedAttachment::bind(
                &below_junc,
                sid,
                &nested_file,
                fs::File::open(&nested_file)?
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_directory_and_sharing_errors_keep_contract_kinds() -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, target) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let sub = home.join("sub");
        fs::create_dir(&sub)?;
        let trailing_dir = PathBuf::from(format!(r"{}\", sub.display()));
        assert_eq!(
            open_regular(&trailing_dir).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let plain_root = PathBuf::from(format!(
            "{}\\",
            crate::win_fs::strip_verbatim(&home.to_string_lossy())
                .get(..2)
                .unwrap()
        ));
        let verb_root = PathBuf::from(format!(r"\\?\{}", plain_root.display()));
        assert_eq!(
            open_regular(&plain_root).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert_eq!(
            open_regular(&verb_root).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        let junc = home.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target)?;
        let trailing_junc = PathBuf::from(format!(r"{}\", junc.display()));
        assert_eq!(
            open_regular(&trailing_junc).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let file = sub.join("note.txt");
        fs::write(&file, b"hello")?;
        let trailing_file = PathBuf::from(format!(r"{}\", file.display()));
        assert_eq!(
            open_regular(&trailing_file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            open_source_no_follow(&trailing_file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        let sid = crate::SessionId::new();
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        assert_eq!(
            SourceLocation::resolve(&trailing_file)?
                .admit_attachment(&fleet, sid)
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            SourceLocation::resolve(&plain_root)?
                .admit_attachment(&fleet, sid)?
                .open_regular()
                .unwrap_err()
                .kind(),
            io::ErrorKind::IsADirectory
        );
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("held.txt");
        fs::write(&stored, b"hello")?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let _del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let vs_err = copy.verified_size().unwrap_err();
        assert_eq!(vs_err.raw_os_error(), Some(32), "{vs_err:?}");
        assert_ne!(vs_err.kind(), io::ErrorKind::PermissionDenied);
        let _dir_del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .custom_flags(0x0200_0000)
            .open(&sdir)?;
        let bind_err =
            PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?).unwrap_err();
        assert_eq!(bind_err.raw_os_error(), Some(32), "{bind_err:?}");
        assert_ne!(bind_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_accepts_ordinary_relative_home_and_refuses_traversal() -> io::Result<()> {
        let dir = tempfile::tempdir_in(".")?;
        let name = dir.path().file_name().expect("temp dir name");
        let rel_home = PathBuf::from(name);
        let dot_rel_home = Path::new(".").join(name);
        let abs_home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = abs_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;

        let copy = PreparedAttachment::bind(&rel_home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.verified_size()?, 5);
        drop(copy);

        let dot_copy =
            PreparedAttachment::bind(&dot_rel_home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(dot_copy.verified_size()?, 5);
        drop(dot_copy);

        let trav_home = rel_home.join("..").join(name);
        let trav_err = PreparedAttachment::bind(&trav_home, sid, &stored, fs::File::open(&stored)?)
            .unwrap_err();
        assert_eq!(trav_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(trav_err.raw_os_error(), None);

        let empty_err =
            PreparedAttachment::bind(Path::new(""), sid, &stored, fs::File::open(&stored)?)
                .unwrap_err();
        assert_eq!(empty_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(empty_err.raw_os_error(), None);

        let target_dir = tempfile::tempdir()?;
        let target_home = target_dir.path().canonicalize()?;
        let target_sdir = target_home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&target_sdir)?;
        let target_stored = target_sdir.join("note.txt");
        fs::write(&target_stored, b"hello")?;
        let junc = dir.path().join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target_home)?;
        let junc_err = PreparedAttachment::bind(
            &rel_home.join("junc"),
            sid,
            &target_stored,
            fs::File::open(&target_stored)?,
        )
        .unwrap_err();
        assert_eq!(junc_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(junc_err.raw_os_error(), None);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_and_verified_size_keep_native_access_denied() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                let _ = std::process::Command::new("icacls")
                    .arg(&self.0)
                    .args(["/remove:d", "*S-1-1-0"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .status();
            }
        }

        let raw_denied = map_copy_open_err(io::Error::from_raw_os_error(5));
        assert_eq!(raw_denied.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(raw_denied.raw_os_error(), Some(5), "{raw_denied:?}");

        let (dir, link_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, link_root) = (dir.path().canonicalize()?, link_dir.path().canonicalize()?);
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("locked.txt");
        fs::write(&stored, b"hello")?;

        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        let second = fs::File::open(&stored)?;

        let acl_guard = AclGuard(stored.clone());
        let status = std::process::Command::new("icacls")
            .arg(&stored)
            .args(["/deny", "*S-1-1-0:(R,RA)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");

        let vs_err = copy.verified_size().unwrap_err();
        assert_eq!(vs_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(vs_err.raw_os_error(), Some(5), "{vs_err:?}");

        let bind_err = PreparedAttachment::bind(&home, sid, &stored, second).unwrap_err();
        assert_eq!(bind_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(bind_err.raw_os_error(), Some(5), "{bind_err:?}");
        drop(copy);
        drop(acl_guard);

        let junc_home = link_root.join("home_link");
        crate::win_fs::tests::create_ntfs_junction(&junc_home, &home)?;
        let fresh = sdir.join("fresh.txt");
        fs::write(&fresh, b"hello")?;
        let junc_err =
            PreparedAttachment::bind(&junc_home, sid, &fresh, fs::File::open(&fresh)?).unwrap_err();
        assert_eq!(junc_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(junc_err.raw_os_error(), None);
        assert_eq!(
            junc_err.to_string(),
            "attachment is not this session's stored copy"
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_policy_reuses_handle_for_regular_file_roots() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let prot1 = root.join("prot1.txt");
        let prot2 = root.join("prot2.txt");
        let cand = root.join("cand.txt");
        fs::write(&prot1, b"one")?;
        fs::write(&prot2, b"two")?;
        fs::write(&cand, b"cand")?;

        let loc = SourceLocation::resolve(&cand)?;
        fs::remove_file(&cand)?;
        check_against_inner(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [prot1.clone(), prot2.clone()].into_iter(),
        )?;

        let alias = root.join("alias.txt");
        fs::hard_link(&prot2, &alias)?;
        let alias_loc = SourceLocation::resolve(&alias)?;
        let err = check_against_inner(
            alias_loc.original,
            &alias_loc.real,
            None,
            alias_loc.handle.as_ref(),
            [prot1, prot2].into_iter(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_source_policy_fails_closed_on_unavailable_roots() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf, PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                for p in [&self.0, &self.1] {
                    let _ = std::process::Command::new("icacls")
                        .arg(p)
                        .args(["/remove:d", "*S-1-1-0"])
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .creation_flags(CREATE_NO_WINDOW)
                        .status();
                }
            }
        }

        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let cand = root.join("local.txt");
        fs::write(&cand, b"ok")?;
        let loc = SourceLocation::resolve(&cand)?;
        let missing_cand = root.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());

        let redirected_roots = [
            PathBuf::from(r"\\192.0.2.1\profiles\alice\AppData\Roaming\Microsoft\Credentials"),
            PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\Microsoft\Protect"),
            PathBuf::from(r"\\?\UNC\fileserver.example\profiles\alice\AppData\Roaming\gcloud"),
            PathBuf::from(r"\\.\UNC\fileserver.example\profiles\alice\AppData\Local\agy"),
            PathBuf::from(r"Z:\AppData\Roaming\Microsoft\Protect"),
            PathBuf::from(r"C:\Users\alice\AppData\Roaming\Microsoft\Credentials"),
        ];
        let fail_net = |_p: &Path| Err(io::Error::from_raw_os_error(1231));
        let fail_denied = |_p: &Path| Err(io::Error::from_raw_os_error(5));

        for protected_root in redirected_roots {
            let net_err = check_against_with(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_net,
            )
            .unwrap_err();
            assert_eq!(net_err.kind(), io::ErrorKind::NetworkUnreachable);
            assert_eq!(net_err.raw_os_error(), Some(1231), "{protected_root:?}");

            let missing_err = check_against_with(
                missing_loc.original,
                &missing_loc.real,
                missing_base,
                missing_loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_net,
            )
            .unwrap_err();
            assert_eq!(missing_err.kind(), io::ErrorKind::NetworkUnreachable);
            assert_eq!(missing_err.raw_os_error(), Some(1231), "{protected_root:?}");

            let denied_err = check_against_with(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [protected_root.clone()].into_iter(),
                &fail_denied,
            )
            .unwrap_err();
            assert_eq!(denied_err.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(denied_err.raw_os_error(), Some(5), "{protected_root:?}");
        }

        // Real OS ACL denial on a local root fails closed through check_against_inner.
        let locked_dir = root.join("locked_root");
        let locked_child = locked_dir.join("cred");
        fs::create_dir(&locked_dir)?;
        fs::write(&locked_child, b"secret")?;
        let acl_guard = AclGuard(locked_dir.clone(), locked_child.clone());
        let status = std::process::Command::new("icacls")
            .arg(&locked_dir)
            .args(["/deny", "*S-1-1-0:(OI)(CI)(F)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");
        let real_err = check_against_inner(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [locked_child].into_iter(),
        )
        .unwrap_err();
        assert_eq!(real_err.kind(), io::ErrorKind::PermissionDenied);
        drop(acl_guard);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_fail_closed_net_errors_ancestors_and_admit_code_five() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct AclGuard(PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                let _ = std::process::Command::new("icacls")
                    .arg(&self.0)
                    .args(["/remove:d", "*S-1-1-0"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .creation_flags(CREATE_NO_WINDOW)
                    .status();
            }
        }

        // Row 1: ERROR_BAD_NETPATH (53) and ERROR_BAD_NET_NAME (67) are not absent and fail closed.
        for code in [53, 67] {
            let err = io::Error::from_raw_os_error(code);
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
            assert!(!absent(&err), "code {code} must not be treated as absent");
        }

        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let sub = root.join("sub");
        fs::create_dir(&sub)?;
        let cand = sub.join("note.txt");
        fs::write(&cand, b"hello")?;
        let loc = SourceLocation::resolve(&cand)?;
        let missing_cand = sub.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());

        let unc_root = PathBuf::from(r"\\fileserver.example\profiles\alice\AppData\Roaming\gcloud");
        for code in [53, 67] {
            let ops = PolicyOps {
                env_var: &|_| None,
                canonicalize: &|_| Err(io::Error::from_raw_os_error(code)),
                plainly_absent: &|p| Some(p.to_path_buf()),
                ..PolicyOps::system()
            };
            let err = check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [unc_root.clone()].into_iter(),
                &ops,
            )
            .unwrap_err();
            assert_eq!(err.raw_os_error(), Some(code));
        }

        // Row 2: NotFound without plainly_absent fails closed even for disjoint lexical prefixes,
        // and post-canonicalize open/identity failures keep raw OS code 5 intact.
        let disjoint_root = PathBuf::from(r"D:\other_volume\protected");
        let ops_not_plainly_absent = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::from_raw_os_error(2)),
            plainly_absent: &|_| None,
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [disjoint_root.clone()].into_iter(),
                &ops_not_plainly_absent,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        let ops_post_canon_err = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                if p == disjoint_root {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        let post_canon_err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [disjoint_root.clone()].into_iter(),
            &ops_post_canon_err,
        )
        .unwrap_err();
        assert_eq!(post_canon_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(post_canon_err.raw_os_error(), Some(5));

        // Row 3: Share-alias directory containment via ancestor StableFileId matches existing and
        // missing candidates, allows distinct IDs, and fails closed when an ancestor ID fails.
        let (sub_is_dir, sub_id) = windows_lookup_entry(&sub)?;
        assert!(sub_is_dir);
        let share_alias = PathBuf::from(r"\\localhost\share\alias_sub");
        let ops_share_match = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, sub_id))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_share_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            check_against_with_ops(
                missing_loc.original,
                &missing_loc.real,
                missing_base,
                missing_loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_share_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        let ops_distinct_dir = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, (0, u128::MAX)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [share_alias.clone()].into_iter(),
            &ops_distinct_dir,
        )?;
        let ops_ancestor_err = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                if p == share_alias {
                    Ok((true, (0, u128::MAX)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            lookup_ancestors: &|_, _| Err(io::Error::from_raw_os_error(5)),
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [share_alias.clone()].into_iter(),
                &ops_ancestor_err,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Row 4: admit_attachment propagates native Win32 code 5 from isolated source_policy_with.
        let home_dir = tempfile::tempdir()?;
        let home = home_dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let sid = crate::SessionId::new();
        let locked_ssh = home.join(".ssh");
        fs::create_dir(&locked_ssh)?;
        let locked_key = locked_ssh.join("id_ed25519");
        fs::write(&locked_key, b"secret")?;
        let acl_guard = AclGuard(locked_ssh.clone());
        let status = std::process::Command::new("icacls")
            .arg(&locked_ssh)
            .args(["/deny", "*S-1-1-0:(OI)(CI)(F)"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()?;
        assert!(status.success(), "icacls deny failed: {status}");
        let isolated_ops = PolicyOps {
            env_var: &|_| None,
            ..PolicyOps::system()
        };
        let real_admit_err = SourceLocation::resolve(&cand)?
            .admit_attachment_in(&fleet, &home, sid, &isolated_ops)
            .unwrap_err();
        assert_eq!(real_admit_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(real_admit_err.raw_os_error(), Some(5), "{real_admit_err:?}");
        drop(acl_guard);

        let injected_ops = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::from_raw_os_error(5)),
            ..PolicyOps::system()
        };
        let inj_err = SourceLocation::resolve(&cand)?
            .admit_attachment_in(&fleet, &home, sid, &injected_ops)
            .unwrap_err();
        assert_eq!(inj_err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(inj_err.raw_os_error(), Some(5), "{inj_err:?}");

        // Row 5: trailing separator on an existing unprotected file returns NotADirectory after
        // source policy, while a child path below that file resolves as missing_location_windows.
        let trailing_verb = PathBuf::from(format!(r"{}\", cand.display()));
        let trailing_plain = PathBuf::from(format!(
            r"{}\",
            crate::win_fs::strip_verbatim(&cand.to_string_lossy())
        ));
        for p in [&trailing_verb, &trailing_plain] {
            assert_eq!(
                SourceLocation::resolve(p)?
                    .admit_attachment_in(&fleet, &home, sid, &isolated_ops)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::NotADirectory,
                "{p:?}"
            );
        }
        let child_below_file = cand.join("child.txt");
        let child_loc = SourceLocation::resolve(&child_below_file)?;
        assert!(child_loc.missing.is_some());
        source_policy_with(&child_loc, &fleet, &home, None, None, &isolated_ops)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_supports_traverse_only_acls_and_case_diff() -> io::Result<()> {
        use std::os::windows::process::CommandExt as _;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        struct MultiAclGuard(Vec<PathBuf>);
        impl Drop for MultiAclGuard {
            fn drop(&mut self) {
                for p in self.0.iter().rev() {
                    let _ = std::process::Command::new("icacls")
                        .arg(p)
                        .args(["/remove:d", "*S-1-1-0"])
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .creation_flags(CREATE_NO_WINDOW)
                        .status();
                }
            }
        }

        // Traverse-only ACLs (deny RD=FILE_LIST_DIRECTORY and RC=READ_CONTROL) on home,
        // attachments, and session dir allow PreparedAttachment::bind, verified_size, and prefix.
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("traverse_home");
        let sid = crate::SessionId::new();
        let att_dir = home.join("Attachments");
        let sdir = att_dir.join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("note.txt");
        fs::write(&stored, b"hello")?;

        let guard = MultiAclGuard(vec![home.clone(), att_dir.clone(), sdir.clone()]);
        for d in [&sdir, &att_dir, &home] {
            let status = std::process::Command::new("icacls")
                .arg(d)
                .args(["/deny", "*S-1-1-0:(RD,RC)"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()?;
            assert!(status.success(), "icacls deny failed on {d:?}: {status}");
        }
        // Listing open fails with native code 5 while traverse-only bind succeeds (also covering
        // differently-cased `Attachments` on disk).
        assert_eq!(
            crate::win_fs::open_dir_walk_pinned_no_follow(&home)
                .unwrap_err()
                .raw_os_error(),
            Some(5)
        );
        let copy = PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?)?;
        assert_eq!(copy.verified_size()?, 5);
        assert_eq!(copy.prefix(5)?, (5, b"hello".to_vec()));
        drop(copy);
        drop(guard);
        Ok(())
    }

    #[cfg(windows)]
    fn distinct_short_alias(short_path: &Path, long_path: &Path) -> Option<PathBuf> {
        if short_path.as_os_str().is_empty() || crate::win_fs::path_eq_ci(short_path, long_path) {
            return None;
        }
        if short_path
            .file_name()
            .zip(long_path.file_name())
            .is_some_and(|(s, l)| crate::win_fs::path_eq_ci(Path::new(s), Path::new(l)))
        {
            return None;
        }
        Some(short_path.to_path_buf())
    }

    #[cfg(windows)]
    #[test]
    fn windows_distinct_short_alias_detects_missing_and_present_8_3_names() {
        let long = Path::new(r"C:\Temp\long_attachment_home_directory");
        assert_eq!(
            distinct_short_alias(Path::new(r"C:\Temp\LONG_A~1"), long),
            Some(PathBuf::from(r"C:\Temp\LONG_A~1"))
        );
        assert_eq!(distinct_short_alias(long, long), None);
        assert_eq!(
            distinct_short_alias(Path::new(r"C:\Temp\LONG_ATTACHMENT_HOME_DIRECTORY"), long),
            None
        );
        assert_eq!(
            distinct_short_alias(
                Path::new(r"C:\ADMINI~1\long_attachment_home_directory"),
                Path::new(r"C:\Administrator\long_attachment_home_directory")
            ),
            None
        );
        assert_eq!(distinct_short_alias(Path::new(""), long), None);
    }

    #[cfg(windows)]
    #[test]
    fn windows_bind_supports_8_3_short_alias() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let long_parent = base.join("long_attachment_home_directory");
        let long_att = long_parent.join("Attachments");
        let long_sdir = long_att.join(sid.to_string());
        fs::create_dir_all(&long_sdir)?;
        let long_stored = long_sdir.join("note.txt");
        fs::write(&long_stored, b"short")?;
        let plain_long = strip_verbatim_os(&long_parent);
        let raw_short = short_path_name_w(&plain_long)?;
        let Some(short_home) = distinct_short_alias(&raw_short, &plain_long) else {
            eprintln!(
                "skipping 8.3 short-name bind test: volume did not assign a distinct 8.3 alias for {}",
                plain_long.display()
            );
            return Ok(());
        };
        assert!(
            !crate::win_fs::path_eq_ci(&short_home, &plain_long),
            "short alias must differ from {}",
            plain_long.display()
        );
        assert_eq!(
            crate::win_fs::open_dir_walk_pinned_no_follow(&short_home)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let copy_short_home = PreparedAttachment::bind(
            &short_home,
            sid,
            &long_stored,
            fs::File::open(&long_stored)?,
        )?;
        assert_eq!(copy_short_home.verified_size()?, 5);
        let short_stored = short_home
            .join("attachments")
            .join(sid.to_string())
            .join("note.txt");
        let copy_short_path = PreparedAttachment::bind(
            &short_home,
            sid,
            &short_stored,
            fs::File::open(&long_stored)?,
        )?;
        assert_eq!(copy_short_path.verified_size()?, 5);
        assert_eq!(copy_short_path.prefix(5)?, (5, b"short".to_vec()));
        Ok(())
    }

    #[cfg(windows)]
    fn strip_verbatim_os(path: &Path) -> PathBuf {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};
        const VERBATIM_PREFIX: [u16; 4] = [b'\\' as u16, b'\\' as u16, b'?' as u16, b'\\' as u16];
        let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        let trimmed = wide.strip_prefix(&VERBATIM_PREFIX).unwrap_or(&wide);
        PathBuf::from(OsString::from_wide(trimmed))
    }

    #[cfg(windows)]
    #[expect(
        unsafe_code,
        reason = "test-only Win32 GetShortPathNameW query for 8.3 alias coverage"
    )]
    fn short_path_name_w(path: &Path) -> io::Result<PathBuf> {
        use std::ffi::OsString;
        use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetShortPathNameW(
                lpsz_long_path: *const u16,
                lpsz_short_path: *mut u16,
                cch_buffer: u32,
            ) -> u32;
        }

        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: `wide` is NUL-terminated UTF-16; null output buffer with length 0 queries size.
        let needed = unsafe { GetShortPathNameW(wide.as_ptr(), std::ptr::null_mut(), 0) };
        if needed == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buf = vec![0u16; usize::try_from(needed).map_err(io::Error::other)?];
        // SAFETY: `wide` is NUL-terminated UTF-16 and `buf` has capacity `needed` u16 elements.
        let written = unsafe { GetShortPathNameW(wide.as_ptr(), buf.as_mut_ptr(), needed) };
        if written == 0 || written >= needed {
            return Err(io::Error::last_os_error());
        }
        let len = usize::try_from(written).map_err(io::Error::other)?;
        Ok(PathBuf::from(OsString::from_wide(&buf[..len])))
    }

    #[cfg(windows)]
    #[test]
    fn windows_working_junction_absent_root_allows_unrelated_and_dangling_denies() -> io::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        let real_cargo = base.join("real_cargo");
        let cargo_link = base.join("cargo_link");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;
        fs::create_dir_all(&real_cargo)?;
        crate::win_fs::tests::create_ntfs_junction(&cargo_link, &real_cargo)?;

        let unrelated = work.join("note.txt");
        fs::write(&unrelated, b"ok")?;
        let unrelated_missing = work.join("missing.txt");
        let target_cred_missing = real_cargo.join("credentials.toml");
        let sid = crate::SessionId::new();

        let working_cargo_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| cargo_link.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        let admitted = SourceLocation::resolve(&unrelated)?.admit_attachment_in(
            &fleet,
            &home,
            sid,
            &working_cargo_ops,
        )?;
        assert_eq!(admitted.path(), unrelated);

        let missing_loc = SourceLocation::resolve(&unrelated_missing)?;
        source_policy_with(&missing_loc, &fleet, &home, None, None, &working_cargo_ops)?;

        let cred_missing_loc = SourceLocation::resolve(&target_cred_missing)?;
        assert_eq!(
            source_policy_with(
                &cred_missing_loc,
                &fleet,
                &home,
                None,
                None,
                &working_cargo_ops,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        let dangling_target = base.join("absent_target");
        fs::create_dir(&dangling_target)?;
        let dangling_cargo = base.join("dangling_cargo");
        crate::win_fs::tests::create_ntfs_junction(&dangling_cargo, &dangling_target)?;
        let dangling_leaf = real_cargo.join("credentials.toml");
        crate::win_fs::tests::create_ntfs_junction(&dangling_leaf, &dangling_target)?;
        fs::remove_dir(&dangling_target)?;

        let dangling_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| dangling_cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        assert_eq!(
            SourceLocation::resolve(&unrelated)?
                .admit_attachment_in(&fleet, &home, sid, &dangling_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        assert_eq!(
            SourceLocation::resolve(&unrelated)?
                .admit_attachment_in(&fleet, &home, sid, &working_cargo_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_ancestor_containment_uses_single_pinned_walk() -> io::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let mut cur = base.clone();
        let mut mid = base.clone();
        for idx in 1..=12 {
            cur = cur.join(format!("d{idx:02}"));
            fs::create_dir(&cur)?;
            if idx == 6 {
                mid = cur.clone();
            }
        }
        let deep_file = cur.join("note.txt");
        fs::write(&deep_file, b"deep")?;
        let loc = SourceLocation::resolve(&deep_file)?;
        let depth = loc.real.ancestors().count();
        assert!(depth >= 14, "expected deep path, got depth {depth}");

        let (ids, opens_with_handle) =
            windows_lookup_ancestors_counted(&loc.real, loc.handle.as_ref())?;
        assert_eq!(ids.len(), depth);
        assert_eq!(opens_with_handle, depth - 1);
        let (ids_no_handle, opens_without_handle) =
            windows_lookup_ancestors_counted(&loc.real, None)?;
        assert_eq!(ids_no_handle, ids);
        assert_eq!(opens_without_handle, depth);
        let (mid_is_dir, mid_id) = windows_lookup_entry(&mid)?;
        assert!(mid_is_dir);
        assert!(ids.contains(&mid_id));

        let alias_a = PathBuf::from(r"\\localhost\share\alias_a");
        let alias_b = PathBuf::from(r"\\localhost\share\alias_b");
        let alias_mid = PathBuf::from(r"\\localhost\share\alias_mid");
        let entry_calls = AtomicUsize::new(0);
        let anc_calls = AtomicUsize::new(0);
        let ops_allow = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                entry_calls.fetch_add(1, Ordering::AcqRel);
                if p == alias_a {
                    Ok((true, (0, u128::MAX - 1)))
                } else if p == alias_b {
                    Ok((true, (0, u128::MAX - 2)))
                } else {
                    windows_lookup_entry(p)
                }
            },
            lookup_ancestors: &|anchor, handle| {
                anc_calls.fetch_add(1, Ordering::AcqRel);
                windows_lookup_ancestors(anchor, handle)
            },
        };
        check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [alias_a.clone(), alias_b.clone()].into_iter(),
            &ops_allow,
        )?;
        assert_eq!(anc_calls.load(Ordering::Acquire), 1);
        assert_eq!(entry_calls.load(Ordering::Acquire), 2);

        let ops_match = PolicyOps {
            lookup_entry: &|p| {
                if p == alias_mid {
                    Ok((true, mid_id))
                } else {
                    Ok((true, (0, u128::MAX - 1)))
                }
            },
            ..ops_allow
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [alias_a.clone(), alias_mid.clone()].into_iter(),
                &ops_match,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );

        let ops_unavailable = PolicyOps {
            lookup_ancestors: &|_, _| Err(io::Error::from_raw_os_error(5)),
            ..ops_match
        };
        assert_eq!(
            check_against_with_ops(
                loc.original,
                &loc.real,
                None,
                loc.handle.as_ref(),
                [alias_mid.clone()].into_iter(),
                &ops_unavailable,
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_trailing_separator_protected_files_fail_closed_without_oracle() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let ssh = home.join(".ssh");
        let cargo = base.join("cargo");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&ssh)?;
        fs::create_dir_all(&cargo)?;
        fs::create_dir_all(&work)?;

        let existing_ssh = ssh.join("id_ed25519");
        fs::write(&existing_ssh, b"secret")?;
        let absent_ssh = ssh.join("missing_key");
        let existing_cargo_cred = cargo.join("credentials.toml");
        fs::write(&existing_cargo_cred, b"token")?;
        let plain_file = work.join("note.txt");
        fs::write(&plain_file, b"hello")?;

        let sid = crate::SessionId::new();
        let ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };

        for protected_target in [&existing_ssh, &absent_ssh, &existing_cargo_cred] {
            let trailing = PathBuf::from(format!(r"{}\", protected_target.display()));
            let err = SourceLocation::resolve(&trailing)?
                .admit_attachment_in(&fleet, &home, sid, &ops)
                .unwrap_err();
            assert_eq!(
                err.kind(),
                io::ErrorKind::PermissionDenied,
                "expected PermissionDenied for {trailing:?}, got {err:?}"
            );
        }

        let plain_trailing = PathBuf::from(format!(r"{}\", plain_file.display()));
        let plain_err = SourceLocation::resolve(&plain_trailing)?
            .admit_attachment_in(&fleet, &home, sid, &ops)
            .unwrap_err();
        assert_eq!(plain_err.kind(), io::ErrorKind::NotADirectory);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_post_canonicalize_root_error_keeps_raw_os_code_5() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let loc = SourceLocation::resolve(&note)?;
        let root = base.join("locked_root");

        let ops_access_denied = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|p| Ok(p.to_path_buf()),
            plainly_absent: &|_| None,
            lookup_entry: &|p| {
                if p == root {
                    Err(io::Error::from_raw_os_error(5))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..PolicyOps::system()
        };
        let err = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [root.clone()].into_iter(),
            &ops_access_denied,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.raw_os_error(), Some(5));

        let ops_not_found_unverified = PolicyOps {
            lookup_entry: &|p| {
                if p == root {
                    Err(io::Error::from_raw_os_error(2))
                } else {
                    windows_lookup_entry(p)
                }
            },
            ..ops_access_denied
        };
        let err_nf = check_against_with_ops(
            loc.original,
            &loc.real,
            None,
            loc.handle.as_ref(),
            [root.clone()].into_iter(),
            &ops_not_found_unverified,
        )
        .unwrap_err();
        assert_eq!(err_nf.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_protected_root_below_regular_file_allows_unrelated_and_refuses_direct_file()
    -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let home = base.join("home");
        let fleet = home.join("fleet");
        let work = base.join("work");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&work)?;

        // Existing regular file at home\.ssh also configured as CARGO_HOME so protected roots
        // CARGO_HOME\credentials and CARGO_HOME\credentials.toml descend through a regular file.
        let regular_blocker = home.join(".ssh");
        fs::write(&regular_blocker, b"plain-file")?;
        let unrelated = work.join("note.txt");
        fs::write(&unrelated, b"ok")?;
        let sid = crate::SessionId::new();

        let ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| regular_blocker.as_os_str().to_owned()),
            ..PolicyOps::system()
        };

        let admitted =
            SourceLocation::resolve(&unrelated)?.admit_attachment_in(&fleet, &home, sid, &ops)?;
        assert_eq!(admitted.path(), unrelated);

        let direct_err = SourceLocation::resolve(&regular_blocker)?
            .admit_attachment_in(&fleet, &home, sid, &ops)
            .unwrap_err();
        assert_eq!(direct_err.kind(), io::ErrorKind::PermissionDenied);

        let missing_below_blocker = regular_blocker.join("credentials.toml");
        let missing_loc = SourceLocation::resolve(&missing_below_blocker)?;
        let missing_err =
            source_policy_with(&missing_loc, &fleet, &home, None, None, &ops).unwrap_err();
        assert_eq!(missing_err.kind(), io::ErrorKind::PermissionDenied);

        // Dangling junction as CARGO_HOME still fails closed for unrelated attachments.
        let gone_target = base.join("gone_target");
        fs::create_dir(&gone_target)?;
        let dangling_cargo = base.join("dangling_cargo");
        crate::win_fs::tests::create_ntfs_junction(&dangling_cargo, &gone_target)?;
        fs::remove_dir(&gone_target)?;
        let dangling_ops = PolicyOps {
            env_var: &|name| (name == "CARGO_HOME").then(|| dangling_cargo.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        let dangling_err = SourceLocation::resolve(&unrelated)?
            .admit_attachment_in(&fleet, &home, sid, &dangling_ops)
            .unwrap_err();
        assert_eq!(dangling_err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_absent_protected_root_resolves_once_per_root() -> io::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let work = base.join("work");
        fs::create_dir_all(&work)?;
        let absent_root = base.join("absent_store").join("credentials.toml");
        let missing_cand = work.join("missing.txt");
        let missing_loc = SourceLocation::resolve(&missing_cand)?;
        let missing_base = missing_loc.missing.as_ref().map(|(b, _)| b.as_path());
        assert!(missing_base.is_some());

        let absent_calls = AtomicUsize::new(0);
        let ops = PolicyOps {
            plainly_absent: &|p| {
                absent_calls.fetch_add(1, Ordering::AcqRel);
                resolve_plainly_absent_root(p)
            },
            ..PolicyOps::system()
        };
        check_against_with_ops(
            missing_loc.original,
            &missing_loc.real,
            missing_base,
            missing_loc.handle.as_ref(),
            [absent_root.clone()].into_iter(),
            &ops,
        )?;
        assert_eq!(absent_calls.load(Ordering::Acquire), 1);

        // Missing candidate matching a junction-aliased absent protected root is denied in one resolution.
        let alias_dir = base.join("alias_base");
        crate::win_fs::tests::create_ntfs_junction(&alias_dir, &base)?;
        absent_calls.store(0, Ordering::Release);
        let target_loc = SourceLocation::resolve(&absent_root)?;
        let target_base = target_loc.missing.as_ref().map(|(b, _)| b.as_path());
        let err = check_against_with_ops(
            target_loc.original,
            &target_loc.real,
            target_base,
            target_loc.handle.as_ref(),
            [alias_dir.join("absent_store")].into_iter(),
            &ops,
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(absent_calls.load(Ordering::Acquire), 1);
        Ok(())
    }

    #[test]
    fn attachment_policy_error_mapping_hides_details_off_windows() {
        assert!(map_attachment_policy_error(Ok(()), false).is_ok());
        assert!(map_attachment_policy_error(Ok(()), true).is_ok());

        let hidden =
            map_attachment_policy_error(Err(io::Error::other("internal-store-detail")), false)
                .unwrap_err();
        assert_eq!(hidden.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(hidden.to_string(), protected().to_string());
        assert!(hidden.raw_os_error().is_none());

        let native =
            map_attachment_policy_error(Err(io::Error::from_raw_os_error(5)), true).unwrap_err();
        assert_eq!(native.raw_os_error(), Some(5));
    }

    #[cfg(not(windows))]
    #[test]
    fn non_windows_admit_attachment_hides_policy_error_details() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let fleet_home = dir.path().join("fleet");
        let home = dir.path().join("home");
        let file = dir.path().join("note.txt");
        fs::create_dir_all(&fleet_home)?;
        fs::create_dir_all(&home)?;
        fs::write(&file, b"ok")?;

        let fail_canon = PolicyOps {
            env_var: &|_| None,
            canonicalize: &|_| Err(io::Error::other("internal-store-detail")),
        };
        let Err(err) = SourceLocation::resolve(&file)?.admit_attachment_in(
            &fleet_home,
            &home,
            crate::SessionId::new(),
            &fail_canon,
        ) else {
            panic!("expected policy refusal");
        };
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());

        let rel_env = PolicyOps {
            env_var: &|name| {
                (name == "CODEX_HOME").then(|| std::ffi::OsString::from("relative/store"))
            },
            canonicalize: &|p| fs::canonicalize(p),
        };
        let Err(err) = SourceLocation::resolve(&file)?.admit_attachment_in(
            &fleet_home,
            &home,
            crate::SessionId::new(),
            &rel_env,
        ) else {
            panic!("expected policy refusal");
        };
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(err.to_string(), protected().to_string());
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_regular_file_root_and_anchor_checks() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        assert!(needs_cross_authority_handle_check(
            Path::new(r"\\localhost\C$\a"),
            Path::new(r"C:\b")
        ));
        assert!(needs_cross_authority_handle_check(
            Path::new(r"D:\a"),
            Path::new(r"C:\b")
        ));
        assert!(!needs_cross_authority_handle_check(
            Path::new(r"C:\a"),
            Path::new(r"C:\b")
        ));
        assert!(!needs_cross_authority_handle_check(
            Path::new(r"C:\a"),
            Path::new(r"\\localhost\share\b")
        ));

        let anchor = home.join("anchor.txt");
        fs::write(&anchor, b"file")?;
        let missing_below_file = anchor.join("missing.txt");
        let loc = SourceLocation::resolve(&missing_below_file)?;
        let (base, _) = loc.missing.as_ref().expect("missing below regular file");
        assert_eq!(base, &anchor.canonicalize()?);
        let (cf, csid) = open_cross_authority_candidate(&loc.real, Some(base))?;
        let (af, _) = open_source_no_follow(&anchor)?;
        assert_eq!(csid, crate::win_fs::file_identity(&af)?.stable_id()?);
        let other = home.join("other_dir");
        fs::create_dir(&other)?;
        let (of, _) = open_source_no_follow(&other)?;
        let oid = crate::win_fs::file_identity(&of)?;
        assert!(handle_proven_distinct(
            &cf,
            csid,
            &of,
            oid,
            oid.stable_id()?
        ));

        let cs_dir = home.join("cs");
        fs::create_dir(&cs_dir)?;
        crate::win_fs::tests::enable_case_sensitive_dir(&cs_dir)?;
        let (upper, lower) = (cs_dir.join("Sub"), cs_dir.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        fs::write(upper.join("node"), b"file")?;
        let sib_dir = lower.join("node");
        fs::create_dir(&sib_dir)?;
        let sib_file = sib_dir.join("secret");
        fs::write(&sib_file, b"ok")?;
        check_against(
            &sib_file,
            &sib_file.canonicalize()?,
            None,
            [upper.join("node").join("secret")].into_iter(),
        )
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "requires local administrative share and FLEET_WINDOWS_UNC_TESTS=1"]
    fn windows_localhost_admin_share_cross_authority_checks() -> io::Result<()> {
        if std::env::var_os("FLEET_WINDOWS_UNC_TESTS").is_none() {
            return Ok(());
        }
        let (dir, tgt) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, real_tgt) = (dir.path().canonicalize()?, tgt.path().canonicalize()?);
        let plain_tgt = crate::win_fs::strip_verbatim(&real_tgt.to_string_lossy());
        let plain_home = crate::win_fs::strip_verbatim(&home.to_string_lossy());
        let unc = PathBuf::from(format!(
            r"\\localhost\{}$\{}",
            plain_tgt.chars().next().unwrap(),
            &plain_tgt[3..]
        ));
        let unc_home = PathBuf::from(format!(
            r"\\localhost\{}$\{}",
            plain_home.chars().next().unwrap(),
            &plain_home[3..]
        ));
        let denied = io::ErrorKind::PermissionDenied;
        let (unc_file, _) = open_source_no_follow(&unc)?;
        let (unc_home_file, _) = open_source_no_follow(&unc_home)?;
        let (tgt_file, _) = open_source_no_follow(&real_tgt)?;
        assert!(needs_cross_authority_handle_check(&unc, &real_tgt));
        assert!(!crate::win_fs::is_proven_outside_dir_handle(
            &unc_file, &tgt_file
        )?);
        assert_eq!(
            crate::win_fs::is_proven_outside_dir_handle(&unc_home_file, &tgt_file)
                .unwrap_err()
                .kind(),
            denied
        );
        assert!(windows_matches_protected_handle(&unc, None, &real_tgt));
        let distinct_id_ops = PolicyOps {
            lookup_entry: &|_| Ok((true, (0, u128::MAX))),
            ..PolicyOps::system()
        };
        assert_eq!(
            check_against_with_ops(
                &unc,
                &unc,
                None,
                Some(&unc_file),
                [real_tgt.clone()].into_iter(),
                &distinct_id_ops,
            )
            .unwrap_err()
            .kind(),
            denied
        );
        assert_eq!(
            check_against(&unc, &unc, None, [real_tgt.clone()].into_iter())
                .unwrap_err()
                .kind(),
            denied
        );
        let missing_unc = unc.join("absent-store").join("key.txt");
        assert!(needs_cross_authority_handle_check(
            &missing_unc,
            &real_tgt.join("absent-store")
        ));
        assert!(windows_matches_protected_handle(
            &missing_unc,
            Some(&unc),
            &real_tgt
        ));
        assert_eq!(
            check_against(
                &missing_unc,
                &missing_unc,
                Some(&unc),
                [real_tgt.join("absent-store")].into_iter()
            )
            .unwrap_err()
            .kind(),
            denied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_delete_access_handle_binds_and_reads_cleanly() -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let sid = crate::SessionId::new();
        let sdir = home.join("attachments").join(sid.to_string());
        fs::create_dir_all(&sdir)?;
        let stored = sdir.join("del-bind.txt");
        fs::write(&stored, b"hello")?;
        let del_reader = fs::OpenOptions::new()
            .access_mode(crate::win_fs::FILE_GENERIC_READ | crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let copy = PreparedAttachment::bind(&home, sid, &stored, del_reader)?;
        assert_eq!(copy.verified_size()?, 5);
        assert_eq!(copy.prefix(5)?, (5, b"hello".to_vec()));
        let _ext_del = fs::OpenOptions::new()
            .access_mode(crate::win_fs::DELETE)
            .share_mode(crate::win_fs::SHARE_ALL)
            .open(&stored)?;
        let err =
            PreparedAttachment::bind(&home, sid, &stored, fs::File::open(&stored)?).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(32), "{err:?}");
        assert_ne!(err.kind(), io::ErrorKind::PermissionDenied);
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_name_and_ordinary_parent_dir_resolve_to_long_path() -> io::Result<()> {
        use std::io::Read as _;
        let (dir, out) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let (home, target) = (dir.path().canonicalize()?, out.path().canonicalize()?);
        let long_dir = home.join("longdirectoryname");
        fs::create_dir(&long_dir)?;
        let long_file = long_dir.join("longfilename_example.txt");
        fs::write(&long_file, b"short-ok")?;
        let long_canon = long_file.canonicalize()?;
        let fleet = home.join("fleet");
        fs::create_dir(&fleet)?;
        let plain_home = PathBuf::from(crate::win_fs::strip_verbatim(&home.to_string_lossy()));
        let dotdot = plain_home
            .join("longdirectoryname")
            .join("..")
            .join("longdirectoryname")
            .join("longfilename_example.txt");
        let loc_dd = SourceLocation::resolve(&dotdot)?;
        assert_eq!(loc_dd.path(), long_canon.as_path());
        let junc = home.join("junc");
        crate::win_fs::tests::create_ntfs_junction(&junc, &target)?;
        let junc_dotdot = plain_home
            .join("junc")
            .join("..")
            .join("longdirectoryname")
            .join("longfilename_example.txt");
        assert_eq!(
            SourceLocation::resolve(&junc_dotdot).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::remove_dir(&junc)?;
        let plain_long_dir = strip_verbatim_os(&long_dir.canonicalize()?);
        let plain_long_file = strip_verbatim_os(&long_canon);
        let (Some(short_dir), Some(short_file)) = (
            distinct_short_alias(&short_path_name_w(&plain_long_dir)?, &plain_long_dir),
            distinct_short_alias(&short_path_name_w(&plain_long_file)?, &plain_long_file),
        ) else {
            eprintln!(
                "skipping 8.3 short-name source assertions: volume did not assign distinct 8.3 aliases for {}",
                plain_long_file.display()
            );
            return Ok(());
        };
        assert_eq!(fs::canonicalize(&short_file)?, long_canon);
        let loc = SourceLocation::resolve(&short_file)?;
        assert_eq!(loc.path(), long_canon.as_path());
        let mut f = loc
            .admit_reference(&fleet, None)?
            .expect("existing short-name reference")
            .open_regular()?;
        let mut text = String::new();
        f.read_to_string(&mut text)?;
        assert_eq!(text, "short-ok");
        assert_eq!(
            open_regular(&short_file).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let missing_short_path = short_dir.join("missing.txt");
        let missing_short = SourceLocation::resolve(&missing_short_path)?;
        assert_eq!(
            missing_short.path(),
            long_dir.canonicalize()?.join("missing.txt").as_path()
        );
        let prot_ssh = long_dir.join(".ssh");
        fs::create_dir(&prot_ssh)?;
        let prot_key = prot_ssh.join("id_ed25519");
        fs::write(&prot_key, b"secret")?;
        let short_key = short_dir.join(".ssh").join("id_ed25519");
        assert_eq!(
            check_in_home(&short_key, &fleet, &long_dir, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_name_protected_root_allows_case_sensitive_sibling() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let base = dir.path().canonicalize()?;
        let long_parent = base.join("long_protected_parent");
        fs::create_dir(&long_parent)?;
        crate::win_fs::tests::enable_case_sensitive_dir(&long_parent)?;
        let (upper, lower) = (long_parent.join("Sub"), long_parent.join("sub"));
        fs::create_dir(&upper)?;
        fs::create_dir(&lower)?;
        let prot_file = upper.join("secret");
        let sib_file = lower.join("ok.txt");
        fs::write(&prot_file, b"secret")?;
        fs::write(&sib_file, b"ok")?;
        let plain_parent = strip_verbatim_os(&long_parent);
        let Some(short_parent) =
            distinct_short_alias(&short_path_name_w(&plain_parent)?, &plain_parent)
        else {
            eprintln!(
                "skipping 8.3 short-name sibling test: volume did not assign a distinct 8.3 alias for {}",
                plain_parent.display()
            );
            return Ok(());
        };
        let short_root = short_parent.join("Sub");
        let short_cand = short_parent.join("sub").join("ok.txt");
        assert!(crate::win_fs::path_starts_with_ci(&short_cand, &short_root));
        assert!(matches!(
            crate::win_fs::inspect_walk_no_follow(&short_root)?,
            crate::win_fs::WalkProbe::Entry(_)
        ));
        check_against(
            &short_cand,
            &sib_file.canonicalize()?,
            None,
            [short_root].into_iter(),
        )?;
        assert_eq!(
            open_regular(&short_cand).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_parent_traversal_refuses_protected_intermediate_dirs() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let home = dir.path().canonicalize()?;
        let fleet = home.join("fleet");
        let ssh = home.join(".ssh");
        let ssh_sub = ssh.join("sub");
        let work = home.join("work");
        let codex = home.join("long_codex_config_store");
        fs::create_dir_all(&fleet)?;
        fs::create_dir_all(&ssh_sub)?;
        fs::create_dir_all(&work)?;
        fs::create_dir_all(&codex)?;
        let note = work.join("note.txt");
        fs::write(&note, b"ok")?;
        let plain_home = strip_verbatim_os(&home);

        let ordinary = plain_home
            .join("work")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&ordinary, &fleet, &home, None)?,
            note.canonicalize()?
        );

        let via_ssh = plain_home
            .join("work")
            .join("..")
            .join(".ssh")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&via_ssh, &fleet, &home, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        let via_ssh_sub = plain_home
            .join("work")
            .join("..")
            .join(".ssh")
            .join("sub")
            .join("..")
            .join("..")
            .join("work")
            .join("note.txt");
        assert_eq!(
            check_in_home(&via_ssh_sub, &fleet, &home, None)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        let plain_codex = strip_verbatim_os(&codex);
        if let Some(short_codex) =
            distinct_short_alias(&short_path_name_w(&plain_codex)?, &plain_codex)
        {
            let short_codex_leaf = short_codex.file_name().expect("short leaf");
            let via_short_codex = plain_home
                .join("work")
                .join("..")
                .join(short_codex_leaf)
                .join("..")
                .join("work")
                .join("note.txt");
            let codex_ops = PolicyOps {
                env_var: &|name| (name == "CODEX_HOME").then(|| codex.as_os_str().to_owned()),
                ..PolicyOps::system()
            };
            assert_eq!(
                SourceLocation::resolve(&via_short_codex)?
                    .admit_attachment_in(&fleet, &home, crate::SessionId::new(), &codex_ops)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::PermissionDenied
            );
        } else {
            eprintln!(
                "skipping 8.3 short-name parent traversal assertion: volume did not assign a distinct 8.3 alias for {}",
                plain_codex.display()
            );
        }

        let own_sid = crate::SessionId::new();
        let other_sid = crate::SessionId::new();
        let own_dir = fleet.join("attachments").join(own_sid.to_string());
        let own_staged = own_dir.join("staged");
        let other_dir = fleet.join("attachments").join(other_sid.to_string());
        fs::create_dir_all(&own_staged)?;
        fs::create_dir_all(&other_dir)?;
        let own_note = own_dir.join("note.txt");
        fs::write(&own_note, b"own")?;
        let plain_att = strip_verbatim_os(&fleet.join("attachments"));
        let via_other_sid = plain_att
            .join(other_sid.to_string())
            .join("..")
            .join(own_sid.to_string())
            .join("note.txt");
        assert_eq!(
            SourceLocation::resolve(&via_other_sid)?
                .admit_attachment_in(&fleet, &home, own_sid, &PolicyOps::system())
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let via_own_staged = plain_att
            .join(own_sid.to_string())
            .join("staged")
            .join("..")
            .join("note.txt");
        assert_eq!(
            SourceLocation::resolve(&via_own_staged)?
                .admit_attachment_in(&fleet, &home, own_sid, &PolicyOps::system())?
                .path(),
            own_note.canonicalize()?.as_path()
        );

        let alt = home.join("alt_home");
        let alt_fleet = alt.join(".fleet");
        let prof_a = alt_fleet.join("profile-a");
        let prof_b = alt_fleet.join("profile-b");
        let prof_a_dir = prof_a.join("attachments").join(own_sid.to_string());
        fs::create_dir_all(&prof_a_dir)?;
        fs::create_dir_all(&prof_b)?;
        let prof_a_note = prof_a_dir.join("note.txt");
        fs::write(&prof_a_note, b"alt-own")?;
        let via_prof_b = strip_verbatim_os(&alt_fleet)
            .join("profile-b")
            .join("..")
            .join("profile-a")
            .join("attachments")
            .join(own_sid.to_string())
            .join("note.txt");
        let alt_ops = PolicyOps {
            env_var: &|name| (name == "HOME").then(|| alt.as_os_str().to_owned()),
            ..PolicyOps::system()
        };
        assert_eq!(
            SourceLocation::resolve(&via_prof_b)?
                .admit_attachment_in(&prof_a, &home, own_sid, &alt_ops)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        Ok(())
    }
}
