//! The daemon's minimal secret store.
//!
//! Endpoint profiles never hold a credential, only a [`SecretRef`] that says
//! where the daemon reads it from, right when it is needed:
//!
//! | reference | source |
//! |---|---|
//! | `env:NAME` | the daemon's own environment variable `NAME` |
//! | `file:PATH` | the first line of a file (absolute, or `~/…`): a regular file, not a symlink, owned by the daemon's user, with no group/other access (mode `0600`), at most 16 KiB |
//! | `keychain:SERVICE/ACCOUNT` | a generic password in the macOS login keychain, read with `/usr/bin/security find-generic-password -w` |
//!
//! # Guarantees
//!
//! - A value is **never** returned by any API, logged, put in an error
//!   message, or written to a harness config file. Errors name the *source*
//!   (variable name, path, service/account) and never the contents.
//! - Resolution happens per use, so rotating the underlying value takes
//!   effect without restarting sessions: the gateway asks per request,
//!   direct-mode sessions read it when they are (re)opened.
//! - `file:` and `keychain:` reads are cached for a few seconds so a busy
//!   route does not hit the disk (or spawn `security`) once per request;
//!   `env:` is always read live. When the cache entry expires, concurrent
//!   requests share **one** read (single-flight), and a failed read is cached
//!   for the same time (negative caching), so a broken keychain costs one
//!   `security` spawn per TTL, not one per request.
//! - Reads are bounded: 8 s for a keychain or file read (a locked keychain
//!   prompt or a hung network mount cannot stall requests), 16 KiB of data.
//!   A file is opened once with `O_NOFOLLOW` and checked with `fstat` on the
//!   open descriptor (no check-then-open race), then read through a size cap.
//! - Availability changes are logged when they happen (a source starts
//!   failing, a source recovers), not once per request.

pub mod sealed;
pub mod vault;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use fleet_core::endpoint::SecretRef;
use fleet_harness::endpoint::Secret;
use parking_lot::Mutex;

/// How long a `file:` or `keychain:` result (value or failure) is reused.
pub const CACHE_TTL: Duration = Duration::from_secs(5);

/// Longest a single `file:` or `keychain:` read may take.
pub const READ_TIMEOUT: Duration = Duration::from_secs(8);

/// Longest secret accepted from a file or the keychain.
const MAX_SECRET_BYTES: usize = 16 * 1024;

/// A parsed [`SecretRef`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretSource {
    /// `env:NAME`.
    Env(String),
    /// `file:PATH` (as written; `~/` is expanded at read time).
    File(String),
    /// `keychain:SERVICE/ACCOUNT`.
    Keychain {
        /// Keychain service name.
        service: String,
        /// Keychain account name.
        account: String,
    },
}

/// Why a secret could not be produced. Messages never contain the value.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum SecretError {
    /// The reference is not `env:`, `file:` or `keychain:` with a valid body.
    #[error("invalid secret reference: {0}")]
    Invalid(String),
    /// The source exists in principle but holds nothing usable.
    #[error("{0}")]
    Unavailable(String),
    /// The scheme is not supported on this platform.
    #[error("{0}")]
    Unsupported(String),
    /// The OS keychain holding the vault key is unavailable, locked or
    /// refused access, so a sealed vault entry cannot be read or written.
    #[error("secure storage unavailable: {0}")]
    SecureStorage(String),
}

#[derive(Clone, Copy)]
enum ParseMode {
    Write,
    Resolve,
    Stored,
}

impl SecretSource {
    /// Parses `reference`; this is the whole of "validation" for a profile.
    ///
    /// # Errors
    ///
    /// [`SecretError::Invalid`] for an unknown scheme or an empty/malformed
    /// body.
    pub fn parse(reference: &SecretRef) -> Result<Self, SecretError> {
        Self::parse_with(reference, ParseMode::Resolve)
    }

    /// Parses `reference` using host-native write rules.
    ///
    /// # Errors
    ///
    /// [`SecretError::Invalid`] for an unknown scheme or an empty/malformed
    /// body.
    pub fn parse_for_write(reference: &SecretRef) -> Result<Self, SecretError> {
        Self::parse_with(reference, ParseMode::Write)
    }

    /// Parses `reference` using stored-entry load rules.
    ///
    /// # Errors
    ///
    /// [`SecretError::Invalid`] for an unknown scheme or an empty/malformed
    /// body.
    pub fn parse_stored(reference: &SecretRef) -> Result<Self, SecretError> {
        Self::parse_with(reference, ParseMode::Stored)
    }

    fn parse_with(reference: &SecretRef, mode: ParseMode) -> Result<Self, SecretError> {
        let text = reference.0.as_str();
        let bad = |why: &str| {
            SecretError::Invalid(format!(
                "{why} (expected `env:NAME`, `file:PATH` or `keychain:SERVICE/ACCOUNT`)"
            ))
        };
        if let Some(name) = text.strip_prefix("env:") {
            let valid = !name.is_empty()
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && !name.starts_with(|c: char| c.is_ascii_digit());
            return if valid {
                Ok(Self::Env(name.to_owned()))
            } else {
                Err(bad(
                    "`env:` needs a variable name of letters, digits and `_`",
                ))
            };
        }
        if let Some(path) = text.strip_prefix("file:") {
            let ok = match mode {
                ParseMode::Write => fleet_core::file_uri::is_host_secret_file_path(path),
                ParseMode::Resolve => fleet_core::file_uri::is_resolvable_secret_file_path(path),
                ParseMode::Stored => fleet_core::file_uri::is_loadable_secret_file_path(path),
            };
            return if ok {
                Ok(Self::File(path.to_owned()))
            } else {
                Err(bad("`file:` needs an absolute path or `~/…`"))
            };
        }
        if let Some(rest) = text.strip_prefix("keychain:") {
            return match rest.split_once('/') {
                Some((service, account))
                    if !service.is_empty()
                        && !account.is_empty()
                        && !rest.contains(['\0', '\n']) =>
                {
                    Ok(Self::Keychain {
                        service: service.to_owned(),
                        account: account.to_owned(),
                    })
                }
                _ => Err(bad("`keychain:` needs SERVICE/ACCOUNT")),
            };
        }
        Err(bad("unknown scheme"))
    }

    /// What this source is called in messages (never the value).
    #[must_use]
    pub fn describe(&self) -> String {
        // Only the kind: error text reaches logs, events and notices, so it
        // never names a variable, path or keychain item (the caller knows
        // which reference it passed).
        match self {
            Self::Env(_) => "the secret's environment variable",
            Self::File(_) => "the secret file",
            Self::Keychain { .. } => "the secret's keychain item",
        }
        .to_owned()
    }
}

/// Tracks whether a source is working, so a change is logged once.
#[derive(Debug, Default)]
pub(crate) struct Health {
    failing: AtomicBool,
}

/// A change in a source's availability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transition {
    /// It was fine (or unknown) and now fails.
    Failed,
    /// It was failing and now works.
    Recovered,
}

impl Health {
    /// Records an outcome; `Some` only when it differs from the last one.
    pub(crate) fn observe(&self, ok: bool) -> Option<Transition> {
        let was_failing = self.failing.swap(!ok, Ordering::Relaxed);
        match (was_failing, ok) {
            (false, false) => Some(Transition::Failed),
            (true, true) => Some(Transition::Recovered),
            _ => None,
        }
    }
}

/// The cached outcome of the last read of one source.
struct Fetched {
    at: Instant,
    result: Result<Secret, SecretError>,
}

/// One source's cache entry. The async mutex is held across the read, which
/// is the single-flight: concurrent resolvers queue on it, and each finds the
/// fresh result the first one stored.
#[derive(Default)]
struct Slot {
    fetched: tokio::sync::Mutex<Option<Fetched>>,
    health: Health,
}

/// Resolves [`SecretRef`]s. Cheap to share behind an `Arc`.
#[derive(Debug)]
pub struct SecretStore {
    slots: Mutex<HashMap<String, Arc<Slot>>>,
    ttl: Duration,
    read_timeout: Duration,
    vault_dir: PathBuf,
    home_dir: Option<PathBuf>,
    /// The program that reads `keychain:` references (macOS `security`).
    security: PathBuf,
}

impl std::fmt::Debug for Slot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Slot")
    }
}

impl Default for SecretStore {
    fn default() -> Self {
        Self::with_ttl(CACHE_TTL)
    }
}

impl SecretStore {
    /// An empty store caching `file:` / `keychain:` reads for [`CACHE_TTL`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty store with a custom cache lifetime (`ZERO` = never cache).
    #[must_use]
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            ttl,
            read_timeout: READ_TIMEOUT,
            vault_dir: crate::config::Paths::resolve(None).home.join("secrets"),
            home_dir: None,
            security: PathBuf::from("/usr/bin/security"),
        }
    }

    /// Refuses file references into the vault under this daemon's data root.
    #[must_use]
    pub fn with_vault_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.vault_dir = dir.into();
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_home_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.home_dir = Some(dir.into());
        self
    }

    /// Reads `keychain:` references with `program` instead of
    /// `/usr/bin/security` (tests: never the person's keychain).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_security_program(mut self, program: PathBuf) -> Self {
        self.security = program;
        self
    }

    /// Changes how long one `file:` / `keychain:` read may take.
    #[must_use]
    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Reads the secret `reference` points at now.
    ///
    /// # Errors
    ///
    /// [`SecretError`] naming the source (never its contents) when the
    /// reference is malformed, the source is missing, empty or too open, the
    /// read timed out, or the scheme is unsupported here.
    pub async fn resolve(&self, reference: &SecretRef) -> Result<Secret, SecretError> {
        let source = SecretSource::parse(reference)?;
        match &source {
            SecretSource::Env(name) => match std::env::var(name) {
                Ok(value) if !value.is_empty() => Ok(Secret::new(value)),
                Ok(_) => Err(SecretError::Unavailable(format!(
                    "{} is empty",
                    source.describe()
                ))),
                Err(_) => Err(SecretError::Unavailable(format!(
                    "{} is not set",
                    source.describe()
                ))),
            },
            SecretSource::File(path) => {
                self.cached(&reference.0, &source, || {
                    read_file(&source, path, &self.vault_dir, self.home_dir.as_deref())
                })
                .await
            }
            SecretSource::Keychain { service, account } => {
                self.cached(&reference.0, &source, || {
                    read_keychain(&self.security, &source, service, account)
                })
                .await
            }
        }
    }

    /// Reads the secret `reference` points at now, without keeping its value
    /// in this store's cache (the management keys of account proxies: a
    /// value is held only for the one request that sends it).
    ///
    /// # Errors
    ///
    /// As [`resolve`](Self::resolve).
    pub async fn resolve_uncached(&self, reference: &SecretRef) -> Result<Secret, SecretError> {
        let source = SecretSource::parse(reference)?;
        let read = async {
            match &source {
                // `env:` is never cached.
                SecretSource::Env(_) => self.resolve(reference).await,
                SecretSource::File(path) => {
                    read_file(&source, path, &self.vault_dir, self.home_dir.as_deref()).await
                }
                SecretSource::Keychain { service, account } => {
                    read_keychain(&self.security, &source, service, account).await
                }
            }
        };
        tokio::time::timeout(self.read_timeout, read)
            .await
            .unwrap_or_else(|_| {
                Err(SecretError::Unavailable(format!(
                    "{} did not answer within {} s",
                    source.describe(),
                    self.read_timeout.as_secs().max(1)
                )))
            })
    }

    /// The cached outcome for `key`, or a fresh read: one at a time per key,
    /// bounded by the read timeout, with failures cached like values.
    async fn cached<F, Fut>(
        &self,
        key: &str,
        source: &SecretSource,
        read: F,
    ) -> Result<Secret, SecretError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Secret, SecretError>>,
    {
        let slot = {
            let mut slots = self.slots.lock();
            if let Some(slot) = slots.get(key) {
                Arc::clone(slot)
            } else {
                let slot = Arc::new(Slot::default());
                slots.insert(key.to_owned(), Arc::clone(&slot));
                slot
            }
        };
        let mut fetched = slot.fetched.lock().await;
        if let Some(f) = fetched.as_ref()
            && f.at.elapsed() < self.ttl
        {
            return f.result.clone();
        }
        let result = match tokio::time::timeout(self.read_timeout, read()).await {
            Ok(result) => result,
            Err(_elapsed) => Err(SecretError::Unavailable(format!(
                "{} did not answer within {} s",
                source.describe(),
                self.read_timeout.as_secs().max(1)
            ))),
        };
        // Never the reference, its file path, variable or keychain item, nor
        // the error (which names them): the caller logs its own context.
        match slot.health.observe(result.is_ok()) {
            Some(Transition::Failed) => tracing::warn!("a secret could not be read"),
            Some(Transition::Recovered) => tracing::info!("a secret is readable again"),
            None => {}
        }
        *fetched = Some(Fetched {
            at: Instant::now(),
            result: result.clone(),
        });
        result
    }
}

#[cfg_attr(
    not(windows),
    expect(
        clippy::unnecessary_wraps,
        reason = "Windows checks tilde path segments and home lookup"
    )
)]
fn expand_in_with(
    path: &str,
    home_dir: Option<&std::path::Path>,
    lookup_home: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf, SecretError> {
    #[cfg(windows)]
    let home_tail = path.strip_prefix("~/").or_else(|| path.strip_prefix(r"~\"));
    #[cfg(not(windows))]
    let home_tail = path.strip_prefix("~/");
    let Some(rest) = home_tail else {
        return Ok(PathBuf::from(path));
    };
    #[cfg(windows)]
    {
        let tail_path = std::path::Path::new(rest);
        let bad_tail = rest.is_empty()
            || rest.starts_with(['/', '\\'])
            || tail_path.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::Prefix(_)
                        | std::path::Component::RootDir
                        | std::path::Component::ParentDir
                )
            });
        if bad_tail {
            return Err(SecretError::Invalid(
                "`file:` tilde path must stay inside the home directory".to_owned(),
            ));
        }
        let base = home_dir
            .map(std::path::Path::to_path_buf)
            .or_else(lookup_home)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| SecretError::Unavailable("home directory is unavailable".to_owned()))?;
        Ok(base.join(rest))
    }
    #[cfg(not(windows))]
    Ok(home_dir
        .map(std::path::Path::to_path_buf)
        .or_else(lookup_home)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(rest))
}

fn expand_in(path: &str, home_dir: Option<&std::path::Path>) -> Result<PathBuf, SecretError> {
    expand_in_with(path, home_dir, || {
        directories::BaseDirs::new().map(|d| d.home_dir().to_path_buf())
    })
}

#[cfg(test)]
fn expand(path: &str) -> Result<PathBuf, SecretError> {
    expand_in(path, None)
}

async fn read_file(
    source: &SecretSource,
    path: &str,
    vault_dir: &std::path::Path,
    home_dir: Option<&std::path::Path>,
) -> Result<Secret, SecretError> {
    let path = expand_in(path, home_dir)?;
    let what = source.describe();
    let vault_dir = vault_dir.to_owned();
    // Blocking `open`/`read`; the caller's timeout abandons a hung mount.
    tokio::task::spawn_blocking(move || {
        // The vault check runs on each actual read (never on cache hits),
        // against the file that was opened, with vault renames and unlinks
        // held off until the read is done.
        // shortcut: a `file:` read stuck on a hung mount holds vault writes until
        // it returns (the caller's timeout abandons it, not the thread); move to
        // a per-entry provenance check if that ever shows up.
        let _shared = vault::LOCK.read();
        read_secret_file(&path, &what, &vault_dir)
    })
    .await
    .map_err(|_| SecretError::Unavailable("secret file read was interrupted".to_owned()))?
}

/// Opens `path` once and judges the open descriptor, so what is checked is
/// what is read:
///
/// - `O_NOFOLLOW`: a symlink in the last component is refused;
/// - `O_NONBLOCK`: opening a FIFO cannot hang (it is then not a regular file);
/// - `fstat` on the descriptor: regular file, owned by the daemon's user, no
///   group/other access;
/// - the read goes through a size cap, after a cheap size check.
#[cfg(unix)]
fn read_secret_file(
    path: &std::path::Path,
    what: &str,
    vault_dir: &std::path::Path,
) -> Result<Secret, SecretError> {
    use std::io::Read as _;
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};

    let unavailable = |why: String| SecretError::Unavailable(format!("{what}: {why}"));
    let flags = (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK)
        .bits()
        .cast_signed();
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(flags)
        .open(path)
        .map_err(|e| {
            // `O_NOFOLLOW` on a symlink: ELOOP (Linux), EMLINK (BSD, macOS).
            let symlink = matches!(
                e.raw_os_error(),
                Some(code) if code == rustix::io::Errno::LOOP.raw_os_error()
                    || code == rustix::io::Errno::MLINK.raw_os_error()
            );
            if symlink {
                unavailable("is a symbolic link; point the reference at the file itself".to_owned())
            } else {
                unavailable(io_kind(&e))
            }
        })?;
    let meta = file.metadata().map_err(|e| unavailable(io_kind(&e)))?;
    if !meta.is_file() {
        return Err(SecretError::Unavailable(format!("{what} is not a file")));
    }
    if meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(SecretError::Unavailable(format!(
            "{what} is owned by another user"
        )));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(SecretError::Unavailable(format!(
            "{what} has mode {mode:03o}; it must not be accessible to group or others (chmod 600)"
        )));
    }
    if meta.len() > MAX_SECRET_BYTES as u64 {
        return Err(SecretError::Unavailable(format!("{what} is too large")));
    }
    // Judged on the opened file, so no path trick (a swapped ancestor
    // symlink, `..`, a hard link) can reach a vault entry.
    vault::refuse_opened(meta.dev(), meta.ino(), vault_dir)?;
    let mut bytes = Vec::new();
    // One byte over the cap proves "too large" without reading further.
    (&mut file)
        .take(MAX_SECRET_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| unavailable(io_kind(&e)))?;
    first_line(&bytes, what)
}

#[cfg(windows)]
fn read_secret_file(
    path: &std::path::Path,
    what: &str,
    vault_dir: &std::path::Path,
) -> Result<Secret, SecretError> {
    use fleet_core::win_fs as w;
    use std::io::Read as _;

    let unavailable = |why: String| SecretError::Unavailable(format!("{what}: {why}"));
    let abs = std::path::absolute(path).map_err(|e| unavailable(io_kind(&e)))?;
    let drive = match abs.components().next() {
        Some(std::path::Component::Prefix(prefix)) => match prefix.kind() {
            std::path::Prefix::Disk(d) | std::path::Prefix::VerbatimDisk(d) => Some(d),
            _ => None,
        },
        _ => None,
    };
    let Some(drive) = drive else {
        return Err(unavailable("path must use a local drive".to_owned()));
    };
    w::ensure_local_drive_letter(drive).map_err(|e| unavailable(io_kind(&e)))?;
    let mut file =
        w::open_file_walk_no_follow(&abs, w::FILE_GENERIC_READ | w::READ_CONTROL, w::SHARE_ALL)
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::IsADirectory {
                    SecretError::Unavailable(format!("{what} is not a file"))
                } else {
                    unavailable(io_kind(&e))
                }
            })?;
    w::ensure_handle_on_local_disk(&file).map_err(|e| unavailable(io_kind(&e)))?;
    let id = w::file_identity(&file).map_err(|e| unavailable(io_kind(&e)))?;
    if id.is_reparse_point() || id.is_dir() {
        return Err(SecretError::Unavailable(format!("{what} is not a file")));
    }
    if id.size > MAX_SECRET_BYTES as u64 {
        return Err(SecretError::Unavailable(format!("{what} is too large")));
    }
    let stable = id.stable_id().map_err(|e| unavailable(io_kind(&e)))?;
    // Check vault file identity before returning any bytes (covers direct paths and hard links).
    vault::refuse_opened(stable, vault_dir)?;
    crate::win_fs::verify_private_handle(&file, false, false)
        .map_err(|e| unavailable(io_kind(&e)))?;
    if id.links != 1 {
        return Err(SecretError::Unavailable(format!(
            "{what} must not have multiple hard links"
        )));
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(MAX_SECRET_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| unavailable(io_kind(&e)))?;
    first_line(&bytes, what)
}

#[cfg(not(any(unix, windows)))]
fn read_secret_file(
    path: &std::path::Path,
    what: &str,
    _vault_dir: &std::path::Path,
) -> Result<Secret, SecretError> {
    use std::io::Read as _;
    let file = std::fs::File::open(path)
        .map_err(|e| SecretError::Unavailable(format!("{what}: {}", io_kind(&e))))?;
    let mut bytes = Vec::new();
    file.take(MAX_SECRET_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| SecretError::Unavailable(format!("{what}: {}", io_kind(&e))))?;
    first_line(&bytes, what)
}

/// `ErrorKind` as text: an `io::Error` can embed the path or OS text, and we
/// only want a stable, value-free reason.
fn io_kind(e: &std::io::Error) -> String {
    e.kind().to_string()
}

fn first_line(bytes: &[u8], what: &str) -> Result<Secret, SecretError> {
    if bytes.len() > MAX_SECRET_BYTES {
        return Err(SecretError::Unavailable(format!("{what} is too large")));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| SecretError::Unavailable(format!("{what} is not UTF-8 text")))?;
    let line = text.lines().next().map_or("", str::trim);
    if line.is_empty() {
        return Err(SecretError::Unavailable(format!("{what} is empty")));
    }
    Ok(Secret::new(line))
}

#[cfg(target_os = "macos")]
async fn read_keychain(
    security: &std::path::Path,
    source: &SecretSource,
    service: &str,
    account: &str,
) -> Result<Secret, SecretError> {
    let what = source.describe();
    let output = tokio::process::Command::new(security)
        .args(["find-generic-password", "-s", service, "-a", account, "-w"])
        .stdin(std::process::Stdio::null())
        // Dropped on timeout: the stuck `security` does not outlive its read.
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|e| {
            SecretError::Unavailable(format!("{what}: cannot run `security`: {}", io_kind(&e)))
        })?;
    if !output.status.success() {
        // `security` explains on stderr ("could not be found"); the item's
        // value is only ever on stdout, so stderr is safe to summarize.
        return Err(SecretError::Unavailable(format!(
            "{what} was not found or could not be read (security exited with {})",
            output
                .status
                .code()
                .map_or_else(|| "a signal".to_owned(), |c| c.to_string())
        )));
    }
    first_line(&output.stdout, &what)
}

/// Off macOS there is no keychain to ask, so the answer is already known: a
/// ready future keeps the call site identical without an `async fn` that never
/// awaits.
#[cfg(not(target_os = "macos"))]
fn read_keychain(
    _security: &std::path::Path,
    source: &SecretSource,
    _service: &str,
    _account: &str,
) -> std::future::Ready<Result<Secret, SecretError>> {
    std::future::ready(Err(SecretError::Unsupported(format!(
        "{} cannot be read: `keychain:` references need macOS",
        source.describe()
    ))))
}

/// Every log line of the unit-test process, for tests that check what is
/// never logged.
#[cfg(test)]
pub(crate) mod log_capture {
    use std::sync::{Arc, OnceLock};

    use parking_lot::Mutex;

    /// The captured log text.
    #[derive(Clone, Default)]
    pub(crate) struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Logs {
        pub(crate) fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock()).into_owned()
        }
    }

    impl std::io::Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl tracing_subscriber::fmt::MakeWriter<'_> for Logs {
        type Writer = Self;
        fn make_writer(&self) -> Self {
            self.clone()
        }
    }

    /// Installs the capture once, process-wide: a thread-local subscriber
    /// misses callsites that other test threads registered first.
    pub(crate) fn logs() -> &'static Logs {
        static LOGS: OnceLock<Logs> = OnceLock::new();
        LOGS.get_or_init(|| {
            let logs = Logs::default();
            tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_max_level(tracing::Level::TRACE)
                    .with_ansi(false)
                    .with_writer(logs.clone())
                    .finish(),
            )
            .expect("no other daemon unit test installs a subscriber");
            logs
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(s: &str) -> SecretRef {
        SecretRef(s.into())
    }

    #[test]
    fn references_parse_and_reject() {
        assert_eq!(
            SecretSource::parse(&r("env:FOO_1")).unwrap(),
            SecretSource::Env("FOO_1".into())
        );
        assert_eq!(
            SecretSource::parse(&r("keychain:fleet/cpa key")).unwrap(),
            SecretSource::Keychain {
                service: "fleet".into(),
                account: "cpa key".into()
            }
        );
        for bad in [
            "",
            "FOO",
            "env:",
            "env:1X",
            "env:A-B",
            "file:relative/path",
            "file:",
            "keychain:onlyservice",
            "keychain:/acct",
            "vault:x/y",
        ] {
            assert!(SecretSource::parse(&r(bad)).is_err(), "{bad}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_file_references_parse_and_expand() {
        for raw in [
            r"file:C:\tokens\tok",
            "file:C:/tokens/tok",
            r"file:\\?\C:\tokens\tok",
            "file:~/sub/tok",
            r"file:~\sub\tok",
        ] {
            let expected = SecretSource::File(raw.strip_prefix("file:").unwrap().to_owned());
            assert_eq!(SecretSource::parse(&r(raw)).unwrap(), expected, "{raw}");
            assert_eq!(
                SecretSource::parse_for_write(&r(raw)).unwrap(),
                expected,
                "{raw}"
            );
            assert_eq!(
                SecretSource::parse_stored(&r(raw)).unwrap(),
                expected,
                "{raw}"
            );
        }
        for stored in ["file:/etc/tok", "file://?/C:/tokens/tok"] {
            let expected = SecretSource::File(stored.strip_prefix("file:").unwrap().to_owned());
            assert_eq!(
                SecretSource::parse(&r(stored)).unwrap(),
                expected,
                "{stored}"
            );
            assert_eq!(
                SecretSource::parse_stored(&r(stored)).unwrap(),
                expected,
                "{stored}"
            );
            assert!(
                SecretSource::parse_for_write(&r(stored)).is_err(),
                "{stored}"
            );
        }
        for stored_unusable in [
            "file:~/",
            "file:~/../x",
            r"file:~/C:\x",
            "file:~///127.0.0.1/share/tok",
            "file://127.0.0.1/share/tok",
            "file://?/UNC/127.0.0.1/share/tok",
            "file://./pipe/x",
        ] {
            assert_eq!(
                SecretSource::parse_stored(&r(stored_unusable)).unwrap(),
                SecretSource::File(stored_unusable.strip_prefix("file:").unwrap().to_owned()),
                "{stored_unusable}"
            );
            assert!(
                SecretSource::parse(&r(stored_unusable)).is_err(),
                "{stored_unusable}"
            );
            assert!(
                SecretSource::parse_for_write(&r(stored_unusable)).is_err(),
                "{stored_unusable}"
            );
        }
        for bad in [
            r"file:~\",
            r"file:~\..\x",
            r"file:C:\CON",
            "file:C:rel",
            "file:relative/path",
            "file:",
            "file:/a\0b",
        ] {
            assert!(SecretSource::parse(&r(bad)).is_err(), "{bad}");
            assert!(SecretSource::parse_for_write(&r(bad)).is_err(), "{bad}");
            assert!(SecretSource::parse_stored(&r(bad)).is_err(), "{bad}");
        }
        let home = directories::BaseDirs::new()
            .map_or_else(|| PathBuf::from("."), |d| d.home_dir().to_path_buf());
        assert_eq!(expand("~/sub/tok").unwrap(), home.join("sub/tok"));
        assert_eq!(expand(r"~\sub\tok").unwrap(), home.join(r"sub\tok"));
        assert_eq!(
            expand(r"C:\tokens\tok").unwrap(),
            PathBuf::from(r"C:\tokens\tok")
        );
        for bad_tilde in [
            "~/",
            r"~\",
            "~///127.0.0.1/share/tok",
            r"~/\\127.0.0.1\share\tok",
            r"~/C:\x",
            "~/../x",
            r"~\..\x",
        ] {
            assert!(expand(bad_tilde).is_err(), "{bad_tilde}");
        }
        for tilde in [r"~\sub\tok", "~/sub/tok"] {
            assert!(matches!(
                expand_in_with(tilde, None, || None),
                Err(SecretError::Unavailable(_))
            ));
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unix_file_references_parse_and_expand() {
        for raw in [
            "file:/etc/tok",
            "file:~/sub/tok",
            "file:~/../shared/token",
            "file:~/C:token",
            "file:~/",
        ] {
            let expected = SecretSource::File(raw.strip_prefix("file:").unwrap().to_owned());
            assert_eq!(SecretSource::parse(&r(raw)).unwrap(), expected, "{raw}");
            assert_eq!(
                SecretSource::parse_for_write(&r(raw)).unwrap(),
                expected,
                "{raw}"
            );
            assert_eq!(
                SecretSource::parse_stored(&r(raw)).unwrap(),
                expected,
                "{raw}"
            );
        }
        for bad in [
            r"file:C:\tokens\tok",
            r"file:~\sub\tok",
            "file:relative/path",
            "file:/a\0b",
        ] {
            assert!(SecretSource::parse(&r(bad)).is_err(), "{bad}");
            assert!(SecretSource::parse_for_write(&r(bad)).is_err(), "{bad}");
            assert!(SecretSource::parse_stored(&r(bad)).is_err(), "{bad}");
        }
        let home = directories::BaseDirs::new()
            .map_or_else(|| PathBuf::from("."), |d| d.home_dir().to_path_buf());
        assert_eq!(expand("~/sub/tok").unwrap(), home.join("sub/tok"));
        assert_eq!(expand(r"~\sub\tok").unwrap(), PathBuf::from(r"~\sub\tok"));
        let custom = PathBuf::from("/tmp/fleet-home-override");
        assert_eq!(
            expand_in("~/sub/tok", Some(custom.as_path())).unwrap(),
            custom.join("sub/tok")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let dir = tempfile::tempdir().unwrap();
            let sub = dir.path().join("sub");
            std::fs::create_dir(&sub).unwrap();
            let tok = sub.join("tok");
            std::fs::write(&tok, "override-tok\n").unwrap();
            std::fs::set_permissions(&tok, std::fs::Permissions::from_mode(0o600)).unwrap();
            let store = SecretStore::with_ttl(Duration::ZERO).with_home_dir(dir.path());
            let resolved = store.resolve(&r("file:~/sub/tok")).await.unwrap();
            assert_eq!(resolved.expose(), "override-tok");
        }
    }

    #[tokio::test]
    async fn env_is_read_live_and_errors_name_no_variable() {
        let store = SecretStore::new();
        let missing = store
            .resolve(&r("env:FLEET_SECRET_TEST_DEFINITELY_UNSET"))
            .await
            .unwrap_err();
        assert!(
            !missing
                .to_string()
                .contains("FLEET_SECRET_TEST_DEFINITELY_UNSET"),
            "{missing}"
        );
        // PATH is set wherever the tests run.
        let value = store.resolve(&r("env:PATH")).await.unwrap();
        assert_eq!(value.expose(), std::env::var("PATH").unwrap());
        assert!(!format!("{value:?}").contains(value.expose()));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn files_must_be_private_and_are_trimmed_to_the_first_line() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key");
        std::fs::write(&path, "s3cret-token  \nsecond line\n").unwrap();
        let reference = r(&format!("file:{}", path.display()));
        let store = SecretStore::new();

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = store.resolve(&reference).await.unwrap_err().to_string();
        assert!(err.contains("chmod 600"), "{err}");
        assert!(!err.contains("s3cret-token"), "{err}");

        // The refusal is cached like a value (negative caching)...
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(store.resolve(&reference).await.is_err());
        // ...until it expires.
        store.slots.lock().clear();
        let secret = store.resolve(&reference).await.unwrap();
        assert_eq!(secret.expose(), "s3cret-token");

        // Rotation is picked up once the cache entry expires.
        std::fs::write(&path, "rotated\n").unwrap();
        store.slots.lock().clear();
        assert_eq!(store.resolve(&reference).await.unwrap().expose(), "rotated");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn empty_and_missing_files_are_unavailable() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty");
        std::fs::write(&path, "\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let store = SecretStore::new();
        assert!(
            store
                .resolve(&r(&format!("file:{}", path.display())))
                .await
                .unwrap_err()
                .to_string()
                .contains("empty")
        );
        assert!(
            store
                .resolve(&r("file:/definitely/not/here"))
                .await
                .is_err()
        );
    }

    fn source(text: &str) -> SecretSource {
        SecretSource::parse(&r(text)).unwrap()
    }

    #[tokio::test]
    async fn errors_never_name_where_a_secret_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        // A missing `security` program: the real keychain read and its error
        // text, never the person's keychain.
        let store = SecretStore::with_ttl(Duration::ZERO)
            .with_read_timeout(Duration::from_secs(2))
            .with_security_program(dir.path().join("no-security-program"));
        for (reference, marker) in [
            (
                "env:FLEET_SECRET_MARKER_UNSET".to_owned(),
                "FLEET_SECRET_MARKER_UNSET",
            ),
            (
                format!(
                    "file:{}",
                    dir.path().join("secret-marker-missing").display()
                ),
                "secret-marker-missing",
            ),
            (
                format!("file:{}", dir.path().display()),
                "not-in-text-anyway",
            ),
            (
                "keychain:fleet-marker-service/marker-account".to_owned(),
                "marker",
            ),
        ] {
            let text = store
                .resolve(&r(&reference))
                .await
                .expect_err("every reference here fails")
                .to_string();
            assert!(!text.contains(marker), "{text}");
            assert!(!text.contains(&*dir.path().to_string_lossy()), "{text}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_uncached_read_keeps_no_value() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("management.key");
        std::fs::write(&path, "management-key-value\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let reference = r(&format!("file:{}", path.display()));
        let store = SecretStore::new();
        let value = store.resolve_uncached(&reference).await.unwrap();
        assert_eq!(value.expose(), "management-key-value");
        assert!(store.slots.lock().is_empty(), "no slot, no cached value");
        // A cached read keeps it (the contrast).
        store.resolve(&reference).await.unwrap();
        assert!(!store.slots.lock().is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn logs_never_name_where_a_secret_is_kept() {
        use std::os::unix::fs::PermissionsExt as _;
        let logs = log_capture::logs();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("secret-location-marker");
        let reference = r(&format!("file:{}", path.display()));
        let store = SecretStore::with_ttl(Duration::ZERO);
        // Missing, then readable: a failure and a recovery are logged.
        assert!(store.resolve(&reference).await.is_err());
        std::fs::write(&path, "value\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(store.resolve(&reference).await.is_ok());
        let text = logs.text();
        assert!(text.contains("could not be read"), "{text}");
        assert!(text.contains("readable again"), "{text}");
        assert!(!text.contains("secret-location-marker"), "{text}");
        assert!(!text.contains(&dir.path().display().to_string()), "{text}");
    }

    #[tokio::test]
    async fn concurrent_resolvers_share_one_read_per_expiry() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = Arc::new(SecretStore::with_ttl(Duration::from_millis(150)));
        let reads = Arc::new(AtomicUsize::new(0));
        let src = source("keychain:svc/acct");
        let resolve = |store: Arc<SecretStore>, reads: Arc<AtomicUsize>, src: SecretSource| async move {
            store
                .cached("k", &src, || async move {
                    reads.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    Ok(Secret::new("v"))
                })
                .await
        };
        let burst = |n: usize| {
            let tasks: Vec<_> = (0..n)
                .map(|_| tokio::spawn(resolve(Arc::clone(&store), Arc::clone(&reads), src.clone())))
                .collect();
            async move {
                for t in tasks {
                    assert_eq!(t.await.unwrap().unwrap().expose(), "v");
                }
            }
        };
        burst(50).await;
        assert_eq!(reads.load(Ordering::SeqCst), 1, "one read for the burst");
        burst(50).await;
        assert_eq!(reads.load(Ordering::SeqCst), 1, "still fresh");
        tokio::time::sleep(Duration::from_millis(200)).await;
        burst(50).await;
        assert_eq!(reads.load(Ordering::SeqCst), 2, "one more after expiry");
    }

    #[tokio::test]
    async fn failures_are_cached_for_the_ttl_and_recovery_is_noticed() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = SecretStore::with_ttl(Duration::from_millis(100));
        let reads = AtomicUsize::new(0);
        let src = source("keychain:svc/acct");
        let fail = AtomicUsize::new(1);
        let read = || async {
            reads.fetch_add(1, Ordering::SeqCst);
            if fail.load(Ordering::SeqCst) == 1 {
                Err(SecretError::Unavailable("locked".into()))
            } else {
                Ok(Secret::new("back"))
            }
        };
        for _ in 0..25 {
            assert!(store.cached("k", &src, read).await.is_err());
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "a broken source is read once per TTL"
        );
        fail.store(0, Ordering::SeqCst);
        // Still the cached failure until the entry expires.
        assert!(store.cached("k", &src, read).await.is_err());
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            store.cached("k", &src, read).await.unwrap().expose(),
            "back"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_read_times_out_and_the_failure_is_cached() {
        let store =
            SecretStore::with_ttl(Duration::from_secs(5)).with_read_timeout(Duration::from_secs(8));
        let src = source("keychain:svc/acct");
        let started = tokio::time::Instant::now();
        let hang = || std::future::pending::<Result<Secret, SecretError>>();
        let err = store.cached("k", &src, hang).await.unwrap_err().to_string();
        assert!(err.contains("did not answer within 8 s"), "{err}");
        assert!(!err.contains("svc/acct"), "never the item: {err}");
        assert_eq!(started.elapsed(), Duration::from_secs(8));
        // The second caller gets the cached failure instantly, not another 8 s.
        let again = store.cached("k", &src, hang).await.unwrap_err().to_string();
        assert_eq!(again, err);
        assert_eq!(started.elapsed(), Duration::from_secs(8));
    }

    #[test]
    fn health_reports_changes_only() {
        let h = Health::default();
        assert_eq!(h.observe(true), None);
        assert_eq!(h.observe(false), Some(Transition::Failed));
        assert_eq!(h.observe(false), None);
        assert_eq!(h.observe(false), None);
        assert_eq!(h.observe(true), Some(Transition::Recovered));
        assert_eq!(h.observe(true), None);
    }

    #[cfg(unix)]
    mod files {
        use std::os::unix::fs::{PermissionsExt as _, symlink};

        use super::*;

        fn private(dir: &std::path::Path, name: &str, content: &[u8]) -> PathBuf {
            let path = dir.join(name);
            std::fs::write(&path, content).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            path
        }

        async fn resolve(path: &std::path::Path) -> Result<Secret, SecretError> {
            SecretStore::with_ttl(Duration::ZERO)
                .resolve(&r(&format!("file:{}", path.display())))
                .await
        }

        #[tokio::test]
        async fn a_symlinked_secret_file_is_refused() {
            let dir = tempfile::tempdir().unwrap();
            let target = private(dir.path(), "real", b"tok\n");
            let link = dir.path().join("link");
            symlink(&target, &link).unwrap();
            assert_eq!(resolve(&target).await.unwrap().expose(), "tok");
            let err = resolve(&link).await.unwrap_err().to_string();
            assert!(err.contains("symbolic link"), "{err}");
            assert!(!err.contains("tok\n"), "{err}");
        }

        #[tokio::test]
        async fn non_regular_files_are_refused_without_blocking() {
            let dir = tempfile::tempdir().unwrap();
            // A directory and a FIFO (opening a FIFO for reading would block
            // forever without O_NONBLOCK).
            assert!(resolve(dir.path()).await.is_err());
            let fifo = dir.path().join("fifo");
            let made = std::process::Command::new("mkfifo").arg(&fifo).status();
            if !made.is_ok_and(|s| s.success()) {
                return; // no `mkfifo` here; the directory case above ran
            }
            let err = tokio::time::timeout(Duration::from_secs(5), resolve(&fifo))
                .await
                .expect("a FIFO must not hang the read")
                .unwrap_err()
                .to_string();
            assert!(err.contains("not a file"), "{err}");
        }

        #[tokio::test]
        async fn oversized_files_are_refused_by_size_not_after_reading_them() {
            let dir = tempfile::tempdir().unwrap();
            let big = private(dir.path(), "big", &vec![b'x'; 4 * 1024 * 1024]);
            let err = resolve(&big).await.unwrap_err().to_string();
            assert!(err.contains("too large"), "{err}");
            // A file whose reported size is small but which grows is still
            // capped by the bounded read (exactly at the cap is fine).
            let at_cap = private(dir.path(), "cap", &vec![b'y'; MAX_SECRET_BYTES]);
            assert_eq!(
                resolve(&at_cap).await.unwrap().expose().len(),
                MAX_SECRET_BYTES
            );
            let over = private(dir.path(), "over", &vec![b'y'; MAX_SECRET_BYTES + 1]);
            assert!(
                resolve(&over)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("too large")
            );
        }

        #[tokio::test]
        async fn the_mode_check_judges_the_open_descriptor() {
            let dir = tempfile::tempdir().unwrap();
            let path = private(dir.path(), "k", b"tok\n");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
            let err = resolve(&path).await.unwrap_err().to_string();
            assert!(err.contains("chmod 600"), "{err}");
        }
    }

    #[cfg(windows)]
    mod win_files {
        use std::io::Write as _;

        use super::vault::{FileVault, Vault as _};
        use super::*;

        #[tokio::test]
        async fn file_references_cannot_read_vault_entries_or_hard_links() {
            let root = tempfile::tempdir().unwrap();
            let vault_dir = root.path().join("secrets");
            let v = FileVault::open(&vault_dir).unwrap();
            v.put("mcp/srv/env/TOK", &Secret::new("vault-secret-val"))
                .unwrap();
            let entry_path = vault_dir.join(FileVault::filename("mcp/srv/env/TOK"));

            let priv_dir = root.path().join("priv");
            let pd_h = crate::win_fs::create_private_dir(&priv_dir).unwrap();
            let good = priv_dir.join("good.txt");
            let mut f =
                crate::win_fs::create_private_file_new_in(&pd_h, std::ffi::OsStr::new("good.txt"))
                    .unwrap();
            f.write_all(b"plain-tok\n").unwrap();
            drop(f);

            let good_val = read_secret_file(&good, "the secret file", &vault_dir).unwrap();
            assert_eq!(good_val.expose(), "plain-tok");

            // Direct path to a vault entry is refused.
            let direct_err =
                read_secret_file(&entry_path, "the secret file", &vault_dir).unwrap_err();
            assert!(
                matches!(direct_err, SecretError::Invalid(ref m) if m.contains("secret vault")),
                "{direct_err}"
            );

            // Hard link to a vault entry is also refused by StableFileId.
            let hard = priv_dir.join("linked-vault.txt");
            std::fs::hard_link(&entry_path, &hard).unwrap();
            let link_err = read_secret_file(&hard, "the secret file", &vault_dir).unwrap_err();
            assert!(
                matches!(link_err, SecretError::Invalid(ref m) if m.contains("secret vault")),
                "{link_err}"
            );

            // End-to-end `SecretStore::resolve` via `//?/<drive>:/...` keeps the drive letter.
            let to_rooted = |p: &std::path::Path| -> String {
                let s = p.to_str().expect("utf-8 path");
                if let Some(rest) = s.strip_prefix(r"\\?\") {
                    format!("//?/{}", rest.replace('\\', "/"))
                } else if let Some(rest) = s.strip_prefix(r"\\") {
                    format!("//{}", rest.replace('\\', "/"))
                } else {
                    format!("//?/{}", s.replace('\\', "/"))
                }
            };
            let store = SecretStore::with_ttl(Duration::ZERO).with_vault_dir(vault_dir.clone());
            let got = store
                .resolve(&r(&format!("file:{}", to_rooted(&good))))
                .await
                .unwrap();
            assert_eq!(got.expose(), "plain-tok");
            let err = store
                .resolve(&r(&format!("file:{}", to_rooted(&entry_path))))
                .await
                .unwrap_err();
            assert!(
                matches!(err, SecretError::Invalid(ref m) if m.contains("secret vault")),
                "{err}"
            );
            let err = store
                .resolve(&r(&format!("file:{}", to_rooted(&hard))))
                .await
                .unwrap_err();
            assert!(
                matches!(err, SecretError::Invalid(ref m) if m.contains("secret vault")),
                "{err}"
            );

            // Hard-linked non-vault file is refused.
            let good_link = priv_dir.join("good-link.txt");
            std::fs::hard_link(&good, &good_link).unwrap();
            assert!(read_secret_file(&good_link, "the secret file", &vault_dir).is_err());
            std::fs::remove_file(&good_link).unwrap();

            // Non-private file (Everyone readable) is refused.
            vault::grant_everyone_for_test(&good, false).unwrap();
            assert!(read_secret_file(&good, "the secret file", &vault_dir).is_err());
        }

        fn mcp_bearer_config(reference: &str) -> fleet_core::mcp_servers::McpServerConfig {
            fleet_core::mcp_servers::McpServerConfig {
                name: "srv-1".parse().unwrap(),
                description: None,
                transport: fleet_core::mcp_servers::McpServerTransport::Http {
                    url: "https://example.com/mcp".into(),
                    headers: vec![],
                },
                auth: fleet_core::mcp_servers::McpAuth::Bearer {
                    secret: fleet_core::mcp_servers::SecretSlot::Ref(r(reference)),
                },
                source: fleet_core::mcp_servers::McpServerSource::User,
            }
        }

        fn create_junction(link: &std::path::Path, target: &std::path::Path) {
            let status = std::os::windows::process::CommandExt::creation_flags(
                std::process::Command::new("cmd.exe")
                    .args(["/C", "mklink", "/J"])
                    .arg(link)
                    .arg(target)
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null()),
                0x0800_0000,
            )
            .status()
            .unwrap();
            assert!(status.success());
        }

        #[tokio::test]
        async fn persisted_slash_rooted_mcp_file_reference_validates_and_resolves() {
            let root = tempfile::tempdir().unwrap();
            let vault_dir = root.path().join("vault");
            let priv_dir = root.path().join("priv");
            let pd_h = crate::win_fs::create_private_dir(&priv_dir).unwrap();
            let good = priv_dir.join("stored.txt");
            let mut f = crate::win_fs::create_private_file_new_in(
                &pd_h,
                std::ffi::OsStr::new("stored.txt"),
            )
            .unwrap();
            f.write_all(b"stored-tok\n").unwrap();
            drop(f);

            let stripped = fleet_core::file_uri::strip_verbatim(&good.to_string_lossy());
            let verbatim_slash = format!("file://?/{}", stripped.replace('\\', "/"));
            let mut cases = vec![verbatim_slash];
            if let Ok(cwd) = std::env::current_dir() {
                let cwd_s = fleet_core::file_uri::strip_verbatim(&cwd.to_string_lossy());
                if cwd_s.len() >= 2
                    && stripped.len() >= 3
                    && cwd_s.as_bytes()[..2].eq_ignore_ascii_case(&stripped.as_bytes()[..2])
                {
                    cases.push(format!("file:{}", stripped[2..].replace('\\', "/")));
                }
            }

            let store = SecretStore::with_ttl(Duration::ZERO)
                .with_vault_dir(vault_dir)
                .with_home_dir(root.path());
            for reference in cases {
                let cfg = mcp_bearer_config(&reference);
                assert!(cfg.validate().is_ok(), "{reference}");
                assert!(cfg.validate_for_write().is_err(), "{reference}");
                assert!(SecretSource::parse(&r(&reference)).is_ok(), "{reference}");
                assert!(
                    SecretSource::parse_for_write(&r(&reference)).is_err(),
                    "{reference}"
                );
                let val = store.resolve(&r(&reference)).await.unwrap();
                assert_eq!(val.expose(), "stored-tok", "{reference}");
            }

            for native in [format!("file:{stripped}"), r"file:~\priv\stored.txt".into()] {
                let cfg = mcp_bearer_config(&native);
                assert!(cfg.validate().is_ok(), "{native}");
                assert!(cfg.validate_for_write().is_ok(), "{native}");
                assert!(SecretSource::parse(&r(&native)).is_ok(), "{native}");
                assert!(
                    SecretSource::parse_for_write(&r(&native)).is_ok(),
                    "{native}"
                );
                let val = store.resolve(&r(&native)).await.unwrap();
                assert_eq!(val.expose(), "stored-tok", "{native}");
            }
        }

        #[tokio::test]
        async fn windows_drive_and_tilde_file_references_enforce_handle_guards() {
            let root = tempfile::tempdir().unwrap();
            let vault_dir = root.path().join("vault");
            let v = FileVault::open(&vault_dir).unwrap();
            v.put("mcp/srv/env/TOK", &Secret::new("vault-val")).unwrap();
            let vault_name = FileVault::filename("mcp/srv/env/TOK");

            let priv_dir = root.path().join("priv");
            let pd_h = crate::win_fs::create_private_dir(&priv_dir).unwrap();
            let good = priv_dir.join("good.txt");
            let mut f =
                crate::win_fs::create_private_file_new_in(&pd_h, std::ffi::OsStr::new("good.txt"))
                    .unwrap();
            f.write_all(b"plain-tok\n").unwrap();
            drop(f);

            let store = SecretStore::with_ttl(Duration::ZERO)
                .with_vault_dir(vault_dir.clone())
                .with_home_dir(root.path());
            let drive_ref = format!(
                "file:{}",
                fleet_core::file_uri::strip_verbatim(&good.to_string_lossy())
            );
            for ok_ref in [
                drive_ref.as_str(),
                r"file:~\priv\good.txt",
                "file:~/priv/good.txt",
            ] {
                assert_eq!(
                    store.resolve(&r(ok_ref)).await.unwrap().expose(),
                    "plain-tok",
                    "{ok_ref}"
                );
            }

            for blocked in [
                "file://127.0.0.1/share/tok",
                "file://?/UNC/127.0.0.1/share/tok",
                "file:~///127.0.0.1/share/tok",
                "file://./pipe/x",
                r"file:~/C:\x",
                "file:~/../x",
                r"file:~\priv",
            ] {
                assert!(store.resolve(&r(blocked)).await.is_err(), "{blocked}");
            }
            for direct_blocked in [
                r"\\127.0.0.1\share\tok",
                r"\\?\UNC\127.0.0.1\share\tok",
                r"\\.\pipe\x",
            ] {
                let err =
                    read_secret_file(std::path::Path::new(direct_blocked), "the file", &vault_dir)
                        .unwrap_err();
                assert!(
                    matches!(err, SecretError::Unavailable(ref m) if m.contains("local drive")),
                    "{direct_blocked}: {err}"
                );
            }

            let junc = root.path().join("junc");
            create_junction(&junc, &priv_dir);
            let junc_drive = format!(
                "file:{}",
                fleet_core::file_uri::strip_verbatim(&junc.join("good.txt").to_string_lossy())
            );
            assert!(store.resolve(&r(&junc_drive)).await.is_err());
            assert!(store.resolve(&r(r"file:~\junc\good.txt")).await.is_err());
            std::fs::remove_dir(&junc).unwrap();

            let vault_tilde = format!(r"file:~\vault\{vault_name}");
            let vault_err = store.resolve(&r(&vault_tilde)).await.unwrap_err();
            assert!(
                matches!(vault_err, SecretError::Invalid(ref m) if m.contains("vault")),
                "{vault_err}"
            );

            let link = priv_dir.join("hard.txt");
            std::fs::hard_link(&good, &link).unwrap();
            assert!(store.resolve(&r(r"file:~\priv\hard.txt")).await.is_err());
            std::fs::remove_file(&link).unwrap();

            vault::grant_everyone_for_test(&good, false).unwrap();
            assert!(store.resolve(&r(&drive_ref)).await.is_err());
            assert!(store.resolve(&r(r"file:~\priv\good.txt")).await.is_err());
        }

        #[tokio::test]
        async fn windows_secret_files_enforce_size_empty_dir_dotdot_and_uncached() {
            let root = tempfile::tempdir().unwrap();
            let vault_dir = root.path().join("secrets");
            let v = FileVault::open(&vault_dir).unwrap();
            v.put("mcp/srv/env/TOK", &Secret::new("vault-val")).unwrap();
            let vault_name = FileVault::filename("mcp/srv/env/TOK");
            let priv_dir = root.path().join("priv");
            let pd_h = crate::win_fs::create_private_dir(&priv_dir).unwrap();
            let mk = |name: &str, data: &[u8]| {
                let mut f =
                    crate::win_fs::create_private_file_new_in(&pd_h, std::ffi::OsStr::new(name))
                        .unwrap();
                f.write_all(data).unwrap();
                priv_dir.join(name)
            };
            let store = SecretStore::with_ttl(Duration::ZERO).with_vault_dir(vault_dir);
            let fref = |p: &std::path::Path| {
                r(&format!(
                    "file:{}",
                    fleet_core::file_uri::strip_verbatim(&p.to_string_lossy())
                ))
            };

            let at_cap = mk("cap.txt", &vec![b'y'; MAX_SECRET_BYTES]);
            assert_eq!(
                store.resolve(&fref(&at_cap)).await.unwrap().expose().len(),
                MAX_SECRET_BYTES
            );
            let over = mk("over.txt", &vec![b'x'; MAX_SECRET_BYTES + 1]);
            let over_err = store.resolve(&fref(&over)).await.unwrap_err().to_string();
            assert!(over_err.contains("too large"), "{over_err}");

            let empty = mk("empty.txt", b"\n");
            let empty_err = store.resolve(&fref(&empty)).await.unwrap_err().to_string();
            assert!(empty_err.contains("empty"), "{empty_err}");

            let dir_err = store
                .resolve(&fref(&priv_dir))
                .await
                .unwrap_err()
                .to_string();
            assert!(dir_err.contains("not a file"), "{dir_err}");

            std::fs::create_dir(root.path().join("other")).unwrap();
            let dotdot = root.path().join(r"other\..\secrets").join(&vault_name);
            let dd_err = store.resolve(&fref(&dotdot)).await.unwrap_err();
            assert!(
                matches!(dd_err, SecretError::Invalid(ref m) if m.contains("secret vault")),
                "{dd_err}"
            );

            let uncached_store = SecretStore::new().with_vault_dir(root.path().join("secrets"));
            let mgmt = mk("mgmt.txt", b"mgmt-tok\n");
            assert_eq!(
                uncached_store
                    .resolve_uncached(&fref(&mgmt))
                    .await
                    .unwrap()
                    .expose(),
                "mgmt-tok"
            );
            assert!(uncached_store.slots.lock().is_empty());

            assert!(matches!(
                expand_in_with(
                    r"~\priv\mgmt.txt",
                    Some(std::path::Path::new("rel")),
                    || None
                ),
                Err(SecretError::Unavailable(_))
            ));
        }
    }

    /// Needs the macOS login keychain (and may prompt): run by hand with
    /// `cargo test -p fleet-daemon keychain -- --ignored`.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    #[ignore = "reads the macOS login keychain"]
    async fn keychain_round_trip() {
        let service = format!("fleet-test-{}", std::process::id());
        let add = std::process::Command::new("/usr/bin/security")
            .args([
                "add-generic-password",
                "-s",
                &service,
                "-a",
                "acct",
                "-w",
                "kc-secret",
                "-U",
            ])
            .status()
            .unwrap();
        assert!(add.success());
        let store = SecretStore::new();
        let got = store.resolve(&r(&format!("keychain:{service}/acct"))).await;
        let _ = std::process::Command::new("/usr/bin/security")
            .args(["delete-generic-password", "-s", &service, "-a", "acct"])
            .status();
        assert_eq!(got.unwrap().expose(), "kc-secret");
        assert!(
            store
                .resolve(&r("keychain:fleet-test-missing/none"))
                .await
                .is_err()
        );
    }
}
