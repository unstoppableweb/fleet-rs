//! Unified directory identity, bounded off-lock probes, and pure in-memory
//! path-keyed maps for worktree tracking.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(windows)]
use std::os::windows::ffi::OsStrExt as _;

#[cfg(windows)]
pub(super) const IDENTITY_PROBE_DEADLINE: Duration = Duration::from_secs(2);
#[cfg(windows)]
const PROBE_BATCH_CONCURRENCY: usize = 16;
#[cfg(windows)]
static PROBE_SEMAPHORE: std::sync::LazyLock<std::sync::Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| {
        std::sync::Arc::new(tokio::sync::Semaphore::new(PROBE_BATCH_CONCURRENCY))
    });

#[cfg(windows)]
pub(super) async fn run_bounded_probe_at<T: Send + 'static>(
    sem: &std::sync::Arc<tokio::sync::Semaphore>,
    end: tokio::time::Instant,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let permit = tokio::time::timeout_at(end, std::sync::Arc::clone(sem).acquire_owned())
        .await
        .ok()?
        .ok()?;
    let run = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        with_blocking_probe_scope(f)
    });
    tokio::time::timeout_at(end, run).await.ok()?.ok()
}

#[cfg(windows)]
pub(super) async fn run_bounded_probe<T: Send + 'static>(
    deadline: Duration,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    run_bounded_probe_at(&PROBE_SEMAPHORE, tokio::time::Instant::now() + deadline, f).await
}

// ---- Per-lock and async-worker probe checks ------------------------------

#[cfg(all(windows, any(debug_assertions, test)))]
mod guard {
    use std::cell::Cell;
    use std::ops::{Deref, DerefMut};

    thread_local! {
        static LOCK_DEPTH: Cell<usize> = const { Cell::new(0) };
        static BLOCKING_PROBE_DEPTH: Cell<usize> = const { Cell::new(0) };
    }

    struct DepthGuard(&'static std::thread::LocalKey<Cell<usize>>);
    impl DepthGuard {
        fn enter(key: &'static std::thread::LocalKey<Cell<usize>>) -> Self {
            key.with(|d| d.set(d.get() + 1));
            Self(key)
        }
    }
    impl Drop for DepthGuard {
        fn drop(&mut self) {
            self.0.with(|d| d.set(d.get().saturating_sub(1)));
        }
    }

    pub(in crate::worktrees) fn with_blocking_probe_scope<R>(f: impl FnOnce() -> R) -> R {
        let _scope = DepthGuard::enter(&BLOCKING_PROBE_DEPTH);
        f()
    }

    pub(in crate::worktrees::identity) fn assert_probe_allowed() {
        assert_eq!(
            LOCK_DEPTH.with(Cell::get),
            0,
            "Windows filesystem probe executed while holding a worktree lock"
        );
        assert!(
            tokio::runtime::Handle::try_current().is_err()
                || BLOCKING_PROBE_DEPTH.with(Cell::get) > 0,
            "synchronous Windows filesystem probe executed on a Tokio async worker"
        );
    }

    macro_rules! impl_guard {
        ($name:ident, $inner:ty) => {
            pub(in crate::worktrees) struct $name<'a, T> {
                inner: $inner,
                _depth: DepthGuard,
            }
            impl<'a, T> $name<'a, T> {
                fn new(inner: $inner) -> Self {
                    Self {
                        inner,
                        _depth: DepthGuard::enter(&LOCK_DEPTH),
                    }
                }
            }
            impl<T> Deref for $name<'_, T> {
                type Target = T;
                fn deref(&self) -> &T {
                    &self.inner
                }
            }
        };
        ($name:ident, $inner:ty, mut) => {
            impl_guard!($name, $inner);
            impl<T> DerefMut for $name<'_, T> {
                fn deref_mut(&mut self) -> &mut T {
                    &mut self.inner
                }
            }
        };
    }

    impl_guard!(GuardedRwRead, parking_lot::RwLockReadGuard<'a, T>);
    impl_guard!(GuardedRwWrite, parking_lot::RwLockWriteGuard<'a, T>, mut);
    impl_guard!(GuardedMutexGuard, parking_lot::MutexGuard<'a, T>, mut);
    impl_guard!(GuardedAsyncMutexGuard, tokio::sync::MutexGuard<'a, T>, mut);

    #[derive(Debug, Default)]
    pub(in crate::worktrees) struct GuardedRwLock<T>(parking_lot::RwLock<T>);
    impl<T> GuardedRwLock<T> {
        pub(in crate::worktrees) fn new(v: T) -> Self {
            Self(parking_lot::RwLock::new(v))
        }
        pub(in crate::worktrees) fn read(&self) -> GuardedRwRead<'_, T> {
            GuardedRwRead::new(self.0.read())
        }
        pub(in crate::worktrees) fn write(&self) -> GuardedRwWrite<'_, T> {
            GuardedRwWrite::new(self.0.write())
        }
        #[cfg(feature = "test-support")]
        pub(in crate::worktrees) fn try_write(&self) -> Option<GuardedRwWrite<'_, T>> {
            Some(GuardedRwWrite::new(self.0.try_write()?))
        }
    }

    #[derive(Debug, Default)]
    pub(in crate::worktrees) struct GuardedMutex<T>(parking_lot::Mutex<T>);
    impl<T> GuardedMutex<T> {
        pub(in crate::worktrees) fn new(v: T) -> Self {
            Self(parking_lot::Mutex::new(v))
        }
        pub(in crate::worktrees) fn lock(&self) -> GuardedMutexGuard<'_, T> {
            GuardedMutexGuard::new(self.0.lock())
        }
    }

    #[derive(Debug, Default)]
    pub(in crate::worktrees) struct GuardedAsyncMutex<T>(tokio::sync::Mutex<T>);
    impl<T> GuardedAsyncMutex<T> {
        pub(in crate::worktrees) fn new(v: T) -> Self {
            Self(tokio::sync::Mutex::new(v))
        }
        pub(in crate::worktrees) async fn lock(&self) -> GuardedAsyncMutexGuard<'_, T> {
            GuardedAsyncMutexGuard::new(self.0.lock().await)
        }
    }
}

#[cfg(not(all(windows, any(debug_assertions, test))))]
mod guard {
    pub(in crate::worktrees) type GuardedRwLock<T> = parking_lot::RwLock<T>;
    pub(in crate::worktrees) type GuardedMutex<T> = parking_lot::Mutex<T>;
    pub(in crate::worktrees) type GuardedAsyncMutex<T> = tokio::sync::Mutex<T>;
    pub(in crate::worktrees) fn with_blocking_probe_scope<R>(f: impl FnOnce() -> R) -> R {
        f()
    }
}

pub(super) use guard::{GuardedAsyncMutex, GuardedMutex, GuardedRwLock, with_blocking_probe_scope};

// ---- Windows identity & exact path normalization ---------------------------

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum WindowsAuthority {
    Local,
    Unc(String),
}

#[cfg(windows)]
pub(super) type WindowsDirId = (WindowsAuthority, fleet_core::win_fs::StableFileId);

/// Separator-, verbatim-, trailing-separator-, and drive-letter-normalized
/// UTF-16 path keeping exact component casing.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ExactNormPath(Vec<u16>);

#[cfg(windows)]
impl ExactNormPath {
    pub(super) fn from_path(path: &Path) -> Self {
        let mut units = norm_sep_wide(path);
        units.truncate(trim_trailing_seps(&units).len());
        if units.len() >= 2
            && let Ok(drive) = u8::try_from(units[0])
            && drive.is_ascii_alphabetic()
            && units[1] == u16::from(b':')
        {
            units[0] = u16::from(drive.to_ascii_uppercase());
        }
        Self(units)
    }

    pub(super) fn starts_with(&self, prefix: &Self) -> bool {
        let (p, d) = (&self.0, &prefix.0);
        !d.is_empty()
            && (p == d
                || (p.len() > d.len()
                    && p[..d.len()] == *d
                    && (d.last() == Some(&u16::from(b'\\')) || p[d.len()] == u16::from(b'\\'))))
    }

    pub(super) fn encode_hex(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(self.0.len() * 4);
        for &unit in &self.0 {
            let _ = write!(out, "{unit:04x}");
        }
        out
    }
}

#[cfg(windows)]
fn eq_ascii_wide(slice: &[u16], literal: &[u8]) -> bool {
    slice.len() == literal.len()
        && slice
            .iter()
            .zip(literal)
            .all(|(&u, &b)| u8::try_from(u).is_ok_and(|c| c.eq_ignore_ascii_case(&b)))
}

#[cfg(windows)]
fn trim_trailing_seps(units: &[u16]) -> &[u16] {
    let sep = u16::from(b'\\');
    let mut end = units.len();
    while end > 0 && units[end - 1] == sep {
        end -= 1;
    }
    let trimmed = &units[..end];
    if trimmed.is_empty() && units.first() == Some(&sep) {
        return &units[..1];
    }
    let is_drive = trimmed.len() == 2
        && u8::try_from(trimmed[0]).is_ok_and(|c| c.is_ascii_alphabetic())
        && trimmed[1] == u16::from(b':');
    if is_drive && units.len() > 2 {
        &units[..3]
    } else {
        trimmed
    }
}

#[cfg(windows)]
fn norm_sep_wide(path: &Path) -> Vec<u16> {
    let mut raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    let (slash, backslash) = (u16::from(b'/'), u16::from(b'\\'));
    if raw.len() >= 4 && eq_ascii_wide(&raw[..4], br"\\?\") {
        if raw.contains(&slash) {
            return raw;
        }
        if raw.len() >= 8 && eq_ascii_wide(&raw[..8], br"\\?\UNC\") {
            let mut out = Vec::with_capacity(raw.len() - 6);
            out.extend_from_slice(&[backslash, backslash]);
            out.extend_from_slice(&raw[8..]);
            return out;
        }
        return raw[4..].to_vec();
    }
    raw.iter_mut()
        .filter(|u| **u == slash)
        .for_each(|u| *u = backslash);
    raw
}

#[cfg(windows)]
pub(super) fn windows_authority_from_final(final_path: &Path) -> std::io::Result<WindowsAuthority> {
    use std::path::{Component, Prefix};
    let bad = |msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg);
    let Some(Component::Prefix(prefix)) = final_path.components().next() else {
        return Err(bad("missing Windows filesystem authority"));
    };
    match prefix.kind() {
        Prefix::Disk(_) | Prefix::VerbatimDisk(_) => Ok(WindowsAuthority::Local),
        Prefix::UNC(server, _) | Prefix::VerbatimUNC(server, _) => server
            .to_str()
            .filter(|host| !host.is_empty())
            .map(|host| WindowsAuthority::Unc(host.to_ascii_lowercase()))
            .ok_or_else(|| bad("invalid UNC server authority")),
        _ => Err(bad("unrecognized Windows filesystem authority")),
    }
}

// ---- Bounded directory & file probes ---------------------------------------

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DirProbe {
    Live {
        id: WindowsDirId,
        final_exact: ExactNormPath,
    },
    NotFound,
    Indeterminate(std::io::ErrorKind),
}

#[cfg(windows)]
#[derive(Debug, Clone)]
struct ResolvedWin {
    raw: PathBuf,
    exact: ExactNormPath,
    probe: DirProbe,
}

/// Off-lock resolved directory identity handed to pure in-memory maps and
/// ownership checks. On non-Windows platforms this wraps the path with zero I/O.
#[derive(Debug, Clone)]
#[cfg_attr(not(windows), derive(PartialEq, Eq, Hash))]
pub(super) struct ResolvedPath {
    #[cfg(windows)]
    inner: Box<ResolvedWin>,
    #[cfg(not(windows))]
    raw: PathBuf,
}

impl ResolvedPath {
    pub(super) fn as_path(&self) -> &Path {
        #[cfg(windows)]
        {
            &self.inner.raw
        }
        #[cfg(not(windows))]
        {
            &self.raw
        }
    }

    pub(super) fn from_unprobed(path: impl Into<PathBuf>) -> Self {
        #[cfg(windows)]
        {
            Self::from_probe(path, DirProbe::NotFound)
        }
        #[cfg(not(windows))]
        Self { raw: path.into() }
    }

    pub(super) fn resolve_blocking(path: impl Into<PathBuf>) -> Self {
        let raw = path.into();
        #[cfg(windows)]
        {
            let probe = probe_dir(&raw);
            Self::from_probe(raw, probe)
        }
        #[cfg(not(windows))]
        Self { raw }
    }

    pub(super) async fn resolve_async(path: impl Into<PathBuf>) -> Self {
        #[cfg(windows)]
        {
            Self::resolve_with_deadline(path, IDENTITY_PROBE_DEADLINE).await
        }
        #[cfg(not(windows))]
        std::future::ready(Self { raw: path.into() }).await
    }

    pub(super) async fn resolve_batch_async(paths: Vec<PathBuf>, deadline: Duration) -> Vec<Self> {
        #[cfg(windows)]
        {
            use futures::StreamExt as _;
            let end = tokio::time::Instant::now() + deadline;
            let tasks: Vec<_> = paths
                .into_iter()
                .map(|p| Self::resolve_with_deadline_at(p, end))
                .collect();
            futures::stream::iter(tasks)
                .buffered(PROBE_BATCH_CONCURRENCY)
                .collect()
                .await
        }
        #[cfg(not(windows))]
        {
            let _ = deadline;
            std::future::ready(paths.into_iter().map(|raw| Self { raw }).collect()).await
        }
    }
}

#[cfg(windows)]
impl ResolvedPath {
    pub(super) fn from_probe(path: impl Into<PathBuf>, probe: DirProbe) -> Self {
        let raw = path.into();
        let exact = ExactNormPath::from_path(&raw);
        Self {
            inner: Box::new(ResolvedWin { raw, exact, probe }),
        }
    }
    pub(super) fn exact(&self) -> &ExactNormPath {
        &self.inner.exact
    }
    pub(super) fn probe(&self) -> &DirProbe {
        &self.inner.probe
    }
    pub(super) fn dir_id(&self) -> Option<&WindowsDirId> {
        match &self.inner.probe {
            DirProbe::Live { id, .. } => Some(id),
            _ => None,
        }
    }
    pub(super) fn final_exact(&self) -> Option<&ExactNormPath> {
        match &self.inner.probe {
            DirProbe::Live { final_exact, .. } => Some(final_exact),
            _ => None,
        }
    }
    pub(super) fn dir_key(&self) -> DirKey {
        match &self.inner.probe {
            DirProbe::Live { id, .. } => DirKey::Live(id.clone()),
            _ => DirKey::Path(self.inner.exact.clone()),
        }
    }
    pub(super) async fn resolve_with_deadline(
        path: impl Into<PathBuf>,
        deadline: Duration,
    ) -> Self {
        Self::resolve_with_deadline_at(path, tokio::time::Instant::now() + deadline).await
    }

    pub(super) async fn resolve_with_deadline_at(
        path: impl Into<PathBuf>,
        end: tokio::time::Instant,
    ) -> Self {
        let raw = path.into();
        let probe_path = raw.clone();
        run_bounded_probe_at(&PROBE_SEMAPHORE, end, move || {
            Self::resolve_blocking(probe_path)
        })
        .await
        .unwrap_or_else(|| {
            Self::from_probe(raw, DirProbe::Indeterminate(std::io::ErrorKind::TimedOut))
        })
    }
}

/// Three-valued sameness outcome for [`compare_dir_probes`].
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirMatch {
    Same,
    Distinct,
    Indeterminate,
}

/// Single owning sameness rule for two Windows directory probes.
#[cfg(windows)]
pub(super) fn compare_dir_probes(a: &ResolvedPath, b: &ResolvedPath) -> DirMatch {
    match (&a.inner.probe, &b.inner.probe) {
        (DirProbe::Live { id: ia, .. }, DirProbe::Live { id: ib, .. }) => {
            if ia == ib {
                DirMatch::Same
            } else {
                DirMatch::Distinct
            }
        }
        (DirProbe::Live { .. }, DirProbe::NotFound)
        | (DirProbe::NotFound, DirProbe::Live { .. }) => DirMatch::Distinct,
        (DirProbe::NotFound, DirProbe::NotFound) => {
            if a.inner.exact == b.inner.exact {
                DirMatch::Same
            } else {
                DirMatch::Distinct
            }
        }
        _ => DirMatch::Indeterminate,
    }
}

#[cfg(windows)]
fn open_and_identify(
    path: &Path,
    expect_dir: bool,
) -> std::io::Result<(WindowsDirId, ExactNormPath)> {
    use std::os::windows::fs::OpenOptionsExt as _;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

    #[cfg(any(debug_assertions, test))]
    guard::assert_probe_allowed();
    let mut opts = std::fs::OpenOptions::new();
    opts.access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL);
    if expect_dir {
        opts.custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    }
    let file = opts.open(path)?;
    let final_path = fleet_core::win_fs::handle_final_path(&file)?;
    let identity = fleet_core::win_fs::file_identity(&file)?;
    if expect_dir && !identity.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotADirectory,
            "expected a directory",
        ));
    }
    if !expect_dir && identity.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::IsADirectory,
            "expected a regular file",
        ));
    }
    Ok((
        (
            windows_authority_from_final(&final_path)?,
            identity.stable_id()?,
        ),
        ExactNormPath::from_path(&final_path),
    ))
}

#[cfg(windows)]
pub(super) fn probe_dir(path: &Path) -> DirProbe {
    match open_and_identify(path, true) {
        Ok((id, final_exact)) => DirProbe::Live { id, final_exact },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => DirProbe::NotFound,
        Err(e) => DirProbe::Indeterminate(e.kind()),
    }
}

#[cfg(all(windows, test))]
pub(super) fn same_dir_identity_with(
    a: &Path,
    b: &Path,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<WindowsDirId>,
) -> bool {
    matches!((id_fn(a), id_fn(b)), (Ok(ia), Ok(ib)) if ia == ib)
}

pub(super) fn same_dir_identity(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let (ra, rb) = (
            ResolvedPath::resolve_blocking(a),
            ResolvedPath::resolve_blocking(b),
        );
        matches!(ra.probe(), DirProbe::Live { .. })
            && compare_dir_probes(&ra, &rb) == DirMatch::Same
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

pub(super) async fn same_dir_identity_async(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let (ra, rb) = tokio::join!(
            ResolvedPath::resolve_async(a),
            ResolvedPath::resolve_async(b)
        );
        matches!(ra.probe(), DirProbe::Live { .. })
            && compare_dir_probes(&ra, &rb) == DirMatch::Same
    }
    #[cfg(not(windows))]
    std::future::ready(a == b).await
}

pub(super) async fn same_file_identity_async(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let (a, b) = (a.to_path_buf(), b.to_path_buf());
        run_bounded_probe(IDENTITY_PROBE_DEADLINE, move || {
            matches!(
                (open_and_identify(&a, false), open_and_identify(&b, false)),
                (Ok((ia, _)), Ok((ib, _))) if ia == ib
            )
        })
        .await
        .unwrap_or(false)
    }
    #[cfg(not(windows))]
    std::future::ready(a == b).await
}

pub(super) fn same_resolved_slot(a: &ResolvedPath, b: &ResolvedPath) -> bool {
    #[cfg(windows)]
    match (a.probe(), b.probe()) {
        (DirProbe::Live { id: ia, .. }, DirProbe::Live { id: ib, .. }) => ia == ib,
        (DirProbe::Live { final_exact, .. }, DirProbe::NotFound) => {
            a.exact() == b.exact() || final_exact == b.exact()
        }
        (DirProbe::NotFound, DirProbe::Live { final_exact, .. }) => {
            a.exact() == b.exact() || a.exact() == final_exact
        }
        _ => a.exact() == b.exact(),
    }
    #[cfg(not(windows))]
    {
        a.as_path() == b.as_path()
    }
}

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum DirKey {
    Live(WindowsDirId),
    Path(ExactNormPath),
}

#[cfg(windows)]
impl DirKey {
    pub(super) fn lock_segment(&self) -> String {
        match self {
            Self::Live((WindowsAuthority::Local, (vol, fid))) => {
                format!("id:local:{vol:016x}:{fid:032x}")
            }
            Self::Live((WindowsAuthority::Unc(host), (vol, fid))) => {
                format!(
                    "id:unc:{}:{vol:016x}:{fid:032x}",
                    data_encoding::HEXLOWER.encode(host.as_bytes())
                )
            }
            Self::Path(exact) => format!("path:{}", exact.encode_hex()),
        }
    }
}

// ---- Pure in-memory PathMap<V> (zero remembered aliases, zero I/O) ---------

#[cfg(windows)]
#[derive(Debug)]
struct PathSlot<V> {
    dir_id: Option<WindowsDirId>,
    final_exact: Option<ExactNormPath>,
    value: V,
}

#[cfg(windows)]
#[derive(Debug)]
struct PathMapInner<V> {
    by_exact: HashMap<ExactNormPath, PathSlot<V>>,
    by_id: HashMap<WindowsDirId, ExactNormPath>,
}

#[cfg(windows)]
#[derive(Debug)]
pub(super) struct PathMap<V>(Box<PathMapInner<V>>);

#[cfg(not(windows))]
#[derive(Debug)]
pub(super) struct PathMap<V>(HashMap<PathBuf, V>);

impl<V> Default for PathMap<V> {
    fn default() -> Self {
        #[cfg(windows)]
        {
            Self(Box::new(PathMapInner {
                by_exact: HashMap::new(),
                by_id: HashMap::new(),
            }))
        }
        #[cfg(not(windows))]
        Self(HashMap::new())
    }
}

impl<V> PathMap<V> {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn entry_or_default(&mut self, path: &ResolvedPath) -> &mut V
    where
        V: Default,
    {
        self.entry_or_insert_with(path, V::default)
    }

    pub(super) fn contains_key(&self, path: &ResolvedPath) -> bool {
        self.get(path).is_some()
    }
}

#[cfg(not(windows))]
impl<V> PathMap<V> {
    pub(super) fn get(&self, path: &ResolvedPath) -> Option<&V> {
        self.0.get(path.as_path())
    }
    pub(super) fn get_mut(&mut self, path: &ResolvedPath) -> Option<&mut V> {
        self.0.get_mut(path.as_path())
    }
    pub(super) fn insert(&mut self, path: &ResolvedPath, value: V) -> Option<V> {
        self.0.insert(path.as_path().to_path_buf(), value)
    }
    pub(super) fn remove(&mut self, path: &ResolvedPath) -> Option<V> {
        self.0.remove(path.as_path())
    }
    pub(super) fn entry_or_insert_with(
        &mut self,
        path: &ResolvedPath,
        default: impl FnOnce() -> V,
    ) -> &mut V {
        self.0
            .entry(path.as_path().to_path_buf())
            .or_insert_with(default)
    }
    pub(super) fn rebind_live(_map: &mut Self, _path: &ResolvedPath) {}
    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.0.values()
    }
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(windows)]
impl<V> PathMap<V> {
    pub(super) fn get(&self, path: &ResolvedPath) -> Option<&V> {
        self.0
            .by_exact
            .get(self.lookup_key(path)?)
            .map(|s| &s.value)
    }

    pub(super) fn get_mut(&mut self, path: &ResolvedPath) -> Option<&mut V> {
        let key = self.lookup_key(path)?.clone();
        self.0.by_exact.get_mut(&key).map(|s| &mut s.value)
    }

    pub(super) fn insert(&mut self, path: &ResolvedPath, value: V) -> Option<V> {
        if let Some(primary) = self.resolve_for_write(path) {
            return self
                .0
                .by_exact
                .get_mut(&primary)
                .map(|s| std::mem::replace(&mut s.value, value));
        }
        let (dir_id, final_exact) = self.register_fresh_meta(path);
        self.0.by_exact.insert(
            path.exact().clone(),
            PathSlot {
                dir_id,
                final_exact,
                value,
            },
        );
        None
    }

    pub(super) fn remove(&mut self, path: &ResolvedPath) -> Option<V> {
        let primary = self.lookup_key(path)?.clone();
        let slot = self.0.by_exact.remove(&primary)?;
        if let Some(id) = slot.dir_id
            && self.0.by_id.get(&id) == Some(&primary)
        {
            self.0.by_id.remove(&id);
        }
        Some(slot.value)
    }

    pub(super) fn entry_or_insert_with(
        &mut self,
        path: &ResolvedPath,
        default: impl FnOnce() -> V,
    ) -> &mut V {
        let (key, meta) = match self.resolve_for_write(path) {
            Some(primary) => (primary, (None, None)),
            None => (path.exact().clone(), self.register_fresh_meta(path)),
        };
        &mut self
            .0
            .by_exact
            .entry(key)
            .or_insert_with(|| PathSlot {
                dir_id: meta.0,
                final_exact: meta.1,
                value: default(),
            })
            .value
    }

    pub(super) fn rebind_live(map: &mut Self, path: &ResolvedPath) {
        if matches!(path.probe(), DirProbe::Live { .. }) {
            let _ = map.resolve_for_write(path);
        }
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        self.0.by_exact.values().map(|s| &s.value)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.by_exact.is_empty()
    }

    #[cfg(test)]
    pub(super) fn backing_counts(&self) -> (usize, usize) {
        (self.0.by_exact.len(), self.0.by_id.len())
    }

    fn id_matches_final(&self, primary: &ExactNormPath, final_exact: &ExactNormPath) -> bool {
        self.0
            .by_exact
            .get(primary)
            .is_some_and(|s| s.final_exact.as_ref() == Some(final_exact))
    }

    fn find_exact_or_unbound_final(
        &self,
        path: &ResolvedPath,
        final_exact: &ExactNormPath,
    ) -> Option<&ExactNormPath> {
        if let Some((key, _)) = self.0.by_exact.get_key_value(path.exact()) {
            return Some(key);
        }
        (final_exact != path.exact())
            .then(|| self.0.by_exact.get_key_value(final_exact))
            .flatten()
            .filter(|(_, slot)| slot.dir_id.is_none())
            .map(|(key, _)| key)
    }

    fn lookup_key(&self, path: &ResolvedPath) -> Option<&ExactNormPath> {
        if let DirProbe::Live { id, final_exact } = path.probe() {
            if let Some(primary) = self.0.by_id.get(id)
                && self.id_matches_final(primary, final_exact)
            {
                return Some(primary);
            }
            return self.find_exact_or_unbound_final(path, final_exact);
        }
        self.0.by_exact.get_key_value(path.exact()).map(|(k, _)| k)
    }

    fn bind_slot_id(
        &mut self,
        primary: &ExactNormPath,
        new_id: WindowsDirId,
        final_exact: ExactNormPath,
    ) {
        if let Some(old) = self.0.by_exact.get(primary).and_then(|s| s.dir_id.clone())
            && old != new_id
            && self.0.by_id.get(&old) == Some(primary)
        {
            self.0.by_id.remove(&old);
        }
        if let Some(slot) = self.0.by_exact.get_mut(primary) {
            slot.dir_id = Some(new_id.clone());
            slot.final_exact = Some(final_exact);
        }
        self.0.by_id.insert(new_id, primary.clone());
    }

    fn resolve_for_write(&mut self, path: &ResolvedPath) -> Option<ExactNormPath> {
        if let DirProbe::Live { id, final_exact } = path.probe() {
            if let Some(primary) = self.0.by_id.get(id).cloned() {
                if self.id_matches_final(&primary, final_exact) {
                    return Some(primary);
                }
                self.0.by_id.remove(id);
                if let Some(slot) = self.0.by_exact.get_mut(&primary)
                    && slot.dir_id.as_ref() == Some(id)
                {
                    slot.dir_id = None;
                    slot.final_exact = None;
                }
            }
            if let Some(primary) = self.find_exact_or_unbound_final(path, final_exact).cloned() {
                self.bind_slot_id(&primary, id.clone(), final_exact.clone());
                return Some(primary);
            }
            return None;
        }
        self.0
            .by_exact
            .contains_key(path.exact())
            .then(|| path.exact().clone())
    }

    fn register_fresh_meta(
        &mut self,
        path: &ResolvedPath,
    ) -> (Option<WindowsDirId>, Option<ExactNormPath>) {
        match path.probe() {
            DirProbe::Live { id, final_exact } => {
                self.0.by_id.insert(id.clone(), path.exact().clone());
                (Some(id.clone()), Some(final_exact.clone()))
            }
            _ => (None, None),
        }
    }
}
