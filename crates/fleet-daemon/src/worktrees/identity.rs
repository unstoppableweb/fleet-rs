//! Unified directory identity and path-keyed maps for worktree tracking.
//!
//! On Windows, paths differing only in case refer to the same directory only
//! when their filesystem identities match (authority plus stable file id).
//! Distinct canonical roots stay separate keys, and all UTF-16 code units hash
//! losslessly without collapsing non-ASCII units to a single sentinel.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[cfg(windows)]
use std::ffi::OsString;
#[cfg(windows)]
use std::os::windows::ffi::{OsStrExt as _, OsStringExt as _};

/// Authority prefix of a resolved Windows final path.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum WindowsAuthority {
    Local,
    Unc(String),
}

/// Stable Windows directory identity combining filesystem authority and file id.
#[cfg(windows)]
pub(super) type WindowsDirId = (WindowsAuthority, fleet_core::win_fs::StableFileId);

/// Separator-, verbatim-, and drive-letter-normalized UTF-16 path with exact
/// component casing.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ExactNormPath(Vec<u16>);

#[cfg(windows)]
impl ExactNormPath {
    pub(super) fn from_path(path: &Path) -> Self {
        let mut units = norm_sep_wide(path);
        let trimmed_len = trim_trailing_seps(&units).len();
        units.truncate(trimmed_len);
        if units.len() >= 2
            && let Ok(drive) = u8::try_from(units[0])
            && drive.is_ascii_alphabetic()
            && units[1] == u16::from(b':')
        {
            units[0] = u16::from(drive.to_ascii_uppercase());
        }
        Self(units)
    }

    pub(super) fn units(&self) -> &[u16] {
        &self.0
    }

    pub(super) fn to_path_buf(&self) -> PathBuf {
        PathBuf::from(OsString::from_wide(&self.0))
    }

    pub(super) fn encode_hex(&self) -> String {
        let mut out = String::with_capacity(self.0.len() * 4);
        for &unit in &self.0 {
            use std::fmt::Write as _;
            let _ = write!(out, "{unit:04x}");
        }
        out
    }
}

/// Lossless 1:1 case-folded UTF-16 path used to index case-variant candidates
/// without collapsing non-ASCII units to a shared sentinel.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct LosslessCiPath(Vec<u16>);

#[cfg(windows)]
impl LosslessCiPath {
    pub(super) fn from_exact(exact: &ExactNormPath) -> Self {
        Self(
            exact
                .units()
                .iter()
                .map(|&unit| fold_win_unit(unit))
                .collect(),
        )
    }

    #[cfg(test)]
    pub(super) fn from_path(path: &Path) -> Self {
        Self::from_exact(&ExactNormPath::from_path(path))
    }
}

#[cfg(windows)]
fn fold_win_unit(unit: u16) -> u16 {
    if let Ok(byte) = u8::try_from(unit)
        && byte.is_ascii()
    {
        return u16::from(byte.to_ascii_uppercase());
    }
    if let Some(ch) = char::from_u32(u32::from(unit)) {
        let mut upper = ch.to_uppercase();
        if let (Some(first), None) = (upper.next(), upper.next())
            && !first.is_ascii()
            && let Ok(folded) = u16::try_from(u32::from(first))
        {
            return folded;
        }
    }
    unit
}

#[cfg(windows)]
fn eq_ascii_wide(slice: &[u16], literal: &[u8]) -> bool {
    slice.len() == literal.len()
        && slice
            .iter()
            .zip(literal)
            .all(|(&unit, &byte)| u8::try_from(unit).is_ok_and(|c| c.eq_ignore_ascii_case(&byte)))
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
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    let slash = u16::from(b'/');
    let backslash = u16::from(b'\\');
    if raw.len() >= 4 && eq_ascii_wide(&raw[..4], br"\\?\") {
        if raw.contains(&slash) {
            return raw;
        }
        if raw.len() >= 8 && eq_ascii_wide(&raw[..8], br"\\?\UNC\") {
            let mut out = Vec::with_capacity(raw.len() - 6);
            out.push(backslash);
            out.push(backslash);
            out.extend_from_slice(&raw[8..]);
            return out;
        }
        return raw[4..].to_vec();
    }
    let mut out = raw;
    for unit in &mut out {
        if *unit == slash {
            *unit = backslash;
        }
    }
    out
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

#[cfg(windows)]
fn handle_dir_id_and_final(file: &std::fs::File) -> std::io::Result<(WindowsDirId, ExactNormPath)> {
    let final_path = fleet_core::win_fs::handle_final_path(file)?;
    let identity = fleet_core::win_fs::file_identity(file)?;
    if !identity.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotADirectory,
            "expected a directory",
        ));
    }
    let stable = identity.stable_id()?;
    let authority = windows_authority_from_final(&final_path)?;
    let exact = ExactNormPath::from_path(&final_path);
    Ok(((authority, stable), exact))
}

#[cfg(windows)]
fn handle_dir_id(file: &std::fs::File) -> std::io::Result<WindowsDirId> {
    handle_dir_id_and_final(file).map(|(id, _)| id)
}

#[cfg(windows)]
fn handle_file_id(file: &std::fs::File) -> std::io::Result<WindowsDirId> {
    let final_path = fleet_core::win_fs::handle_final_path(file)?;
    let identity = fleet_core::win_fs::file_identity(file)?;
    if identity.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::IsADirectory,
            "expected a regular file",
        ));
    }
    let stable = identity.stable_id()?;
    Ok((windows_authority_from_final(&final_path)?, stable))
}

#[cfg(windows)]
fn lookup_dir_id_with<T>(
    path: &Path,
    id_of: impl FnOnce(&std::fs::File) -> std::io::Result<T>,
) -> std::io::Result<Option<T>> {
    use std::os::windows::fs::OpenOptionsExt as _;

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    match std::fs::OpenOptions::new()
        .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
    {
        Ok(file) => id_of(&file).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
pub(super) fn dir_id(path: &Path) -> std::io::Result<WindowsDirId> {
    lookup_dir_id_with(path, handle_dir_id)?.ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

#[cfg(windows)]
pub(super) fn lookup_dir_id(path: &Path) -> Option<WindowsDirId> {
    lookup_dir_id_with(path, handle_dir_id).ok().flatten()
}

#[cfg(windows)]
pub(super) fn lookup_dir_id_and_final(path: &Path) -> Option<(WindowsDirId, ExactNormPath)> {
    lookup_dir_id_with(path, handle_dir_id_and_final)
        .ok()
        .flatten()
}

#[cfg(windows)]
pub(super) fn file_id(path: &Path) -> std::io::Result<WindowsDirId> {
    use std::os::windows::fs::OpenOptionsExt as _;

    let file = std::fs::OpenOptions::new()
        .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL)
        .open(path)?;
    handle_file_id(&file)
}

#[cfg(windows)]
pub(super) fn same_dir_identity_with(
    a: &Path,
    b: &Path,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<WindowsDirId>,
) -> bool {
    matches!((id_fn(a), id_fn(b)), (Ok(ia), Ok(ib)) if ia == ib)
}

/// Checks whether two paths refer to the same live directory.
pub(super) fn same_dir_identity(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        same_dir_identity_with(a, b, dir_id)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

/// Async wrapper for [`same_dir_identity`] that runs the Windows filesystem
/// lookup on Tokio's blocking pool.
pub(super) async fn same_dir_identity_async(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let a = a.to_path_buf();
        let b = b.to_path_buf();
        tokio::task::spawn_blocking(move || same_dir_identity(&a, &b))
            .await
            .unwrap_or(false)
    }
    #[cfg(not(windows))]
    {
        std::future::ready(a == b).await
    }
}

/// Checks whether two paths refer to the same live regular file.
#[cfg(windows)]
pub(super) fn same_file_identity(a: &Path, b: &Path) -> bool {
    same_dir_identity_with(a, b, file_id)
}

/// Async wrapper checking whether two paths refer to the same live regular file.
pub(super) async fn same_file_identity_async(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let a = a.to_path_buf();
        let b = b.to_path_buf();
        tokio::task::spawn_blocking(move || same_file_identity(&a, &b))
            .await
            .unwrap_or(false)
    }
    #[cfg(not(windows))]
    {
        std::future::ready(a == b).await
    }
}

/// Unified Windows directory key: live filesystem identity when the directory
/// exists, otherwise exact normalized UTF-16 path units.
#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum DirKey {
    Live(WindowsDirId),
    Path(ExactNormPath),
}

#[cfg(windows)]
impl DirKey {
    pub(super) fn from_path(path: &Path) -> Self {
        Self::from_path_with(path, lookup_dir_id)
    }

    pub(super) fn from_path_with(
        path: &Path,
        lookup: impl FnOnce(&Path) -> Option<WindowsDirId>,
    ) -> Self {
        match lookup(path) {
            Some(id) => Self::Live(id),
            None => Self::Path(ExactNormPath::from_path(path)),
        }
    }

    /// Injective ASCII key encoding matching `Eq` and `Hash` for lock and
    /// control-directory naming.
    pub(super) fn lock_segment(&self) -> String {
        match self {
            Self::Live((WindowsAuthority::Local, (vol, fid))) => {
                format!("id:local:{vol:016x}:{fid:032x}")
            }
            Self::Live((WindowsAuthority::Unc(host), (vol, fid))) => {
                let encoded = data_encoding::HEXLOWER.encode(host.as_bytes());
                format!("id:unc:{encoded}:{vol:016x}:{fid:032x}")
            }
            Self::Path(exact) => format!("path:{}", exact.encode_hex()),
        }
    }
}

/// Checks whether two directory paths map to the same in-memory tracking key.
pub(super) fn same_dir_key(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        let exact_a = ExactNormPath::from_path(a);
        let exact_b = ExactNormPath::from_path(b);
        if exact_a == exact_b {
            return true;
        }
        DirKey::from_path(a) == DirKey::from_path(b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

#[cfg(windows)]
#[derive(Debug)]
struct PathSlot<V> {
    path: PathBuf,
    ci: LosslessCiPath,
    dir_id: Option<WindowsDirId>,
    aliases: Vec<ExactNormPath>,
    value: V,
}

#[cfg(windows)]
#[derive(Debug)]
struct PathMapInner<V> {
    by_exact: HashMap<ExactNormPath, PathSlot<V>>,
    by_id: HashMap<WindowsDirId, ExactNormPath>,
    aliases: HashMap<ExactNormPath, ExactNormPath>,
    by_ci: HashMap<LosslessCiPath, Vec<ExactNormPath>>,
}

/// Path-keyed map backed by verified Windows directory identities for live
/// roots and lossless exact normalized UTF-16 paths for offline roots.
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
                aliases: HashMap::new(),
                by_ci: HashMap::new(),
            }))
        }
        #[cfg(not(windows))]
        {
            Self(HashMap::new())
        }
    }
}

impl<V> PathMap<V> {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn get(&self, path: &Path) -> Option<&V> {
        #[cfg(windows)]
        {
            self.get_with(path, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.get(path)
        }
    }

    pub(super) fn get_mut(&mut self, path: &Path) -> Option<&mut V> {
        #[cfg(windows)]
        {
            self.get_mut_with(path, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.get_mut(path)
        }
    }

    pub(super) fn contains_key(&self, path: &Path) -> bool {
        #[cfg(windows)]
        {
            self.contains_key_with(path, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.contains_key(path)
        }
    }

    pub(super) fn insert(&mut self, path: &Path, value: V) -> Option<V> {
        #[cfg(windows)]
        {
            self.insert_with(path, value, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.insert(path.to_path_buf(), value)
        }
    }

    pub(super) fn remove(&mut self, path: &Path) -> Option<V> {
        #[cfg(windows)]
        {
            self.remove_with(path, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.remove(path)
        }
    }

    pub(super) fn entry_or_default(&mut self, path: &Path) -> &mut V
    where
        V: Default,
    {
        self.entry_or_insert_with(path, V::default)
    }

    pub(super) fn entry_or_insert_with(
        &mut self,
        path: &Path,
        default: impl FnOnce() -> V,
    ) -> &mut V {
        #[cfg(windows)]
        {
            self.entry_or_insert_with_lookup(path, default, lookup_dir_id)
        }
        #[cfg(not(windows))]
        {
            self.0.entry(path.to_path_buf()).or_insert_with(default)
        }
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &V> {
        #[cfg(windows)]
        {
            self.0.by_exact.values().map(|slot| &slot.value)
        }
        #[cfg(not(windows))]
        {
            self.0.values()
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        #[cfg(windows)]
        {
            self.0.by_exact.is_empty()
        }
        #[cfg(not(windows))]
        {
            self.0.is_empty()
        }
    }
}

#[cfg(windows)]
impl<V> PathMap<V> {
    fn slot_matches_id(
        &self,
        primary: &ExactNormPath,
        id: &WindowsDirId,
        lookup: &mut impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> bool {
        self.0
            .by_exact
            .get(primary)
            .is_some_and(|slot| lookup(&slot.path).as_ref() == Some(id))
    }

    fn evict_dir_id(&mut self, id: &WindowsDirId) {
        if let Some(primary) = self.0.by_id.remove(id)
            && let Some(slot) = self.0.by_exact.get_mut(&primary)
            && slot.dir_id.as_ref() == Some(id)
        {
            slot.dir_id = None;
        }
    }

    fn resolve_key_with(
        &self,
        path: &Path,
        mut lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<ExactNormPath> {
        let exact = ExactNormPath::from_path(path);
        if self.0.by_exact.contains_key(&exact) {
            return Some(exact);
        }
        if let Some(primary) = self.0.aliases.get(&exact) {
            return Some(primary.clone());
        }
        let ci = LosslessCiPath::from_exact(&exact);
        let candidates = self.0.by_ci.get(&ci);
        if self.0.by_id.is_empty() && candidates.is_none() {
            return None;
        }
        let query_id = lookup(path)?;
        if let Some(primary) = self.0.by_id.get(&query_id)
            && self.slot_matches_id(primary, &query_id, &mut lookup)
        {
            return Some(primary.clone());
        }
        for candidate in candidates.into_iter().flatten() {
            if let Some(slot) = self.0.by_exact.get(candidate)
                && slot.dir_id.is_none()
                && lookup(&slot.path).as_ref() == Some(&query_id)
            {
                return Some(candidate.clone());
            }
        }
        None
    }

    fn resolve_key_mut_with(
        &mut self,
        path: &Path,
        mut lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<ExactNormPath> {
        let exact = ExactNormPath::from_path(path);
        if self.0.by_exact.contains_key(&exact) {
            return Some(exact);
        }
        if let Some(primary) = self.0.aliases.get(&exact) {
            return Some(primary.clone());
        }
        let ci = LosslessCiPath::from_exact(&exact);
        if self.0.by_id.is_empty() && !self.0.by_ci.contains_key(&ci) {
            return None;
        }
        let query_id = lookup(path)?;
        if let Some(primary) = self.0.by_id.get(&query_id).cloned() {
            if self.slot_matches_id(&primary, &query_id, &mut lookup) {
                return Some(primary);
            }
            self.evict_dir_id(&query_id);
        }
        let candidates = self.0.by_ci.get(&ci)?;
        for candidate in candidates {
            if let Some(slot) = self.0.by_exact.get(candidate)
                && slot.dir_id.is_none()
                && lookup(&slot.path).as_ref() == Some(&query_id)
            {
                return Some(candidate.clone());
            }
        }
        None
    }

    pub(super) fn get_with(
        &self,
        path: &Path,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<&V> {
        let key = self.resolve_key_with(path, lookup)?;
        self.0.by_exact.get(&key).map(|slot| &slot.value)
    }

    pub(super) fn get_mut_with(
        &mut self,
        path: &Path,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<&mut V> {
        let key = self.resolve_key_mut_with(path, lookup)?;
        self.0.by_exact.get_mut(&key).map(|slot| &mut slot.value)
    }

    pub(super) fn contains_key_with(
        &self,
        path: &Path,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> bool {
        self.resolve_key_with(path, lookup).is_some()
    }

    fn record_alias(&mut self, alias: ExactNormPath, primary: &ExactNormPath) {
        if alias == *primary || self.0.aliases.contains_key(&alias) {
            return;
        }
        self.0.aliases.insert(alias.clone(), primary.clone());
        if let Some(slot) = self.0.by_exact.get_mut(primary) {
            slot.aliases.push(alias);
        }
    }

    fn bind_slot_id(&mut self, primary: &ExactNormPath, new_id: WindowsDirId) {
        let old_id = self
            .0
            .by_exact
            .get(primary)
            .and_then(|slot| slot.dir_id.clone());
        if old_id.as_ref() == Some(&new_id) {
            return;
        }
        if let Some(old) = old_id
            && self.0.by_id.get(&old) == Some(primary)
        {
            self.0.by_id.remove(&old);
        }
        if let Some(slot) = self.0.by_exact.get_mut(primary) {
            slot.dir_id = Some(new_id.clone());
        }
        self.0.by_id.insert(new_id, primary.clone());
    }

    fn resolve_or_allocate_with(
        &mut self,
        path: &Path,
        mut lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Result<ExactNormPath, (ExactNormPath, LosslessCiPath, Option<WindowsDirId>)> {
        let exact = ExactNormPath::from_path(path);
        if self.0.by_exact.contains_key(&exact) {
            if let Some(id) = lookup(path) {
                let can_bind = match self.0.by_id.get(&id).cloned() {
                    None => true,
                    Some(existing) if existing == exact => true,
                    Some(existing) => {
                        if self.slot_matches_id(&existing, &id, &mut lookup) {
                            false
                        } else {
                            self.evict_dir_id(&id);
                            true
                        }
                    }
                };
                if can_bind {
                    self.bind_slot_id(&exact, id);
                }
            }
            return Ok(exact);
        }
        if let Some(primary) = self.0.aliases.get(&exact).cloned() {
            return Ok(primary);
        }
        let ci = LosslessCiPath::from_exact(&exact);
        let dir_id = lookup(path);
        if let Some(id) = dir_id.as_ref() {
            if let Some(primary) = self.0.by_id.get(id).cloned() {
                if self.slot_matches_id(&primary, id, &mut lookup) {
                    self.record_alias(exact, &primary);
                    return Ok(primary);
                }
                self.evict_dir_id(id);
            }
            let matched = self.0.by_ci.get(&ci).and_then(|candidates| {
                candidates
                    .iter()
                    .find(|candidate| {
                        self.0.by_exact.get(*candidate).is_some_and(|slot| {
                            slot.dir_id.is_none() && lookup(&slot.path).as_ref() == Some(id)
                        })
                    })
                    .cloned()
            });
            if let Some(primary) = matched {
                self.bind_slot_id(&primary, id.clone());
                self.record_alias(exact, &primary);
                return Ok(primary);
            }
        }
        Err((exact, ci, dir_id))
    }

    pub(super) fn insert_with(
        &mut self,
        path: &Path,
        value: V,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<V> {
        match self.resolve_or_allocate_with(path, lookup) {
            Ok(primary) => self
                .0
                .by_exact
                .get_mut(&primary)
                .map(|slot| std::mem::replace(&mut slot.value, value)),
            Err((exact, ci, dir_id)) => {
                if let Some(id) = dir_id.clone() {
                    self.0.by_id.insert(id, exact.clone());
                }
                self.0
                    .by_ci
                    .entry(ci.clone())
                    .or_default()
                    .push(exact.clone());
                self.0.by_exact.insert(
                    exact,
                    PathSlot {
                        path: path.to_path_buf(),
                        ci,
                        dir_id,
                        aliases: Vec::new(),
                        value,
                    },
                );
                None
            }
        }
    }

    pub(super) fn entry_or_insert_with_lookup(
        &mut self,
        path: &Path,
        default: impl FnOnce() -> V,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> &mut V {
        match self.resolve_or_allocate_with(path, lookup) {
            Ok(primary) => {
                let ci = LosslessCiPath::from_exact(&primary);
                let fallback = primary.to_path_buf();
                &mut self
                    .0
                    .by_exact
                    .entry(primary)
                    .or_insert_with(|| PathSlot {
                        path: fallback,
                        ci,
                        dir_id: None,
                        aliases: Vec::new(),
                        value: default(),
                    })
                    .value
            }
            Err((exact, ci, dir_id)) => {
                if let Some(id) = dir_id.clone() {
                    self.0.by_id.insert(id, exact.clone());
                }
                self.0
                    .by_ci
                    .entry(ci.clone())
                    .or_default()
                    .push(exact.clone());
                &mut self
                    .0
                    .by_exact
                    .entry(exact)
                    .or_insert_with(|| PathSlot {
                        path: path.to_path_buf(),
                        ci,
                        dir_id,
                        aliases: Vec::new(),
                        value: default(),
                    })
                    .value
            }
        }
    }

    pub(super) fn remove_with(
        &mut self,
        path: &Path,
        lookup: impl FnMut(&Path) -> Option<WindowsDirId>,
    ) -> Option<V> {
        let primary = self.resolve_key_mut_with(path, lookup)?;
        let slot = self.0.by_exact.remove(&primary)?;
        if let Some(id) = slot.dir_id
            && self.0.by_id.get(&id) == Some(&primary)
        {
            self.0.by_id.remove(&id);
        }
        for alias in slot.aliases {
            self.0.aliases.remove(&alias);
        }
        if let Some(candidates) = self.0.by_ci.get_mut(&slot.ci) {
            candidates.retain(|candidate| candidate != &primary);
            if candidates.is_empty() {
                self.0.by_ci.remove(&slot.ci);
            }
        }
        Some(slot.value)
    }

    #[cfg(test)]
    pub(super) fn backing_counts(&self) -> (usize, usize, usize, usize) {
        (
            self.0.by_exact.len(),
            self.0.by_id.len(),
            self.0.aliases.len(),
            self.0.by_ci.len(),
        )
    }
}

impl<V> FromIterator<(PathBuf, V)> for PathMap<V> {
    fn from_iter<T: IntoIterator<Item = (PathBuf, V)>>(iter: T) -> Self {
        let mut map = Self::new();
        for (path, value) in iter {
            map.insert(&path, value);
        }
        map
    }
}
