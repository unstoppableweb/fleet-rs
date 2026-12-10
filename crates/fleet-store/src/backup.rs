//! Identity-based pre-migration backup ownership. Called only under `OpenLock`.
//!
//! The registry is write-ahead for large copies. Legacy backups are unowned;
//! safe empty/unpublished fixed slots are recovered under the namespace lock.
//! Generations persist across restores; device/inode checks pin each session
//! and exclude live files. Unsupported identity operations fail closed.

use std::fs;
#[cfg(test)]
use std::fs::File;
#[cfg(not(windows))]
use std::fs::Metadata;
#[cfg(all(test, unix))]
use std::fs::OpenOptions;
use std::io;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags, backup::StepResult};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{Result, StoreError};

#[cfg(unix)]
mod namespace;
#[cfg(windows)]
#[path = "backup/namespace_windows.rs"]
mod namespace;
#[cfg(not(any(unix, windows)))]
#[path = "backup/namespace_unsupported.rs"]
mod namespace;
use namespace::Namespace;

const MAX_BYTES: u64 = 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    device: u64,
    inode: u64,
    #[serde(default)]
    generation: Option<Uuid>,
}

impl Identity {
    fn same_generation(self, other: Self) -> bool {
        self.generation.is_some() && self.generation == other.generation
    }

    #[cfg(not(windows))]
    #[cfg_attr(
        unix,
        expect(
            clippy::unnecessary_wraps,
            reason = "non-Unix ownership checks return Unsupported"
        )
    )]
    fn of(metadata: &Metadata) -> io::Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Ok(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
                generation: None,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "database backup ownership requires filesystem identity",
            ))
        }
    }

    fn of_path(path: &Path) -> io::Result<Option<Self>> {
        #[cfg(windows)]
        {
            Ok(
                fleet_core::win_fs::path_identity_no_follow(path)?.map(|id| Self {
                    device: u64::from(id.volume_serial),
                    inode: id.file_index,
                    generation: None,
                }),
            )
        }
        #[cfg(not(windows))]
        {
            match fs::metadata(path) {
                Ok(metadata) => Self::of(&metadata).map(Some),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Copying,
    Publishing,
    Complete,
}

/// New attempts remain unresolved until durable success bookkeeping. Legacy
/// format1 ownership is archived unowned, never granted format2 generations.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Provenance {
    #[default]
    Unresolved,
    #[serde(rename = "protected_history", alias = "protected")]
    Protected,
    #[serde(rename = "known_failed", alias = "failed")]
    Failed,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    version: u32,
    // Suffixes, not paths: they are appended to the exact database OsStr.
    // Validation below admits only canonical version/UUID-generated names.
    stage: String,
    destination: String,
    identity: Identity,
    phase: Phase,
    #[serde(default)]
    provenance: Provenance,
    #[serde(default)]
    retry_cleanup_pending: bool,
    #[serde(default)]
    cleanup_plan: Option<PrunePlan>,
}

/// Stage UUID is the stable entry ID; a reused destination (even with an
/// eventually reused inode) must not inherit an older deletion authorization.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct FrozenBackup {
    version: u32,
    stage: String,
    destination: String,
    identity: Identity,
}

impl FrozenBackup {
    fn of(entry: &Entry) -> Self {
        Self {
            version: entry.version,
            stage: entry.stage.clone(),
            destination: entry.destination.clone(),
            identity: entry.identity,
        }
    }

    fn identifies_entry(&self, entry: &Entry) -> bool {
        self.version == entry.version
            && self.stage == entry.stage
            && self.destination == entry.destination
    }

    fn matches(&self, entry: &Entry) -> bool {
        self.identifies_entry(entry) && self.identity.same_generation(entry.identity)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PrunePlan {
    // Current first, then the historical survivor, if any.
    keep: Vec<FrozenBackup>,
    victims: Vec<FrozenBackup>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    format: u32,
    entries: Vec<Entry>,
    pin: Option<String>,
    prune_pending: bool,
    #[serde(default)]
    prune_plan: Option<PrunePlan>,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            format: 2,
            entries: Vec::new(),
            pin: None,
            prune_pending: false,
            prune_plan: None,
        }
    }
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn contextual_error(path: &Path, operation: &'static str, error: StoreError) -> StoreError {
    match error {
        // Filesystem boundaries already name the actual failing path and remedy.
        StoreError::Backup { .. } => error,
        _ => namespace::error(path, operation, error),
    }
}

fn canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn valid_backup_names(version: u32, stage: &str, destination: &str) -> bool {
    let prefix = format!(".bak-v{version}");
    stage
        .strip_prefix(&format!("{prefix}.tmp-"))
        .is_some_and(canonical_uuid)
        && (destination == prefix
            || destination
                .strip_prefix(&format!("{prefix}-"))
                .is_some_and(canonical_uuid))
}

impl Registry {
    fn validate(&self) -> io::Result<()> {
        if ![1, 2].contains(&self.format) || self.entries.len() > MAX_ENTRIES {
            return Err(invalid(
                "unsupported or oversized backup ownership registry",
            ));
        }
        // Legacy metadata is validated only for archival, never deletion authority.
        let matches = |backup: &FrozenBackup, entry: &Entry| {
            if self.format == 1 {
                backup.identifies_entry(entry)
            } else {
                backup.matches(entry)
            }
        };
        let mut names = std::collections::HashSet::new();
        let mut generations = std::collections::HashSet::new();
        for entry in &self.entries {
            if self.format == 2 && !generations.insert(entry.identity.generation) {
                return Err(invalid("duplicate entry ownership generation"));
            }
            if self.format == 2 && entry.identity.generation.is_none() {
                return Err(invalid(
                    "format2 entry requires an inode-attached generation",
                ));
            }
            if let Some(plan) = &entry.cleanup_plan {
                validate_cleanup_plan(plan, self.format)?;
                if !entry.retry_cleanup_pending
                    || entry.phase != Phase::Complete
                    || !plan.keep.iter().any(|keep| matches(keep, entry))
                    || plan.keep.iter().any(|keep| {
                        !self.entries.iter().any(|candidate| {
                            matches(keep, candidate) && candidate.phase == Phase::Complete
                        })
                    })
                {
                    return Err(invalid(
                        "frozen attempt keep does not bind to complete owned entries",
                    ));
                }
            }
            if !valid_backup_names(entry.version, &entry.stage, &entry.destination)
                || !names.insert(&entry.stage)
                || !names.insert(&entry.destination)
            {
                return Err(invalid("invalid backup ownership filename"));
            }
            if entry.provenance == Provenance::Failed && entry.phase != Phase::Complete {
                return Err(invalid("incomplete backup cannot be a failed SQL attempt"));
            }
        }
        if let Some(pin) = &self.pin
            && !self.entries.iter().any(|e| {
                e.phase == Phase::Complete
                    && e.provenance == Provenance::Protected
                    && &e.destination == pin
            })
        {
            return Err(invalid("invalid pinned backup ownership entry"));
        }
        if self.prune_pending && self.pin.is_none() {
            return Err(invalid("backup retention requires a pinned snapshot"));
        }
        if let Some(plan) = &self.prune_plan {
            if plan.keep.is_empty()
                || plan.keep.len() > 2
                || plan.keep.len() + plan.victims.len() > MAX_ENTRIES
                || self.pin.as_ref() != Some(&plan.keep[0].destination)
            {
                return Err(invalid("invalid frozen backup retention plan"));
            }
            let mut names = std::collections::HashSet::new();
            for backup in plan.keep.iter().chain(&plan.victims) {
                if self.format == 2 && backup.identity.generation.is_none() {
                    return Err(invalid("format2 frozen entry requires generation"));
                }
                if !valid_backup_names(backup.version, &backup.stage, &backup.destination)
                    || !names.insert(&backup.stage)
                    || !names.insert(&backup.destination)
                {
                    return Err(invalid("invalid frozen backup filename"));
                }
            }
            for keep in &plan.keep {
                if !self.entries.iter().any(|entry| {
                    matches(keep, entry)
                        && entry.phase == Phase::Complete
                        && entry.provenance == Provenance::Protected
                }) || plan
                    .victims
                    .iter()
                    .any(|victim| victim.identity.same_generation(keep.identity))
                {
                    return Err(invalid("invalid frozen backup survivor"));
                }
            }
        }
        Ok(())
    }
}

fn validate_cleanup_plan(plan: &PrunePlan, format: u32) -> io::Result<()> {
    if plan.keep.is_empty()
        || plan.keep.len() > 2
        || plan.victims.len() + plan.keep.len() > MAX_ENTRIES
    {
        return Err(invalid("invalid frozen attempt cleanup plan"));
    }
    let version = plan.keep[0].version;
    let mut names = std::collections::HashSet::new();
    for entry in plan.keep.iter().chain(&plan.victims) {
        if entry.version != version
            || (format == 2 && entry.identity.generation.is_none())
            || !valid_backup_names(entry.version, &entry.stage, &entry.destination)
            || !names.insert(&entry.stage)
            || !names.insert(&entry.destination)
        {
            return Err(invalid("invalid frozen attempt cleanup identity"));
        }
    }
    Ok(())
}

fn namespace_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".fleet-backup-state");
    PathBuf::from(name)
}

fn append(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn managed_path(path: &Path, name: &str) -> PathBuf {
    namespace_path(path).join(name)
}

pub(crate) fn backup_path(path: &Path, old: u32) -> PathBuf {
    managed_path(path, &format!(".bak-v{old}"))
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

#[cfg(all(test, unix))]
fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(parent(path))?.sync_all()
}

#[cfg(all(test, unix))]
fn options() -> io::Result<OpenOptions> {
    let mut options = OpenOptions::new();
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600).custom_flags(
            i32::try_from((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits())
                .map_err(io::Error::other)?,
        );
    }
    Ok(options)
}

#[cfg(test)]
fn regular_identity(path: &Path) -> io::Result<Option<Identity>> {
    #[cfg(unix)]
    {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() => {
                let file = options()?.read(true).open(path)?;
                Ok(Some(
                    namespace::read_identity(&file).or_else(|_| Identity::of(&metadata))?,
                ))
            }
            Ok(_) => Ok(None),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    #[cfg(windows)]
    {
        let Some(id) = fleet_core::win_fs::path_identity_no_follow(path)? else {
            return Ok(None);
        };
        if id.is_reparse_point() || id.is_dir() {
            return Ok(None);
        }
        let file = fleet_core::win_fs::open_file_no_follow(path)?;
        Ok(Some(namespace::read_identity(&file).unwrap_or(Identity {
            device: u64::from(id.volume_serial),
            inode: id.file_index,
            generation: None,
        })))
    }
}

fn same_file_identity(a: Identity, b: Identity) -> bool {
    a.device == b.device && a.inode == b.inode
}

/// Both the initially open database inode and fresh path resolutions are live.
/// Retaining initial identities covers a path replaced while SQLite owns it.
#[derive(Debug)]
struct LiveFiles {
    paths: Vec<PathBuf>,
    pinned: Vec<Identity>,
}

impl LiveFiles {
    #[cfg_attr(
        not(any(unix, windows)),
        expect(
            dead_code,
            reason = "live-file pinning is only invoked on supported platforms"
        )
    )]
    fn capture(path: &Path, conn: Option<&Connection>) -> io::Result<Self> {
        let mut bases = vec![path.to_owned()];
        if let Ok(resolved) = fs::canonicalize(path) {
            bases.push(resolved);
        }
        if let Some(sqlite_path) = conn.and_then(Connection::path).filter(|p| !p.is_empty()) {
            bases.push(PathBuf::from(sqlite_path));
        }
        let paths: Vec<_> = bases
            .into_iter()
            .flat_map(|base| [append(&base, "-wal"), append(&base, "-shm"), base])
            .collect();
        let mut live = Self {
            paths,
            pinned: Vec::new(),
        };
        for path in &live.paths {
            if let Some(identity) = Identity::of_path(path)? {
                live.pinned.push(identity);
            }
        }
        Ok(live)
    }

    fn protects(&self, identity: Identity) -> io::Result<bool> {
        if self
            .pinned
            .iter()
            .any(|id| same_file_identity(*id, identity))
        {
            return Ok(true);
        }
        for path in &self.paths {
            if Identity::of_path(path)?.is_some_and(|id| same_file_identity(id, identity)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[cfg(all(test, unix))]
    fn unlink(&self, path: &Path, identity: Identity) -> io::Result<()> {
        if self.protects(identity)? {
            return Ok(());
        }
        // lstat immediately before unlink, after checking every live alias.
        // Symlinks and replacement inodes never acquire deletion authority.
        if regular_identity(path)? == Some(identity) {
            fs::remove_file(path)?;
            sync_parent(path)?;
        }
        Ok(())
    }
}

/// Local interruption hooks also exercise production ordering without globals.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(
    not(any(unix, windows)),
    expect(
        dead_code,
        reason = "namespace boundary variants are only constructed on supported platforms"
    )
)]
pub(crate) enum Boundary {
    GenerationWritten,
    BindingSynced,
    BeforeOwnedUnlink,
    AfterOwnedUnlink,
    SlotCreated,
    SlotGenerationSynced,
    NamespaceCreated,
    NamespaceGenerationSynced,
    EmptyRootReserved,
    LegacyArchiveReserved,
    LegacyArchiveWritten,
    BeforeRootAppend,
    AfterRootAppend,
    BeforeMetadataRename,
    AfterMetadataRename,
    BeforeNoReplaceRename,
    BeforeStageSqliteOpen,
    AfterStageSqliteOpen,
    BeforeStageCopy,
    StageCreated,
    GenerationSynced,
    StageRegistered,
    CopySynced,
    PublishingRegistered,
    Linked,
    PublicationSynced,
    CompleteRegistered,
    StageUnlinked,
    BeforePruneUnlink,
    AfterPruneUnlink,
    BeforeRetryUnlink,
    AfterRetryUnlink,
}

#[derive(Debug)]
pub(crate) struct Backups {
    database: PathBuf,
    registry_path: PathBuf,
    registry_identity: Option<Identity>,
    registry: Registry,
    live: Option<LiveFiles>,
    namespace: Option<Namespace>,
}

impl Backups {
    pub(crate) fn open(path: &Path, conn: Option<&Connection>) -> Result<Self> {
        #[cfg(not(any(unix, windows)))]
        {
            let _ = conn;
            let namespace = Namespace::open(
                path,
                false,
                &LiveFiles {
                    paths: Vec::new(),
                    pinned: Vec::new(),
                },
            )?;
            Ok(Self {
                database: path.to_owned(),
                registry_path: append(path, ".fleet-backups.json"),
                registry_identity: None,
                registry: Registry::default(),
                live: Some(LiveFiles {
                    paths: Vec::new(),
                    pinned: Vec::new(),
                }),
                namespace,
            })
        }
        #[cfg(any(unix, windows))]
        {
            let live = LiveFiles::capture(path, conn)?;
            let namespace = Namespace::open(path, false, &live)?;
            let (registry, registry_identity, registry_path) = if let Some(namespace) = &namespace {
                let (bytes, identity) = namespace.read_registry(&live)?;
                let registry: Registry = serde_json::from_slice(&bytes).map_err(|e| {
                    namespace::error(&namespace.path.join("registry.json"), "parse registry", e)
                })?;
                if registry.format != 2 {
                    return Err(namespace::error(
                        &namespace.path.join("registry.json"),
                        "read format",
                        "format2 required; downgrade unsupported",
                    ));
                }
                registry.validate().map_err(|e| {
                    namespace::error(
                        &namespace.path.join("registry.json"),
                        "validate registry",
                        e,
                    )
                })?;
                (
                    registry,
                    Some(identity),
                    namespace.path.join("registry.json"),
                )
            } else {
                (
                    Registry::default(),
                    None,
                    append(path, ".fleet-backups.json"),
                )
            };
            Ok(Self {
                database: path.to_owned(),
                registry_path,
                registry_identity,
                registry,
                live: Some(live),
                namespace,
            })
        }
    }

    fn ensure_namespace(&mut self) -> Result<()> {
        if self.namespace.is_none() {
            let namespace = Namespace::open(&self.database, true, self.live()?)?
                .ok_or_else(|| invalid("failed to initialize backup namespace"))?;
            let (bytes, identity) = namespace.read_registry(self.live()?)?;
            self.registry = serde_json::from_slice(&bytes)
                .map_err(|e| namespace::error(&namespace.path, "parse initial registry", e))?;
            self.registry_identity = Some(identity);
            self.registry_path = namespace.path.join("registry.json");
            self.namespace = Some(namespace);
        }
        if let Some(namespace) = &self.namespace {
            namespace.recover_slots(&self.registry, self.live()?)?;
        }
        Ok(())
    }

    fn owned_identity(&self, path: &Path) -> Result<Option<Identity>> {
        let namespace = self
            .namespace
            .as_ref()
            .ok_or_else(|| invalid("missing backup namespace"))?;
        namespace.verify(self.live()?)?;
        let name = path
            .file_name()
            .ok_or_else(|| invalid("missing managed basename"))?;
        namespace.identity(name, self.live()?)
    }

    fn unlink_owned(&self, path: &Path, identity: Identity) -> Result<bool> {
        let namespace = self
            .namespace
            .as_ref()
            .ok_or_else(|| invalid("missing backup namespace"))?;
        namespace.unlink(
            path.file_name()
                .ok_or_else(|| invalid("missing managed basename"))?,
            identity,
            self.live()?,
        )
    }

    fn unlink_owned_with_hook(
        &self,
        path: &Path,
        identity: Identity,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<bool> {
        self.namespace
            .as_ref()
            .ok_or_else(|| invalid("missing namespace"))?
            .unlink_with_hook(
                path.file_name()
                    .ok_or_else(|| invalid("missing managed basename"))?,
                identity,
                self.live()?,
                hook,
            )
    }

    fn live(&self) -> io::Result<&LiveFiles> {
        self.live.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "backup ownership requires Unix identity",
            )
        })
    }

    fn save(&mut self) -> Result<()> {
        self.registry
            .validate()
            .map_err(|e| namespace::error(&self.registry_path, "validate registry update", e))?;
        let bytes = serde_json::to_vec(&self.registry)
            .map_err(|e| namespace::error(&self.registry_path, "encode registry", e))?;
        if bytes.len() > usize::try_from(MAX_BYTES).unwrap_or(usize::MAX) {
            return Err(namespace::error(
                &self.registry_path,
                "write bounded registry",
                "registry exceeds1MiB",
            ));
        }
        let namespace = self
            .namespace
            .as_ref()
            .ok_or_else(|| invalid("missing private backup namespace"))?;
        self.registry_identity =
            Some(namespace.write_registry(&bytes, self.registry_identity, self.live()?)?);
        Ok(())
    }

    pub(crate) fn recover(&mut self) -> Result<()> {
        self.recover_with_hook(&mut |_, _| Ok(()))
            .map_err(|e| contextual_error(&self.registry_path, "recover backup state", e))
    }

    fn recover_with_hook(
        &mut self,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        if let Some(namespace) = &self.namespace {
            namespace.recover_slots(&self.registry, self.live()?)?;
        }
        self.retire_restored_live_entries()?;
        let mut index = 0;
        while index < self.registry.entries.len() {
            let entry = &self.registry.entries[index];
            let stage = managed_path(&self.database, &entry.stage);
            let destination = managed_path(&self.database, &entry.destination);
            let identity = entry.identity;
            if entry.phase == Phase::Complete {
                self.unlink_owned(&stage, identity)?;
                index += 1;
            } else {
                // Publishing was registered before its no-overwrite link. A
                // crash here never destroys an earlier completed snapshot.
                if entry.phase == Phase::Publishing && !self.unlink_owned(&destination, identity)? {
                    return Err(invalid(
                        "incomplete publication generation changed or became live",
                    )
                    .into());
                }
                if !self.unlink_owned(&stage, identity)? {
                    return Err(
                        invalid("incomplete stage generation changed or became live").into(),
                    );
                }
                let slot = namespace_path(&self.database).join("stage");
                if self
                    .owned_identity(&slot)?
                    .is_some_and(|fresh| fresh.same_generation(identity))
                    && !self.unlink_owned(&slot, identity)?
                {
                    return Err(invalid("registered stage slot changed or became live").into());
                }
                self.registry.entries.remove(index);
                self.save()?;
            }
        }
        let retry_cleanup: Vec<_> = self
            .registry
            .entries
            .iter()
            .filter(|entry| entry.phase == Phase::Complete && entry.retry_cleanup_pending)
            .map(|entry| managed_path(&self.database, &entry.destination))
            .collect();
        for replacement in retry_cleanup {
            if let Err(error) = self.cleanup_failed_retries(&replacement, hook) {
                tracing::warn!(%error, "could not resume failed migration backup cleanup");
            }
        }
        if self.registry.prune_pending
            && let Err(error) = self.prune_with_hook(hook)
        {
            // Serving a current schema must not depend on best-effort retention.
            // Failed unlinks retain their durable intent/entries for a later open.
            tracing::warn!(%error, "could not resume pre-migration backup retention");
        }
        Ok(())
    }

    fn retire_restored_live_entries(&mut self) -> Result<()> {
        if self.registry.entries.is_empty() {
            return Ok(());
        }
        let mut generations = std::collections::HashSet::new();
        for path in &self.live()?.paths {
            if let Some(generation) = namespace::live_generation(path)
                .map_err(|error| namespace::error(path, "read live generation", error))?
            {
                generations.insert(generation);
            }
        }
        let restored = |identity: Identity| {
            identity
                .generation
                .is_some_and(|generation| generations.contains(&generation))
        };
        if !self
            .registry
            .entries
            .iter()
            .any(|entry| restored(entry.identity))
        {
            return Ok(());
        }
        if self
            .registry
            .prune_plan
            .as_ref()
            .is_some_and(|plan| plan.keep.iter().any(|keep| restored(keep.identity)))
        {
            // A stopped-owner restore retires authority, never recalculates it.
            self.registry.prune_plan = None;
            self.registry.prune_pending = false;
        }
        for entry in &mut self.registry.entries {
            if entry
                .cleanup_plan
                .as_ref()
                .is_some_and(|plan| plan.keep.iter().any(|keep| restored(keep.identity)))
            {
                entry.cleanup_plan = None;
                entry.retry_cleanup_pending = false;
            }
        }
        if self.registry.entries.iter().any(|entry| {
            restored(entry.identity) && self.registry.pin.as_ref() == Some(&entry.destination)
        }) {
            self.registry.pin = None;
            self.registry.prune_pending = false;
            self.registry.prune_plan = None;
        }
        self.registry
            .entries
            .retain(|entry| !restored(entry.identity));
        self.save()
    }

    pub(crate) fn copy(&mut self, conn: &Connection, old: u32) -> Result<PathBuf> {
        self.copy_with_hook(conn, old, &mut |_, _| Ok(()))
            .map_err(|e| contextual_error(&self.registry_path, "copy consistent snapshot", e))
    }

    fn verify_snapshot(&self, snapshot: &Path) -> Result<()> {
        let entry = self.registry.entries.iter().find(|entry| {
            entry.phase == Phase::Complete
                && managed_path(&self.database, &entry.destination) == snapshot
        });
        let Some(entry) = entry else {
            return Err(invalid("missing registered migration snapshot").into());
        };
        let Some(fresh) = self.owned_identity(snapshot)? else {
            return Err(invalid("migration snapshot is missing").into());
        };
        if !fresh.same_generation(entry.identity) || self.live()?.protects(fresh)? {
            return Err(invalid("migration snapshot identity changed").into());
        }
        Ok(())
    }

    fn copy_with_hook(
        &mut self,
        conn: &Connection,
        old: u32,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<PathBuf> {
        self.live()?;
        // Replay authorized retention before another allocation, even after its
        // retry intent moved into the global frozen plan. Unverifiable keep
        // survivors cannot authorize deletion; a fresh successful retention may
        // supersede that stale plan instead. Legacy flags have no identities.
        if self.registry.prune_pending
            && let Some(plan) = &self.registry.prune_plan
        {
            match self.verify_survivors(plan) {
                Ok(()) => self.prune_with_hook(hook)?,
                Err(error) => {
                    let error = contextual_error(
                        &self.registry_path,
                        "defer unverifiable retention",
                        error,
                    );
                    tracing::warn!(%error, "retention deferred until a fresh successful migration");
                }
            }
        }
        // Failed-retry cleanup errors refuse before allocation across schema versions.
        // Generation skips remain nonblocking. Stale keep authorization must
        // not prevent a fresh copy from enabling a later successful retention.
        let pending: Vec<_> = self
            .registry
            .entries
            .iter()
            .filter(|entry| entry.phase == Phase::Complete && entry.retry_cleanup_pending)
            .map(|entry| managed_path(&self.database, &entry.destination))
            .collect();
        for replacement in pending {
            let validation = self
                .registry
                .entries
                .iter()
                .find(|entry| managed_path(&self.database, &entry.destination) == replacement)
                .and_then(|entry| entry.cleanup_plan.as_ref())
                .map_or_else(
                    || Err(invalid("attempt cleanup has no frozen generation plan").into()),
                    |plan| self.verify_frozen_keep(plan, false),
                );
            if let Err(error) = validation {
                let error = contextual_error(&replacement, "defer unverifiable retry plan", error);
                tracing::warn!(%error, "retry cleanup deferred until a fresh successful migration");
                continue;
            }
            self.cleanup_failed_retries(&replacement, hook)?;
        }
        if self.registry.entries.len() >= MAX_ENTRIES {
            return Err(invalid("too many backup ownership records").into());
        }
        let stage_suffix = format!(".bak-v{old}.tmp-{}", Uuid::now_v7());
        self.ensure_namespace()?;
        let stage = managed_path(&self.database, &stage_suffix);
        let namespace = self
            .namespace
            .as_ref()
            .ok_or_else(|| invalid("missing namespace"))?;
        let (file, identity) = namespace.create_with_hook("stage", self.live()?, hook)?;
        hook(Boundary::StageCreated, &namespace.path.join("stage"))?;
        hook(Boundary::GenerationSynced, &namespace.path.join("stage"))?;
        let index = self.registry.entries.len();
        let baseline = backup_path(&self.database, old);
        let occupied = match fs::symlink_metadata(&baseline) {
            Ok(_) => true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error.into()),
        };
        let baseline_suffix = format!(".bak-v{old}");
        let destination_suffix = if occupied
            || self
                .registry
                .entries
                .iter()
                .any(|e| e.destination == baseline_suffix)
        {
            format!(".bak-v{old}-{}", Uuid::now_v7())
        } else {
            baseline_suffix
        };
        self.registry.entries.push(Entry {
            version: old,
            stage: stage_suffix,
            destination: destination_suffix,
            identity,
            phase: Phase::Copying,
            provenance: Provenance::Unresolved,
            retry_cleanup_pending: false,
            cleanup_plan: None,
        });
        self.save()?;
        self.namespace
            .as_ref()
            .ok_or_else(|| invalid("missing namespace"))?
            .rename_with_hook(
                "stage",
                &self.registry.entries[index].stage,
                identity,
                self.live()?,
                hook,
            )?;
        hook(Boundary::StageRegistered, &stage)?;

        if self.owned_identity(&stage)? != Some(identity) || self.live()?.protects(identity)? {
            return Err(invalid("backup stage identity changed").into());
        }
        {
            // SQLite NOFOLLOW rejects symlinked ancestors too (for example
            // macOS /tmp). Resolve only the directory; never resolve the leaf
            // that NOFOLLOW must still reject if it is swapped for a symlink.
            #[cfg(windows)]
            let sqlite_parent = fleet_core::win_fs::canonicalize(parent(&stage))?;
            #[cfg(not(windows))]
            let sqlite_parent = fs::canonicalize(parent(&stage))?;
            let sqlite_stage = sqlite_parent.join(
                stage
                    .file_name()
                    .ok_or_else(|| invalid("backup stage has no filename"))?,
            );
            hook(Boundary::BeforeStageSqliteOpen, &sqlite_stage)?;
            self.namespace
                .as_ref()
                .ok_or_else(|| invalid("missing namespace"))?
                .verify(self.live()?)?;
            if self.owned_identity(&stage)? != Some(identity) {
                return Err(invalid("stage replaced before SQLite open").into());
            }
            let mut destination = Connection::open_with_flags(
                &sqlite_stage,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_NOFOLLOW,
            )?;
            hook(Boundary::AfterStageSqliteOpen, &sqlite_stage)?;
            // Approved private-namespace contract: this is not fd-bound VFS
            // I/O and checks are not claimed atomic against same-UID tampering.
            self.namespace
                .as_ref()
                .ok_or_else(|| invalid("missing namespace"))?
                .verify(self.live()?)?;
            if self.owned_identity(&stage)? != Some(identity) {
                return Err(invalid("stage changed after SQLite open").into());
            }
            // A disposable private copy needs no rollback/WAL sidecars. The
            // source still uses SQLite's consistent online snapshot protocol.
            destination.pragma_update(None, "journal_mode", "OFF")?;
            if self.owned_identity(&stage)? != Some(identity) {
                return Err(invalid("stage changed before SQLite backup").into());
            }
            hook(Boundary::BeforeStageCopy, &sqlite_stage)?;
            if self.owned_identity(&stage)? != Some(identity) {
                return Err(invalid("stage replaced before SQLite copy").into());
            }
            {
                let backup = rusqlite::backup::Backup::new(conn, &mut destination)?;
                loop {
                    match backup.step(100)? {
                        StepResult::Done => break,
                        StepResult::More => {}
                        _ => {
                            return Err(io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "SQLite pre-migration backup is busy",
                            )
                            .into());
                        }
                    }
                }
            }
            destination.close().map_err(|(_, error)| error)?;
        }
        namespace::sync(&file)?;
        hook(Boundary::CopySynced, &stage)?;

        let destination = {
            let entry = &mut self.registry.entries[index];
            entry.phase = Phase::Publishing;
            let destination = managed_path(&self.database, &entry.destination);
            self.save()?;
            hook(Boundary::PublishingRegistered, &destination)?;
            if self.owned_identity(&stage)? != Some(identity) || self.live()?.protects(identity)? {
                return Err(invalid("backup stage identity changed before publication").into());
            }
            self.namespace
                .as_ref()
                .ok_or_else(|| invalid("missing namespace"))?
                .rename_with_hook(
                    &self.registry.entries[index].stage,
                    &self.registry.entries[index].destination,
                    identity,
                    self.live()?,
                    hook,
                )?;
            destination
        };
        hook(Boundary::Linked, &destination)?;
        hook(Boundary::PublicationSynced, &destination)?;
        if self.owned_identity(&destination)? != Some(identity)
            || self.live()?.protects(identity)?
        {
            return Err(invalid("published backup identity changed").into());
        }
        self.registry.entries[index].phase = Phase::Complete;
        self.registry.entries[index].retry_cleanup_pending = true;
        let plan = self.attempt_plan(index);
        self.registry.entries[index].cleanup_plan = Some(plan);
        self.save()?;
        hook(Boundary::CompleteRegistered, &destination)?;
        self.unlink_owned(&stage, identity)?;
        hook(Boundary::StageUnlinked, &stage)?;
        self.verify_snapshot(&destination)?;
        if let Err(error) = self.cleanup_failed_retries(&destination, hook) {
            let error = contextual_error(&destination, "defer old retry cleanup", error);
            tracing::warn!(%error, snapshot = %destination.display(),
                "old retry cleanup deferred; using the durable fresh snapshot for migration");
        }
        // Cleanup may fail after publication, but never authorize SQL from a
        // missing, replaced, live or otherwise unverifiable fresh snapshot.
        self.verify_snapshot(&destination)?;
        Ok(destination)
    }

    /// Only a known SQL failure grants retry-slot deletion authority. Success,
    /// interrupted outcomes and old records keep their protected provenance.
    pub(crate) fn failed_attempt(&mut self, snapshot: &Path) -> Result<()> {
        self.verify_snapshot(snapshot)?;
        let entry = self
            .registry
            .entries
            .iter_mut()
            .find(|entry| managed_path(&self.database, &entry.destination) == snapshot)
            .ok_or_else(|| invalid("missing failed migration snapshot"))?;
        if self.registry.pin.as_ref() == Some(&entry.destination) {
            return Err(invalid("pinned history cannot become a failed SQL attempt").into());
        }
        if self
            .registry
            .prune_plan
            .as_ref()
            .is_some_and(|plan| plan.keep.iter().any(|keep| keep.matches(entry)))
        {
            return Err(invalid("retained history cannot become a failed SQL attempt").into());
        }
        entry.provenance = Provenance::Failed;
        self.save()
    }

    fn attempt_plan(&self, replacement_index: usize) -> PrunePlan {
        let replacement = &self.registry.entries[replacement_index];
        let mut keep = vec![FrozenBackup::of(replacement)];
        let mut inaccessible = std::collections::HashSet::new();
        let mut oldest = None;
        for entry in &self.registry.entries[..replacement_index] {
            if entry.phase != Phase::Complete
                || entry.version != replacement.version
                || entry.provenance != Provenance::Unresolved
            {
                continue;
            }
            let candidate = managed_path(&self.database, &entry.destination);
            let verified = self.owned_identity(&candidate).and_then(|fresh| {
                fresh.map_or(Ok(false), |fresh| {
                    Ok(fresh.same_generation(entry.identity) && !self.live()?.protects(fresh)?)
                })
            });
            match verified {
                Ok(true) if oldest.is_none() => oldest = Some(entry),
                Ok(_) => {}
                Err(error) => {
                    let error = contextual_error(&candidate, "select retry history", error);
                    tracing::warn!(%error, "inaccessible retry history excluded from keep and victims");
                    inaccessible.insert(entry.destination.as_str());
                }
            }
        }
        if let Some(oldest) = oldest {
            keep.push(FrozenBackup::of(oldest));
        }
        let victims = self.registry.entries[..replacement_index]
            .iter()
            .filter(|entry| {
                entry.phase == Phase::Complete
                    && entry.version == replacement.version
                    && entry.provenance != Provenance::Protected
                    && !inaccessible.contains(entry.destination.as_str())
                    && !keep.iter().any(|keep| keep.matches(entry))
                    && self.registry.pin.as_ref() != Some(&entry.destination)
                    && !self
                        .registry
                        .prune_plan
                        .as_ref()
                        .is_some_and(|plan| plan.keep.iter().any(|keep| keep.matches(entry)))
            })
            .map(FrozenBackup::of)
            .collect();
        PrunePlan { keep, victims }
    }

    fn cleanup_failed_retries(
        &mut self,
        replacement: &Path,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        let Some(entry) = self.registry.entries.iter().find(|entry| {
            entry.phase == Phase::Complete
                && entry.retry_cleanup_pending
                && managed_path(&self.database, &entry.destination) == replacement
        }) else {
            return Ok(());
        };
        let plan = entry
            .cleanup_plan
            .clone()
            .ok_or_else(|| invalid("attempt cleanup has no frozen generation plan"))?;
        self.verify_frozen_keep(&plan, false)?;
        let mut pending = false;
        for victim in &plan.victims {
            let Some(index) = self.registry.entries.iter().position(|entry| {
                victim.matches(entry)
                    && entry.phase == Phase::Complete
                    && entry.provenance != Provenance::Protected
                    && self.registry.pin.as_ref() != Some(&entry.destination)
            }) else {
                continue;
            };
            if self.registry.prune_plan.as_ref().is_some_and(|plan| {
                plan.keep
                    .iter()
                    .any(|keep| keep.matches(&self.registry.entries[index]))
            }) {
                continue;
            }
            // Removing a victim also removes its own plan, but another entry
            // may still keep it (including a missing file from an older build).
            // Preserve that reference until successful retention supersedes
            // the plans; never unlink/remove and then fail registry validation.
            if self
                .registry
                .entries
                .iter()
                .enumerate()
                .any(|(other, entry)| {
                    other != index
                        && entry.cleanup_plan.as_ref().is_some_and(|retry| {
                            retry
                                .keep
                                .iter()
                                .any(|keep| keep.matches(&self.registry.entries[index]))
                        })
                })
            {
                pending = true;
                continue;
            }
            let candidate = managed_path(&self.database, &victim.destination);
            hook(Boundary::BeforeRetryUnlink, &candidate)?;
            self.verify_frozen_keep(&plan, false)?;
            if !self.unlink_owned_with_hook(&candidate, victim.identity, hook)? {
                tracing::warn!(
                    candidate = %candidate.display(),
                    operation = "retry_cleanup",
                    reason = "ownership_or_live_identity_check_failed",
                    "backup cleanup skipped; preserving candidate, registry record, and pending intent"
                );
                pending = true;
                continue;
            }
            let stage = managed_path(&self.database, &victim.stage);
            if !self.unlink_owned(&stage, victim.identity)? {
                tracing::warn!(
                    candidate = %stage.display(),
                    operation = "retry_cleanup",
                    reason = "ownership_or_live_identity_check_failed",
                    "backup cleanup skipped; preserving candidate, registry record, and pending intent"
                );
                pending = true;
                continue;
            }
            hook(Boundary::AfterRetryUnlink, &candidate)?;
            self.registry.entries.remove(index);
            self.save()?;
        }
        if let Some(entry) = self
            .registry
            .entries
            .iter_mut()
            .find(|entry| managed_path(&self.database, &entry.destination) == replacement)
        {
            entry.retry_cleanup_pending = pending;
            if !pending {
                entry.cleanup_plan = None;
            }
        }
        self.save()
    }

    pub(crate) fn retain(&mut self, current: &Path) -> Result<()> {
        if let Some(entry) = self.registry.entries.iter_mut().find(|entry| {
            entry.phase == Phase::Complete
                && managed_path(&self.database, &entry.destination) == current
        }) {
            entry.provenance = Provenance::Protected;
            self.save()?;
        }
        self.plan_retention(current)?;
        self.prune_with_hook(&mut |_, _| Ok(()))
    }

    /// Only successful migration calls this planner. Recovery replays its
    /// durable identities verbatim, without considering later attempts.
    fn plan_retention(&mut self, current: &Path) -> Result<()> {
        let Some(entry) = self.registry.entries.iter().find(|entry| {
            entry.phase == Phase::Complete
                && managed_path(&self.database, &entry.destination) == current
        }) else {
            // An unregistered current filename grants no deletion authority.
            return Ok(());
        };
        self.verify_snapshot(current)?;
        let current = FrozenBackup::of(entry);
        let mut historical: Option<&Entry> = None;
        for entry in &self.registry.entries {
            if entry.phase != Phase::Complete
                || current.matches(entry)
                || entry.identity.same_generation(current.identity)
            {
                continue;
            }
            let candidate = managed_path(&self.database, &entry.destination);
            let fresh = match self.owned_identity(&candidate) {
                Ok(Some(fresh)) => fresh,
                Ok(None) => continue,
                Err(error) => {
                    let error = contextual_error(&candidate, "select retention history", error);
                    tracing::warn!(%error, "inaccessible backup excluded from retention history");
                    continue;
                }
            };
            if !fresh.same_generation(entry.identity) || self.live()?.protects(fresh)? {
                continue;
            }
            if historical.is_none_or(|previous| {
                (
                    entry.version < current.version,
                    entry.version,
                    entry.provenance == Provenance::Protected,
                    &entry.destination,
                ) > (
                    previous.version < current.version,
                    previous.version,
                    previous.provenance == Provenance::Protected,
                    &previous.destination,
                )
            }) {
                historical = Some(entry);
            }
        }
        let mut keep = vec![current];
        if let Some(historical) = historical {
            keep.push(FrozenBackup::of(historical));
        }
        let victims = self
            .registry
            .entries
            .iter()
            .filter(|entry| {
                entry.phase == Phase::Complete
                    && !keep.iter().any(|keep| {
                        keep.matches(entry) || keep.identity.same_generation(entry.identity)
                    })
            })
            .map(FrozenBackup::of)
            .collect();
        // Selecting a failed attempt as successful history permanently removes
        // retry-slot deletion authority before any planned unlink can happen.
        for entry in &mut self.registry.entries {
            if keep.iter().any(|keep| keep.matches(entry)) {
                entry.provenance = Provenance::Protected;
            }
        }
        self.registry.pin = Some(keep[0].destination.clone());
        self.registry.prune_plan = Some(PrunePlan { keep, victims });
        self.registry.prune_pending = true;
        self.save()
    }

    fn verify_survivors(&self, plan: &PrunePlan) -> Result<()> {
        self.verify_frozen_keep(plan, true)
    }

    fn verify_frozen_keep(&self, plan: &PrunePlan, protected: bool) -> Result<()> {
        for keep in &plan.keep {
            if !self.registry.entries.iter().any(|entry| {
                keep.matches(entry)
                    && entry.phase == Phase::Complete
                    && (!protected || entry.provenance == Provenance::Protected)
            }) {
                return Err(invalid("frozen backup survivor generation/entry changed").into());
            }
            let Some(fresh) =
                self.owned_identity(&managed_path(&self.database, &keep.destination))?
            else {
                return Err(invalid("frozen backup survivor is missing").into());
            };
            if !fresh.same_generation(keep.identity) || self.live()?.protects(fresh)? {
                return Err(invalid("frozen backup survivor generation/entry changed").into());
            }
        }
        Ok(())
    }

    fn prune_with_hook(
        &mut self,
        hook: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        fn key(backup: &FrozenBackup) -> (&str, &str, Option<Uuid>) {
            (
                &backup.stage,
                &backup.destination,
                backup.identity.generation,
            )
        }
        if !self.registry.prune_pending {
            return Ok(());
        }
        let Some(plan) = self.registry.prune_plan.clone() else {
            // Old flags convey no deletion identities. A future successful
            // migration may create a new plan; recovery must never guess one.
            return Err(invalid("legacy pending retention has no frozen deletion plan").into());
        };
        self.verify_survivors(&plan)?;
        // A successful frozen plan takes over covered retry deletion intent.
        // Persist this transfer before unlinking a survivor of an older retry
        // plan, including when replaying retention written by an older build.
        let covered: std::collections::HashSet<_> =
            plan.keep.iter().chain(&plan.victims).map(key).collect();
        let registered: std::collections::HashSet<_> = self
            .registry
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.stage.as_str(),
                    entry.destination.as_str(),
                    entry.identity.generation,
                )
            })
            .collect();
        let superseded: Vec<_> = self
            .registry
            .entries
            .iter()
            .enumerate()
            .filter_map(|(index, entry)| {
                entry
                    .cleanup_plan
                    .as_ref()
                    .filter(|retry| {
                        retry.victims.iter().all(|victim| {
                            let key = key(victim);
                            covered.contains(&key) || !registered.contains(&key)
                        })
                    })
                    .map(|_| index)
            })
            .collect();
        for &index in &superseded {
            self.registry.entries[index].cleanup_plan = None;
            self.registry.entries[index].retry_cleanup_pending = false;
        }
        if !superseded.is_empty() {
            self.save()?;
        }
        let mut pending = false;
        for victim in &plan.victims {
            let Some(index) = self
                .registry
                .entries
                .iter()
                .position(|entry| victim.matches(entry) && entry.phase == Phase::Complete)
            else {
                continue;
            };
            // A retry created after this frozen plan may have victims outside
            // its coverage. Preserve its survivor references until a later
            // successful retention can take over all of that intent.
            if self.registry.entries.iter().any(|entry| {
                entry.cleanup_plan.as_ref().is_some_and(|retry| {
                    retry
                        .keep
                        .iter()
                        .any(|keep| keep.matches(&self.registry.entries[index]))
                })
            }) {
                pending = true;
                continue;
            }
            let destination = managed_path(&self.database, &victim.destination);
            let stage = managed_path(&self.database, &victim.stage);
            // Only known-failed retry copies carry the second-allocation
            // refusal. Ordinary history retention stays best effort, including
            // when replayed before the next migration's copy.
            let failed_retry = self.registry.entries[index].provenance == Provenance::Failed;
            hook(Boundary::BeforePruneUnlink, &destination)?;
            self.verify_survivors(&plan)?;
            // Test hooks model process interruption, not an I/O failure that
            // production may defer. Keep those crash points propagating.
            let mut interrupted = false;
            let unlink = self.unlink_owned_with_hook(
                &destination,
                victim.identity,
                &mut |boundary, candidate| {
                    let result = hook(boundary, candidate);
                    interrupted = result.is_err();
                    result
                },
            );
            let unlinked = match unlink {
                Ok(unlinked) => unlinked,
                Err(error) if failed_retry || interrupted => return Err(error),
                Err(error) => {
                    tracing::warn!(%error, candidate = %destination.display(),
                        "retention unlink deferred; preserving record and pending intent");
                    pending = true;
                    continue;
                }
            };
            if !unlinked {
                tracing::warn!(
                    candidate = %destination.display(),
                    operation = "retention",
                    reason = "ownership_or_live_identity_check_failed",
                    "backup cleanup skipped; preserving candidate, registry record, and pending intent"
                );
                pending = true;
                continue;
            }
            self.verify_survivors(&plan)?;
            let stage_unlinked = match self.unlink_owned(&stage, victim.identity) {
                Ok(unlinked) => unlinked,
                Err(error) if failed_retry => return Err(error),
                Err(error) => {
                    tracing::warn!(%error, candidate = %stage.display(),
                        "retention stage unlink deferred; preserving record and pending intent");
                    pending = true;
                    continue;
                }
            };
            if !stage_unlinked {
                tracing::warn!(
                    candidate = %stage.display(),
                    operation = "retention",
                    reason = "ownership_or_live_identity_check_failed",
                    "backup cleanup skipped; preserving candidate, registry record, and pending intent"
                );
                pending = true;
                continue;
            }
            hook(Boundary::AfterPruneUnlink, &destination)?;
            // Unlink and directory fsync precede forgetting ownership. If
            // interrupted, the old record safely retries a missing file.
            self.registry.entries.remove(index);
            self.save()?;
        }
        self.registry.prune_pending = pending;
        self.save()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrate::{Step, user_version};
    use std::io::Write as _;

    fn scratch_dir() -> tempfile::TempDir {
        #[cfg(unix)]
        {
            tempfile::tempdir_in("/tmp").unwrap()
        }
        #[cfg(not(unix))]
        {
            tempfile::tempdir().unwrap()
        }
    }

    fn path_identity(path: &Path) -> Identity {
        Identity::of_path(path).unwrap().unwrap()
    }

    fn create_private_file(path: &Path, bytes: &[u8]) {
        #[cfg(unix)]
        let mut file = options()
            .unwrap()
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap();
        #[cfg(windows)]
        let mut file = fleet_core::win_fs::create_private_file_new(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    fn make_file_private(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        #[cfg(windows)]
        {
            let bytes = fs::read(path).unwrap();
            let tmp = append(path, ".private-tmp");
            create_private_file(&tmp, &bytes);
            fleet_core::win_fs::rename_replace(&tmp, path).unwrap();
        }
    }

    fn set_generation_bytes(path: &Path, bytes: &[u8], replace: bool) {
        #[cfg(unix)]
        {
            let file = File::open(path).unwrap();
            let flags = if replace {
                rustix::fs::XattrFlags::REPLACE
            } else {
                rustix::fs::XattrFlags::CREATE
            };
            rustix::fs::fsetxattr(&file, namespace::GENERATION, bytes, flags).unwrap();
            file.sync_all().unwrap();
        }
        #[cfg(windows)]
        {
            let _ = replace;
            namespace::test_set_generation(path, bytes).unwrap();
        }
    }

    fn remove_generation(path: &Path) {
        #[cfg(unix)]
        {
            let file = File::open(path).unwrap();
            rustix::fs::fremovexattr(&file, namespace::GENERATION).unwrap();
            file.sync_all().unwrap();
        }
        #[cfg(windows)]
        {
            namespace::test_remove_generation(path).unwrap();
        }
    }

    #[cfg(windows)]
    fn create_junction(link: &Path, target: &Path) {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let status = Command::new("cmd.exe")
            .args(["/C", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW)
            .status()
            .unwrap();
        assert!(status.success(), "mklink /J failed");
    }

    struct OwnershipObstruction {
        #[cfg(unix)]
        path: PathBuf,
        #[cfg(windows)]
        hold: Option<PathBuf>,
    }

    impl OwnershipObstruction {
        fn obstruct(path: &Path) -> Self {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                fs::set_permissions(path, fs::Permissions::from_mode(0o400)).unwrap();
                Self {
                    path: path.to_owned(),
                }
            }
            #[cfg(windows)]
            {
                let outer = path.parent().unwrap().parent().unwrap();
                let hold = outer.join(format!("obstruct-{}", Uuid::now_v7()));
                fs::hard_link(path, &hold).unwrap();
                Self { hold: Some(hold) }
            }
        }

        #[cfg(unix)]
        fn unblock(self) {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).unwrap();
        }

        #[cfg(windows)]
        fn unblock(mut self) {
            if let Some(hold) = self.hold.take() {
                fs::remove_file(hold).unwrap();
            }
        }
    }

    #[cfg(windows)]
    impl Drop for OwnershipObstruction {
        fn drop(&mut self) {
            if let Some(hold) = self.hold.take() {
                let _ = fs::remove_file(hold);
            }
        }
    }

    fn database() -> (tempfile::TempDir, PathBuf, Connection) {
        let dir = scratch_dir();
        let path = dir.path().join("fleet.db");
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch("CREATE TABLE a(x); INSERT INTO a VALUES(1); PRAGMA user_version=1;")
            .unwrap();
        (dir, path, conn)
    }

    fn interrupted() -> crate::error::StoreError {
        io::Error::other("simulated process interruption").into()
    }

    fn assert_no_stage_sidecars(stage: &Path) {
        for suffix in ["-wal", "-shm", "-journal"] {
            assert!(
                !append(stage, suffix).exists(),
                "unregistered SQLite stage sidecar"
            );
        }
    }

    fn recursive_size(path: &Path) -> (usize, u64) {
        let mut count = 0;
        let mut bytes = 0;
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            count += 1;
            if entry.file_type().unwrap().is_dir() {
                let (n, b) = recursive_size(&entry.path());
                count += n;
                bytes += b;
            } else {
                bytes += entry.metadata().unwrap().len();
            }
        }
        (count, bytes)
    }

    fn copy_with_generation(source: &Path, destination: &Path) {
        let metadata = fs::metadata(source).unwrap();
        #[cfg(unix)]
        {
            if metadata.is_dir() {
                fs::create_dir(destination).unwrap();
                for entry in fs::read_dir(source).unwrap() {
                    let entry = entry.unwrap();
                    copy_with_generation(&entry.path(), &destination.join(entry.file_name()));
                }
            } else {
                fs::copy(source, destination).unwrap();
            }
            fs::set_permissions(destination, metadata.permissions()).unwrap();
            let source = File::open(source).unwrap();
            if let Ok(identity) = namespace::read_identity(&source) {
                let file = File::open(destination).unwrap();
                rustix::fs::fsetxattr(
                    &file,
                    namespace::GENERATION,
                    &namespace::encode_generation(identity.generation.unwrap()),
                    rustix::fs::XattrFlags::empty(),
                )
                .unwrap();
                file.sync_all().unwrap();
            }
        }
        #[cfg(windows)]
        {
            let source_handle = if metadata.is_dir() {
                fleet_core::win_fs::create_private_dir_one(destination).unwrap();
                for entry in fs::read_dir(source).unwrap() {
                    let entry = entry.unwrap();
                    copy_with_generation(&entry.path(), &destination.join(entry.file_name()));
                }
                fleet_core::win_fs::open_dir_no_follow(source).unwrap()
            } else {
                let bytes = fs::read(source).unwrap();
                create_private_file(destination, &bytes);
                fleet_core::win_fs::open_file_no_follow(source).unwrap()
            };
            if let Ok(identity) = namespace::read_identity(&source_handle) {
                namespace::test_set_generation(
                    destination,
                    &namespace::encode_generation(identity.generation.unwrap()),
                )
                .unwrap();
            }
        }
    }

    #[test]
    fn copied_home_preserves_generation_history_through_reopen_and_newer_migration() {
        let (dir, path, conn) = database();
        drop(conn);
        let cfg = crate::StoreConfig {
            wal_presize_bytes: 0,
            ..Default::default()
        };
        let steps = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "ALTER TABLE a ADD COLUMN y;",
            },
            Step {
                sql: "ALTER TABLE a ADD COLUMN z;",
            },
            Step {
                sql: "ALTER TABLE a ADD COLUMN q;",
            },
        ];
        drop(crate::Store::open_with_steps(&path, &cfg, &steps[..2]).unwrap());
        drop(crate::Store::open_with_steps(&path, &cfg, &steps[..3]).unwrap());
        let historical = backup_path(&path, 2);
        let historical_bytes = fs::read(&historical).unwrap();
        let original = regular_identity(&historical).unwrap().unwrap();
        let relocated = scratch_dir();
        let home = relocated.path().join("copied-home");
        copy_with_generation(dir.path(), &home);
        let copied = home.join("fleet.db");
        let copied_history = backup_path(&copied, 2);
        let actual = regular_identity(&copied_history).unwrap().unwrap();
        assert_eq!(actual.generation, original.generation);
        assert_ne!(
            (actual.device, actual.inode),
            (original.device, original.inode)
        );

        drop(crate::Store::open_with_steps(&copied, &cfg, &steps[..3]).unwrap());
        drop(crate::Store::open_with_steps(&copied, &cfg, &steps).unwrap());
        assert_eq!(fs::read(copied_history).unwrap(), historical_bytes);
        assert!(
            !backup_path(&copied, 1).exists(),
            "older generation is pruned"
        );
        let snapshot = Connection::open(backup_path(&copied, 3)).unwrap();
        assert_eq!(user_version(&snapshot).unwrap(), 3);
        let conn = Connection::open(&copied).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 4);
        assert_eq!(user_version(&Connection::open(&path).unwrap()).unwrap(), 3);
    }

    #[test]
    fn persisted_inode_changes_preserve_generation_bound_frozen_retention() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=4 {
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[3]).unwrap();
        let live = path_identity(&path);
        // Model copied/remounted metadata independently of the frozen plan.
        // Stale persisted pairs must not accidentally classify history as live.
        for entry in &mut backups.registry.entries {
            entry.identity.device = live.device;
            entry.identity.inode = live.inode;
        }
        fs::write(
            &backups.registry_path,
            serde_json::to_vec(&backups.registry).unwrap(),
        )
        .unwrap();
        drop(backups);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.verify_snapshot(&snapshots[3]).unwrap();
        reopened.recover().unwrap();
        assert!(!snapshots[0].exists());
        assert!(!snapshots[1].exists());
        assert!(snapshots[2].exists());
        assert!(snapshots[3].exists());
        assert_eq!(reopened.registry.entries.len(), 2);
        assert!(!reopened.registry.prune_pending);
    }

    #[test]
    fn mismatched_victim_keeps_its_intent_while_other_victims_prune_and_store_serves() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=4 {
            conn.pragma_update(None, "user_version", version).unwrap();
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[3]).unwrap();
        let before = fs::read(&snapshots[0]).unwrap();
        set_generation_bytes(
            &snapshots[0],
            &namespace::encode_generation(Uuid::now_v7()),
            true,
        );
        backups.prune_with_hook(&mut |_, _| Ok(())).unwrap();
        assert_eq!(fs::read(&snapshots[0]).unwrap(), before);
        assert!(
            !snapshots[1].exists(),
            "mismatch must not block later victims"
        );
        assert!(backups.registry.prune_pending);
        assert!(
            backups
                .registry
                .entries
                .iter()
                .any(|entry| { managed_path(&path, &entry.destination) == snapshots[0] })
        );
        drop(backups);
        drop(conn);

        let cfg = crate::StoreConfig {
            wal_presize_bytes: 0,
            ..Default::default()
        };
        let steps = [
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
        ];
        drop(crate::Store::open_with_steps(&path, &cfg, &steps).unwrap());
        let reopened = Backups::open(&path, None).unwrap();
        assert!(reopened.registry.prune_pending);
        assert_eq!(fs::read(&snapshots[0]).unwrap(), before);
        assert!(snapshots[2].exists());
        assert!(snapshots[3].exists());
    }

    #[test]
    fn failed_predecessor_generation_mismatch_allows_fresh_copies_and_newer_migration() {
        for missing in [true, false] {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let predecessor = backups.copy(&conn, 1).unwrap();
            backups.failed_attempt(&predecessor).unwrap();
            let old_bytes = fs::read(&predecessor).unwrap();
            assert!(
                backups
                    .copy_with_hook(&conn, 1, &mut |boundary, _| {
                        if boundary == Boundary::CompleteRegistered {
                            Err(interrupted())
                        } else {
                            Ok(())
                        }
                    })
                    .is_err()
            );
            let replacement =
                managed_path(&path, &backups.registry.entries.last().unwrap().destination);
            let new_bytes = fs::read(&replacement).unwrap();
            if missing {
                remove_generation(&predecessor);
            } else {
                set_generation_bytes(
                    &predecessor,
                    &namespace::encode_generation(Uuid::now_v7()),
                    true,
                );
            }
            backups
                .cleanup_failed_retries(&replacement, &mut |_, _| Ok(()))
                .unwrap();
            assert!(backups.registry.entries.iter().any(|entry| {
                managed_path(&path, &entry.destination) == predecessor
                    && entry.provenance == Provenance::Failed
            }));
            assert!(backups.registry.entries.iter().any(|entry| {
                managed_path(&path, &entry.destination) == replacement
                    && entry.retry_cleanup_pending
                    && entry.cleanup_plan.is_some()
            }));
            for value in 2..=5 {
                conn.execute("INSERT INTO a VALUES(?1)", [value]).unwrap();
                let fresh = backups.copy(&conn, 1).unwrap();
                let snapshot = Connection::open(fresh).unwrap();
                let count: i64 = snapshot
                    .query_row("SELECT count(*) FROM a", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(
                    count, value,
                    "retry always copies the current committed data"
                );
                assert_eq!(fs::read(&predecessor).unwrap(), old_bytes);
                assert_eq!(fs::read(&replacement).unwrap(), new_bytes);
                assert!(
                    backups
                        .registry
                        .entries
                        .iter()
                        .filter(|entry| {
                            entry.version == 1 && entry.provenance == Provenance::Unresolved
                        })
                        .count()
                        <= 2,
                    "valid unresolved copies stay bounded despite skipped foreign data"
                );
                assert_eq!(
                    backups.registry.entries.len(),
                    3,
                    "one skipped record plus oldest/newest"
                );
            }
            drop(backups);
            drop(conn);

            let cfg = crate::StoreConfig {
                wal_presize_bytes: 0,
                ..Default::default()
            };
            let steps = [
                Step { sql: "SELECT 1;" },
                Step {
                    sql: "ALTER TABLE a ADD COLUMN y;",
                },
            ];
            let store = crate::Store::open_with_steps(&path, &cfg, &steps).unwrap();
            let (version, count) = store
                .read_blocking(|conn| {
                    Ok((
                        user_version(conn)?,
                        conn.query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))?,
                    ))
                })
                .unwrap();
            assert_eq!(
                version, 2,
                "skipped predecessor cannot block a newer migration"
            );
            assert_eq!(count, 5);
            drop(store);
            drop(crate::Store::open_with_steps(&path, &cfg, &steps).unwrap());
            assert_eq!(fs::read(&predecessor).unwrap(), old_bytes);
            assert_eq!(fs::read(&replacement).unwrap(), new_bytes);
            let reopened = Backups::open(&path, None).unwrap();
            assert_eq!(reopened.registry.entries.len(), 3);
            assert!(reopened.registry.entries.iter().any(|entry| {
                managed_path(&path, &entry.destination) == predecessor
                    && entry.provenance == Provenance::Failed
            }));
            drop(reopened);
            let mut advances: Vec<_> = steps.iter().map(|step| Step { sql: step.sql }).collect();
            for target in 3..=4 {
                advances.push(Step { sql: "SELECT 1;" });
                drop(crate::Store::open_with_steps(&path, &cfg, &advances).unwrap());
                drop(crate::Store::open_with_steps(&path, &cfg, &advances).unwrap());
                assert_eq!(
                    user_version(&Connection::open(&path).unwrap()).unwrap(),
                    target
                );
                assert_eq!(fs::read(&predecessor).unwrap(), old_bytes);
                let reopened = Backups::open(&path, None).unwrap();
                reopened.registry.validate().unwrap();
                assert_eq!(
                    reopened.registry.entries.len(),
                    3,
                    "skipped record plus two survivors"
                );
                assert!(
                    reopened.registry.prune_pending,
                    "skipped victim retains cleanup intent"
                );
                let skipped = reopened
                    .registry
                    .entries
                    .iter()
                    .find(|entry| managed_path(&path, &entry.destination) == predecessor)
                    .unwrap();
                assert!(
                    reopened
                        .registry
                        .prune_plan
                        .as_ref()
                        .unwrap()
                        .victims
                        .iter()
                        .any(|victim| victim.matches(skipped)),
                    "skipped identity remains pending"
                );
                assert_eq!(
                    Connection::open(&path)
                        .unwrap()
                        .query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                    5
                );
                assert!(reopened.registry.entries.iter().any(|entry| {
                    managed_path(&path, &entry.destination) == predecessor
                        && entry.provenance == Provenance::Failed
                }));
                let mut versions: Vec<_> = reopened
                    .registry
                    .entries
                    .iter()
                    .filter(|entry| entry.provenance == Provenance::Protected)
                    .map(|entry| entry.version)
                    .collect();
                versions.sort_unstable();
                assert_eq!(
                    versions,
                    [target - 2, target - 1],
                    "history continues pruning"
                );
                assert!(
                    !replacement.exists(),
                    "superseded oldest survivor is pruned"
                );
            }
        }
    }

    #[test]
    fn empty_registry_recovery_does_not_read_live_generation() {
        for legacy in [false, true] {
            let (dir, path, conn) = database();
            if legacy {
                let root = append(&path, ".fleet-backups.json");
                create_private_file(
                    &root,
                    b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}",
                );
            }
            let not_directory = dir.path().join("regular-live-path-sentinel");
            fs::write(&not_directory, b"live generation must not be queried").unwrap();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            assert!(backups.registry.entries.is_empty());
            assert!(backups.namespace.is_none());
            backups.live.as_mut().unwrap().paths = vec![not_directory.join("child")];
            let before_registry = serde_json::to_vec(&backups.registry).unwrap();
            let before_size = recursive_size(dir.path());
            let before_main = fs::read(&path).unwrap();
            let root = append(&path, ".fleet-backups.json");
            let before_root = fs::read(&root).ok();
            backups.recover().unwrap();
            assert_eq!(
                serde_json::to_vec(&backups.registry).unwrap(),
                before_registry
            );
            assert_eq!(recursive_size(dir.path()), before_size);
            assert_eq!(fs::read(&path).unwrap(), before_main);
            assert_eq!(fs::read(&root).ok(), before_root);
            assert!(!namespace_path(&path).exists());
            assert_eq!(
                fs::read(not_directory).unwrap(),
                b"live generation must not be queried"
            );
        }
    }

    #[test]
    fn interrupted_copy_and_publication_recover_without_losing_authoritative_snapshot() {
        for stop in [
            Boundary::StageRegistered,
            Boundary::CopySynced,
            Boundary::PublishingRegistered,
            Boundary::Linked,
            Boundary::PublicationSynced,
            Boundary::CompleteRegistered,
            Boundary::StageUnlinked,
        ] {
            let (_dir, path, mut conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let authoritative = backups.copy(&conn, 1).unwrap();
            let authoritative_bytes = fs::read(&authoritative).unwrap();
            backups.retain(&authoritative).unwrap();
            conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
            let mut observed_stage = None;
            let registry_path = backups.registry_path.clone();
            let error = backups.copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                if boundary == Boundary::StageRegistered {
                    // Write-ahead ownership is already durable before copy.
                    let disk: Registry =
                        serde_json::from_slice(&fs::read(&registry_path).unwrap()).unwrap();
                    assert!(disk.entries.iter().any(|e| {
                        e.phase == Phase::Copying && managed_path(&path, &e.stage) == candidate
                    }));
                    observed_stage = Some(candidate.to_owned());
                }
                if let Some(stage) = &observed_stage {
                    assert_no_stage_sidecars(stage);
                }
                if boundary == stop {
                    Err(interrupted())
                } else {
                    Ok(())
                }
            });
            assert!(error.is_err(), "boundary {stop:?}");
            assert_eq!(
                user_version(&conn).unwrap(),
                1,
                "no migration without backup"
            );
            drop(backups);

            let mut recovered = Backups::open(&path, Some(&conn)).unwrap();
            recovered.recover().unwrap();
            assert_eq!(fs::read(&authoritative).unwrap(), authoritative_bytes);
            assert!(
                recovered
                    .registry
                    .entries
                    .iter()
                    .all(|e| e.phase == Phase::Complete)
            );
            assert!(
                !observed_stage.unwrap().exists(),
                "reclaim registered stage: {stop:?}"
            );
            drop(recovered);

            // Never authorize migration from a recovered, potentially old copy.
            crate::migrate::run(
                &mut conn,
                &path,
                &[
                    Step { sql: "SELECT 1;" },
                    Step {
                        sql: "ALTER TABLE a ADD COLUMN y INTEGER DEFAULT 7;",
                    },
                ],
            )
            .unwrap();
            let recovered = Backups::open(&path, Some(&conn)).unwrap();
            let pin = recovered.registry.pin.as_ref().unwrap();
            let snapshot = Connection::open(managed_path(&path, pin)).unwrap();
            assert_eq!(user_version(&snapshot).unwrap(), 1);
            let count: i64 = snapshot
                .query_row("SELECT count(*) FROM a", [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 2, "fresh consistent WAL snapshot at {stop:?}");
            assert_eq!(user_version(&conn).unwrap(), 2);
        }
    }

    #[test]
    fn up_to_date_open_reclaims_interrupted_publication() {
        let (_dir, path, mut conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let authoritative = backups.copy(&conn, 1).unwrap();
        backups.retain(&authoritative).unwrap();
        let mut stage = None;
        let mut publication = None;
        assert!(
            backups
                .copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                    if boundary == Boundary::StageRegistered {
                        stage = Some(candidate.to_owned());
                    }
                    if boundary == Boundary::Linked {
                        publication = Some(candidate.to_owned());
                        return Err(interrupted());
                    }
                    Ok(())
                })
                .is_err()
        );
        drop(backups);
        crate::migrate::run(&mut conn, &path, &[Step { sql: "SELECT 1;" }]).unwrap();
        assert!(authoritative.exists());
        assert!(!stage.unwrap().exists());
        assert!(!publication.unwrap().exists());
    }

    #[test]
    fn interrupted_pruning_retries_missing_entries_on_up_to_date_open() {
        for stop in [Boundary::BeforePruneUnlink, Boundary::AfterPruneUnlink] {
            let (_dir, path, mut conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let mut snapshots = Vec::new();
            for version in 1..=4 {
                conn.pragma_update(None, "user_version", version).unwrap();
                snapshots.push(backups.copy(&conn, version).unwrap());
            }
            // Persist the current pin and pruning intent before deleting anything.
            backups.plan_retention(&snapshots[3]).unwrap();
            assert!(
                backups
                    .prune_with_hook(&mut |boundary, _| {
                        if boundary == stop {
                            Err(interrupted())
                        } else {
                            Ok(())
                        }
                    })
                    .is_err()
            );
            drop(backups);
            crate::migrate::run(
                &mut conn,
                &path,
                &[
                    Step { sql: "SELECT 1;" },
                    Step { sql: "SELECT 1;" },
                    Step { sql: "SELECT 1;" },
                    Step { sql: "SELECT 1;" },
                ],
            )
            .unwrap();
            assert!(!snapshots[0].exists());
            assert!(!snapshots[1].exists());
            assert!(snapshots[2].exists());
            assert!(snapshots[3].exists());
            let recovered = Backups::open(&path, Some(&conn)).unwrap();
            assert_eq!(recovered.registry.entries.len(), 2);
            assert!(!recovered.registry.prune_pending);
        }
    }

    #[test]
    fn candidate_replacement_immediately_before_unlink_is_preserved() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=3 {
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[2]).unwrap();
        backups
            .prune_with_hook(&mut |boundary, candidate| {
                if boundary == Boundary::BeforePruneUnlink {
                    fs::rename(candidate, append(candidate, ".saved")).unwrap();
                    fs::write(candidate, b"foreign replacement").unwrap();
                }
                Ok(())
            })
            .unwrap();
        assert!(backups.registry.prune_pending);
        assert!(
            backups
                .registry
                .entries
                .iter()
                .any(|entry| { managed_path(&path, &entry.destination) == snapshots[0] }),
            "replacement keeps its original ownership record and intent"
        );
        assert_eq!(fs::read(&snapshots[0]).unwrap(), b"foreign replacement");
        assert!(append(&snapshots[0], ".saved").exists());
        assert!(snapshots[1].exists());
        assert!(snapshots[2].exists());
    }

    #[test]
    fn retention_uses_numeric_versions_across_digit_boundaries_and_pins_current() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in [1, 2, 10, 11] {
            conn.pragma_update(None, "user_version", version).unwrap();
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        for snapshot in &snapshots[..2] {
            fs::OpenOptions::new()
                .write(true)
                .open(snapshot)
                .unwrap()
                .set_modified(std::time::SystemTime::now() + std::time::Duration::from_hours(24))
                .unwrap();
        }
        backups.retain(&snapshots[3]).unwrap();
        assert!(!snapshots[0].exists());
        assert!(!snapshots[1].exists());
        assert!(snapshots[2].exists(), "schema 10 outranks schema 2");
        assert!(snapshots[3].exists(), "current snapshot is always pinned");
    }

    #[test]
    fn staging_replacement_and_unregistered_sidecars_are_preserved() {
        for reparse in [false, true] {
            let (dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let mut stage = None;
            assert!(
                backups
                    .copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                        if boundary == Boundary::StageRegistered {
                            stage = Some(candidate.to_owned());
                            return Err(interrupted());
                        }
                        Ok(())
                    })
                    .is_err()
            );
            let stage = stage.unwrap();
            fs::rename(&stage, append(&stage, ".saved")).unwrap();
            #[cfg(windows)]
            let junction_target = dir.path().join("stage-junction-target");
            #[cfg(not(windows))]
            let _ = &dir;
            if reparse {
                #[cfg(unix)]
                std::os::unix::fs::symlink(&path, &stage).unwrap();
                #[cfg(windows)]
                {
                    fs::create_dir(&junction_target).unwrap();
                    create_junction(&stage, &junction_target);
                }
            } else {
                fs::write(&stage, b"foreign replacement").unwrap();
            }
            fs::write(append(&stage, "-journal"), b"foreign sidecar").unwrap();
            drop(backups);
            let mut recovered = Backups::open(&path, Some(&conn)).unwrap();
            assert!(
                recovered.recover().is_err(),
                "unsafe incomplete recovery must refuse"
            );
            assert!(fs::symlink_metadata(&stage).is_ok());
            if reparse {
                #[cfg(unix)]
                assert_eq!(fs::read_link(&stage).unwrap(), path);
                #[cfg(windows)]
                {
                    let id = fleet_core::win_fs::path_identity_no_follow(&stage)
                        .unwrap()
                        .unwrap();
                    assert!(id.is_reparse_point());
                    fleet_core::win_fs::remove_dir_all_no_follow(&stage).unwrap();
                }
            } else {
                assert_eq!(fs::read(&stage).unwrap(), b"foreign replacement");
            }
            assert_eq!(
                fs::read(append(&stage, "-journal")).unwrap(),
                b"foreign sidecar"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn live_inode_protection_survives_path_replacement_and_follows_sidecar_aliases() {
        let (dir, path, conn) = database();
        let alias = dir.path().join("alias.db");
        std::os::unix::fs::symlink(&path, &alias).unwrap();
        // SQLite uses resolved sidecars; original-path sidecars may alias other files.
        let original_wal = dir.path().join("original-wal");
        fs::write(&original_wal, b"live original alias WAL").unwrap();
        std::os::unix::fs::symlink(&original_wal, append(&alias, "-wal")).unwrap();
        let live = LiveFiles::capture(&alias, Some(&conn)).unwrap();
        let scratch = dir.path().join("live-candidates");
        fs::create_dir(&scratch).unwrap();
        let sources = [
            path.clone(),
            append(&path, "-wal"),
            append(&path, "-shm"),
            original_wal,
        ];
        for (index, source) in sources.iter().enumerate() {
            let candidate = scratch.join(format!("backup-{index}"));
            fs::hard_link(source, &candidate).unwrap();
            let identity = Identity::of(&fs::metadata(source).unwrap()).unwrap();
            live.unlink(&candidate, identity).unwrap();
            assert!(candidate.exists(), "resolved live inode must not be pruned");
        }
        let candidate = scratch.join("backup-0");
        let original = Identity::of(&fs::metadata(&path).unwrap()).unwrap();
        fs::rename(&path, dir.path().join("open-but-moved.db")).unwrap();
        fs::write(&path, b"replacement path").unwrap();
        live.unlink(&candidate, original).unwrap();
        assert!(candidate.exists(), "initially open inode remains protected");

        let fresh = scratch.join("backup-99");
        fs::hard_link(&path, &fresh).unwrap();
        live.unlink(&fresh, Identity::of(&fs::metadata(&path).unwrap()).unwrap())
            .unwrap();
        assert!(
            fresh.exists(),
            "freshly resolved replacement is also protected"
        );
    }

    #[cfg(windows)]
    #[test]
    fn live_inode_protection_protects_hardlinked_database_and_sidecars_on_windows() {
        let (dir, path, conn) = database();
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        let scratch = dir.path().join("live-candidates");
        fs::create_dir(&scratch).unwrap();
        for (index, source) in [path.clone(), append(&path, "-wal"), append(&path, "-shm")]
            .iter()
            .enumerate()
        {
            let candidate = scratch.join(format!("backup-{index}"));
            fs::hard_link(source, &candidate).unwrap();
            let identity = path_identity(&candidate);
            assert!(
                live.protects(identity).unwrap(),
                "hardlinked live database or sidecar identity must be protected"
            );
        }
    }

    #[test]
    fn corrupt_or_unsafe_registry_never_authorizes_migration() {
        let (dir, path, mut conn) = database();
        let registry_path = append(&path, ".fleet-backups.json");
        for bytes in [b"{".as_slice(), b"[]", b"{\"format\":1}"] {
            fs::write(&registry_path, bytes).unwrap();
            assert!(
                crate::migrate::run(
                    &mut conn,
                    &path,
                    &[
                        Step { sql: "SELECT 1;" },
                        Step {
                            sql: "ALTER TABLE a ADD COLUMN y;"
                        },
                    ]
                )
                .is_err()
            );
            assert_eq!(user_version(&conn).unwrap(), 1);
            assert_eq!(fs::read(&registry_path).unwrap(), bytes);
        }
        fs::write(
            &registry_path,
            vec![b' '; usize::try_from(MAX_BYTES + 1).unwrap()],
        )
        .unwrap();
        assert!(Backups::open(&path, Some(&conn)).is_err());
        fs::remove_file(&registry_path).unwrap();
        #[cfg(unix)]
        {
            let _ = &dir;
            std::os::unix::fs::symlink(&path, &registry_path).unwrap();
            assert!(Backups::open(&path, Some(&conn)).is_err());
            assert!(
                fs::symlink_metadata(&registry_path)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        }
        #[cfg(windows)]
        {
            let target = dir.path().join("registry-junction-target");
            fs::create_dir(&target).unwrap();
            create_junction(&registry_path, &target);
            assert!(Backups::open(&path, Some(&conn)).is_err());
            let id = fleet_core::win_fs::path_identity_no_follow(&registry_path)
                .unwrap()
                .unwrap();
            assert!(id.is_reparse_point());
            fleet_core::win_fs::remove_dir_all_no_follow(&registry_path).unwrap();
        }
    }

    #[test]
    fn registry_rejects_paths_and_noncanonical_or_other_database_names() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        backups.copy(&conn, 1).unwrap();
        let valid = serde_json::to_value(&backups.registry).unwrap();
        let registry_path = backups.registry_path.clone();
        drop(backups);
        for field in ["stage", "destination"] {
            for name in [
                "/tmp/foreign",
                "../foreign",
                "nested/file",
                "other.db.bak-v1",
                ".bak-v01",
                ".bak-v2",
                ".bak-v1-../foreign",
                ".bak-v1.tmp-not-a-uuid",
                ".bak-v1-00000000000000000000000000000000",
            ] {
                let mut corrupt = valid.clone();
                corrupt["entries"][0][field] = serde_json::Value::String(name.to_owned());
                fs::write(&registry_path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
                assert!(
                    Backups::open(&path, Some(&conn)).is_err(),
                    "{field}: {name}"
                );
            }
        }
    }

    #[test]
    fn registry_replacement_refuses_an_old_registry_inode_that_became_live() {
        let (dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        backups.copy(&conn, 1).unwrap();
        let before = fs::read(&backups.registry_path).unwrap();
        let identity = regular_identity(&backups.registry_path).unwrap();
        // On Windows, SQLite holds the database handle without FILE_SHARE_DELETE,
        // so drop the handle before renaming `&path`; `Backups` still tracks
        // `&path` in `LiveFiles` and re-checks it on save.
        #[cfg(windows)]
        drop(conn);
        fs::rename(&path, dir.path().join("still-open.db")).unwrap();
        fs::hard_link(&backups.registry_path, &path).unwrap();
        assert!(backups.save().is_err());
        assert_eq!(regular_identity(&backups.registry_path).unwrap(), identity);
        assert_eq!(fs::read(&backups.registry_path).unwrap(), before);
        assert_eq!(fs::read(&path).unwrap(), before);
    }

    #[test]
    fn resumed_retention_failure_is_best_effort_and_retries_on_current_reopen() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=4 {
            conn.pragma_update(None, "user_version", version).unwrap();
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[3]).unwrap();
        drop(backups);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        let result = reopened.recover_with_hook(&mut |boundary, _| {
            if boundary == Boundary::BeforePruneUnlink {
                return Err(
                    io::Error::new(io::ErrorKind::PermissionDenied, "obstructed unlink").into(),
                );
            }
            Ok(())
        });
        assert!(
            result.is_ok(),
            "resumed retention must not prevent current-schema startup: {result:?}"
        );
        assert_eq!(user_version(&conn).unwrap(), 4);
        for snapshot in &snapshots {
            assert!(snapshot.exists());
        }
        let disk: Registry =
            serde_json::from_slice(&fs::read(&reopened.registry_path).unwrap()).unwrap();
        assert!(disk.prune_pending, "retry intent stays durable");
        assert_eq!(disk.pin.as_deref(), Some(".bak-v4"));
        drop(disk);
        drop(reopened);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert!(!snapshots[0].exists());
        assert!(!snapshots[1].exists());
        assert!(snapshots[2].exists());
        assert!(snapshots[3].exists());
        assert!(!reopened.registry.prune_pending);
    }

    #[test]
    fn repeated_sql_failures_keep_one_retry_snapshot_and_preserve_successful_history() {
        let (_dir, path, mut conn) = database();
        let successful = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "ALTER TABLE a ADD COLUMN y;",
            },
            Step {
                sql: "ALTER TABLE a ADD COLUMN z;",
            },
        ];
        crate::migrate::run(&mut conn, &path, &successful[..2]).unwrap();
        crate::migrate::run(&mut conn, &path, &successful).unwrap();
        let history: Vec<_> = [1, 2]
            .into_iter()
            .map(|version| {
                let snapshot = backup_path(&path, version);
                let bytes = fs::read(&snapshot).unwrap();
                (snapshot, bytes)
            })
            .collect();
        let failing = [
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
            Step {
                sql: "THIS IS NOT SQL;",
            },
        ];
        for attempt in 1..=5 {
            conn.execute("INSERT INTO a(x) VALUES(?1)", [attempt])
                .unwrap();
            assert!(crate::migrate::run(&mut conn, &path, &failing).is_err());
            assert_eq!(user_version(&conn).unwrap(), 3);
            let backups = Backups::open(&path, Some(&conn)).unwrap();
            let retry: Vec<_> = backups
                .registry
                .entries
                .iter()
                .filter(|entry| entry.phase == Phase::Complete && entry.version == 3)
                .collect();
            assert_eq!(
                retry.len(),
                1,
                "failed copies must remain bounded on attempt {attempt}"
            );
            let snapshot = Connection::open(managed_path(&path, &retry[0].destination)).unwrap();
            let count: i64 = snapshot
                .query_row("SELECT count(*) FROM a", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, attempt + 1, "retry must copy current committed data");
            for (snapshot, bytes) in &history {
                assert_eq!(
                    &fs::read(snapshot).unwrap(),
                    bytes,
                    "successful history remains untouched"
                );
            }
            assert_eq!(backups.registry.pin.as_deref(), Some(".bak-v2"));
        }
    }

    #[test]
    fn repeated_sqlite_full_auto_rollbacks_keep_one_failed_snapshot() {
        let (_dir, path, mut conn) = database();
        let pages: u32 = conn
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        conn.pragma_update(None, "max_page_count", pages).unwrap();
        let failing = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "INSERT INTO a VALUES(zeroblob(65536));",
            },
        ];
        for attempt in 1..=5 {
            let error = crate::migrate::run(&mut conn, &path, &failing).unwrap_err();
            assert!(
                matches!(error, crate::error::StoreError::Migration { version: 2, ref reason }
                if reason.contains("full")),
                "{error}"
            );
            assert!(conn.is_autocommit(), "SQLite rolled back automatically");
            assert_eq!(user_version(&conn).unwrap(), 1);
            let count: i64 = conn
                .query_row("SELECT count(*) FROM a", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 1, "failed insert cannot alter committed data");
            let backups = Backups::open(&path, Some(&conn)).unwrap();
            let retry: Vec<_> = backups
                .registry
                .entries
                .iter()
                .filter(|entry| entry.phase == Phase::Complete && entry.version == 1)
                .collect();
            assert_eq!(
                retry.len(),
                1,
                "auto-rollback retry copies grew on attempt {attempt}"
            );
            if attempt == 5 {
                assert_eq!(retry[0].provenance, Provenance::Failed);
                let snapshot =
                    Connection::open(managed_path(&path, &retry[0].destination)).unwrap();
                assert_eq!(user_version(&snapshot).unwrap(), 1);
                let integrity: String = snapshot
                    .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(integrity, "ok");
            }
        }
    }

    #[test]
    fn sql_commit_before_provenance_bookkeeping_remains_unresolved() {
        {
            let (_dir, path, mut conn) = database();
            crate::migrate::run(
                &mut conn,
                &path,
                &[
                    Step { sql: "SELECT 1;" },
                    Step {
                        sql: "ALTER TABLE a ADD COLUMN y;",
                    },
                ],
            )
            .unwrap();
            let prior_pin = backup_path(&path, 1);
            let prior_bytes = fs::read(&prior_pin).unwrap();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let committed_snapshot = backups.copy(&conn, 2).unwrap();
            let committed_bytes = fs::read(&committed_snapshot).unwrap();
            conn.execute_batch(
                "BEGIN IMMEDIATE; ALTER TABLE a ADD COLUMN z; PRAGMA user_version=3; COMMIT;",
            )
            .unwrap();
            assert_eq!(user_version(&conn).unwrap(), 3);
            // Simulate process loss after SQL commit, before retain/provenance.
            drop(backups);
            crate::migrate::run(
                &mut conn,
                &path,
                &[
                    Step { sql: "SELECT 1;" },
                    Step { sql: "SELECT 1;" },
                    Step { sql: "SELECT 1;" },
                ],
            )
            .unwrap();
            // A restored schema can retry the same version. Prior successful
            // history must remain protected independently of version or pin.
            conn.execute_batch("ALTER TABLE a DROP COLUMN z; PRAGMA user_version=2;")
                .unwrap();
            for _ in 0..3 {
                assert!(
                    crate::migrate::run(
                        &mut conn,
                        &path,
                        &[
                            Step { sql: "SELECT 1;" },
                            Step { sql: "SELECT 1;" },
                            Step {
                                sql: "THIS IS NOT SQL;"
                            },
                        ]
                    )
                    .is_err()
                );
                assert_eq!(fs::read(&committed_snapshot).unwrap(), committed_bytes);
                assert_eq!(fs::read(&prior_pin).unwrap(), prior_bytes);
                let backups = Backups::open(&path, Some(&conn)).unwrap();
                assert_eq!(
                    backups
                        .registry
                        .entries
                        .iter()
                        .filter(|entry| entry.provenance == Provenance::Failed)
                        .count(),
                    1
                );
                let history = backups
                    .registry
                    .entries
                    .iter()
                    .find(|entry| managed_path(&path, &entry.destination) == committed_snapshot)
                    .unwrap();
                assert_eq!(history.provenance, Provenance::Unresolved);
            }
        }
    }

    #[test]
    fn retry_replacement_crashes_keep_old_until_new_snapshot_is_durable() {
        for stop in [
            Boundary::StageRegistered,
            Boundary::CopySynced,
            Boundary::PublishingRegistered,
            Boundary::Linked,
            Boundary::PublicationSynced,
            Boundary::CompleteRegistered,
            Boundary::StageUnlinked,
            Boundary::BeforeRetryUnlink,
            Boundary::AfterRetryUnlink,
        ] {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let history = backups.copy(&conn, 1).unwrap();
            let history_bytes = fs::read(&history).unwrap();
            backups.retain(&history).unwrap();
            let failed = backups.copy(&conn, 1).unwrap();
            backups.failed_attempt(&failed).unwrap();
            conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
            let mut complete = false;
            let result = backups.copy_with_hook(&conn, 1, &mut |boundary, _| {
                if boundary == Boundary::CompleteRegistered {
                    complete = true;
                }
                if boundary == stop {
                    if boundary != Boundary::AfterRetryUnlink {
                        assert!(
                            failed.exists(),
                            "old retry must survive until replacement boundary {stop:?}"
                        );
                    }
                    return Err(interrupted());
                }
                Ok(())
            });
            assert_eq!(
                result.is_ok(),
                matches!(
                    stop,
                    Boundary::BeforeRetryUnlink | Boundary::AfterRetryUnlink
                ),
                "only post-publication cleanup errors permit migration at {stop:?}"
            );
            drop(backups);
            let mut recovered = Backups::open(&path, Some(&conn)).unwrap();
            recovered.recover().unwrap();
            assert_eq!(fs::read(&history).unwrap(), history_bytes);
            assert_eq!(
                failed.exists(),
                !complete,
                "old retry ownership at {stop:?}"
            );
            assert!(
                recovered
                    .registry
                    .entries
                    .iter()
                    .all(|entry| entry.phase == Phase::Complete)
            );
            assert_eq!(
                recovered.registry.entries.len(),
                2,
                "history plus safe retry at {stop:?}"
            );
        }
    }

    #[test]
    fn retention_prefers_protected_history_over_failed_retry_at_same_version() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let history = backups.copy(&conn, 1).unwrap();
        let history_bytes = fs::read(&history).unwrap();
        backups.retain(&history).unwrap();
        let failed = backups.copy(&conn, 1).unwrap();
        backups.failed_attempt(&failed).unwrap();
        conn.pragma_update(None, "user_version", 2).unwrap();
        let current = backups.copy(&conn, 2).unwrap();
        backups.retain(&current).unwrap();
        assert_eq!(fs::read(&history).unwrap(), history_bytes);
        assert!(
            !failed.exists(),
            "failed UUID suffix must not displace protected baseline history"
        );
        assert!(current.exists());
        assert_eq!(backups.registry.entries.len(), 2);
    }

    #[test]
    fn stale_oldest_unresolved_history_does_not_grow_failed_retries() {
        for fault in ["stripped", "changed", "missing"] {
            let (_dir, path, mut conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let oldest = backups.copy(&conn, 1).unwrap();
            let before = fs::read(&oldest).unwrap();
            // An interrupted replacement still keeps the original oldest in
            // its durable retry plan when the restore makes that file stale.
            assert!(
                backups
                    .copy_with_hook(&conn, 1, &mut |boundary, _| {
                        if boundary == Boundary::CompleteRegistered {
                            Err(interrupted())
                        } else {
                            Ok(())
                        }
                    })
                    .is_err()
            );
            drop(backups);
            if fault == "missing" {
                fs::remove_file(&oldest).unwrap();
            } else if fault == "stripped" {
                remove_generation(&oldest);
            } else {
                set_generation_bytes(&oldest, &namespace::encode_generation(Uuid::now_v7()), true);
            }
            let failed_steps = [
                Step { sql: "SELECT 1;" },
                Step {
                    sql: "THIS IS NOT SQL;",
                },
            ];
            for attempt in 1..=5 {
                conn.execute("INSERT INTO a VALUES(?1)", [attempt]).unwrap();
                assert!(
                    matches!(
                        crate::migrate::run(&mut conn, &path, &failed_steps),
                        Err(StoreError::Migration { version: 2, .. })
                    ),
                    "{fault}: fresh copy must reach SQL"
                );
                assert_eq!(user_version(&conn).unwrap(), 1);
                let reopened = Backups::open(&path, Some(&conn)).unwrap();
                reopened.registry.validate().unwrap();
                assert!(
                    reopened.registry.entries.len() <= 3,
                    "{fault}: one failed retry plus valid unresolved history and the skipped oldest record, never a new full copy per failure"
                );
                let failed = reopened
                    .registry
                    .entries
                    .iter()
                    .find(|entry| entry.provenance == Provenance::Failed)
                    .unwrap();
                let snapshot = Connection::open(managed_path(&path, &failed.destination)).unwrap();
                assert_eq!(
                    snapshot
                        .query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                    attempt + 1,
                    "{fault}: retry copies current committed data"
                );
                if fault != "missing" {
                    assert_eq!(
                        fs::read(&oldest).unwrap(),
                        before,
                        "{fault}: skipped bytes preserved"
                    );
                }
            }
            crate::migrate::run(
                &mut conn,
                &path,
                &[
                    Step { sql: "SELECT 1;" },
                    Step {
                        sql: "ALTER TABLE a ADD COLUMN y;",
                    },
                ],
            )
            .unwrap();
            assert_eq!(user_version(&conn).unwrap(), 2);
        }
    }

    #[test]
    fn blocked_successful_retention_victim_never_refuses_later_migrations() {
        let (_dir, path, mut conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let old = backups.copy(&conn, 1).unwrap();
        backups.retain(&old).unwrap();
        let old_bytes = fs::read(&old).unwrap();
        for version in [2, 3] {
            conn.pragma_update(None, "user_version", version).unwrap();
            let snapshot = backups.copy(&conn, version).unwrap();
            backups.plan_retention(&snapshot).unwrap();
        }
        let guard = OwnershipObstruction::obstruct(&old);
        drop(backups);
        for version in [4, 5] {
            let steps: Vec<_> = (0..version).map(|_| Step { sql: "SELECT 1;" }).collect();
            crate::migrate::run(&mut conn, &path, &steps).unwrap();
            assert_eq!(user_version(&conn).unwrap(), version);
            assert_eq!(fs::read(&old).unwrap(), old_bytes);
            let reopened = Backups::open(&path, Some(&conn)).unwrap();
            assert!(reopened.registry.prune_pending);
            assert!(
                reopened.registry.entries.len() <= 3,
                "ordinary retention obstruction must not grow one full copy per migration"
            );
            assert!(
                reopened.registry.entries.iter().any(|entry| {
                    managed_path(&path, &entry.destination) == old
                        && entry.provenance == Provenance::Protected
                }),
                "blocked successful history keeps its record and intent"
            );
            drop(reopened);
            drop(conn);
            conn = Connection::open(&path).unwrap();
        }
        guard.unblock();
        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert!(
            !old.exists(),
            "authorized retention resumes after unblocking"
        );
    }

    #[test]
    fn inaccessible_oldest_history_is_neither_kept_nor_a_retry_victim() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let oldest = backups.copy(&conn, 1).unwrap();
        let oldest_bytes = fs::read(&oldest).unwrap();
        let guard = OwnershipObstruction::obstruct(&oldest);
        for attempt in 0..4 {
            conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
            let registry_path = backups.registry_path.clone();
            let fresh = backups
                .copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                    if boundary == Boundary::CompleteRegistered {
                        let disk: Registry =
                            serde_json::from_slice(&fs::read(&registry_path).unwrap()).unwrap();
                        let entry = disk
                            .entries
                            .iter()
                            .find(|entry| managed_path(&path, &entry.destination) == candidate)
                            .unwrap();
                        let plan = entry.cleanup_plan.as_ref().unwrap();
                        assert!(
                            plan.keep
                                .iter()
                                .chain(&plan.victims)
                                .all(|item| { managed_path(&path, &item.destination) != oldest }),
                            "access errors grant neither keep nor deletion authority"
                        );
                    }
                    Ok(())
                })
                .unwrap();
            backups.failed_attempt(&fresh).unwrap();
            assert_eq!(
                backups.registry.entries.len(),
                2,
                "attempt {attempt}: bounded retries"
            );
            assert_eq!(fs::read(&oldest).unwrap(), oldest_bytes);
            drop(backups);
            backups = Backups::open(&path, Some(&conn)).unwrap();
            backups.recover().unwrap();
        }
        assert!(
            backups
                .registry
                .entries
                .iter()
                .any(|entry| { managed_path(&path, &entry.destination) == oldest })
        );
        guard.unblock();
    }

    #[test]
    fn complete_registered_crash_does_not_resume_sql_with_blocked_failed_copy() {
        let (_dir, path, mut conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let failed = backups.copy(&conn, 1).unwrap();
        backups.failed_attempt(&failed).unwrap();
        let guard = OwnershipObstruction::obstruct(&failed);
        conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
        let mut durable = None;
        assert!(
            backups
                .copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                    if boundary == Boundary::CompleteRegistered {
                        durable = Some(candidate.to_path_buf());
                        return Err(interrupted());
                    }
                    Ok(())
                })
                .is_err()
        );
        let durable = durable.unwrap();
        let durable_bytes = fs::read(&durable).unwrap();
        let records = backups.registry.entries.len();
        drop(backups);
        // SIGKILL loses the in-flight continuation. A later opener cannot
        // reuse this unresolved snapshot or allocate again behind the failure.
        conn.execute("INSERT INTO a VALUES(3)", []).unwrap();
        let steps = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "ALTER TABLE a ADD COLUMN y;",
            },
        ];
        assert!(crate::migrate::run(&mut conn, &path, &steps).is_err());
        assert_eq!(user_version(&conn).unwrap(), 1);
        assert_eq!(fs::read(&durable).unwrap(), durable_bytes);
        assert_eq!(
            Backups::open(&path, Some(&conn))
                .unwrap()
                .registry
                .entries
                .len(),
            records
        );
        guard.unblock();
        crate::migrate::run(&mut conn, &path, &steps).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 2);
        let reopened = Backups::open(&path, Some(&conn)).unwrap();
        let pin = reopened.registry.pin.as_ref().unwrap();
        let snapshot = Connection::open(managed_path(&path, pin)).unwrap();
        assert_eq!(
            snapshot
                .query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            3,
            "after unblocking a fresh copy includes commits since the crash"
        );
    }

    #[test]
    fn owner_policy_retention_prefers_strictly_lower_schema_history() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let lower = backups.copy(&conn, 1).unwrap();
        let lower_bytes = fs::read(&lower).unwrap();
        backups.retain(&lower).unwrap();
        conn.pragma_update(None, "user_version", 2).unwrap();
        let duplicate = backups.copy(&conn, 2).unwrap();
        backups.retain(&duplicate).unwrap();
        conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
        let current = backups.copy(&conn, 2).unwrap();
        backups.retain(&current).unwrap();
        assert!(
            lower.exists(),
            "prefer lower history to duplicate current version"
        );
        assert_eq!(
            fs::read(&lower).unwrap(),
            lower_bytes,
            "prefer lower history to duplicate current version"
        );
        assert!(!duplicate.exists());
        assert!(current.exists());
        drop(backups);
        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(reopened.registry.entries.len(), 2);
        assert_eq!(
            reopened
                .registry
                .prune_plan
                .as_ref()
                .unwrap()
                .keep
                .iter()
                .map(|keep| keep.version)
                .collect::<Vec<_>>(),
            [2, 1]
        );
    }

    #[test]
    fn owner_policy_blocked_retry_cleanup_allows_durable_copy_to_migrate() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let failed = backups.copy(&conn, 1).unwrap();
        backups.failed_attempt(&failed).unwrap();
        let failed_bytes = fs::read(&failed).unwrap();
        let guard = OwnershipObstruction::obstruct(&failed);
        conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
        drop(backups);
        drop(conn);
        let cfg = crate::StoreConfig {
            wal_presize_bytes: 0,
            ..Default::default()
        };
        let steps = [
            Step { sql: "SELECT 1;" },
            Step {
                sql: "ALTER TABLE a ADD COLUMN y;",
            },
        ];
        let store = crate::Store::open_with_steps(&path, &cfg, &steps).unwrap();
        assert_eq!(
            store
                .read_blocking(|conn| Ok((
                    user_version(conn)?,
                    conn.query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))?
                )))
                .unwrap(),
            (2, 2)
        );
        drop(store);
        drop(crate::Store::open_with_steps(&path, &cfg, &steps).unwrap());
        assert_eq!(fs::read(&failed).unwrap(), failed_bytes);
        let records_before = Backups::open(&path, None).unwrap().registry.entries.len();
        let newer = [
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
            Step { sql: "SELECT 1;" },
        ];
        assert!(
            crate::Store::open_with_steps(&path, &cfg, &newer).is_err(),
            "blocked old cleanup refuses a second allocation across schema versions"
        );
        assert_eq!(user_version(&Connection::open(&path).unwrap()).unwrap(), 2);
        assert_eq!(
            Backups::open(&path, None).unwrap().registry.entries.len(),
            records_before
        );
        let mut reopened = Backups::open(&path, None).unwrap();
        assert!(reopened.registry.prune_pending);
        let snapshot = managed_path(&path, reopened.registry.pin.as_ref().unwrap());
        assert!(
            reopened
                .registry
                .prune_plan
                .as_ref()
                .unwrap()
                .victims
                .iter()
                .any(|victim| { managed_path(&path, &victim.destination) == failed }),
            "successful retention preserves the blocked failed-copy intent"
        );
        let conn = Connection::open(&snapshot).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 1);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            2
        );
        drop(conn);
        guard.unblock();
        reopened.recover().unwrap();
        assert!(!failed.exists(), "unblocked retry cleanup resumes");
        assert!(snapshot.exists());
    }

    #[test]
    fn obstructed_retry_cleanup_prevents_allocating_more_full_snapshots() {
        for transferred_to_retention in [false, true] {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let history = backups.copy(&conn, 1).unwrap();
            let history_bytes = fs::read(&history).unwrap();
            backups.retain(&history).unwrap();
            let failed = backups.copy(&conn, 1).unwrap();
            backups.failed_attempt(&failed).unwrap();
            conn.execute("INSERT INTO a VALUES(2)", []).unwrap();
            let mut deny_unlink = |boundary, _: &Path| -> Result<()> {
                if matches!(
                    boundary,
                    Boundary::BeforeRetryUnlink | Boundary::BeforePruneUnlink
                ) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "obstructed retry unlink",
                    )
                    .into());
                }
                Ok(())
            };
            let fresh = backups.copy_with_hook(&conn, 1, &mut deny_unlink).unwrap();
            assert_eq!(
                Connection::open(&fresh)
                    .unwrap()
                    .query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))
                    .unwrap(),
                2,
                "blocked old cleanup still returns the newly durable snapshot"
            );
            let replacement = backups
                .registry
                .entries
                .iter()
                .find(|entry| entry.phase == Phase::Complete && entry.retry_cleanup_pending)
                .map(|entry| managed_path(&path, &entry.destination))
                .unwrap();
            let replacement_bytes = fs::read(&replacement).unwrap();
            let records = backups.registry.entries.len();
            assert_eq!(records, 3, "history, old failed retry, durable replacement");
            if transferred_to_retention {
                backups.plan_retention(&fresh).unwrap();
                assert!(backups.prune_with_hook(&mut deny_unlink).is_err());
                assert!(
                    backups
                        .registry
                        .entries
                        .iter()
                        .all(|entry| !entry.retry_cleanup_pending),
                    "retention now holds all blocked retry intent"
                );
            }
            drop(backups);
            conn.execute("INSERT INTO a VALUES(3)", []).unwrap();

            for _ in 0..4 {
                let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
                assert!(
                    reopened.recover_with_hook(&mut deny_unlink).is_ok(),
                    "current-schema recovery remains best effort"
                );
                let mut stages_created = 0;
                let result = reopened.copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                    if boundary == Boundary::StageRegistered {
                        stages_created += 1;
                    }
                    deny_unlink(boundary, candidate)
                });
                assert!(
                    result.is_err(),
                    "blocked cleanup refuses a second allocation instead of reusing a stale snapshot"
                );
                assert_eq!(
                    stages_created, 0,
                    "check retry obstruction before allocating stage"
                );
                assert_eq!(reopened.registry.entries.len(), records);
                assert_eq!(fs::read(&replacement).unwrap(), replacement_bytes);
                assert_eq!(fs::read(&history).unwrap(), history_bytes);
                assert!(failed.exists());
            }

            let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
            let fresh = reopened.copy(&conn, 1).unwrap();
            assert_ne!(fresh, replacement, "never reuse a stale retry replacement");
            let snapshot = Connection::open(&fresh).unwrap();
            let count: i64 = snapshot
                .query_row("SELECT count(*) FROM a", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                count, 3,
                "fresh snapshot includes data committed during obstruction"
            );
            assert!(!failed.exists());
            assert_eq!(fs::read(&replacement).unwrap(), replacement_bytes);
            assert_eq!(fs::read(&history).unwrap(), history_bytes);
            assert!(
                reopened
                    .registry
                    .entries
                    .iter()
                    .all(|entry| !entry.retry_cleanup_pending)
            );
        }
    }

    #[test]
    fn resumed_retention_keeps_original_history_after_a_later_failed_attempt() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=5 {
            conn.pragma_update(None, "user_version", version).unwrap();
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        let history_bytes = fs::read(&snapshots[3]).unwrap();
        backups.plan_retention(&snapshots[4]).unwrap();
        let frozen_plan = serde_json::to_value(&backups.registry.prune_plan).unwrap();
        assert!(
            backups
                .prune_with_hook(&mut |boundary, candidate| {
                    if boundary == Boundary::BeforePruneUnlink && candidate == snapshots[1] {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "obstructed old prune",
                        )
                        .into());
                    }
                    Ok(())
                })
                .is_err()
        );
        assert!(!snapshots[0].exists(), "old plan was partially applied");
        assert!(snapshots[1].exists(), "obstructed victim remains pending");
        conn.pragma_update(None, "user_version", 6).unwrap();
        let failed = backups.copy(&conn, 6).unwrap();
        backups.failed_attempt(&failed).unwrap();
        let failed_bytes = fs::read(&failed).unwrap();
        drop(backups);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(
            fs::read(&snapshots[3]).unwrap(),
            history_bytes,
            "resuming an old prune must preserve its successful historical survivor"
        );
        assert!(snapshots[4].exists(), "old current snapshot stays pinned");
        assert_eq!(
            fs::read(&failed).unwrap(),
            failed_bytes,
            "later failed copy was never in the old deletion plan"
        );
        assert!(!snapshots[1].exists());
        assert!(!snapshots[2].exists());
        assert!(!reopened.registry.prune_pending);
        assert_eq!(
            serde_json::to_value(&reopened.registry.prune_plan).unwrap(),
            frozen_plan,
            "partial prune replay must preserve the immutable success-time plan"
        );
        // Only another actual success may replace the completed retention plan.
        conn.pragma_update(None, "user_version", 7).unwrap();
        let next = reopened.copy(&conn, 7).unwrap();
        reopened.retain(&next).unwrap();
        assert!(next.exists());
        assert!(
            failed.exists(),
            "numeric version 6 is now the planned history"
        );
        assert!(!snapshots[3].exists());
        assert!(!snapshots[4].exists());
    }

    #[test]
    fn failed_snapshot_selected_as_history_cannot_be_reclaimed_by_retry_cleanup() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        conn.pragma_update(None, "user_version", 5).unwrap();
        let history = backups.copy(&conn, 5).unwrap();
        backups.failed_attempt(&history).unwrap();
        let history_bytes = fs::read(&history).unwrap();
        // With no strictly lower history available, a restored lower schema
        // falls back to the higher-version failed copy as protected history.
        conn.pragma_update(None, "user_version", 2).unwrap();
        let current = backups.copy(&conn, 2).unwrap();
        backups.retain(&current).unwrap();
        drop(backups);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        conn.pragma_update(None, "user_version", 5).unwrap();
        for _ in 0..3 {
            let retry = reopened.copy(&conn, 5).unwrap();
            reopened.failed_attempt(&retry).unwrap();
            assert_eq!(
                fs::read(&history).unwrap(),
                history_bytes,
                "a successful retain promoted this failed copy into protected history"
            );
            assert!(current.exists());
        }
        let retained = reopened
            .registry
            .entries
            .iter()
            .find(|entry| managed_path(&path, &entry.destination) == history)
            .unwrap();
        assert_eq!(retained.provenance, Provenance::Protected);
    }

    #[test]
    fn frozen_prune_does_not_authorize_reused_destination_with_new_stage_id() {
        {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let mut snapshots = Vec::new();
            for version in 1..=4 {
                conn.pragma_update(None, "user_version", version).unwrap();
                snapshots.push(backups.copy(&conn, version).unwrap());
            }
            let saved = append(&snapshots[0], ".operator-copy");
            fs::copy(&snapshots[0], &saved).unwrap();
            backups.plan_retention(&snapshots[3]).unwrap();
            let original_victim = backups.registry.prune_plan.as_ref().unwrap().victims[0].clone();
            assert!(
                backups
                    .prune_with_hook(&mut |boundary, _| {
                        if boundary == Boundary::AfterPruneUnlink {
                            Err(interrupted())
                        } else {
                            Ok(())
                        }
                    })
                    .is_err()
            );
            assert!(!snapshots[0].exists());
            // Model the next durable boundary: ownership of the removed entry
            // was forgotten, but the immutable plan still records its identity.
            backups
                .registry
                .entries
                .retain(|entry| !original_victim.matches(entry));
            backups.save().unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
            let reused = backups.copy(&conn, 1).unwrap();
            assert_eq!(reused, snapshots[0], "vacant baseline name was reused");
            let bytes = fs::read(&reused).unwrap();
            let replacement = backups
                .registry
                .entries
                .iter()
                .find(|entry| managed_path(&path, &entry.destination) == reused)
                .map(FrozenBackup::of)
                .unwrap();
            drop(backups);

            let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
            reopened.recover().unwrap();
            assert_eq!(
                fs::read(&reused).unwrap(),
                bytes,
                "new destination must not inherit old deletion authority"
            );
            assert!(
                reopened
                    .registry
                    .entries
                    .iter()
                    .any(|entry| replacement.matches(entry))
            );
            assert!(!snapshots[1].exists(), "other original victim was replayed");
            assert!(snapshots[2].exists());
            assert!(snapshots[3].exists());
            assert!(
                saved.exists(),
                "unregistered operator alias remains untouched"
            );
        }
    }

    #[test]
    fn legacy_pending_flag_defers_deletion_until_a_new_success_plans_retention() {
        let (_dir, path, mut conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=3 {
            conn.pragma_update(None, "user_version", version).unwrap();
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        // This fixture represents a successful old retain, whose pin was
        // protected even though its frozen plan was not recorded.
        backups
            .registry
            .entries
            .iter_mut()
            .find(|entry| entry.destination == ".bak-v3")
            .unwrap()
            .provenance = Provenance::Protected;
        backups.registry.pin = Some(".bak-v3".to_owned());
        backups.registry.prune_pending = true;
        backups.save().unwrap();
        let mut legacy = serde_json::to_value(&backups.registry).unwrap();
        legacy.as_object_mut().unwrap().remove("prune_plan");
        fs::write(&backups.registry_path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        drop(backups);

        crate::migrate::run(
            &mut conn,
            &path,
            &[
                Step { sql: "SELECT 1;" },
                Step { sql: "SELECT 1;" },
                Step { sql: "SELECT 1;" },
            ],
        )
        .unwrap();
        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        assert!(reopened.registry.prune_pending);
        assert!(reopened.registry.prune_plan.is_none());
        assert!(
            snapshots.iter().all(|snapshot| snapshot.exists()),
            "legacy flag grants no deletion authority"
        );
        conn.pragma_update(None, "user_version", 4).unwrap();
        let current = reopened.copy(&conn, 4).unwrap();
        assert!(
            snapshots.iter().all(|snapshot| snapshot.exists()),
            "publishing another attempt cannot plan retention"
        );
        reopened.retain(&current).unwrap();
        assert!(!snapshots[0].exists());
        assert!(!snapshots[1].exists());
        assert!(snapshots[2].exists());
        assert!(current.exists());
        assert!(!reopened.registry.prune_pending);
        assert!(reopened.registry.prune_plan.is_some());
    }

    #[test]
    fn frozen_prune_revalidates_original_historical_survivor_before_every_unlink() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=4 {
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[3]).unwrap();
        let saved_history = append(&snapshots[2], ".saved");
        assert!(
            backups
                .prune_with_hook(&mut |boundary, _| {
                    if boundary == Boundary::BeforePruneUnlink {
                        fs::rename(&snapshots[2], &saved_history).unwrap();
                        fs::write(&snapshots[2], b"foreign history replacement").unwrap();
                    }
                    Ok(())
                })
                .is_err()
        );
        assert!(snapshots.iter().all(|snapshot| snapshot.exists()));
        drop(backups);
        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert!(
            reopened.registry.prune_pending,
            "history obstruction remains retriable"
        );
        assert!(snapshots.iter().all(|snapshot| snapshot.exists()));
        assert_eq!(
            fs::read(&snapshots[2]).unwrap(),
            b"foreign history replacement"
        );
        fs::remove_file(&snapshots[2]).unwrap();
        fs::rename(&saved_history, &snapshots[2]).unwrap();
        reopened.recover().unwrap();
        assert!(!snapshots[0].exists());
        assert!(!snapshots[1].exists());
        assert!(snapshots[2].exists());
        assert!(snapshots[3].exists());
    }

    #[test]
    fn frozen_plan_rejects_unsafe_or_noncanonical_names_in_keep_and_victims() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut current = PathBuf::new();
        for version in 1..=3 {
            current = backups.copy(&conn, version).unwrap();
        }
        backups.plan_retention(&current).unwrap();
        let valid = serde_json::to_value(&backups.registry).unwrap();
        let registry_path = backups.registry_path.clone();
        drop(backups);
        for collection in ["keep", "victims"] {
            for field in ["stage", "destination"] {
                for unsafe_name in [
                    "../foreign",
                    "/tmp/foreign",
                    ".bak-v0001",
                    "other.db.bak-v1",
                ] {
                    let mut corrupt = valid.clone();
                    corrupt["prune_plan"][collection][0][field] =
                        serde_json::Value::String(unsafe_name.to_owned());
                    fs::write(&registry_path, serde_json::to_vec(&corrupt).unwrap()).unwrap();
                    assert!(
                        Backups::open(&path, Some(&conn)).is_err(),
                        "{collection}/{field}/{unsafe_name}"
                    );
                }
            }
        }
    }

    #[test]
    fn stale_entry_and_frozen_victim_cannot_delete_recycled_inode_with_foreign_generation() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let mut snapshots = Vec::new();
        for version in 1..=3 {
            snapshots.push(backups.copy(&conn, version).unwrap());
        }
        backups.plan_retention(&snapshots[2]).unwrap();
        assert!(
            backups
                .prune_with_hook(&mut |boundary, _| {
                    if boundary == Boundary::AfterPruneUnlink {
                        Err(interrupted())
                    } else {
                        Ok(())
                    }
                })
                .is_err()
        );
        assert!(!snapshots[0].exists());
        // Retain both stale ownership entry and frozen deletion intent. Only
        // the weak device/inode pair is changed to deterministically model reuse.
        create_private_file(&snapshots[0], b"foreign file after inode reuse");
        let generation = namespace::encode_generation(Uuid::now_v7());
        set_generation_bytes(&snapshots[0], &generation, false);
        let foreign = File::open(&snapshots[0]).unwrap();
        let actual = namespace::read_identity(&foreign).unwrap();
        assert!(actual.generation.is_some());
        assert_ne!(
            actual.generation, backups.registry.entries[0].identity.generation,
            "oracle must exercise a present, valid, different generation"
        );
        drop(foreign);
        let stale = &mut backups.registry.entries[0].identity;
        stale.device = actual.device;
        stale.inode = actual.inode;
        let stale = &mut backups.registry.prune_plan.as_mut().unwrap().victims[0].identity;
        stale.device = actual.device;
        stale.inode = actual.inode;
        backups.save().unwrap();
        drop(backups);

        let mut reopened = Backups::open(&path, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(
            fs::read(&snapshots[0]).unwrap(),
            b"foreign file after inode reuse",
            "device/inode reuse must not transfer the old generation's authority"
        );
        assert!(
            reopened.registry.prune_pending,
            "failed generation checks retain unresolved intent"
        );
        assert!(
            reopened
                .registry
                .entries
                .iter()
                .any(|entry| managed_path(&path, &entry.destination) == snapshots[0])
        );
        assert!(snapshots[1].exists());
        assert!(snapshots[2].exists());
    }

    #[test]
    fn unresolved_attempts_keep_oldest_and_newest_only_after_durable_publication() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let oldest = backups.copy(&conn, 1).unwrap();
        let oldest_bytes = fs::read(&oldest).unwrap();
        for row in 2..=6 {
            conn.execute("INSERT INTO a VALUES(?1)", [row]).unwrap();
            let newest = backups.copy(&conn, 1).unwrap();
            drop(backups);
            backups = Backups::open(&path, Some(&conn)).unwrap();
            backups.recover().unwrap();
            let attempts: Vec<_> = backups
                .registry
                .entries
                .iter()
                .filter(|entry| entry.phase == Phase::Complete && entry.version == 1)
                .collect();
            assert!(
                attempts.len() <= 2,
                "unresolved attempt {row} allocated unbounded full copies"
            );
            assert_eq!(fs::read(&oldest).unwrap(), oldest_bytes);
            let snapshot = Connection::open(&newest).unwrap();
            let count: i64 = snapshot
                .query_row("SELECT count(*) FROM a", [], |r| r.get(0))
                .unwrap();
            assert_eq!(
                count, row,
                "newest unresolved must include current committed WAL rows"
            );
        }
    }

    #[test]
    fn refused_registry_publication_cannot_allocate_unbounded_unregistered_temporaries() {
        let (dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        backups.copy(&conn, 1).unwrap();
        let registry = backups.registry_path.clone();
        fs::rename(&registry, append(&registry, ".operator-saved")).unwrap();
        fs::write(&registry, b"foreign replacement").unwrap();
        let (before, before_bytes) = recursive_size(dir.path());
        for _ in 0..10 {
            assert!(backups.save().is_err());
        }
        let (after, after_bytes) = recursive_size(dir.path());
        assert!(after_bytes <= before_bytes + MAX_BYTES + 4096);
        assert!(
            after <= before + 1,
            "failed metadata publication grew {after} files from {before}"
        );
        assert_eq!(fs::read(&registry).unwrap(), b"foreign replacement");
    }

    #[test]
    fn legacy_upgrade_preserves_exact_bytes_and_never_stamps_generationless_candidates() {
        let (_dir, path, conn) = database();
        let candidate = append(&path, ".bak-v1");
        fs::write(&candidate, b"unowned legacy snapshot").unwrap();
        let candidate_id = path_identity(&candidate);
        let legacy = serde_json::json!({"format":1,"entries":[{
            "version":1,"stage":format!(".bak-v1.tmp-{}",Uuid::now_v7()),"destination":".bak-v1",
            "identity":{"device":candidate_id.device,"inode":candidate_id.inode},"phase":"complete"
        }],"pin":".bak-v1","prune_pending":false});
        let bytes = serde_json::to_vec_pretty(&legacy).unwrap();
        let root = append(&path, ".fleet-backups.json");
        create_private_file(&root, &bytes);
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        assert_eq!(backups.registry.format, 2);
        assert!(
            backups.registry.entries.is_empty(),
            "weak legacy ownership is not adopted"
        );
        assert!(
            backups.namespace.is_none(),
            "current open defers legacy conversion"
        );
        assert_eq!(fs::read(&root).unwrap(), bytes);
        backups.copy(&conn, 1).unwrap();
        let upgraded = fs::read(&root).unwrap();
        assert!(upgraded.starts_with(&bytes));
        assert!(
            serde_json::from_slice::<serde_json::Value>(&upgraded).is_err(),
            "PR123 single-JSON parser must reject downgrade"
        );
        assert_eq!(
            fs::read(namespace_path(&path).join("legacy-v1.json")).unwrap(),
            bytes
        );
        assert_eq!(fs::read(&candidate).unwrap(), b"unowned legacy snapshot");
        let old = File::open(&candidate).unwrap();
        assert!(
            namespace::read_identity(&old).is_err(),
            "never repair/stamp an old inode record"
        );
        drop(backups);
        let reopened = Backups::open(&path, Some(&conn)).unwrap();
        assert_eq!(
            fs::read(&root).unwrap(),
            upgraded,
            "upgrade marker appended exactly once"
        );
        assert_eq!(fs::read(&candidate).unwrap(), b"unowned legacy snapshot");
        drop(reopened);
    }

    #[test]
    fn root_binding_with_external_hardlink_is_never_appended() {
        let (dir, path, conn) = database();
        let root = append(&path, ".fleet-backups.json");
        let bytes = b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}";
        create_private_file(&root, bytes);
        let alias = dir.path().join("operator-hardlink");
        fs::hard_link(&root, &alias).unwrap();
        assert!(Backups::open(&path, Some(&conn)).is_err());
        assert_eq!(fs::read(&root).unwrap(), bytes);
        assert_eq!(fs::read(alias).unwrap(), bytes);
        assert!(!namespace_path(&path).exists());
    }

    #[test]
    fn fixed_pre_registration_and_registry_slots_never_allocate_alternatives() {
        for slot in ["stage", "registry.next"] {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            backups.copy(&conn, 1).unwrap();
            let reserved = namespace_path(&path).join(slot);
            fs::write(&reserved, b"foreign occupied slot").unwrap();
            let count = fs::read_dir(namespace_path(&path)).unwrap().count();
            for _ in 0..10 {
                if slot == "stage" {
                    assert!(backups.copy(&conn, 1).is_err());
                } else {
                    assert!(backups.save().is_err());
                }
            }
            assert_eq!(fs::read_dir(namespace_path(&path)).unwrap().count(), count);
            assert_eq!(fs::read(reserved).unwrap(), b"foreign occupied slot");
        }
    }

    #[test]
    fn ancestor_replacement_after_stage_registration_refuses_before_sqlite_mutation() {
        let (dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let history = backups.copy(&conn, 1).unwrap();
        let history_bytes = fs::read(&history).unwrap();
        let moved = append(dir.path(), ".moved");
        #[cfg(unix)]
        {
            assert!(
                backups
                    .copy_with_hook(&conn, 1, &mut |boundary, _| {
                        if boundary == Boundary::StageRegistered {
                            fs::rename(dir.path(), &moved).unwrap();
                            fs::create_dir(dir.path()).unwrap();
                            fs::create_dir(namespace_path(&path)).unwrap();
                            fs::write(
                                namespace_path(&path).join("registry.json"),
                                b"foreign registry",
                            )
                            .unwrap();
                        }
                        Ok(())
                    })
                    .is_err()
            );
            assert_eq!(
                fs::read(namespace_path(&path).join("registry.json")).unwrap(),
                b"foreign registry"
            );
            let original = moved
                .join("fleet.db.fleet-backup-state")
                .join(history.file_name().unwrap());
            assert_eq!(fs::read(&original).unwrap(), history_bytes);
            assert!(backups.save().is_err());
            drop(backups);
            drop(conn);
            fs::remove_dir_all(&moved).unwrap();
        }
        #[cfg(windows)]
        {
            // On Windows, the pinned namespace directory handle omits
            // FILE_SHARE_DELETE so NTFS refuses ancestor renames while open.
            let mut rename_blocked = false;
            let _ = backups
                .copy_with_hook(&conn, 1, &mut |boundary, _| {
                    if boundary == Boundary::StageRegistered {
                        rename_blocked = fs::rename(dir.path(), &moved).is_err();
                    }
                    Ok(())
                })
                .unwrap();
            assert!(
                rename_blocked,
                "pinned Windows namespace must block ancestor directory rename"
            );
            assert_eq!(fs::read(&history).unwrap(), history_bytes);
        }
    }

    #[test]
    fn stale_attempt_keep_with_reused_name_cannot_authorize_cleanup() {
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        let oldest = backups.copy(&conn, 1).unwrap();
        let victim = backups.copy(&conn, 1).unwrap();
        assert!(
            backups
                .copy_with_hook(&conn, 1, &mut |boundary, _| {
                    if boundary == Boundary::BeforeRetryUnlink {
                        Err(interrupted())
                    } else {
                        Ok(())
                    }
                })
                .is_ok()
        );
        let replacement = backups.registry.entries.last().unwrap().destination.clone();
        let oldest_entry = backups
            .registry
            .entries
            .iter()
            .position(|e| managed_path(&path, &e.destination) == oldest)
            .unwrap();
        let name = backups.registry.entries[oldest_entry].destination.clone();
        fs::rename(&oldest, append(&oldest, ".saved")).unwrap();
        let (file, identity) = backups
            .namespace
            .as_ref()
            .unwrap()
            .create(&name, backups.live().unwrap())
            .unwrap();
        drop(file);
        backups.registry.entries[oldest_entry].identity = identity;
        backups.registry.entries[oldest_entry].stage = format!(".bak-v1.tmp-{}", Uuid::now_v7());
        assert!(
            backups.save().is_err(),
            "malformed frozen keep is rejected before metadata publication"
        );
        assert!(
            backups
                .cleanup_failed_retries(&managed_path(&path, &replacement), &mut |_, _| Ok(()))
                .is_err()
        );
        assert!(
            victim.exists(),
            "path-only keep verification would delete this victim"
        );
    }

    #[tokio::test]
    async fn registered_restore_by_rename_retires_live_authority_through_store_retention() {
        for (restore_pin, copied) in [(false, false), (true, false), (false, true), (true, true)] {
            let (_dir, path, conn) = database();
            drop(conn);
            let cfg = crate::StoreConfig {
                wal_presize_bytes: 0,
                ..Default::default()
            };
            let steps = [
                Step { sql: "SELECT 1;" },
                Step {
                    sql: "ALTER TABLE a ADD COLUMN y;",
                },
                Step {
                    sql: "ALTER TABLE a ADD COLUMN z;",
                },
                Step {
                    sql: "ALTER TABLE a ADD COLUMN q;",
                },
            ];
            crate::Store::open_with_steps(&path, &cfg, &steps[..2])
                .unwrap()
                .close()
                .await
                .unwrap();
            crate::Store::open_with_steps(&path, &cfg, &steps[..3])
                .unwrap()
                .close()
                .await
                .unwrap();
            let conn = Connection::open(&path).unwrap();
            conn.execute("INSERT INTO a(x) VALUES(101)", []).unwrap();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let pin = backups.copy(&conn, 3).unwrap();
            backups.plan_retention(&pin).unwrap();
            let restored = if restore_pin {
                pin
            } else {
                backup_path(&path, 1)
            };
            let identity = backups.owned_identity(&restored).unwrap().unwrap();
            drop(backups);
            drop(conn);
            for suffix in ["-wal", "-shm"] {
                let sidecar = append(&path, suffix);
                if sidecar.exists() {
                    fs::rename(&sidecar, append(&path, &format!(".before-restore{suffix}")))
                        .unwrap();
                }
            }
            fs::rename(&path, append(&path, ".before-restore")).unwrap();
            if copied {
                copy_with_generation(&restored, &path);
            } else {
                fs::rename(&restored, &path).unwrap();
            }
            let restored_conn = Connection::open(&path).unwrap();
            let restored_version = user_version(&restored_conn).unwrap();
            let mut recovered = Backups::open(&path, Some(&restored_conn)).unwrap();
            recovered.recover().unwrap();
            assert!(
                !recovered
                    .registry
                    .entries
                    .iter()
                    .any(|entry| { entry.identity.generation == identity.generation }),
                "restore retires live generation before any new migration"
            );
            assert!(!recovered.registry.prune_pending);
            if restore_pin {
                assert!(recovered.registry.pin.is_none());
                assert!(recovered.registry.prune_plan.is_none());
            }
            if copied {
                assert!(
                    restored.exists(),
                    "restored generation is never pruned through its old name"
                );
            }
            assert_eq!(user_version(&restored_conn).unwrap(), restored_version);
            drop(recovered);
            drop(restored_conn);
            let store = crate::Store::open_with_steps(&path, &cfg, &steps).unwrap();
            let count = store
                .read_blocking(|conn| {
                    Ok(conn.query_row("SELECT count(*) FROM a", [], |row| row.get::<_, i64>(0))?)
                })
                .unwrap();
            assert_eq!(count, if restore_pin { 2 } else { 1 });
            let weak = path_identity(&path);
            if copied {
                assert_ne!((weak.device, weak.inode), (identity.device, identity.inode));
            } else {
                assert_eq!((weak.device, weak.inode), (identity.device, identity.inode));
            }
            store.close().await.unwrap();
            let backups = Backups::open(&path, None).unwrap();
            assert!(
                !backups
                    .registry
                    .entries
                    .iter()
                    .any(|e| e.identity.generation == identity.generation),
                "live generation never retains deletion authority"
            );
            let fresh = managed_path(&path, backups.registry.pin.as_ref().unwrap());
            let snapshot = Connection::open(fresh).unwrap();
            let fresh_count: i64 = snapshot
                .query_row("SELECT count(*) FROM a", [], |row| row.get(0))
                .unwrap();
            assert_eq!(fresh_count, count);
            assert_eq!(
                user_version(&snapshot).unwrap(),
                if restore_pin { 3 } else { 1 }
            );
        }
    }

    #[test]
    fn stage_generation_and_sqlite_open_boundaries_refuse_replacement_before_mutating() {
        for stop in [
            Boundary::BeforeStageSqliteOpen,
            Boundary::AfterStageSqliteOpen,
            Boundary::BeforeStageCopy,
        ] {
            let (dir, path, conn) = database();
            let foreign_path = dir.path().join("foreign.db");
            let foreign = Connection::open(&foreign_path).unwrap();
            foreign
                .execute_batch("CREATE TABLE sentinel(x); INSERT INTO sentinel VALUES('keep');")
                .unwrap();
            drop(foreign);
            make_file_private(&foreign_path);
            let bytes = fs::read(&foreign_path).unwrap();
            let mut stage = None;
            #[cfg(windows)]
            let mut rename_blocked = false;
            #[cfg(not(windows))]
            let rename_blocked = false;
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let result = backups.copy_with_hook(&conn, 1, &mut |boundary, candidate| {
                if boundary == stop {
                    match fs::rename(candidate, append(candidate, ".held-original")) {
                        Ok(()) => {
                            fs::rename(&foreign_path, candidate).unwrap();
                            stage = Some(candidate.to_owned());
                        }
                        #[cfg(windows)]
                        Err(_) if stop != Boundary::BeforeStageSqliteOpen => {
                            // After SQLite opens the stage file on Windows, its
                            // share mode blocks replacing the open file on NTFS.
                            rename_blocked = true;
                        }
                        Err(err) => panic!("unexpected rename failure at {stop:?}: {err}"),
                    }
                }
                Ok(())
            });
            if rename_blocked {
                assert!(
                    result.is_ok(),
                    "blocked swap leaves the genuine stage copy valid at {stop:?}"
                );
                assert_eq!(
                    fs::read(&foreign_path).unwrap(),
                    bytes,
                    "foreign SQLite bytes untouched at {stop:?}"
                );
            } else {
                assert!(result.is_err());
                assert_eq!(
                    fs::read(stage.unwrap()).unwrap(),
                    bytes,
                    "foreign SQLite bytes untouched at {stop:?}"
                );
            }
            assert_eq!(user_version(&conn).unwrap(), 1);
        }
    }

    #[test]
    fn metadata_publication_and_binding_hooks_reject_shared_path_redirection() {
        // Root upgrade appends through its pinned descriptor and refuses a new leaf.
        let (_dir, path, conn) = database();
        let root = append(&path, ".fleet-backups.json");
        let legacy = b"{\"format\":1,\"entries\":[],\"pin\":null,\"prune_pending\":false}";
        create_private_file(&root, legacy);
        let saved = append(&root, ".saved");
        let live = LiveFiles::capture(&path, Some(&conn)).unwrap();
        assert!(
            Namespace::open_with_hook(&path, true, &live, &mut |boundary, _| {
                if boundary == Boundary::BeforeRootAppend {
                    fs::rename(&root, &saved).unwrap();
                    fs::write(&root, b"foreign root leaf").unwrap();
                }
                Ok(())
            })
            .is_err()
        );
        assert_eq!(fs::read(&root).unwrap(), b"foreign root leaf");
        assert_eq!(
            fs::read(saved).unwrap(),
            legacy,
            "held legacy prefix not overwritten"
        );
    }

    #[test]
    fn errno_injected_no_replace_failure_preserves_data_and_never_advances_schema() {
        #[cfg(unix)]
        let errors = [
            io::Error::from(rustix::io::Errno::NOTSUP),
            io::Error::from(rustix::io::Errno::XDEV),
            io::Error::from(rustix::io::Errno::INVAL),
        ];
        #[cfg(not(unix))]
        let errors = [
            io::Error::from(io::ErrorKind::Unsupported),
            io::Error::from(io::ErrorKind::CrossesDevices),
            io::Error::from(io::ErrorKind::InvalidInput),
        ];
        for injected in errors {
            let expected = injected.to_string();
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let old = backups.copy(&conn, 1).unwrap();
            let bytes = fs::read(&old).unwrap();
            let mut injected = Some(injected);
            let error = backups
                .copy_with_hook(&conn, 1, &mut |boundary, _| {
                    if boundary == Boundary::BeforeNoReplaceRename {
                        return Err(injected.take().unwrap().into());
                    }
                    Ok(())
                })
                .unwrap_err();
            assert!(error.to_string().contains(&expected));
            assert_eq!(fs::read(old).unwrap(), bytes);
            assert_eq!(user_version(&conn).unwrap(), 1);
        }
    }

    #[test]
    fn generation_loss_or_malformed_generation_never_falls_back_to_inode() {
        for value in [
            None,
            Some(vec![9]),
            Some(namespace::encode_generation(Uuid::now_v7()).to_vec()),
        ] {
            let (_dir, path, conn) = database();
            let mut backups = Backups::open(&path, Some(&conn)).unwrap();
            let victim = backups.copy(&conn, 1).unwrap();
            backups.copy(&conn, 2).unwrap();
            let current = backups.copy(&conn, 3).unwrap();
            backups.plan_retention(&current).unwrap();
            let bytes = fs::read(&victim).unwrap();
            remove_generation(&victim);
            if let Some(value) = value {
                set_generation_bytes(&victim, &value, false);
            }
            backups.prune_with_hook(&mut |_, _| Ok(())).unwrap();
            assert_eq!(fs::read(&victim).unwrap(), bytes);
            assert!(backups.registry.prune_pending);
            assert!(
                backups
                    .registry
                    .entries
                    .iter()
                    .any(|entry| { managed_path(&path, &entry.destination) == victim })
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn mode_0700_namespace_with_extended_acl_is_refused() {
        use std::os::unix::fs::MetadataExt as _;
        let (_dir, path, conn) = database();
        let mut backups = Backups::open(&path, Some(&conn)).unwrap();
        backups.copy(&conn, 1).unwrap();
        let namespace = namespace_path(&path);
        drop(backups);
        let added = std::process::Command::new("/bin/chmod")
            .args(["+a", "everyone allow list,search"])
            .arg(&namespace)
            .status()
            .unwrap();
        assert!(added.success(), "install test ACL");
        let mode = fs::metadata(&namespace).unwrap().mode() & 0o777;
        let refused = Backups::open(&path, Some(&conn)).is_err();
        let cleared = std::process::Command::new("/bin/chmod")
            .arg("-N")
            .arg(&namespace)
            .status()
            .unwrap();
        assert!(cleared.success(), "remove test ACL");
        assert_eq!(
            mode, 0o700,
            "POSIX mode alone must not hide independent ACL access"
        );
        assert!(
            refused,
            "a namespace with an extended ACL is not private despite mode0700"
        );
    }
}
