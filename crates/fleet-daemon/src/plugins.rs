//! The plugin catalog and the materialization of plugin selections.
//!
//! # What lives where
//!
//! * `$FLEET_HOME/plugins/roots/<sha256>/` — immutable, content-addressed
//!   roots ([`fleet_plugins::PluginStore`]): the plugins as ingested, and the
//!   per-selection *effective* roots derived from them.
//! * the `plugins` table — the catalog ([`PluginEntry`]): name, source, the
//!   id of the stored root, and the inventory (skills, commands, agents, MCP
//!   servers) so listings never re-read a tree.
//! * the `plugin_selections` table — which plugins (and skills) a session, or
//!   a project as the default for its sessions, has switched on.
//!
//! # Materializing a selection
//!
//! [`PluginService::materialize`] turns a [`PluginSelection`] into the
//! [`PluginSet`] one harness loads: for every enabled plugin, an effective
//! root in the layout that harness reads, without the switched-off skills and
//! without MCP declarations ([`fleet_plugins::build_effective`]); the plugin's
//! MCP servers become [`McpServerSpec`]s so they are run by the harness from
//! the in-memory spec (secrets never land in a root or a harness config file).
//! Identical selections share roots; effective roots are memoized.
//!
//! A [`PluginLease`] ties the result to the harness's lifetime: it pins the
//! roots in use (unpinned when the selection changes or the harness is gone)
//! and, for harnesses that re-read plugin directories while they run, owns the
//! session's [`LinkFarm`]. Links are published only at open or after the
//! harness accepts a change. Claude restarts to replace a loaded directory.

mod builtin;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use compact_str::CompactString;
use data_encoding::HEXLOWER;
use fleet_core::address::{check_full, check_no_key, shown as redact};
use fleet_core::mcp_servers::{McpServerName, McpServerUsage};
use fleet_core::model::{HarnessKind, HarnessRef};
use fleet_core::plugins::{
    ApprovalAction, ApprovalKey, ApprovalScope, ApprovalStamp, CatalogEffect,
    EXTENSION_WARNING_PREFIX, ExtensionChange, ExtensionConsent, MAX_ENABLED_PLUGINS,
    MAX_MARKETPLACE_PLUGINS, MAX_USAGE_SESSIONS, MarketplacePreview, PluginEntry, PluginExtension,
    PluginInventory, PluginLayoutKind, PluginMcpServer, PluginMember, PluginPatch, PluginPreview,
    PluginSelection, PluginSource, PluginUpdate, PluginUsage, SelectionRecord, SkippedPlugin,
};
use fleet_core::plugins::{ApprovalCursor, ApprovalPage};
use fleet_core::{ProjectId, SessionId, Timestamp};
use fleet_git::{GitCall, GitRunner, Priority};
use fleet_harness::{McpServerSpec, McpTransport as SpecTransport, PluginSet};
use fleet_plugins::{
    EffectiveError, EffectivePlugin, FileMap, FileMapLimits, GcReport, Layout, LinkFarm, McpServer,
    McpTransport, Plugin, PluginError, PluginRef, PluginStore, ProjectionError, RootId,
    build_effective, build_effective_for_agents_dir, declared_mcp_servers, detect_layouts,
    read_catalog_dir, strip_extension_files, stub_root, validate_extension,
};
use fleet_protocol::event::Catalog;
use fleet_store::plugins::{catalog, get, readable, session_approval_counts, summary};
use fleet_store::{SelectionScope, Store, WriteCmd};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

use crate::catalog_events::CatalogEvents;
use crate::catalog_events::batched;
use crate::config::{Paths, PluginsConfig};
use crate::error::{ServiceError, ServiceResult};

tokio::task_local! {
    static SOURCE: (&'static str, Option<SessionId>, &'static str);
}

pub(crate) fn attributed<F: Future>(
    ctx: &crate::ctx::RequestCtx,
    parent: Option<SessionId>,
    origin: &'static str,
    work: F,
) -> impl Future<Output = F::Output> {
    let session = parent.or_else(|| ctx.caller.session().copied());
    let caller = if parent.is_some() {
        "session"
    } else {
        ctx.caller.kind()
    };
    let source = (caller, session, origin);
    SOURCE.scope(source, work)
}

fn stamp(approval: &mut ExtensionConsent, previous: Option<&ExtensionConsent>, activated: bool) {
    if let Some(old) = previous {
        approval.stamp.clone_from(&old.stamp);
        if old.stamp.changed_at.is_some() {
            approval.mode.mark_stamped();
        }
        if !activated && approval == old {
            return;
        }
    }
    let (caller, session, origin) = SOURCE
        .try_with(|source| *source)
        .unwrap_or(("internal", None, "catalog"));
    approval.mode.mark_stamped();
    approval.stamp = ApprovalStamp {
        pending_from: approval.stamp.pending_from,
        inherited_from: None,
        changed_at: Some(Timestamp::now()),
        changed_by: Some(caller.into()),
        session,
        origin: Some(origin.into()),
        seen: false,
    };
}

/// Longest accepted plugin name.
const MAX_PLUGIN_NAME: usize = 128;
/// Effective roots remembered between materializations.
const MEMO_CAPACITY: usize = 1024;
/// Longest a plugin may take to clone.
const CLONE_TIMEOUT: Duration = Duration::from_secs(300);
/// Longest generated MCP server key (leaves room for the tool name inside
/// the 128-byte `mcp__<server>__<tool>` envelope).
const MAX_MCP_KEY: usize = 48;

/// How a harness consumes plugin roots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Target {
    /// The layout its roots must be in (`Agy` also accepts Claude roots).
    pub(crate) layout: Layout,
    /// Whether the harness launches with stable links instead of immutable
    /// root paths. Claude uses immutable paths for live additions and must
    /// restart to replace or remove a loaded directory.
    pub(crate) links: bool,
}

impl Target {
    /// The default target of a harness family.
    pub(crate) const fn for_kind(kind: HarnessKind) -> Self {
        match kind {
            HarnessKind::Codex => Self {
                layout: Layout::Codex,
                links: false,
            },
            HarnessKind::Claude | HarnessKind::Fake => Self {
                layout: Layout::Claude,
                links: !cfg!(windows),
            },
            HarnessKind::Acp => Self {
                layout: Layout::Claude,
                links: false,
            },
        }
    }

    /// The Antigravity preset can copy native roots as well as Claude roots.
    pub(crate) fn for_harness(harness: &HarnessRef) -> Self {
        if crate::endpoints::is_antigravity(harness) {
            Self {
                layout: Layout::Agy,
                links: false,
            }
        } else {
            Self::for_kind(harness.kind)
        }
    }

    /// The layout to materialize, or none for an incompatible native plugin.
    pub(crate) fn layout_for(self, entry: &PluginEntry) -> Option<Layout> {
        let native_only = entry.agy_layout && entry.layouts.is_empty();
        match self.layout {
            Layout::Agy if !native_only => Some(Layout::Claude),
            Layout::Agy => Some(Layout::Agy),
            _ if native_only => None,
            layout => Some(layout),
        }
    }

    pub(crate) fn command_selection<'a>(
        self,
        selection: &PluginSelection,
        catalog: impl Iterator<Item = &'a PluginEntry>,
    ) -> Option<[u8; 32]> {
        if self.layout != Layout::Agy || selection.enabled.is_empty() {
            return None;
        }
        let selected: BTreeMap<_, _> = catalog
            .filter(|entry| selection.is_enabled(&entry.name) && self.layout_for(entry).is_some())
            .map(|entry| (entry.name.as_str(), entry.root.as_str()))
            .collect();
        if selected.is_empty() {
            return None;
        }
        let mut hash = Sha256::new();
        for (name, root) in selected {
            hash.update([1]);
            hash.update(name.as_bytes());
            hash.update([0]);
            hash.update(root.as_bytes());
            hash.update([0]);
            for skill in selection.disabled_of(name) {
                hash.update([2]);
                hash.update(skill.len().to_le_bytes());
                hash.update(skill.as_bytes());
            }
        }
        Some(hash.finalize().into())
    }
}

/// A change to a stored selection.
#[derive(Debug, Clone)]
pub enum SelectionChange {
    /// Replace the selection.
    Replace(PluginSelection),
    /// Replace plugin choices while preserving managed MCP choices for old
    /// clients that do not send the optional request field.
    ReplaceKeepingMcp {
        /// Replacement plugin selection.
        selection: PluginSelection,
        /// Explicit replacement MCP selection, or `None` to preserve it.
        mcp_servers: Option<Vec<CompactString>>,
    },
    /// Patch the selection.
    Patch(PluginPatch),
}

impl SelectionChange {
    /// The selection that results from applying the change to `current`.
    #[must_use]
    pub fn apply(self, current: &PluginSelection) -> PluginSelection {
        match self {
            Self::Replace(mut selection) => {
                selection.extensions.clone_from(&current.extensions);
                selection.normalize();
                selection
            }
            Self::ReplaceKeepingMcp {
                mut selection,
                mcp_servers,
            } => {
                selection.mcp_servers = mcp_servers.unwrap_or_else(|| current.mcp_servers.clone());
                selection.extensions.clone_from(&current.extensions);
                selection.normalize();
                selection
            }
            Self::Patch(patch) => {
                let mut next = current.clone();
                next.apply(&patch);
                next
            }
        }
    }
}

/// What a catalog change did to existing selections.
#[derive(Debug, Default)]
pub struct CatalogChange {
    /// Sessions whose stored selection mentions the plugin and may need a
    /// new materialization (their generation was bumped).
    pub affected_sessions: Vec<SessionId>,
}

/// Startup is read through the initial catalog snapshot; runtime changes
/// invalidate catalogs clients may already hold.
#[derive(Clone, Copy)]
enum CatalogNotice {
    InitialSnapshot,
    Announce,
}

enum CatalogEdit<'a> {
    Replace(&'a PluginEntry, bool),
    Remove,
    RemoveAndDeleteLists,
}

struct ApprovalList {
    conn: u64,
    next: ApprovalCursor,
    last_read: tokio::time::Instant,
    pages: VecDeque<Box<[u8]>>,
}

impl ApprovalList {
    fn reserve(open: &mut Vec<Self>, conn: u64) -> ServiceResult<()> {
        open.retain(|list| list.conn != conn);
        if open.len() == 2 {
            if open[0].last_read.elapsed() <= Duration::from_secs(60) {
                return Err(ServiceError::exhausted(
                    "Both approval lists are busy. Try again later.",
                    1000,
                ));
            }
            open.remove(0);
        }
        Ok(())
    }
}

/// The catalog and the machinery that turns selections into plugin sets.
pub struct PluginService {
    home: PathBuf,
    db: Store,
    store: PluginStore,
    git: GitRunner,
    cfg: PluginsConfig,
    build_id: Arc<str>,
    memo: Mutex<HashMap<String, Arc<EffectivePlugin>>>,
    /// Serializes catalog changes (held across clones: take it first).
    catalog_lock: Arc<AsyncMutex<()>>,
    // Lock order: catalog, MCP server, lists, selection. Saves skip the catalog lock.
    pub(crate) list_lock: AsyncMutex<()>,
    #[cfg(test)]
    pub(crate) before_clone: crate::test_gate::Gate,
    #[cfg(test)]
    pub(crate) waiting_for_catalog: tokio::sync::Notify,
    #[cfg(test)]
    pub(crate) updating_catalog: tokio::sync::Notify,
    /// Serializes read-modify-write of stored selections.
    selection_lock: Arc<AsyncMutex<()>>,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    panel_reads: Mutex<HashMap<SessionId, Weak<std::sync::atomic::AtomicBool>>>,
    approval_lists: Mutex<Vec<ApprovalList>>,
    sessions: OnceLock<Weak<crate::sessions::SessionManager>>,
    /// Where catalog and project-default changes are announced.
    catalogs: CatalogEvents,
}

impl std::fmt::Debug for PluginService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginService")
            .field("store", &self.store.base())
            .finish_non_exhaustive()
    }
}

impl PluginService {
    /// Opens the plugin store, sweeps stale link farms and re-pins the
    /// catalog's roots (the pin directory may have been lost). Changes to the
    /// catalog and to projects' defaults are announced on `bus`.
    pub async fn new(
        db: Store,
        paths: &Paths,
        git: GitRunner,
        cfg: PluginsConfig,
        catalogs: CatalogEvents,
        build_id: &str,
    ) -> ServiceResult<Self> {
        let base = paths.plugins.clone();
        let store = tokio::task::spawn_blocking(move || {
            let store = PluginStore::open(&base)?;
            LinkFarm::sweep_all(store.base());
            Ok::<_, fleet_plugins::StoreError>(store)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("plugin store task failed: {e}")))?
        .map_err(|e| ServiceError::internal(format!("opening the plugin store: {e}")))?;
        let service = Self {
            home: paths.home.clone(),
            db,
            store,
            git,
            cfg,
            build_id: build_id.into(),
            memo: Mutex::new(HashMap::new()),
            catalog_lock: Arc::new(AsyncMutex::new(())),
            list_lock: AsyncMutex::new(()),
            #[cfg(test)]
            before_clone: crate::test_gate::Gate::default(),
            #[cfg(test)]
            waiting_for_catalog: tokio::sync::Notify::new(),
            #[cfg(test)]
            updating_catalog: tokio::sync::Notify::new(),
            selection_lock: Arc::new(AsyncMutex::new(())),
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            panel_reads: Mutex::default(),
            approval_lists: Mutex::default(),
            sessions: OnceLock::new(),
            catalogs,
        };
        service.db.write(WriteCmd::DiscardPendingCopies).await?;
        // Refresh before restoring sessions; record bumps enabled selections
        // when the embedded content changed across builds.
        let embedded = service.ingest_builtin().await?;
        let previous = readable(service.db.read(|conn| get(conn, builtin::NAME)).await)?.flatten();
        // Also over an unreadable row: only the build makes the built-in one.
        if previous.is_none() {
            let row = WriteCmd::UpsertPlugin(embedded.clone());
            service.db.write(row).await?;
        }
        if previous.as_ref().is_none_or(|entry| {
            entry.root != embedded.root || !entry.builtin || entry.source != embedded.source
        }) {
            service
                .record_entry(&embedded, CatalogNotice::InitialSnapshot)
                .await?;
        }
        for entry in service.list_shown().await? {
            match plugin_ref(&entry) {
                Ok(plugin) => {
                    if let Err(e) = service.store.pin(&plugin, &catalog_owner(&entry.name)) {
                        tracing::warn!(plugin = %entry.name, error = %e, "catalog root is missing; re-add the plugin");
                    }
                }
                Err(e) => {
                    tracing::warn!(plugin = %entry.name, error = %e.message, "unreadable catalog entry");
                }
            }
        }
        Ok(service)
    }

    /// The underlying root store.
    #[must_use]
    pub fn store(&self) -> &PluginStore {
        &self.store
    }

    /// Shared lock for MCP catalog mutations and selection writes.
    #[must_use]
    pub(crate) fn selection_lock(&self) -> Arc<AsyncMutex<()>> {
        Arc::clone(&self.selection_lock)
    }

    pub(crate) fn register_sessions(&self, sessions: Weak<crate::sessions::SessionManager>) {
        let _ = self.sessions.set(sessions);
    }

    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) async fn watch_panel(&self, id: SessionId) -> Arc<std::sync::atomic::AtomicBool> {
        let _guard = self.selection_lock.lock().await;
        let mut reads = self.panel_reads.lock();
        if reads.len() == reads.capacity() {
            reads.retain(|_, flag| flag.strong_count() > 0);
        }
        let flag = reads.entry(id).or_default();
        let current = flag.upgrade().unwrap_or_default();
        *flag = Arc::downgrade(&current);
        current
    }

    pub(crate) fn selection_changing(&self, id: SessionId, selection: &PluginSelection) {
        #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
        if let Some(flag) = self
            .panel_reads
            .lock()
            .remove(&id)
            .and_then(|flag| flag.upgrade())
        {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(sessions) = self.sessions.get().and_then(Weak::upgrade) {
            sessions.selection_changing(id, selection);
        }
    }

    /// Catalog lock for the atomic importer migration. Catalog mutations take
    /// this before the shared selection lock, so a migration holds the same
    /// order while it rechecks ownership and commits the replacement.
    pub(crate) async fn lock_catalog(&self) -> tokio::sync::OwnedMutexGuard<()> {
        #[cfg(test)]
        self.waiting_for_catalog.notify_one();
        self.catalog_lock.clone().lock_owned().await
    }

    pub(crate) async fn check_removal(&self, name: &str) -> fleet_store::Result<()> {
        let name = name.to_owned();
        self.db
            .read(move |conn| fleet_store::plugins::check_plugin_removal(conn, &name))
            .await
    }

    /// Finishes the non-transactional side effects after a migration batch
    /// committed. The catalog lock remains held by the caller until unpinning
    /// completes, so a replacement at the same name cannot lose its pin.
    pub(crate) async fn mcp_migration_committed(
        &self,
        entry: &PluginEntry,
        projects: &[ProjectId],
    ) {
        if let Ok(root) = plugin_ref(entry) {
            let store = self.store.clone();
            let owner = catalog_owner(&entry.name);
            match tokio::task::spawn_blocking(move || store.unpin(&root, &owner)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(
                    plugin = %entry.name,
                    error = %error,
                    "unpinning migrated MCP wrapper failed"
                ),
                Err(error) => tracing::warn!(
                    plugin = %entry.name,
                    error = %error,
                    "unpinning migrated MCP wrapper was interrupted"
                ),
            }
        }
        self.catalogs.announce(Catalog::Plugins);
        for project in projects {
            self.catalogs
                .announce(Catalog::ProjectPlugins { project: *project });
        }
    }

    /// Starts the periodic garbage collection of unpinned roots.
    pub fn start_gc(self: &Arc<Self>, shutdown: CancellationToken) {
        let service = Arc::clone(self);
        let interval = self.cfg.gc_interval.max(Duration::from_secs(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // the first tick is immediate
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    _ = ticker.tick() => {}
                }
                match service.gc().await {
                    Ok(report) => {
                        if !report.removed.is_empty() {
                            tracing::debug!(
                                removed = report.removed.len(),
                                kept_pinned = report.kept_pinned,
                                "plugin roots collected"
                            );
                        }
                    }
                    Err(e) => tracing::warn!(error = %e.message, "plugin root collection failed"),
                }
            }
        });
    }

    /// Deletes unpinned roots not used for `gc_min_age`.
    pub async fn gc(&self) -> ServiceResult<GcReport> {
        self.gc_older_than(self.cfg.gc_min_age).await
    }

    /// [`Self::gc`] with an explicit minimum age (tests use zero).
    pub async fn gc_older_than(&self, min_age: Duration) -> ServiceResult<GcReport> {
        let store = self.store.clone();
        let report = tokio::task::spawn_blocking(move || store.gc(min_age))
            .await
            .map_err(|e| ServiceError::internal(format!("plugin gc task failed: {e}")))?
            .map_err(|e| ServiceError::internal(format!("plugin gc: {e}")))?;
        // Memoized roots that were just collected are rebuilt on demand
        // (`effective` checks the store before trusting a hit).
        Ok(report)
    }

    // ---- catalog -----------------------------------------------------------

    /// Every readable catalog plugin, ordered by name.
    pub async fn list(&self) -> ServiceResult<Vec<PluginEntry>> {
        Ok(self.db.read(fleet_store::plugins::list).await?)
    }

    /// [`Self::list`] and a stand-in with an empty root for each unreadable plugin.
    pub(crate) async fn list_shown(&self) -> ServiceResult<Vec<PluginEntry>> {
        let (mut entries, unreadable) = self.db.read(catalog).await?;
        entries.extend(unreadable.into_iter().map(|name| PluginEntry {
            builtin: false,
            name: name.into(),
            version: Some("unreadable".into()),
            description: None,
            source: PluginSource::Path {
                path: "-".into(),
                root: None,
            },
            root: String::new(),
            layouts: Vec::new(),
            agy_layout: false,
            inventory: PluginInventory::default(),
            warnings: vec!["the catalog entry is unreadable; sessions run without it".into()],
            added_at: Timestamp(0),
        }));
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    /// One catalog plugin.
    pub async fn get(&self, name: &str) -> ServiceResult<PluginEntry> {
        let key = name.to_owned();
        self.db
            .read(move |conn| fleet_store::plugins::get(conn, &key))
            .await?
            .ok_or_else(|| ServiceError::not_found(format!("plugin `{name}`")))
    }

    /// Ingests the plugin at `source` into the store and the catalog,
    /// replacing an entry of the same name.
    pub async fn add(
        self: &Arc<Self>,
        source: PluginSource,
    ) -> ServiceResult<(PluginEntry, CatalogChange)> {
        let _guard = self.catalog_lock.lock().await;
        self.add_locked(source, None).await
    }

    pub(crate) async fn add_locked(
        &self,
        mut source: PluginSource,
        expected: Option<(&str, &Path)>,
    ) -> ServiceResult<(PluginEntry, CatalogChange)> {
        if let PluginSource::Path { path, root } = &mut source {
            root.get_or_insert_with(|| path.clone());
        }
        let entry = self.ingest_source(source, false).await?;
        if let Some((name, tree)) = expected
            && (entry.name.as_str() != name
                || !matches!(&entry.source, PluginSource::Path { path, .. } if path == tree))
        {
            return Err(ServiceError::invalid(
                "the staged plugin changed during import",
            ));
        }
        let _lists = self.list_lock.lock().await;
        self.ensure_catalog_names_available(std::slice::from_ref(&entry))
            .await?;
        let change = self.record(&entry).await?;
        Ok((entry, change))
    }

    /// Re-reads the catalog plugin `name` from the source it was added from
    /// and replaces the entry. `changed` says whether the source's content
    /// differs from what the catalog held; sessions that enabled the plugin
    /// are marked for a new materialization only then.
    ///
    /// # Errors
    ///
    /// `NotFound` for an unknown plugin; `InvalidRequest` when the source can
    /// no longer be read, a recorded local root or path is not canonical, or the source
    /// now provides a plugin of another name (adding it would create a second
    /// catalog entry and leave this one stale).
    pub async fn update(
        self: &Arc<Self>,
        name: &str,
    ) -> ServiceResult<(PluginUpdate, CatalogChange)> {
        let _guard = self.catalog_lock.lock().await;
        let previous = self.get(name).await?;
        let entry = if previous.builtin {
            self.ingest_builtin().await
        } else {
            self.ingest_source(previous.source.clone(), true).await
        }
        .map_err(|e| {
            ServiceError::new(
                e.code,
                format!(
                    "could not update plugin `{name}` from {}: {}",
                    describe_source(&previous.source),
                    e.message
                ),
            )
        })?;
        if entry.name != previous.name {
            return Err(ServiceError::invalid(format!(
                "the source of plugin `{name}` ({}) now provides a plugin called `{}`. \
                 Add it as a new plugin and remove `{name}`.",
                describe_source(&previous.source),
                entry.name
            )));
        }
        let changed = entry.root != previous.root;
        #[cfg(test)]
        self.updating_catalog.notify_one();
        let _lists = self.list_lock.lock().await;
        if !entry.builtin {
            self.ensure_catalog_names_available(std::slice::from_ref(&entry))
                .await?;
        }
        let change = self.record(&entry).await?;
        Ok((
            PluginUpdate {
                plugin: entry,
                changed,
            },
            change,
        ))
    }

    /// Reads the marketplace at `source` and reports what
    /// [`Self::add_marketplace`] would add, without storing anything or
    /// touching the catalog. A repository source is cloned into a scratch
    /// directory that is removed again.
    ///
    /// Plugins that cannot be read are listed under `skipped`, not failed:
    /// the preview is how the user finds out why.
    pub async fn preview_marketplace(
        &self,
        mut source: PluginSource,
    ) -> ServiceResult<MarketplacePreview> {
        let (dir, cleanup) = self.resolve_source(&mut source, false).await?;
        let result = self.preview_dir(&dir, cleanup.as_deref(), &source).await;
        if let Some(clone) = cleanup {
            discard_dir(clone).await;
        }
        result
    }

    /// Ingests the plugins a marketplace repository lists: all of them, or
    /// only those whose manifest name is in `only`.
    ///
    /// With `only`, nothing is added unless every named plugin is found.
    /// The request fails if the selected candidates share a manifest name.
    pub async fn add_marketplace(
        self: &Arc<Self>,
        mut source: PluginSource,
        only: &[CompactString],
    ) -> ServiceResult<(Vec<PluginEntry>, CatalogChange)> {
        let _guard = self.catalog_lock.lock().await;
        let (dir, cleanup) = self.resolve_source(&mut source, false).await?;
        let result = self
            .ingest_marketplace(&dir, cleanup.as_deref(), &source, only)
            .await;
        if let Some(clone) = cleanup {
            discard_dir(clone).await;
        }
        let entries = result?;
        let duplicates = marketplace_duplicate_names(entries.iter());
        if !duplicates.is_empty() {
            let names: Vec<_> = duplicates.iter().map(|name| format!("`{name}`")).collect();
            return Err(ServiceError::invalid(format!(
                "the marketplace provides more than one plugin for the same name: {}. \
                 Nothing was added. Preview the marketplace or add an individual plugin by source.",
                names.join(", ")
            )));
        }
        let _lists = self.list_lock.lock().await;
        self.ensure_catalog_names_available(&entries).await?;
        // One announcement for the lot, also when a write fails part way.
        let change = batched(&self.catalogs, async {
            let mut change = CatalogChange::default();
            for entry in &entries {
                match self.record(entry).await {
                    Ok(saved) => change.affected_sessions.extend(saved.affected_sessions),
                    Err(error) => {
                        if let Some(sessions) = self.sessions.get().and_then(Weak::upgrade) {
                            change.affected_sessions.sort_unstable();
                            change.affected_sessions.dedup();
                            sessions
                                .plugins_catalog_changed(change.affected_sessions)
                                .await;
                        }
                        return Err(error);
                    }
                }
            }
            Ok::<_, ServiceError>(change)
        })
        .await;
        let mut change = change?;
        change.affected_sessions.sort_unstable();
        change.affected_sessions.dedup();
        Ok((entries, change))
    }

    /// Removes a plugin from the catalog and scrubs it from every stored
    /// selection. An unreadable entry does not say which files it owns, so
    /// its stored root, pin and import folder stay.
    pub async fn remove(self: &Arc<Self>, name: &str) -> ServiceResult<CatalogChange> {
        self.remove_with_lists(name, false).await
    }

    pub(crate) async fn remove_with_lists(
        self: &Arc<Self>,
        name: &str,
        delete_lists: bool,
    ) -> ServiceResult<CatalogChange> {
        let service = self.clone();
        let name = name.to_owned();
        tokio::spawn(async move { service.remove_inner(&name, delete_lists).await })
            .await
            .map_err(|error| ServiceError::internal(format!("plugin removal task: {error}")))?
    }

    async fn remove_inner(&self, name: &str, delete_lists: bool) -> ServiceResult<CatalogChange> {
        let _guard = self.lock_catalog().await;
        let _lists = self.list_lock.lock().await;
        let edit = if delete_lists {
            CatalogEdit::RemoveAndDeleteLists
        } else {
            self.check_removal(name).await?;
            CatalogEdit::Remove
        };
        let key = name.to_owned();
        let entry = match readable(self.db.read(move |conn| get(conn, &key)).await)? {
            Some(None) => return Err(ServiceError::not_found(format!("plugin `{name}`"))),
            entry => entry.flatten(),
        };
        if entry.as_ref().map_or(name == builtin::NAME, |e| e.builtin) {
            return Err(ServiceError::invalid(
                "built-in fleet-tools ships with fleetd; disable it in the session or project selection instead",
            ));
        }
        let Some(entry) = entry else {
            let change = self.publish_catalog_change(name, edit, true).await?;
            tracing::warn!(plugin = %name, "removed an unreadable catalog entry; its files stay");
            self.catalogs.announce(Catalog::Plugins);
            return Ok(change);
        };
        let home = self.home.clone();
        let key = name.to_owned();
        let (entry, retired) = tokio::task::spawn_blocking(move || {
            let retired = crate::import::retire(&home, &key, &entry)
                .map_err(|error| ServiceError::conflict(format!("retiring wrapper: {error}")))?;
            Ok::<_, ServiceError>((entry, retired))
        })
        .await
        .map_err(|error| ServiceError::internal(format!("wrapper task: {error}")))??;
        let change = match self.publish_catalog_change(name, edit, true).await {
            Ok(change) => change,
            Err(mut error) => {
                if let Some(retired) = retired
                    && let Err(reason) = retired.restore(name).await
                {
                    error.message.push_str("; ");
                    error.message.push_str(&reason);
                }
                return Err(error);
            }
        };
        if let Ok(root) = plugin_ref(&entry) {
            let store = self.store.clone();
            let owner = catalog_owner(name);
            let _ = tokio::task::spawn_blocking(move || store.unpin(&root, &owner)).await;
        }
        self.catalogs.announce(Catalog::Plugins);
        Ok(change)
    }

    async fn ensure_catalog_names_available(&self, entries: &[PluginEntry]) -> ServiceResult<()> {
        let (catalog, unreadable) = self.db.read(catalog).await?;
        for entry in entries {
            ensure_replaceable(entry)?;
            let same = |name: &&String| entry.name.eq_ignore_ascii_case(name);
            if let Some(name) = unreadable.iter().find(same) {
                return Err(unreadable_entry(name));
            }
            ensure_catalog_name_available(entry, catalog.iter().map(|old| old.name.as_str()))?;
            let changed = |old: &PluginEntry| old.name == entry.name && old.source != entry.source;
            if catalog.iter().any(changed) {
                match self.check_removal(&entry.name).await {
                    Err(fleet_store::StoreError::SavedLists { plugin, .. }) => {
                        return Err(ServiceError::conflict(format!(
                            "Plugin `{plugin}` has saved lists. Use its original source."
                        )));
                    }
                    other => other?,
                }
            }
        }
        Ok(())
    }

    async fn record(&self, entry: &PluginEntry) -> ServiceResult<CatalogChange> {
        self.record_entry(entry, CatalogNotice::Announce).await
    }

    async fn record_entry(
        &self,
        entry: &PluginEntry,
        notice: CatalogNotice,
    ) -> ServiceResult<CatalogChange> {
        ensure_replaceable(entry)?;
        let name = entry.name.clone();
        let previous = self
            .db
            .read(move |conn| fleet_store::plugins::get(conn, &name))
            .await?;
        let new_source = matches!(&previous, Some(old) if old.source != entry.source);
        // Pin the new root before it can be the only thing referencing it.
        let new_root = plugin_ref(entry)?;
        let store = self.store.clone();
        let owner = catalog_owner(&entry.name);
        tokio::task::spawn_blocking(move || store.pin(&new_root, &owner))
            .await
            .map_err(|e| ServiceError::internal(format!("pin task failed: {e}")))?
            .map_err(|e| ServiceError::internal(format!("pinning the plugin root: {e}")))?;
        let changed = previous.as_ref().is_some_and(|old| {
            old.root != entry.root || old.inventory.extension != entry.inventory.extension
        });
        let edit = CatalogEdit::Replace(entry, new_source);
        let change = self
            .publish_catalog_change(&entry.name, edit, changed || new_source)
            .await?;
        if matches!(notice, CatalogNotice::Announce) {
            self.catalogs.announce(Catalog::Plugins);
        }
        if let Some(old) = previous.filter(|old| old.root != entry.root)
            && let Ok(old_root) = plugin_ref(&old)
        {
            let store = self.store.clone();
            let owner = catalog_owner(&entry.name);
            let _ = tokio::task::spawn_blocking(move || store.unpin(&old_root, &owner)).await;
        }
        Ok(change)
    }

    /// Publish the entry and dependent choices together. The caller serializes catalog changes.
    async fn publish_catalog_change(
        &self,
        name: &str,
        edit: CatalogEdit<'_>,
        refresh: bool,
    ) -> ServiceResult<CatalogChange> {
        let _guard = self.selection_lock.lock().await;
        let mut change = CatalogChange::default();
        let (replacement, write) = match edit {
            CatalogEdit::Replace(entry, new_source) => (
                Some((entry, new_source)),
                WriteCmd::UpsertPlugin(entry.clone()),
            ),
            CatalogEdit::RemoveAndDeleteLists => {
                (None, WriteCmd::DeletePluginAndLists(name.to_owned()))
            }
            CatalogEdit::Remove => (None, WriteCmd::DeletePlugin(name.to_owned())),
        };
        if !refresh {
            self.db.write(write).await?;
            return Ok(change);
        }
        // The built-in entry changes only at the start.
        let start = replacement.is_some_and(|(entry, _)| entry.builtin);
        let read = move |conn: &_| fleet_store::plugins::selections_for(conn, start);
        let rows = self.db.read(read).await?;
        let mut writes = vec![write];
        let mut projects = Vec::new();
        for (scope, id, mut record) in rows {
            let selection = &mut record.selection;
            if let Some((entry, new_source)) = replacement {
                let mut changed = scope == "session" && selection.is_enabled(name);
                for approval in &mut selection.extensions {
                    if approval.id == name
                        && !approval.stale
                        && (new_source || !approval.matches(entry))
                    {
                        approval.stale = true;
                        stamp(approval, None, false);
                        changed = true;
                    }
                }
                if !changed {
                    continue;
                }
            } else {
                if !selection.is_enabled(name)
                    && selection.consent(name).is_none()
                    && !selection
                        .disabled_skills
                        .iter()
                        .any(|skill| skill.plugin == name)
                {
                    continue;
                }
                selection.enabled.retain(|plugin| plugin != name);
                selection
                    .disabled_skills
                    .retain(|skill| skill.plugin != name);
                selection.extensions.retain(|approval| approval.id != name);
            }
            record.generation = record
                .generation
                .checked_add(1)
                .ok_or_else(|| ServiceError::conflict("plugin selection generation exhausted"))?;
            let scope = match scope.as_str() {
                "session" => {
                    let session = SessionId::from_uuid(uuid::Uuid::from_bytes(id));
                    self.selection_changing(session, selection);
                    change.affected_sessions.push(session);
                    SelectionScope::Session(session)
                }
                "project" => {
                    let project = ProjectId::from_uuid(uuid::Uuid::from_bytes(id));
                    projects.push(project);
                    SelectionScope::Project(project)
                }
                _ => continue,
            };
            writes.push(WriteCmd::UpdatePluginSelection {
                scope,
                record,
                required: false,
            });
        }
        self.db.write(WriteCmd::Batch(writes)).await?;
        for project in projects {
            self.catalogs.announce(Catalog::ProjectPlugins { project });
        }
        Ok(change)
    }

    // ---- sources -----------------------------------------------------------

    /// The directory to read for `source`, and a directory to delete after
    /// (a clone). New rooted sources record their canonical paths. A refresh
    /// requires the recorded root to remain canonical.
    async fn resolve_source(
        &self,
        source: &mut PluginSource,
        refreshing: bool,
    ) -> ServiceResult<(PathBuf, Option<PathBuf>)> {
        match source {
            PluginSource::Path {
                path,
                root: Some(root),
            } => {
                #[cfg(windows)]
                fleet_core::check_local_path(path, true, true)
                    .map_err(|e| ServiceError::invalid(e.to_string()))?;
                local_source(root).await.map_err(ServiceError::invalid)?;
                let rel = path.strip_prefix(&*root).map_err(|_| {
                    ServiceError::invalid(format!(
                        "{} is not inside its marketplace {}",
                        path.display(),
                        root.display()
                    ))
                })?;
                let canonical = crate::projects::canonicalize_path(&*root)
                    .await
                    .map_err(|e| ServiceError::invalid(format!("{}: {e}", root.display())))?;
                #[cfg(windows)]
                fleet_core::check_local_path(&canonical, true, true)
                    .map_err(|e| ServiceError::invalid(e.to_string()))?;
                if refreshing && canonical != *root {
                    return Err(ServiceError::invalid(
                        "the recorded local root is not canonical; re-add this plugin from a verified source",
                    ));
                }
                let dir = real_subdir(&canonical, rel).map_err(ServiceError::invalid)?;
                if !refreshing {
                    *root = canonical;
                    path.clone_from(&dir);
                }
                Ok((dir, None))
            }
            PluginSource::Path { path, root: None } => {
                local_source(path).await.map_err(ServiceError::invalid)?;
                let canonical = crate::projects::canonicalize_path(&*path)
                    .await
                    .map_err(|e| ServiceError::invalid(format!("{}: {e}", path.display())))?;
                #[cfg(windows)]
                fleet_core::check_local_path(&canonical, true, true)
                    .map_err(|e| ServiceError::invalid(e.to_string()))?;
                let meta = tokio::fs::metadata(&canonical)
                    .await
                    .map_err(|e| ServiceError::invalid(format!("{}: {e}", path.display())))?;
                if !meta.is_dir() {
                    return Err(ServiceError::invalid(format!(
                        "{} is not a directory",
                        path.display()
                    )));
                }
                Ok((canonical, None))
            }
            PluginSource::Git { url, rev, subdir } => {
                // An update reads a stored address, which goes on.
                let check = if refreshing { check_full } else { check_no_key };
                check(url).map_err(ServiceError::invalid)?;
                if url.trim().is_empty()
                    || url.starts_with('-')
                    || (cfg!(windows) && url.chars().any(char::is_control))
                {
                    return Err(ServiceError::invalid("invalid git URL"));
                }
                if let Some(rev) = rev
                    && (rev.is_empty() || rev.starts_with('-'))
                {
                    return Err(ServiceError::invalid("invalid git revision"));
                }
                let clone = self
                    .store
                    .base()
                    .join("tmp")
                    .join(format!("clone-{}", uuid::Uuid::now_v7()));
                let git_url = fleet_git::git_clone_source_arg(url.as_str()).map_err(|e| {
                    let s = e.to_string();
                    #[cfg(windows)]
                    let s = s.strip_prefix("invalid argument: ").unwrap_or(&s);
                    #[cfg(windows)]
                    let s = s.split_once(": ").map_or(s, |(h, _)| h);
                    ServiceError::invalid(s)
                })?;
                let git_clone = fleet_git::git_path_arg(&clone)
                    .map_err(|e| ServiceError::invalid(e.to_string()))?;
                let mut call = GitCall::new(["clone", "--quiet", "--depth=1"])
                    .priority(Priority::Interactive)
                    .timeout(CLONE_TIMEOUT);
                if let Some(rev) = rev {
                    call = call.arg("--branch").arg(rev.as_str());
                }
                let call = call.arg("--").arg(&git_url).arg(&git_clone);
                #[cfg(test)]
                self.before_clone.pause(SessionId::new()).await;
                if let Err(e) = self.git.run(call).await {
                    discard_dir(clone).await;
                    tracing::debug!(error = %e, "plugin clone failed");
                    return Err(ServiceError::invalid(clone_failure(
                        url,
                        rev.as_deref(),
                        &e,
                    )));
                }
                let root = match subdir {
                    Some(sub) => {
                        let rel = Path::new(sub);
                        let clean = rel
                            .components()
                            .all(|c| matches!(c, std::path::Component::Normal(_)));
                        if !clean {
                            discard_dir(clone).await;
                            return Err(ServiceError::invalid(
                                "the sub-directory must be a relative path without `..`",
                            ));
                        }
                        match real_subdir(&clone, rel) {
                            Ok(root) => {
                                #[cfg(windows)]
                                if !refreshing {
                                    *sub = slash_path(root.strip_prefix(&clone).unwrap_or(rel));
                                }
                                root
                            }
                            Err(e) => {
                                discard_dir(clone).await;
                                return Err(ServiceError::invalid(e));
                            }
                        }
                    }
                    None => clone.clone(),
                };
                Ok((root, Some(clone)))
            }
        }
    }

    /// Publishes this build's payload without reading an external source.
    async fn ingest_builtin(&self) -> ServiceResult<PluginEntry> {
        let store = self.store.clone();
        let build_id = Arc::clone(&self.build_id);
        tokio::task::spawn_blocking(move || builtin::ingest(&store, &build_id))
            .await
            .map_err(|e| ServiceError::internal(format!("built-in plugin task failed: {e}")))?
    }

    /// Reads `source` and ingests the plugin there. A repository source is
    /// cloned for the duration; the clone is always discarded.
    async fn ingest_source(
        &self,
        mut source: PluginSource,
        refreshing: bool,
    ) -> ServiceResult<PluginEntry> {
        let resolved = self.resolve_source(&mut source, refreshing).await;
        let (dir, cleanup) = match &source {
            PluginSource::Path { path, root: None } => resolved
                .and_then(|(dir, cleanup)| {
                    if dir == *path {
                        Ok((dir, cleanup))
                    } else {
                        Err(ServiceError::invalid(
                            "the recorded local path is not canonical",
                        ))
                    }
                })
                .map_err(|mut error| {
                    error
                        .message
                        .push_str("; re-add this plugin from a verified source");
                    error
                })?,
            _ => resolved?,
        };
        let label = display_dir(cleanup.as_deref(), &dir);
        let ingested = self.ingest_dir(dir, label, source).await;
        if let Some(clone) = cleanup {
            discard_dir(clone).await;
        }
        ingested
    }

    /// Reads `dir` and publishes it. `label` names the directory in error
    /// messages (see [`display_dir`]).
    async fn ingest_dir(
        &self,
        dir: PathBuf,
        label: String,
        source: PluginSource,
    ) -> ServiceResult<PluginEntry> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || ingest_blocking(&store, &dir, &label, source))
            .await
            .map_err(|e| ServiceError::internal(format!("ingest task failed: {e}")))?
    }

    /// The plugin directories of the marketplace at `dir`, at most
    /// [`MAX_MARKETPLACE_PLUGINS`], and whether there were more.
    async fn candidates(&self, dir: &Path) -> ServiceResult<(Vec<PathBuf>, bool)> {
        let scan = dir.to_path_buf();
        let mut candidates = tokio::task::spawn_blocking(move || marketplace_candidates(&scan))
            .await
            .map_err(|e| ServiceError::internal(format!("marketplace scan failed: {e}")))?;
        if candidates.is_empty() {
            return Err(ServiceError::invalid(
                "no plugins found: expected `plugins/*/plugin.yaml`, `.claude-plugin/marketplace.json` \
                 entries, or plugin directories",
            ));
        }
        let truncated = candidates.len() > MAX_MARKETPLACE_PLUGINS;
        candidates.truncate(MAX_MARKETPLACE_PLUGINS);
        Ok((candidates, truncated))
    }

    async fn preview_dir(
        &self,
        dir: &Path,
        clone: Option<&Path>,
        source: &PluginSource,
    ) -> ServiceResult<MarketplacePreview> {
        let (candidates, truncated) = self.candidates(dir).await?;
        let catalog: HashMap<_, _> = self
            .list()
            .await?
            .into_iter()
            .map(|entry| (entry.name, entry.root))
            .collect();
        let mut preview = MarketplacePreview {
            truncated,
            ..MarketplacePreview::default()
        };
        let mut entries = Vec::new();
        let mut sources = MarketplaceSources::new(dir);
        for candidate in candidates {
            let origin = candidate_source(source, dir, &candidate);
            let label = display_dir(clone, &candidate);
            let scan = candidate.clone();
            let read = tokio::task::spawn_blocking(move || preview_blocking(&scan, &label))
                .await
                .map_err(|e| ServiceError::internal(format!("preview task failed: {e}")))?;
            match read {
                Ok((inspected, plugin)) => {
                    if sources.suppresses(&candidate, &inspected, plugin.layouts()) {
                        continue;
                    }
                    sources.remember(&candidate, &inspected, plugin.layouts());
                    entries.push((candidate, entry_of(&inspected, origin, &plugin)));
                }
                Err(e) => preview
                    .skipped
                    .push(skipped_candidate(dir, &candidate, e.message)),
            }
        }
        let duplicates = marketplace_duplicate_names(entries.iter().map(|(_, entry)| entry));
        for (candidate, entry) in entries {
            if duplicates.contains(entry.name.to_ascii_lowercase().as_str()) {
                preview.skipped.push(skipped_candidate(
                    dir,
                    &candidate,
                    format!(
                        "the marketplace provides more than one plugin called `{}`",
                        entry.name
                    ),
                ));
                continue;
            }
            if let Err(error) = ensure_replaceable(&entry).and_then(|()| {
                ensure_catalog_name_available(&entry, catalog.keys().map(CompactString::as_str))
            }) {
                preview
                    .skipped
                    .push(skipped_candidate(dir, &candidate, error.message));
                continue;
            }
            let effect = match catalog.get(&entry.name) {
                None => CatalogEffect::New,
                Some(root) if *root == entry.root => CatalogEffect::Unchanged,
                Some(_) => CatalogEffect::Replaces,
            };
            preview.plugins.push(PluginPreview {
                name: entry.name,
                version: entry.version,
                description: entry.description,
                source: entry.source,
                layouts: entry.layouts,
                agy_layout: entry.agy_layout,
                inventory: entry.inventory,
                warnings: entry.warnings,
                effect,
            });
        }
        Ok(preview)
    }

    async fn ingest_marketplace(
        &self,
        dir: &Path,
        clone: Option<&Path>,
        source: &PluginSource,
        only: &[CompactString],
    ) -> ServiceResult<Vec<PluginEntry>> {
        let (mut candidates, _) = self.candidates(dir).await?;
        if !only.is_empty() {
            candidates = self.select_candidates(candidates, clone, only).await?;
        }
        let inputs: Vec<_> = candidates
            .into_iter()
            .map(|candidate| {
                let origin = candidate_source(source, dir, &candidate);
                let label = display_dir(clone, &candidate);
                (candidate, label, origin)
            })
            .collect();
        let store = self.store.clone();
        let mut sources = MarketplaceSources::new(dir);
        let require_all = !only.is_empty();
        tokio::task::spawn_blocking(move || {
            let mut entries = Vec::new();
            for (candidate, label, origin) in inputs {
                let ingest = || -> ServiceResult<Option<PluginEntry>> {
                    let inspected = inspect_blocking(&candidate, &label)?;
                    let layouts = detect_layouts(&inspected.files);
                    if sources.suppresses(&candidate, &inspected, layouts) {
                        return Ok(None);
                    }
                    let entry = publish_inspected(&store, &inspected, &label, origin)?;
                    sources.remember(&candidate, &inspected, layouts);
                    Ok(Some(entry))
                };
                match ingest() {
                    Ok(Some(entry)) => entries.push(entry),
                    Ok(None) => {}
                    Err(error) if require_all => return Err(error),
                    Err(error) => {
                        tracing::warn!(dir = %candidate.display(), error = %error.message, "skipping marketplace entry");
                    }
                }
            }
            if entries.is_empty() {
                return Err(ServiceError::invalid(
                    "none of the marketplace's plugins could be ingested; \
                     preview it to see why each was skipped",
                ));
            }
            Ok(entries)
        })
        .await
        .map_err(|error| ServiceError::internal(format!("marketplace ingest task failed: {error}")))?
    }

    /// The candidates whose manifest name is in `only`. Reads each candidate
    /// for its name only, so memory stays bounded by one plugin.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` naming every requested plugin the marketplace does
    /// not hold (and the names it does), so nothing is added by halves.
    async fn select_candidates(
        &self,
        candidates: Vec<PathBuf>,
        clone: Option<&Path>,
        only: &[CompactString],
    ) -> ServiceResult<Vec<PathBuf>> {
        let mut found: Vec<(CompactString, PathBuf)> = Vec::new();
        let mut unreadable = 0usize;
        for candidate in candidates {
            let label = display_dir(clone, &candidate);
            let scan = candidate.clone();
            let name = tokio::task::spawn_blocking(move || {
                inspect_blocking(&scan, &label).map(|i| CompactString::from(i.parsed.manifest.name))
            })
            .await
            .map_err(|e| ServiceError::internal(format!("marketplace scan failed: {e}")))?;
            match name {
                Ok(name) => found.push((name, candidate)),
                Err(_) => unreadable += 1,
            }
        }
        let missing: Vec<String> = only
            .iter()
            .filter(|wanted| found.iter().all(|(name, _)| name != *wanted))
            .map(|wanted| format!("`{wanted}`"))
            .collect();
        if !missing.is_empty() {
            let mut have: Vec<&str> = found.iter().map(|(n, _)| n.as_str()).collect();
            have.sort_unstable();
            have.dedup();
            let mut message = format!(
                "the marketplace has no plugin called {}. Nothing was added; it provides: {}.",
                missing.join(", "),
                if have.is_empty() {
                    "no readable plugins".to_owned()
                } else {
                    have.join(", ")
                }
            );
            if unreadable > 0 {
                let what = if unreadable == 1 {
                    "directory"
                } else {
                    "directories"
                };
                message = format!(
                    "{message} {unreadable} {what} could not be read; \
                     preview the marketplace to see why."
                );
            }
            return Err(ServiceError::invalid(message));
        }
        Ok(found
            .into_iter()
            .filter(|(name, _)| only.contains(name))
            .map(|(_, dir)| dir)
            .collect())
    }

    // ---- usage -------------------------------------------------------------

    /// Where each catalog plugin is selected, from one pass over the stored
    /// selections: the projects whose default enables it and the sessions
    /// that enable it (newest first, at most [`MAX_USAGE_SESSIONS`] ids; the
    /// totals are exact). `is_live` says whether a session has a live
    /// harness. Neither an extension approval nor a disabled skill counts as
    /// usage when the selection does not enable its plugin.
    pub async fn usage(
        &self,
        is_live: impl Fn(SessionId) -> bool,
    ) -> ServiceResult<Vec<PluginUsage>> {
        #[derive(Default)]
        struct Tally {
            projects: Vec<ProjectId>,
            sessions: Vec<SessionId>,
            live: u32,
        }
        let rows = self.db.read(fleet_store::plugins::selections).await?;
        let mut tallies: BTreeMap<CompactString, Tally> = BTreeMap::new();
        for (scope, id, record) in rows {
            let uuid = uuid::Uuid::from_bytes(id);
            match scope.as_str() {
                "project" => {
                    let project = ProjectId::from_uuid(uuid);
                    for name in &record.selection.enabled {
                        tallies
                            .entry(name.clone())
                            .or_default()
                            .projects
                            .push(project);
                    }
                }
                "session" if !record.selection.enabled.is_empty() => {
                    let session = SessionId::from_uuid(uuid);
                    let live = is_live(session);
                    for name in &record.selection.enabled {
                        let tally = tallies.entry(name.clone()).or_default();
                        tally.sessions.push(session);
                        tally.live += u32::from(live);
                    }
                }
                _ => {}
            }
        }
        Ok(tallies
            .into_iter()
            .map(|(plugin, mut tally)| {
                tally.projects.sort_unstable();
                tally.sessions.sort_unstable_by(|a, b| b.cmp(a));
                let sessions_total = u32::try_from(tally.sessions.len()).unwrap_or(u32::MAX);
                tally.sessions.truncate(MAX_USAGE_SESSIONS);
                PluginUsage {
                    plugin,
                    projects: tally.projects,
                    sessions: tally.sessions,
                    sessions_total,
                    sessions_live: tally.live,
                }
            })
            .collect())
    }

    /// Where a managed MCP server is selected, in one pass over stored
    /// selections. Session ids are newest first and capped like plugin usage.
    pub async fn mcp_usage(
        &self,
        name: &McpServerName,
        is_live: impl Fn(SessionId) -> bool,
    ) -> ServiceResult<McpServerUsage> {
        let rows = self.db.read(fleet_store::plugins::selections).await?;
        let mut usage = McpServerUsage {
            project_defaults: Vec::new(),
            sessions: Vec::new(),
            session_total: 0,
            live_sessions: 0,
        };
        for (scope, id, record) in rows {
            if !record
                .selection
                .mcp_servers
                .iter()
                .any(|server| server.as_str() == name.as_str())
            {
                continue;
            }
            let id = uuid::Uuid::from_bytes(id);
            match scope.as_str() {
                "project" => usage.project_defaults.push(ProjectId::from_uuid(id)),
                "session" => {
                    let session = SessionId::from_uuid(id);
                    usage.session_total = usage.session_total.saturating_add(1);
                    usage.live_sessions = usage
                        .live_sessions
                        .saturating_add(u64::from(is_live(session)));
                    usage.sessions.push(session);
                }
                _ => {}
            }
        }
        usage.project_defaults.sort_unstable();
        usage.sessions.sort_unstable_by(|a, b| b.cmp(a));
        usage.sessions.truncate(MAX_USAGE_SESSIONS);
        Ok(usage)
    }

    // ---- selections --------------------------------------------------------

    /// The stored selection of a session, if one was ever set.
    pub async fn session_selection(
        &self,
        session: SessionId,
    ) -> ServiceResult<Option<SelectionRecord>> {
        Ok(self
            .db
            .read(move |conn| {
                fleet_store::plugins::selection(conn, SelectionScope::Session(session))
            })
            .await?)
    }

    /// A session open uses only its stored decisions, never current project defaults.
    pub(crate) async fn selection_for_open(
        &self,
        session: SessionId,
    ) -> ServiceResult<Option<SelectionRecord>> {
        let Some(mut record) = self.session_selection(session).await? else {
            return Ok(None);
        };
        let selection = &mut record.selection;
        if !selection
            .extensions
            .iter()
            .any(|approval| !approval.stale && selection.is_enabled(&approval.id))
        {
            selection.extensions.clear();
            return Ok(Some(record));
        }
        let _guard = self.selection_lock.lock().await;
        self.checked_selection_locked(SelectionScope::Session(session))
            .await
    }

    async fn checked_selection_locked(
        &self,
        scope: SelectionScope,
    ) -> ServiceResult<Option<SelectionRecord>> {
        Ok(self
            .db
            .read(move |conn| {
                let Some(mut record) = fleet_store::plugins::selection(conn, scope)? else {
                    return Ok(None);
                };
                let selection = &mut record.selection;
                for approval in std::mem::take(&mut selection.extensions) {
                    if approval.stale
                        || approval.stamp.pending_from.is_some()
                        || (matches!(scope, SelectionScope::Session(_))
                            && !selection.is_enabled(&approval.id))
                    {
                        continue;
                    }
                    // The approval of an unreadable plugin stays stored and gives no right.
                    let entry = readable(fleet_store::plugins::get(conn, &approval.id))?;
                    if let Some(entry) = entry.flatten()
                        && approval.matches(&entry)
                    {
                        selection.extensions.push(approval);
                    }
                }
                Ok(Some(record))
            })
            .await?)
    }

    pub(crate) async fn discard_unregistered_selection(
        &self,
        session: SessionId,
    ) -> ServiceResult<()> {
        self.db.flush().await?;
        let _guard = self.selection_lock.lock().await;
        if self
            .db
            .read(move |conn| fleet_store::sessions::get(conn, session))
            .await?
            .is_none()
        {
            let scope = SelectionScope::Session(session);
            self.db
                .write(WriteCmd::DeletePluginSelection(scope))
                .await?;
        }
        Ok(())
    }

    /// Snapshot the current project approvals after admission, in the same critical
    /// section as the first selection write. Empty ordinary choices still inherit.
    pub(crate) async fn put_session_selection_for_target(
        &self,
        session: SessionId,
        project: Option<ProjectId>,
        target: Target,
        mut record: SelectionRecord,
    ) -> ServiceResult<()> {
        if record.selection == PluginSelection::none() {
            let Some(project) = project else {
                return Ok(());
            };
            let defaults = self.project_selection(project).await?;
            if defaults.selection.extensions.is_empty() {
                return Ok(());
            }
        }
        let _guard = self.selection_lock.lock().await;
        record.selection.extensions = match project {
            Some(project) => {
                self.checked_selection_locked(SelectionScope::Project(project))
                    .await?
                    .unwrap_or_default()
                    .selection
                    .extensions
            }
            None => Vec::new(),
        };
        for approval in &mut record.selection.extensions {
            stamp(approval, None, false);
            approval.stamp.pending_from = project;
        }
        if record.selection == PluginSelection::none() {
            return Ok(());
        }
        self.validate_for_target(&record.selection, target).await?;
        self.selection_changing(session, &record.selection);
        self.db
            .write(WriteCmd::PutPluginSelection {
                scope: SelectionScope::Session(session),
                record,
            })
            .await?;
        Ok(())
    }

    async fn save_selection(
        &self,
        scope: SelectionScope,
        record: SelectionRecord,
        exists: bool,
    ) -> ServiceResult<()> {
        if let SelectionScope::Session(session) = scope {
            self.selection_changing(session, &record.selection);
        } else if exists && let SelectionScope::Project(project) = scope {
            let affected = self.db.update_project_selection(project, &record).await?;
            if !affected.is_empty()
                && let Some(sessions) = self.sessions.get().and_then(Weak::upgrade)
            {
                sessions.plugins_catalog_changed(affected).await;
            }
            return Ok(());
        }
        let write = if exists {
            WriteCmd::UpdatePluginSelection {
                scope,
                record,
                required: true,
            }
        } else {
            WriteCmd::InsertPluginSelection { scope, record }
        };
        self.db.write(write).await?;
        Ok(())
    }

    async fn project_record(&self, project: ProjectId) -> ServiceResult<Option<SelectionRecord>> {
        Ok(self
            .db
            .read(move |conn| {
                fleet_store::plugins::selection(conn, SelectionScope::Project(project))
            })
            .await?)
    }

    /// A project's default selection (empty when none was set).
    pub async fn project_selection(&self, project: ProjectId) -> ServiceResult<SelectionRecord> {
        Ok(self.project_record(project).await?.unwrap_or_default())
    }

    async fn checked_change(
        &self,
        current: &PluginSelection,
        mut change: SelectionChange,
        target: Option<Target>,
    ) -> ServiceResult<PluginSelection> {
        if let SelectionChange::Patch(patch) = &mut change {
            self.validate_mcp_patch(patch).await?;
            if !patch.extensions.is_empty() {
                self.check_extension_changes(current, &mut patch.extensions)
                    .await?;
            }
        }
        let mut approved = HashSet::new();
        if let SelectionChange::Patch(patch) = &change {
            let enabled = patch.extensions.iter();
            let enabled = enabled.filter(|change| matches!(change, ExtensionChange::Enable(_)));
            approved.extend(enabled.map(|change| CompactString::from(change.id())));
        }
        let mut next = change.apply(current);
        if next.enabled == current.enabled
            && next.disabled_skills == current.disabled_skills
            && next.mcp_servers == current.mcp_servers
        {
            next.validate_extensions().map_err(ServiceError::invalid)?;
        } else if let Some(target) = target {
            self.validate_for_target(&next, target).await?;
        } else {
            self.validate(&next).await?;
        }
        for approval in &mut next.extensions {
            let old = current.consent(&approval.id);
            let activated = target.is_some()
                && !current.is_enabled(&approval.id)
                && next.enabled.contains(&approval.id)
                && !approval.stale
                && approval.matches(&self.get(&approval.id).await?);
            // The person's own approval is not a copy, also when the values are equal.
            let replaces_copy = approved.contains(&approval.id)
                && old.is_some_and(|old| {
                    old.stamp.pending_from.is_some() || old.stamp.inherited_from.is_some()
                });
            stamp(approval, old, activated || replaces_copy);
            if let Some(old) = old.filter(|_| replaces_copy) {
                approval.stamp.pending_from = None;
                let still_ready = !activated && !old.stale && old.stamp.inherited_from.is_some();
                approval.stamp.seen = still_ready && old.stamp.seen && approval.mode == old.mode;
            }
        }
        Ok(next)
    }

    pub(crate) fn close_approvals(&self, conn: u64) {
        self.approval_lists.lock().retain(|list| list.conn != conn);
    }

    pub(crate) async fn approvals(
        &self,
        ctx: &crate::ctx::RequestCtx,
        after: Option<ApprovalCursor>,
    ) -> ServiceResult<ApprovalPage> {
        let closed = || ServiceError::conflict("The list is no longer open, load it again.");
        let mut built = None;
        if after.is_none() {
            let guard = self.selection_lock().lock_owned().await;
            if ctx.cancel.is_cancelled() {
                return Err(closed());
            }
            ApprovalList::reserve(&mut self.approval_lists.lock(), ctx.conn)?;
            let cancel = ctx.cancel.clone();
            let check = move || {
                if cancel.is_cancelled() {
                    return Err(fleet_store::StoreError::ReadTask("cancelled".into()));
                }
                Ok(())
            };
            built = Some(
                self.db
                    .read(move |conn| Ok((guard, fleet_store::plugins::approvals(conn, check)?)))
                    .await
                    .map_err(|error| match error {
                        fleet_store::StoreError::Exhausted(message) => {
                            ServiceError::new(fleet_protocol::ErrorCode::ResourceExhausted, message)
                        }
                        other => other.into(),
                    })?,
            );
        }
        let mut lists = self.approval_lists.lock();
        if ctx.cancel.is_cancelled() {
            return Err(closed());
        }
        let mut pages = if let Some((_guard, pages)) = built {
            pages
        } else {
            let index = lists
                .iter()
                .position(|list| list.conn == ctx.conn && Some(&list.next) == after.as_ref())
                .ok_or_else(closed)?;
            lists.remove(index).pages
        };
        let data = pages.pop_front().ok_or_else(closed)?;
        let page: ApprovalPage = serde_json::from_slice(&data)
            .map_err(|error| ServiceError::internal(error.to_string()))?;
        if let Some(next) = page.next.clone() {
            lists.push(ApprovalList {
                conn: ctx.conn,
                next,
                last_read: tokio::time::Instant::now(),
                pages,
            });
        }
        Ok(page)
    }

    pub(crate) async fn edit_approval(
        &self,
        key: ApprovalKey,
        action: ApprovalAction,
    ) -> ServiceResult<String> {
        let guard = self.selection_lock.lock().await;
        let scope = match key.scope {
            ApprovalScope::Project(id) => SelectionScope::Project(id),
            ApprovalScope::Session(id) => SelectionScope::Session(id),
        };
        let conflict = || ServiceError::conflict("The approval changed. Refresh the list.");
        let mut record = self
            .db
            .read(move |conn| fleet_store::plugins::selection(conn, scope))
            .await?
            .filter(|row| row.generation == key.generation)
            .ok_or_else(conflict)?;
        let selection = &mut record.selection;
        let index = selection
            .extensions
            .iter()
            .position(|item| item.id == key.id)
            .ok_or_else(conflict)?;
        if !selection.extensions[index].matches(&self.get(&key.id).await?) {
            return Err(conflict());
        }
        match action {
            ApprovalAction::Seen => selection.extensions[index].stamp.seen = true,
            ApprovalAction::Disable => {
                selection.extensions.remove(index);
                record.generation = record.generation.checked_add(1).ok_or_else(conflict)?;
            }
        }
        if action == ApprovalAction::Seen {
            let write = WriteCmd::UpdatePluginSelection {
                scope,
                record,
                required: true,
            };
            self.db.write(write).await?;
        } else {
            self.save_selection(scope, record, true).await?;
        }
        let message = match (action, scope) {
            (ApprovalAction::Seen, _) => "Marked as seen".to_owned(),
            (_, SelectionScope::Session(_)) => "Session approval disabled".to_owned(),
            (_, SelectionScope::Project(project)) => self.copy_report(project, vec![key.id]).await,
        };
        drop(guard);
        match scope {
            SelectionScope::Project(project) => {
                self.catalogs.announce(Catalog::ProjectPlugins { project });
            }
            SelectionScope::Session(session) => {
                if let Some(sessions) = self.sessions.get().and_then(Weak::upgrade) {
                    sessions.plugins_catalog_changed(vec![session]).await;
                }
            }
        }
        Ok(message)
    }

    pub(crate) async fn copy_report(&self, project: ProjectId, ids: Vec<CompactString>) -> String {
        if ids.is_empty() {
            return String::new();
        }
        let counts = self.db.read(session_approval_counts).await;
        ids.into_iter().map(|id| {
            let copies = counts.as_ref().map_or_else(
                |_| "count unavailable".to_owned(),
                |map| summary(map, project, &id),
            );
            format!("{id}: session approvals: {copies}. List: fleet plugin approvals. Remove each: fleet session plugins <session> --disable-extension {id}")
        }).collect::<Vec<_>>().join("\n")
    }

    async fn check_extension_changes(
        &self,
        current: &PluginSelection,
        changes: &mut [ExtensionChange],
    ) -> ServiceResult<()> {
        if changes.len() > MAX_ENABLED_PLUGINS {
            return Err(ServiceError::invalid("too many extension changes"));
        }
        let mut seen = HashSet::new();
        let mut reviews = Vec::new();
        for change in changes {
            let id = change.id();
            if id.is_empty()
                || id.len() > 20
                || id.starts_with('-')
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            {
                return Err(ServiceError::invalid("invalid extension ID"));
            }
            if !seen.insert(CompactString::from(id)) {
                return Err(ServiceError::invalid(
                    "specify only one change per extension",
                ));
            }
            let mode_only = matches!(change, ExtensionChange::SetMode(_));
            let (ExtensionChange::Enable(review) | ExtensionChange::SetMode(review)) = change
            else {
                continue;
            };
            if review.stale || review.grants.len() > 2 || review.digest.len() != 64 {
                return Err(ServiceError::invalid("invalid extension review"));
            }
            review.grants.sort_unstable();
            if mode_only
                && !current.consent(&review.id).is_some_and(|saved| {
                    saved.is_supported()
                        && !saved.stale
                        && saved.digest == review.digest
                        && saved.grants == review.grants
                })
            {
                return Err(ServiceError::invalid(
                    "enable the current extension before changing its mode",
                ));
            }
            reviews.push(review.clone());
        }
        if !reviews.is_empty()
            && !self
                .db
                .read(move |conn| {
                    for review in reviews {
                        let entry = fleet_store::plugins::get(conn, &review.id)?;
                        if !entry.as_ref().is_some_and(|entry| review.matches(entry)) {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })
                .await?
        {
            return Err(ServiceError::invalid(
                "check the extension digest, grants and mode with `fleet plugin skills`, then enable the current member",
            ));
        }
        Ok(())
    }

    /// Applies `change` to a project's default selection (validated; the
    /// generation moves, and the change is announced, only when the
    /// selection does).
    pub async fn change_project_selection(
        &self,
        project: ProjectId,
        change: SelectionChange,
    ) -> ServiceResult<SelectionRecord> {
        let _guard = self.selection_lock.lock().await;
        self.change_project_locked(project, change).await
    }

    pub(crate) async fn change_project_locked(
        &self,
        project: ProjectId,
        change: SelectionChange,
    ) -> ServiceResult<SelectionRecord> {
        let current = self.project_record(project).await?;
        let exists = current.is_some();
        let current = current.unwrap_or_default();
        let next = self
            .checked_change(&current.selection, change, None)
            .await?;
        if next == current.selection {
            if self
                .db
                .read(move |conn| fleet_store::projects::get(conn, project))
                .await?
                .is_none()
            {
                return Err(ServiceError::conflict(
                    "plugin selection owner no longer exists",
                ));
            }
            return Ok(current);
        }
        let record = SelectionRecord {
            selection: next,
            generation: current.generation + 1,
        };
        self.save_selection(SelectionScope::Project(project), record.clone(), exists)
            .await?;
        self.catalogs.announce(Catalog::ProjectPlugins { project });
        Ok(record)
    }

    /// Applies `change` to a session's selection. Returns the stored record
    /// and whether the selection changed (the generation moves only then).
    pub(crate) async fn change_session_selection(
        &self,
        session: SessionId,
        target: Target,
        change: SelectionChange,
    ) -> ServiceResult<(SelectionRecord, bool)> {
        let _guard = self.selection_lock.lock().await;
        let current = self.session_selection(session).await?;
        let exists = current.is_some();
        let current = current.unwrap_or_default();
        let next = self
            .checked_change(&current.selection, change, Some(target))
            .await?;
        if next == current.selection {
            return Ok((current, false));
        }
        let record = SelectionRecord {
            selection: next,
            generation: current.generation + 1,
        };
        self.save_selection(SelectionScope::Session(session), record.clone(), exists)
            .await?;
        Ok((record, true))
    }

    /// Checks that every plugin and skill a selection names exists in the
    /// catalog, and validates `LinkFarm` destinations for plugins that `target`
    /// links.
    pub(crate) async fn validate_for_target(
        &self,
        selection: &PluginSelection,
        target: Target,
    ) -> ServiceResult<()> {
        let catalog = self.validate_catalog(selection).await?;
        if target.links && !selection.enabled.is_empty() {
            let linked = selection.enabled.iter().filter_map(|name| {
                let entry = catalog.get(name)?;
                target.layout_for(entry).map(|_| name.as_str())
            });
            LinkFarm::validate_names(linked).map_err(|e| {
                ServiceError::invalid(format!("conflicting plugin link names: {e}"))
            })?;
        }
        Ok(())
    }

    /// Checks that every plugin and skill a selection names exists in the
    /// catalog.
    pub async fn validate(&self, selection: &PluginSelection) -> ServiceResult<()> {
        self.validate_catalog(selection).await.map(|_| ())
    }

    async fn validate_catalog(
        &self,
        selection: &PluginSelection,
    ) -> ServiceResult<HashMap<CompactString, PluginEntry>> {
        selection.validate().map_err(ServiceError::invalid)?;
        if selection.enabled.is_empty()
            && selection.disabled_skills.is_empty()
            && selection.mcp_servers.is_empty()
        {
            return Ok(HashMap::new());
        }
        let catalog = if !selection.enabled.is_empty() || !selection.disabled_skills.is_empty() {
            let (entries, unreadable) = self.db.read(catalog).await?;
            let catalog: HashMap<_, _> = entries.into_iter().map(|e| (e.name.clone(), e)).collect();
            for name in &selection.enabled {
                if unreadable.contains(name.as_str()) {
                    return Err(unreadable_entry(name));
                }
                if !catalog.contains_key(name) {
                    return Err(ServiceError::invalid(format!(
                        "unknown plugin `{name}`; add it to the catalog first"
                    )));
                }
            }
            for skill in &selection.disabled_skills {
                if unreadable.contains(skill.plugin.as_str()) {
                    continue;
                }
                let entry = catalog.get(&skill.plugin).ok_or_else(|| {
                    ServiceError::invalid(format!("unknown plugin `{}`", skill.plugin))
                })?;
                if !entry.inventory.has_member(&skill.skill) {
                    return Err(ServiceError::invalid(format!(
                        "plugin `{}` has no skill, command or agent called `{}`",
                        skill.plugin, skill.skill
                    )));
                }
            }
            catalog
        } else {
            HashMap::new()
        };
        if !selection.mcp_servers.is_empty() {
            let mcp_catalog: HashSet<CompactString> = self
                .db
                .read(fleet_store::mcp_servers::list)
                .await?
                .into_iter()
                .map(|entry| entry.config.name.as_str().into())
                .collect();
            for name in &selection.mcp_servers {
                if !mcp_catalog.contains(name) {
                    return Err(ServiceError::invalid(format!(
                        "unknown MCP server `{name}`; add it to the catalog first"
                    )));
                }
            }
        }
        Ok(catalog)
    }

    async fn validate_mcp_patch(&self, patch: &PluginPatch) -> ServiceResult<()> {
        if patch.enable_mcp.is_empty() && patch.disable_mcp.is_empty() {
            return Ok(());
        }
        let catalog: HashSet<CompactString> = self
            .db
            .read(fleet_store::mcp_servers::list)
            .await?
            .into_iter()
            .map(|entry| entry.config.name.as_str().into())
            .collect();
        for name in patch.enable_mcp.iter().chain(&patch.disable_mcp) {
            if name
                .parse::<fleet_core::mcp_servers::McpServerName>()
                .is_err()
            {
                return Err(ServiceError::invalid(format!(
                    "invalid MCP server name `{name}`"
                )));
            }
            if !catalog.contains(name) {
                return Err(ServiceError::invalid(format!(
                    "unknown MCP server `{name}`; add it to the catalog first"
                )));
            }
        }
        Ok(())
    }

    // ---- materialization ---------------------------------------------------

    /// Builds the [`PluginSet`] and pins its roots without publishing links.
    pub(crate) async fn materialize(
        self: &Arc<Self>,
        lease: &Arc<PluginLease>,
        target: Target,
        selection: &PluginSelection,
    ) -> ServiceResult<Materialized> {
        let (entries, unreadable) = self.db.read(catalog).await?;
        let catalog: HashMap<_, _> = entries.into_iter().map(|e| (e.name.clone(), e)).collect();
        let service = Arc::clone(self);
        let lease = Arc::clone(lease);
        let selection = selection.clone();
        tokio::task::spawn_blocking(move || {
            service.materialize_blocking(&lease, target, &selection, &catalog, &unreadable)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("plugin materialization task failed: {e}")))?
    }

    fn materialize_blocking(
        &self,
        lease: &Arc<PluginLease>,
        target: Target,
        selection: &PluginSelection,
        catalog: &HashMap<CompactString, PluginEntry>,
        unreadable: &BTreeSet<String>,
    ) -> ServiceResult<Materialized> {
        let mut warnings = Vec::new();
        let mut built: Vec<(&CompactString, Arc<EffectivePlugin>, PathBuf)> = Vec::new();
        let mut names = HashSet::new();
        lease.unreadable.lock().clear();
        for name in &selection.enabled {
            if unreadable.contains(name.as_str()) {
                let text = format!("plugin `{name}` is unreadable; this session runs WITHOUT it");
                lease.unreadable.lock().push(text.clone());
                warnings.insert(0, text);
                continue;
            }
            let Some(entry) = catalog.get(name) else {
                warnings.push(format!(
                    "plugin `{name}` is not in the catalog any more and was skipped"
                ));
                continue;
            };
            let Some(layout) = target.layout_for(entry) else {
                warnings.push(format!(
                    "plugin `{name}` is native to Antigravity and was skipped"
                ));
                continue;
            };
            ensure_replaceable(entry)?;
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(ServiceError::invalid(format!(
                    "selected plugins share the name `{name}` (letter case ignored)"
                )));
            }
            let source = plugin_ref(entry)?;
            let disabled: BTreeSet<String> =
                selection.disabled_of(name).map(str::to_owned).collect();
            let effective =
                match self.effective(&source, layout, &disabled, target.layout == Layout::Agy) {
                    Ok(effective) => effective,
                    Err(EffectiveError::Plugin(error @ PluginError::ConflictingNativeSkill(_))) => {
                        warnings.push(format!("plugin `{name}` was skipped: {error}"));
                        continue;
                    }
                    Err(EffectiveError::Projection(error @ ProjectionError::AgentsMcpPath(_))) => {
                        warnings.push(format!("plugin `{name}` was skipped: {error}"));
                        continue;
                    }
                    Err(error) => {
                        return Err(ServiceError::internal(format!(
                            "building plugin `{name}` for the harness: {error}"
                        )));
                    }
                };
            warnings.extend(effective.warnings.iter().map(|w| format!("{name}: {w}")));
            // MCP declarations are written against the plugin as authored, so
            // `${CLAUDE_PLUGIN_ROOT}` is the stored root: stable across skill
            // choices, which keeps a skill toggle from looking like a change
            // of the plugin's MCP servers.
            if selection.consent(name).is_some() && selection.active_extension(entry).is_none() {
                warnings.push(format!(
                    "extension `{name}` changed during preparation and needs new consent"
                ));
            }
            built.push((name, effective, self.store.root_path(&source)));
        }

        let mut change = LeaseChange {
            lease: Arc::clone(lease),
            pins: Vec::new(),
            links: BTreeMap::new(),
        };
        let mut state = lease.state.lock();
        // Stubs for links this lease handed out that are now switched off, so
        // a harness that already loaded the path sees an empty plugin.
        let mut stubs: Vec<(String, PluginRef)> = Vec::new();
        let mut restart_required = false;
        if target.links {
            LinkFarm::validate_names(built.iter().map(|(n, _, _)| n.as_str())).map_err(|e| {
                ServiceError::invalid(format!("conflicting plugin link names: {e}"))
            })?;
            for linked in state.linked.keys() {
                if !built.iter().any(|(n, _, _)| n.as_str() == linked) {
                    let stub = stub_root(&self.store, target.layout, linked).map_err(|e| {
                        ServiceError::internal(format!("preparing a stub for `{linked}`: {e}"))
                    })?;
                    stubs.push((linked.clone(), stub));
                }
            }
            if LinkFarm::validate_names(
                built
                    .iter()
                    .map(|(n, _, _)| n.as_str())
                    .chain(stubs.iter().map(|(n, _)| n.as_str())),
            )
            .is_err()
            {
                restart_required = true;
            }
        }
        if restart_required {
            drop(state);
            return Ok(Materialized {
                change,
                set: PluginSet {
                    fingerprint: String::new(),
                    roots: Vec::new(),
                    mcp_servers: Vec::new(),
                },
                warnings,
                command_selection: target.command_selection(selection, catalog.values()),
                restart_required: true,
            });
        }
        let mut pins: Vec<PluginRef> = built.iter().map(|(_, e, _)| e.plugin).collect();
        pins.extend(stubs.iter().map(|(_, s)| *s));
        pins.sort_by_key(PluginRef::id);
        pins.dedup_by_key(|p| p.id());
        // Pin the new roots before releasing the old ones.
        for plugin in pins {
            self.store
                .pin(&plugin, &lease.owner)
                .map_err(|e| ServiceError::internal(format!("pinning a plugin root: {e}")))?;
            change.pins.push(plugin);
        }

        let mut roots = Vec::with_capacity(built.len());
        let mut mcp_servers = Vec::new();
        for (name, effective, authored) in &built {
            let direct = self.store.root_path(&effective.plugin);
            if target.links {
                let link = link_path(&self.store, &mut state, lease, name)?;
                change.links.insert(name.to_string(), direct);
                roots.push(link);
            } else {
                change.links.insert(name.to_string(), direct.clone());
                roots.push(direct);
            }
            for server in &effective.mcp_servers {
                mcp_servers.push(mcp_spec(name, server, authored, &mut warnings));
            }
        }
        for (name, stub) in &stubs {
            let root = self.store.root_path(stub);
            change.links.insert(name.clone(), root);
        }
        drop(state);

        let fingerprint = fingerprint(
            target,
            built.iter().map(|(n, e, _)| (n.as_str(), e.plugin.id())),
            &mcp_servers,
        );
        Ok(Materialized {
            change,
            set: PluginSet {
                fingerprint,
                roots,
                mcp_servers,
            },
            warnings,
            command_selection: target.command_selection(selection, catalog.values()),
            restart_required: false,
        })
    }

    /// The effective root of `source` for `layout` without `disabled`.
    fn effective(
        &self,
        source: &PluginRef,
        layout: Layout,
        disabled: &BTreeSet<String>,
        copy_for_agents: bool,
    ) -> Result<Arc<EffectivePlugin>, fleet_plugins::EffectiveError> {
        let mut hasher = Sha256::new();
        hasher.update(source.id().as_bytes());
        hasher.update([layout as u8, u8::from(copy_for_agents)]);
        for name in disabled {
            hasher.update(name.as_bytes());
            hasher.update([0]);
        }
        let key = HEXLOWER.encode(&hasher.finalize());
        if let Some(hit) = self.memo.lock().get(&key)
            && self.store.contains(&hit.plugin)
        {
            return Ok(Arc::clone(hit));
        }
        let built = Arc::new(if copy_for_agents {
            build_effective_for_agents_dir(&self.store, source, layout, disabled)?
        } else {
            build_effective(&self.store, source, layout, disabled)?
        });
        let mut memo = self.memo.lock();
        if memo.len() >= MEMO_CAPACITY {
            memo.clear();
        }
        memo.insert(key, Arc::clone(&built));
        Ok(built)
    }
}

/// The result of [`PluginService::materialize`].
#[derive(Debug)]
pub(crate) struct Materialized {
    pub(crate) change: LeaseChange,
    /// What to hand the harness.
    pub(crate) set: PluginSet,
    /// Problems worth showing to the user (never secrets).
    pub(crate) warnings: Vec<String>,
    /// The Antigravity selection that this report may be shared with.
    pub(crate) command_selection: Option<[u8; 32]>,
    /// True when the active selection collides with retired links in this lease
    /// and requires a fresh harness and link farm.
    pub(crate) restart_required: bool,
}

fn link_path(
    store: &PluginStore,
    state: &mut LeaseState,
    lease: &PluginLease,
    name: &str,
) -> ServiceResult<PathBuf> {
    if state.farm.is_none() {
        state.farm = Some(LinkFarm::create(store.base(), &lease.owner).map_err(|e| {
            ServiceError::internal(format!("creating the plugin link directory: {e}"))
        })?);
    }
    let Some(farm) = &state.farm else {
        return Err(ServiceError::internal("plugin link directory vanished"));
    };
    Ok(farm.path_of(name))
}

/// One harness's claim on plugin roots: the roots it pins and, for harnesses
/// that re-read plugin directories, its link farm. Pins are released and the
/// links removed when the lease is dropped (the harness is gone).
pub(crate) struct PluginLease {
    #[cfg(test)]
    pub(crate) released: CancellationToken,
    store: PluginStore,
    owner: String,
    state: Mutex<LeaseState>,
    /// What the session runs without: said again at each turn start.
    pub(crate) unreadable: Mutex<Vec<String>>,
}

#[derive(Default)]
struct LeaseState {
    pinned: Vec<PluginRef>,
    farm: Option<LinkFarm>,
    linked: BTreeMap<String, PathBuf>,
}

impl LeaseState {
    fn publish_links(&self, links: &BTreeMap<String, PathBuf>) -> ServiceResult<()> {
        for (name, target) in links {
            if self.linked.get(name) == Some(target) {
                continue;
            }
            let Some(farm) = &self.farm else {
                return Err(ServiceError::internal("plugin link directory vanished"));
            };
            farm.point(name, target).map_err(|error| {
                ServiceError::internal(format!("linking plugin `{name}`: {error}"))
            })?;
        }
        Ok(())
    }

    fn retain_both_pins(&mut self, staged: &mut Vec<PluginRef>) {
        self.pinned.append(staged);
        self.pinned.sort_by_key(PluginRef::id);
        self.pinned.dedup_by_key(|pin| pin.id());
    }
}

#[derive(Debug)]
pub(crate) struct LeaseChange {
    lease: Arc<PluginLease>,
    pins: Vec<PluginRef>,
    links: BTreeMap<String, PathBuf>,
}

impl LeaseChange {
    pub(crate) fn claude_roots(&self, launch_links: &[PathBuf]) -> Option<Vec<PathBuf>> {
        let state = self.lease.state.lock();
        if state
            .linked
            .iter()
            .any(|(name, root)| self.links.get(name) != Some(root))
        {
            return None;
        }
        let mut roots = Vec::with_capacity(self.links.len());
        for (name, target) in &self.links {
            let link = state.farm.as_ref().map(|farm| farm.path_of(name));
            roots.push(match link {
                Some(link) if launch_links.contains(&link) => link,
                _ => target.clone(),
            });
        }
        Some(roots)
    }

    pub(crate) fn retain_both_pins(mut self) {
        self.lease.state.lock().retain_both_pins(&mut self.pins);
    }

    pub(crate) async fn commit(self) -> ServiceResult<()> {
        tokio::task::spawn_blocking(move || self.publish())
            .await
            .map_err(|error| {
                ServiceError::internal(format!("plugin publish task failed: {error}"))
            })?
    }

    fn publish(mut self) -> ServiceResult<()> {
        let mut state = self.lease.state.lock();
        if state.farm.is_some()
            && let Err(error) = state.publish_links(&self.links)
        {
            state.retain_both_pins(&mut self.pins);
            return Err(error);
        }
        std::mem::swap(&mut state.pinned, &mut self.pins);
        state.linked = std::mem::take(&mut self.links);
        Ok(())
    }
}

impl Drop for LeaseChange {
    fn drop(&mut self) {
        let state = self.lease.state.lock();
        for pin in &self.pins {
            if !state.pinned.iter().any(|active| active.id() == pin.id()) {
                let _ = self.lease.store.unpin(pin, &self.lease.owner);
            }
        }
    }
}

impl PluginLease {
    /// A lease for `session` with nothing pinned yet.
    pub(crate) fn new(service: &PluginService, session: SessionId) -> Arc<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};
        // Unique per lease: a session that is parked and resumed gets a new
        // lease while the old one may still be dropping, also in a fleetd that
        // is ending, and the two must not release each other's pins.
        static LEASES: AtomicU64 = AtomicU64::new(0);
        Arc::new(Self {
            #[cfg(test)]
            released: CancellationToken::new(),
            store: service.store.clone(),
            owner: format!(
                "session:{session}:{}:{}",
                std::process::id(),
                LEASES.fetch_add(1, Ordering::Relaxed)
            ),
            state: Mutex::new(LeaseState::default()),
            unreadable: Mutex::default(),
        })
    }

    /// A lease on `store` for `owner` that no service created (tests).
    #[cfg(test)]
    pub(crate) fn detached(store: PluginStore, owner: &str) -> Arc<Self> {
        Arc::new(Self {
            released: CancellationToken::new(),
            store,
            owner: owner.to_owned(),
            state: Mutex::new(LeaseState::default()),
            unreadable: Mutex::default(),
        })
    }
}

impl std::fmt::Debug for PluginLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginLease")
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

impl Drop for PluginLease {
    fn drop(&mut self) {
        let ended = EndedLease {
            #[cfg(test)]
            _release: self.released.clone().drop_guard(),
            store: self.store.clone(),
            owner: std::mem::take(&mut self.owner),
            state: std::mem::take(self.state.get_mut()),
        };
        // A slow disk must not hold an async worker. A runtime that stops
        // drops the task instead of running it: that cleans up as well.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || drop(ended));
        }
    }
}

/// What a dropped lease still holds on disk; its drop removes it (blocking).
struct EndedLease {
    #[cfg(test)]
    _release: tokio_util::sync::DropGuard,
    store: PluginStore,
    owner: String,
    state: LeaseState,
}

impl Drop for EndedLease {
    fn drop(&mut self) {
        for plugin in self.state.pinned.drain(..) {
            if let Err(e) = self.store.unpin(&plugin, &self.owner) {
                tracing::debug!(error = %e, "releasing a plugin pin failed");
            }
        }
        // The link farm removes its directory when dropped with the state.
    }
}

// ---- helpers ---------------------------------------------------------------

fn catalog_owner(name: &str) -> String {
    format!("catalog:{name}")
}

/// The [`PluginRef`] of a catalog entry's stored root.
pub(crate) fn plugin_ref(entry: &PluginEntry) -> ServiceResult<PluginRef> {
    let id: RootId = entry
        .root
        .parse()
        .map_err(|e| ServiceError::internal(format!("catalog entry `{}`: {e}", entry.name)))?;
    let mut layouts = fleet_plugins::LayoutSet::EMPTY;
    for kind in &entry.layouts {
        layouts = layouts.with(layout_of(*kind));
    }
    if entry.agy_layout {
        layouts = layouts.with(Layout::Agy);
    }
    Ok(PluginRef::from_parts(id, layouts))
}

const fn layout_of(kind: PluginLayoutKind) -> Layout {
    match kind {
        PluginLayoutKind::Claude => Layout::Claude,
        PluginLayoutKind::Codex => Layout::Codex,
        PluginLayoutKind::Source => Layout::Source,
    }
}

const fn kind_of(layout: Layout) -> Option<PluginLayoutKind> {
    match layout {
        Layout::Claude => Some(PluginLayoutKind::Claude),
        Layout::Codex => Some(PluginLayoutKind::Codex),
        Layout::Source => Some(PluginLayoutKind::Source),
        Layout::Agy => None,
    }
}

/// Plugin names become CLI arguments, link names and config keys.
fn valid_plugin_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_PLUGIN_NAME
        && !name.starts_with(['.', '-'])
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// The message for a failed clone: what was cloned and why it failed, in
/// git's own words. The command line (which holds the scratch directory) is
/// left out.
fn clone_failure(url: &str, rev: Option<&str>, error: &fleet_git::GitError) -> String {
    use fleet_git::GitError;
    let what = match rev {
        Some(rev) => format!("{} at `{rev}`", redact(url)),
        None => redact(url),
    };
    let why = match error {
        GitError::Failed { stderr, .. } if !stderr.trim().is_empty() => format!(
            "{} Check the URL, the revision and your access to the repository.",
            stderr.trim()
        ),
        GitError::Timeout { timeout, .. } => format!("timed out after {timeout:?}"),
        GitError::Spawn { .. } => "git could not be started; is it installed?".to_owned(),
        _ => "git failed".to_owned(),
    };
    format!("cloning {what}: {why}")
}

async fn discard_dir(dir: PathBuf) {
    if let Err(e) = tokio::fs::remove_dir_all(&dir).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::debug!(dir = %dir.display(), error = %e, "could not remove scratch directory");
    }
}

#[cfg(windows)]
fn slash_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

#[cfg(not(windows))]
fn slash_path(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn join_subdir(base: Option<&str>, rel: &Path) -> String {
    let rel = slash_path(rel);
    let base = base.map(|b| slash_path(Path::new(b)));
    let base = base.as_deref().map(|b| b.trim_end_matches('/'));
    match base {
        Some(base) if !base.is_empty() => format!("{base}/{rel}"),
        _ => rel,
    }
}

/// How a directory is named in a message: the path inside the clone for a
/// repository source (the scratch clone's own path is no use to the user),
/// the path itself otherwise.
fn display_dir(clone: Option<&Path>, dir: &Path) -> String {
    let Some(clone) = clone else {
        return dir.display().to_string();
    };
    match dir.strip_prefix(clone) {
        Ok(rel) if rel.as_os_str().is_empty() => "the repository root".to_owned(),
        Ok(rel) => format!("`{}`", slash_path(rel)),
        Err(_) => dir.display().to_string(),
    }
}

/// A source for a message: a repository URL is stripped of credentials.
fn describe_source(source: &PluginSource) -> String {
    match source {
        PluginSource::Path { path, .. } => path.display().to_string(),
        PluginSource::Git { url, rev, subdir } => {
            let mut text = redact(url);
            if let Some(rev) = rev {
                text.push('@');
                text.push_str(rev);
            }
            if let Some(subdir) = subdir {
                text.push('#');
                text.push_str(subdir);
            }
            text
        }
    }
}

/// The source the catalog records for the plugin at `candidate`, one of the
/// plugin directories of the marketplace at `root` that was read from
/// `source`.
fn candidate_source(source: &PluginSource, root: &Path, candidate: &Path) -> PluginSource {
    match source {
        PluginSource::Path { .. } => PluginSource::Path {
            path: candidate.to_path_buf(),
            root: Some(root.to_path_buf()),
        },
        PluginSource::Git { .. } if root == candidate => source.clone(),
        PluginSource::Git { url, rev, subdir } => PluginSource::Git {
            url: url.clone(),
            rev: rev.clone(),
            subdir: Some(join_subdir(
                subdir.as_deref(),
                candidate.strip_prefix(root).unwrap_or(candidate),
            )),
        },
    }
}

fn marketplace_duplicate_names<'a>(
    entries: impl Iterator<Item = &'a PluginEntry>,
) -> BTreeSet<CompactString> {
    let mut seen = HashSet::new();
    entries
        .map(|entry| entry.name.to_ascii_lowercase())
        .filter(|name| !seen.insert(name.clone()))
        .collect()
}

struct MarketplaceSources {
    authored: PathBuf,
    generated: PathBuf,
    names: HashSet<String>,
}

impl MarketplaceSources {
    fn new(root: &Path) -> Self {
        Self {
            authored: root.join("plugins"),
            generated: root.join("claude-plugins"),
            names: HashSet::new(),
        }
    }

    fn suppresses(
        &self,
        path: &Path,
        inspected: &Inspected,
        layouts: fleet_plugins::LayoutSet,
    ) -> bool {
        path.parent() == Some(self.generated.as_path())
            && layouts.contains(Layout::Agy)
            && layouts.contains(Layout::Claude)
            && self.names.contains(&inspected.parsed.manifest.name)
    }

    fn remember(&mut self, path: &Path, inspected: &Inspected, layouts: fleet_plugins::LayoutSet) {
        if path.parent() == Some(self.authored.as_path()) && layouts.contains(Layout::Source) {
            self.names.insert(inspected.parsed.manifest.name.clone());
        }
    }
}

fn skipped_candidate(dir: &Path, candidate: &Path, reason: String) -> SkippedPlugin {
    SkippedPlugin {
        path: slash_path(candidate.strip_prefix(dir).unwrap_or(candidate)),
        reason,
    }
}

/// A plugin directory read and parsed, not yet stored.
struct Inspected {
    files: FileMap,
    parsed: Plugin,
    mcp: Vec<McpServer>,
    extension: Option<Vec<String>>,
    warnings: Vec<String>,
}

/// Reads `dir` as a plugin: layout, manifest, inventory, MCP declarations.
/// Stores nothing. `label` names the directory in error messages.
fn inspect_blocking(dir: &Path, label: &str) -> ServiceResult<Inspected> {
    let (mut files, problem) = read_catalog_dir(dir)
        .map_err(|e| ServiceError::invalid(format!("reading {label}: {e}")))?;
    let layouts = detect_layouts(&files);
    // Same preference as `Plugin::detect`: Claude, Codex, Source, Antigravity.
    let Some(layout) = layouts.iter().next() else {
        let hint = if marketplace_candidates(dir).is_empty() {
            ""
        } else {
            "; it looks like a marketplace (a directory of plugins): add it as a marketplace instead"
        };
        return Err(ServiceError::invalid(format!(
            "{label} is not a plugin: expected `.claude-plugin/plugin.json`, `.codex-plugin/plugin.json`, \
             `plugin.yaml`, `plugin.json` or `.antigravity-plugin/plugin.json`{hint}"
        )));
    };
    let parsed = Plugin::parse(&files, layout)
        .map_err(|e| ServiceError::invalid(format!("{label}: {e}")))?;
    let name = &parsed.manifest.name;
    if !valid_plugin_name(name) {
        return Err(ServiceError::invalid(format!(
            "plugin name `{name}` must be 1-{MAX_PLUGIN_NAME} characters of letters, digits, `-`, `_` or `.`, \
             and must not start with `.` or `-`"
        )));
    }
    let mut warnings = parsed.warnings.clone();
    let extension = match problem.map_or_else(|| validate_extension(&files, name), Err) {
        Ok(present) => present,
        Err(error) => {
            strip_extension_files(&mut files);
            warnings.push(format!("{EXTENSION_WARNING_PREFIX}{error}"));
            None
        }
    };
    let mcp = match declared_mcp_servers(&files, layout) {
        Ok(servers) => servers,
        Err(e) => {
            warnings.push(format!("MCP declarations could not be read: {e}"));
            Vec::new()
        }
    };
    Ok(Inspected {
        files,
        parsed,
        mcp,
        extension,
        warnings,
    })
}

/// [`inspect_blocking`] plus the checks and the content id a publish would
/// use, without publishing: what a preview needs.
fn preview_blocking(dir: &Path, label: &str) -> ServiceResult<(Inspected, PluginRef)> {
    let inspected = inspect_blocking(dir, label)?;
    FileMapLimits::default()
        .check(&inspected.files)
        .map_err(|e| ServiceError::invalid(format!("ingesting {label}: {e}")))?;
    let plugin = PluginRef::for_files(&inspected.files);
    Ok((inspected, plugin))
}

/// Reads `dir` and publishes it; builds the catalog entry.
fn ingest_blocking(
    store: &PluginStore,
    dir: &Path,
    label: &str,
    source: PluginSource,
) -> ServiceResult<PluginEntry> {
    let inspected = inspect_blocking(dir, label)?;
    publish_inspected(store, &inspected, label, source)
}

fn publish_inspected(
    store: &PluginStore,
    inspected: &Inspected,
    label: &str,
    source: PluginSource,
) -> ServiceResult<PluginEntry> {
    let plugin = store
        .ingest_map(&inspected.files)
        .map_err(|e| ServiceError::invalid(format!("ingesting {label}: {e}")))?;
    Ok(entry_of(inspected, source, &plugin))
}

/// The catalog entry for an inspected plugin whose content is `plugin`.
fn entry_of(inspected: &Inspected, source: PluginSource, plugin: &PluginRef) -> PluginEntry {
    let parsed = &inspected.parsed;
    let members = |items: &[(String, String)]| -> Vec<PluginMember> {
        let mut out: Vec<PluginMember> = items
            .iter()
            .map(|(name, description)| PluginMember {
                name: name.as_str().into(),
                description: description.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out.dedup_by(|a, b| a.name == b.name);
        out
    };
    let inventory = PluginInventory {
        skills: members(
            &parsed
                .skills
                .iter()
                .map(|s| (s.name.clone(), s.description.clone()))
                .collect::<Vec<_>>(),
        ),
        commands: members(
            &parsed
                .commands
                .iter()
                .map(|m| (m.name.clone(), m.description.clone()))
                .collect::<Vec<_>>(),
        ),
        agents: members(
            &parsed
                .agents
                .iter()
                .map(|m| (m.name.clone(), m.description.clone()))
                .collect::<Vec<_>>(),
        ),
        mcp_servers: inspected
            .mcp
            .iter()
            .map(|s| PluginMcpServer {
                name: s.name.as_str().into(),
                transport: transport_kind(&s.transport).into(),
            })
            .collect(),
        hooks: u32::try_from(parsed.hooks.len()).unwrap_or(u32::MAX),
        extension: inspected.extension.as_ref().map(|grants| PluginExtension {
            id: parsed.manifest.name.as_str().into(),
            executable: true,
            grants: Some(grants.clone()),
        }),
    };
    PluginEntry {
        builtin: false,
        name: parsed.manifest.name.as_str().into(),
        version: parsed.manifest.version.clone(),
        description: parsed.manifest.description.clone(),
        source,
        root: plugin.id().to_hex(),
        layouts: plugin.layouts().iter().filter_map(kind_of).collect(),
        agy_layout: plugin.layouts().contains(Layout::Agy),
        inventory,
        warnings: inspected.warnings.clone(),
        added_at: Timestamp::now(),
    }
}

/// A built-in name cannot be replaced by a folder or marketplace source.
fn ensure_replaceable(entry: &PluginEntry) -> ServiceResult<()> {
    if entry.name.eq_ignore_ascii_case(builtin::NAME) && !entry.builtin {
        return Err(ServiceError::invalid(
            "fleet-tools is reserved for fleetd's built-in skills; use a different plugin name",
        ));
    }
    Ok(())
}

pub(crate) fn unreadable_entry(name: &str) -> ServiceError {
    ServiceError::invalid(format!(
        "the catalog entry of plugin `{name}` is unreadable, and Fleet does not replace it; \
         switch the plugin off for the project or the session, \
         or ask the person to run `fleet plugin rm {name}`"
    ))
}

fn ensure_catalog_name_available<'a>(
    entry: &PluginEntry,
    mut names: impl Iterator<Item = &'a str>,
) -> ServiceResult<()> {
    if let Some(name) =
        names.find(|name| *name != entry.name.as_str() && entry.name.eq_ignore_ascii_case(name))
    {
        return Err(ServiceError::invalid(format!(
            "plugin `{}` conflicts with catalog name `{name}` (letter case ignored)",
            entry.name
        )));
    }
    Ok(())
}

fn transport_kind(transport: &McpTransport) -> &'static str {
    match transport {
        McpTransport::Stdio { .. } => "stdio",
        McpTransport::Http { sse: true, .. } => "sse",
        McpTransport::Http { .. } => "http",
    }
}

/// Plugin directories a marketplace repository holds, best source first.
fn marketplace_candidates(dir: &Path) -> Vec<PathBuf> {
    let listed = marketplace_json(dir)
        .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
        .and_then(|doc| {
            Some(
                doc.get("plugins")?
                    .as_array()?
                    .iter()
                    .filter_map(|plugin| plugin.get("source")?.as_str())
                    .filter_map(|source| {
                        #[cfg(windows)]
                        let rel = {
                            if source.contains(['\\', ':']) {
                                return None;
                            }
                            let r = source.trim_start_matches("./");
                            if r.starts_with('/') {
                                return None;
                            }
                            r
                        };
                        #[cfg(not(windows))]
                        let rel = source.trim_start_matches("./");
                        real_subdir(dir, Path::new(rel)).ok()
                    })
                    .collect::<BTreeSet<_>>(),
            )
        });
    let mut found = BTreeSet::new();
    // `sub`, each candidate and each marker are reached through real
    // folders only: a symlink anywhere is never followed.
    let children = |sub: &str, markers: &[&str]| -> Vec<PathBuf> {
        let Ok(base) = real_subdir(dir, Path::new(sub)) else {
            return Vec::new();
        };
        std::fs::read_dir(base)
            .map(|rd| {
                rd.filter_map(Result::ok)
                    .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                    .filter(|entry| {
                        let name = entry.file_name();
                        ![".claude-plugin", ".codex-plugin", ".antigravity-plugin"]
                            .iter()
                            .any(|marker| name.eq_ignore_ascii_case(marker))
                    })
                    .map(|e| e.path())
                    .filter(|p| markers.iter().any(|marker| real_file(p, marker)))
                    .collect()
            })
            .unwrap_or_default()
    };
    // agent-plugins source layout first: it carries the richest metadata.
    found.extend(children("plugins", Layout::Source.marker_paths()));
    if let Some(listed) = listed {
        if found.is_empty() {
            return listed.into_iter().collect();
        }
        let native = listed.into_iter().filter(|candidate| {
            !found.contains(candidate)
                && Layout::Agy
                    .marker_paths()
                    .iter()
                    .any(|marker| real_file(candidate, marker))
        });
        return found.iter().cloned().chain(native).collect();
    }
    if found.is_empty() {
        found.extend(children("claude-plugins", Layout::Claude.marker_paths()));
        found.extend(children("codex-plugins", Layout::Codex.marker_paths()));
    }
    if found.is_empty() {
        // The directory's own children are plugins.
        let markers: Vec<_> = [Layout::Claude, Layout::Codex, Layout::Source]
            .into_iter()
            .flat_map(Layout::marker_paths)
            .copied()
            .collect();
        found.extend(children("", &markers));
    }
    let native: BTreeSet<_> = ["", "plugins"]
        .into_iter()
        .flat_map(|sub| children(sub, Layout::Agy.marker_paths()))
        .filter(|candidate| !found.contains(candidate))
        .collect();
    if found.is_empty()
        && native.is_empty()
        && Layout::ALL
            .into_iter()
            .flat_map(Layout::marker_paths)
            .any(|marker| real_file(dir, marker))
    {
        return vec![dir.to_path_buf()];
    }
    found.into_iter().chain(native).collect()
}

/// The stable key an MCP server of a plugin is registered under: readable,
/// unique across plugins, and short enough for the tool-name envelope.
fn mcp_key(plugin: &str, server: &str) -> CompactString {
    let sanitize = |s: &str| -> String {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    };
    let full = format!("plugin-{}--{}", sanitize(plugin), sanitize(server));
    if full.len() <= MAX_MCP_KEY {
        return full.into();
    }
    let digest = Sha256::digest(format!("{plugin}\0{server}").as_bytes());
    let suffix = HEXLOWER.encode(&digest[..4]);
    let mut head = full;
    head.truncate(MAX_MCP_KEY - 9);
    format!("{head}-{suffix}").into()
}

/// Converts a plugin's MCP declaration into a harness spec.
/// `${CLAUDE_PLUGIN_ROOT}` is replaced by `root`, the plugin as authored.
fn mcp_spec(
    plugin: &str,
    server: &McpServer,
    root: &Path,
    warnings: &mut Vec<String>,
) -> McpServerSpec {
    let root = root.to_string_lossy();
    let sub = |s: &str| s.replace("${CLAUDE_PLUGIN_ROOT}", &root);
    let transport = match &server.transport {
        McpTransport::Stdio {
            command,
            args,
            env,
            cwd,
        } => {
            if cwd.is_some() {
                warnings.push(format!(
                    "{plugin}: MCP server `{}` declares a working directory, which harnesses do not take; ignored",
                    server.name
                ));
            }
            SpecTransport::Stdio {
                command: sub(command),
                args: args.iter().map(|a| sub(a)).collect(),
                env: env.iter().map(|(k, v)| (k.clone(), sub(v))).collect(),
            }
        }
        McpTransport::Http { url, headers, sse } => {
            if *sse {
                warnings.push(format!(
                    "{plugin}: MCP server `{}` uses SSE; it is offered as streamable HTTP",
                    server.name
                ));
            }
            SpecTransport::Http {
                url: sub(url),
                headers: headers.iter().map(|(k, v)| (k.clone(), sub(v))).collect(),
            }
        }
    };
    McpServerSpec {
        name: mcp_key(plugin, &server.name),
        transport,
    }
}

/// Identity of a materialized selection: harness shape, the roots, and the
/// MCP servers by name and non-secret shape (command line or URL without
/// query; never env values or headers).
fn fingerprint<'a>(
    target: Target,
    roots: impl Iterator<Item = (&'a str, RootId)>,
    mcp: &[McpServerSpec],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"fleet-plugin-snapshot\0");
    hasher.update([target.layout as u8, u8::from(target.links)]);
    for (name, id) in roots {
        hasher.update(name.as_bytes());
        hasher.update([0]);
        hasher.update(id.as_bytes());
    }
    let mut keyed: BTreeMap<&str, String> = BTreeMap::new();
    for server in mcp {
        let shape = match &server.transport {
            SpecTransport::Stdio { command, args, env } => {
                format!("stdio\0{command}\0{}\0{}", args.join("\u{1}"), env.len())
            }
            SpecTransport::Http { url, headers } => format!(
                "http\0{}\0{}",
                url.split('?').next().unwrap_or_default(),
                headers.len()
            ),
        };
        keyed.insert(server.name.as_str(), shape);
    }
    for (name, shape) in keyed {
        hasher.update(name.as_bytes());
        hasher.update([0]);
        hasher.update(shape.as_bytes());
        hasher.update([0]);
    }
    HEXLOWER.encode(&hasher.finalize())
}

/// Plugin sources are read without following symlinks: the local plugin
/// folder the person names must itself be a real folder. The folders above
/// it are the person's own (macOS `/tmp` and `/var` are symlinks).
async fn local_source(path: &Path) -> Result<(), String> {
    fleet_core::check_local_path(path, cfg!(windows), true).map_err(|e| e.to_string())?;
    #[cfg(windows)]
    if let Some(p) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        let r = crate::projects::canonicalize_path(p).await;
        r.map_err(|e| format!("{}: {e}", path.display()))?;
    }
    match tokio::fs::symlink_metadata(path).await {
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(meta) if meta.file_type().is_symlink() => Err(format!(
            "{} is a symlink; plugin sources are read without following symlinks",
            path.display()
        )),
        Ok(_) => Err(format!("{} is not a directory", path.display())),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// `base/sub`, where every component of `sub` is a real folder (a cloned
/// repository or a marketplace is untrusted content): a symlink or a file at
/// any component is refused, never followed.
fn real_subdir(base: &Path, sub: &Path) -> Result<PathBuf, String> {
    #[cfg(windows)]
    if sub.as_os_str().as_encoded_bytes().contains(&b':') {
        return Err(format!(
            "the sub-directory `{}` must be a relative path without drive prefixes",
            sub.display()
        ));
    }
    let mut dir = base.to_path_buf();
    for part in sub.components() {
        if !matches!(part, std::path::Component::Normal(_)) {
            return Err(format!(
                "the sub-directory `{}` must be a relative path without `..`",
                sub.display()
            ));
        }
        dir.push(part);
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(format!(
                    "the sub-directory `{}` has a symlink or a file at `{}`; plugin sources \
                     are read without following symlinks",
                    sub.display(),
                    dir.strip_prefix(base).unwrap_or(&dir).display()
                ));
            }
            Err(e) => return Err(format!("the sub-directory `{}`: {e}", sub.display())),
        }
    }
    Ok(dir)
}

/// Whether `base/rel` is a regular file reached through real folders only.
fn real_file(base: &Path, rel: &str) -> bool {
    let rel = Path::new(rel);
    let parent = rel.parent().unwrap_or(Path::new(""));
    real_subdir(base, parent).is_ok_and(|dir| {
        rel.file_name().is_some_and(|name| {
            std::fs::symlink_metadata(dir.join(name)).is_ok_and(|m| m.is_file())
        })
    })
}

/// Largest `marketplace.json` read.
#[cfg(any(unix, windows))]
const MAX_MARKETPLACE_BYTES: u64 = 1024 * 1024;

/// The text of `dir/.claude-plugin/marketplace.json`, read through real
/// folders only and capped at [`MAX_MARKETPLACE_BYTES`]. The file is opened
/// without following a link and without blocking (a fifo), and its type is
/// checked on the opened handle.
#[cfg(unix)]
fn marketplace_json(dir: &Path) -> Option<String> {
    use rustix::fs::{CWD, Mode, OFlags, openat};
    let folder = real_subdir(dir, Path::new(".claude-plugin")).ok()?;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let fd = openat(CWD, folder.join("marketplace.json"), flags, Mode::empty()).ok()?;
    read_marketplace_json(fd.into())
}

#[cfg(windows)]
fn marketplace_json(dir: &Path) -> Option<String> {
    let folder = real_subdir(dir, Path::new(".claude-plugin")).ok()?;
    let path = std::path::absolute(folder.join("marketplace.json")).ok()?;
    let file = fleet_core::win_fs::open_file_walk_no_follow(
        &path,
        fleet_core::win_fs::FILE_GENERIC_READ,
        fleet_core::win_fs::SHARE_ALL,
    )
    .ok()?;
    read_marketplace_json(file)
}

#[cfg(not(any(unix, windows)))]
fn marketplace_json(_dir: &Path) -> Option<String> {
    None
}

#[cfg(any(unix, windows))]
fn read_marketplace_json(file: std::fs::File) -> Option<String> {
    use std::io::Read as _;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut text = String::new();
    file.take(MAX_MARKETPLACE_BYTES + 1)
        .read_to_string(&mut text)
        .ok()?;
    if text.len() as u64 > MAX_MARKETPLACE_BYTES {
        tracing::warn!("marketplace.json is over {MAX_MARKETPLACE_BYTES} bytes; not read");
        return None;
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    impl PluginService {
        pub(crate) async fn insert_duplicate_selection(
            &self,
            id: SessionId,
            record: SelectionRecord,
        ) -> ServiceResult<()> {
            let _guard = self.selection_lock.lock().await;
            self.save_selection(SelectionScope::Session(id), record, false)
                .await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reclaim_only_the_oldest_idle_approval_list() {
        let scope = ApprovalScope::Session(SessionId::new());
        let list = |conn| ApprovalList {
            conn,
            next: (None, scope, "notes".into()),
            last_read: tokio::time::Instant::now(),
            pages: VecDeque::new(),
        };
        let mut open = vec![list(1)];
        tokio::time::advance(Duration::from_secs(1)).await;
        open.push(list(2));
        tokio::time::advance(Duration::from_secs(59)).await;
        assert!(ApprovalList::reserve(&mut open, 3).is_err());
        tokio::time::advance(Duration::from_secs(2)).await;
        ApprovalList::reserve(&mut open, 3).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].conn, 2);
    }

    const LINKED_CLAUDE: Target = Target {
        layout: Layout::Claude,
        links: true,
    };

    #[tokio::test]
    async fn empty_open_does_not_wait_for_selection_writes() {
        use fleet_core::plugins::{ExtensionConsent, ExtensionMode};

        let tmp = tempfile::tempdir().unwrap();
        let drivers =
            crate::DriverRegistry::new().with(Arc::new(fleet_harness::fake::FakeDriver::default()));
        let kernel = crate::test_support::open(
            Paths::new(tmp.path().join("fleet")),
            crate::DaemonConfig::default(),
            drivers,
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let service = &kernel.deps.plugins;
        let inactive = SessionId::new();
        let mut record = SelectionRecord::default();
        record.selection.extensions.push(ExtensionConsent {
            id: "notes".into(),
            digest: "1".repeat(64),
            grants: vec![],
            mode: ExtensionMode::Declared,
            stale: false,
            stamp: ApprovalStamp::default(),
            extra: serde_json::Map::new(),
        });
        service
            .db
            .write(WriteCmd::PutPluginSelection {
                scope: SelectionScope::Session(inactive),
                record: record.clone(),
            })
            .await
            .unwrap();
        let lock = service.selection_lock();
        let held = lock.lock().await;
        let ctx = crate::ctx::RequestCtx::internal();
        let args = serde_json::json!({"harness":{"kind":"fake"}, "cwd":tmp.path()});
        let request = serde_json::from_value(args).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            let session = kernel.sessions.create(&ctx, request).await.unwrap();
            let stored = service.selection_for_open(session.id).await.unwrap();
            assert!(stored.is_none());
            let opened = service.selection_for_open(inactive).await.unwrap().unwrap();
            assert_eq!(opened.selection.extensions.len(), 0);
            let saved = service.session_selection(inactive).await.unwrap();
            assert_eq!(saved, Some(record));
            let project = Some(ProjectId::new());
            let target = Target::for_kind(HarnessKind::Fake);
            let empty = SelectionRecord::default();
            service
                .put_session_selection_for_target(SessionId::new(), project, target, empty)
                .await
                .unwrap();
        })
        .await
        .unwrap();
        drop(held);
        kernel.shutdown().await;
    }

    mod extension {
        use super::*;

        const COMPONENT: &[u8] = b"\0asm\x0d\0\x01\0";
        const TOOL: &str = r#"
            [[tools]]
            name = "add_item"
            description = "Add an item."
            input_schema = { type = "object" }
        "#;
        const TAB: &str = r#"
            [[tabs]]
            id = "checklist"
            title = "Checklist"
        "#;

        fn fixture() -> (tempfile::TempDir, PathBuf, PluginStore) {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("checklist");
            for folder in [".claude-plugin", ".antigravity-plugin", "skills/example"] {
                std::fs::create_dir_all(dir.join(folder)).unwrap();
            }
            for marker in [
                ".claude-plugin/plugin.json",
                ".antigravity-plugin/plugin.json",
            ] {
                std::fs::write(dir.join(marker), r#"{"name":"checklist"}"#).unwrap();
            }
            std::fs::write(
                dir.join("skills/example/SKILL.md"),
                "---\nname: example\ndescription: An example.\n---\nUse this skill.\n",
            )
            .unwrap();
            let store = PluginStore::open(tmp.path().join("store")).unwrap();
            (tmp, dir, store)
        }

        fn manifest(dir: &Path, body: &str) {
            std::fs::write(dir.join("fleet-extension.toml"), body).unwrap();
        }

        fn source(dir: &Path) -> PluginSource {
            PluginSource::Path {
                path: dir.to_path_buf(),
                root: None,
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn session_copies_at_first_readiness() {
            use crate::bus::{Delivery, Subscription};
            use crate::ctx::RequestCtx;
            use fleet_protocol::event::{EventBody, SubscriptionFilter};
            use fleet_protocol::request::CreateSession;
            use futures::FutureExt;
            use serde_json::{from_value, json};

            let (tmp, dir, _store) = fixture();
            let open = || {
                let driver = Arc::new(fleet_harness::fake::FakeDriver::default());
                crate::test_support::open(
                    Paths::new(tmp.path().join("home")),
                    crate::DaemonConfig::default(),
                    crate::DriverRegistry::new().with(driver),
                    fleet_proc::Supervisor::new(),
                )
            };
            let kernel = open().await.unwrap();
            let service = &kernel.deps.plugins;
            let sessions = &kernel.sessions;
            let ctx = RequestCtx::internal();
            manifest(&dir, "api='0.1'\ngrants=['tools']");
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let entry = service.add(source(&dir)).await.unwrap().0;
            let path = tmp.path().join("checkout");
            std::fs::create_dir(&path).unwrap();
            let git = |args: &[&str]| {
                let mut cmd = std::process::Command::new("git");
                cmd.current_dir(&path).env("GIT_CONFIG_GLOBAL", "/dev/null");
                cmd.args(["-c", "user.name=test", "-c", "user.email=test"]);
                assert!(cmd.args(args).output().unwrap().status.success());
            };
            git(&["init", "-qb", "main"]);
            git(&["commit", "--allow-empty", "-qm", "initial"]);
            let source = fleet_core::model::ProjectSource::Local { path };
            let add = kernel.projects.add(&ctx, None, source, None);
            let project = add.await.unwrap().id;
            let create = kernel.worktrees.create(&ctx, project, None, None, None);
            let id = create.await.unwrap().worktree.id;
            let req: CreateSession = from_value(json!({
                "harness":{"kind":"fake"}, "worktree":id
            }))
            .unwrap();
            let patch = from_value(json!({"enable":["checklist"], "extensions":[{
                "op":"enable", "id":"checklist", "mode":"declared", "digest":entry.root,"grants":["tools"]
            }]})).unwrap();
            let grant = SelectionChange::Patch(patch);
            let approve = || service.change_project_selection(project, grant.clone());
            let subscribe = || {
                kernel
                    .bus()
                    .subscribe(SubscriptionFilter::default(), None)
                    .unwrap()
            };
            let announcements = |mut events: Subscription, id| {
                let mut records = Vec::new();
                while let Some(Some(event)) = events.next().now_or_never() {
                    if let Delivery::Event(event) = event
                        && let EventBody::SessionPlugins(info) = event.body.as_ref()
                        && info.session == id
                    {
                        records.push(SelectionRecord {
                            selection: info.selection.clone(),
                            generation: info.generation,
                        });
                    }
                }
                records
            };
            approve().await.unwrap();
            let events = subscribe();
            let parent = sessions.create(&ctx, req.clone()).await.unwrap().id;
            let ready = service.selection_for_open(parent).await.unwrap().unwrap();
            assert!(ready.selection.active_extension(&entry).is_some());
            let mark_seen = |session, generation| {
                service.edit_approval(
                    ApprovalKey {
                        scope: ApprovalScope::Session(session),
                        id: entry.name.clone(),
                        generation,
                    },
                    ApprovalAction::Seen,
                )
            };
            let generation = ready.generation;
            assert_eq!(announcements(events, parent), [ready]);
            mark_seen(parent, generation).await.unwrap();
            let target = Target::for_kind(HarnessKind::Fake);
            let enable = || service.change_session_selection(parent, target, grant.clone());
            let (direct, changed) = attributed(&ctx, None, "session", enable()).await.unwrap();
            let approval = direct.selection.active_extension(&entry).unwrap();
            assert!(changed);
            assert_eq!(approval.stamp.origin.as_deref(), Some("session"));
            assert_eq!(approval.stamp.inherited_from, None);
            assert!(approval.stamp.seen);
            assert!(!enable().await.unwrap().1);
            let (settled, release) = sessions.turn_idle_pause().arm(parent);
            let input = fleet_core::event::TurnInput::text("start");
            sessions.send_turn(&ctx, parent, input).await.unwrap();
            let wait = Duration::from_secs(20);
            tokio::time::timeout(wait, settled).await.unwrap().unwrap();
            release.send(()).unwrap();
            let mut known = vec![parent];
            let mut interrupted = None;
            let openings = ["create", "child"].map(|kind| (kind, false));
            let late = ["create", "child", "fork"].map(|kind| (kind, true));
            for (kind, late) in openings.into_iter().chain(late) {
                for project_scope in [true, false] {
                    approve().await.unwrap();
                    let gate = sessions.starting_gate();
                    let (starting, resume) = gate.arm_any();
                    let create = async {
                        match kind {
                            "fork" => sessions.fork(&ctx, parent).await,
                            "child" => sessions.create_child(&ctx, parent, req.clone()).await,
                            _ => sessions.create(&ctx, req.clone()).await,
                        }
                        .unwrap()
                    };
                    let withdraw = async {
                        starting.await.unwrap();
                        let resume = if late {
                            let (ready, publish) = gate.arm_any();
                            resume.send(()).unwrap();
                            ready.await.unwrap();
                            publish
                        } else {
                            resume
                        };
                        let rows = service.approvals(&ctx, None).await.unwrap().rows;
                        let pending = rows.iter().find_map(|row| match row.key.scope {
                            ApprovalScope::Session(id) if !known.contains(&id) => Some(id),
                            _ => None,
                        });
                        let id = pending.unwrap();
                        let session = ApprovalScope::Session(id);
                        let row = rows.iter().find(|row| row.key.scope == session).unwrap();
                        assert!(row.to_string().contains(", pending)"));
                        let saved = service.session_selection(id).await.unwrap().unwrap();
                        let early = service.selection_for_open(id).await.unwrap().unwrap();
                        assert_eq!(early.selection.extensions.len(), 0);
                        assert!(saved.selection.active_extension(&entry).is_none());
                        let scope = if project_scope {
                            ApprovalScope::Project(project)
                        } else {
                            ApprovalScope::Session(id)
                        };
                        let mut keys = rows.into_iter().map(|row| row.key);
                        let key = keys.find(|key| key.scope == scope).unwrap();
                        let events = subscribe();
                        if project_scope && kind == "fork" {
                            let patch = json!({"extensions":[{"op":"set_mode", "id":"checklist",
                                "mode":"tools_only", "digest":entry.root, "grants":["tools"]}]});
                            let narrow = SelectionChange::Patch(from_value(patch).unwrap());
                            let change = service.change_project_selection(project, narrow);
                            change.await.unwrap();
                        } else {
                            let edit = service.edit_approval(key, ApprovalAction::Disable);
                            edit.await.unwrap();
                        }
                        let after = service.session_selection(id).await.unwrap().unwrap();
                        assert_eq!(announcements(events, id), [after]);
                        resume.send(()).unwrap();
                        (id, saved)
                    };
                    let both = async { tokio::join!(Box::pin(create), Box::pin(withdraw)) };
                    let (row, (id, saved)) =
                        Box::pin(tokio::time::timeout(wait, both)).await.unwrap();
                    assert_eq!(row.id, id);
                    known.push(id);
                    let current = service.session_selection(id).await.unwrap().unwrap();
                    assert_eq!(current.selection.extensions.len(), 0);
                    assert!(current.generation > saved.generation);
                    interrupted = Some((id, saved));
                    approve().await.unwrap();
                    sessions.park(id).await.unwrap();
                    let resume = sessions.resume(&ctx, id, fleet_protocol::StopScope::Session);
                    resume.await.unwrap();
                    let resumed = service.selection_for_open(id).await.unwrap().unwrap();
                    assert_eq!(resumed.selection.extensions.len(), 0);
                }
            }
            // The person's own approval replaces a copy while the session opens.
            let mut own = Vec::new();
            for mode in ["tools_only", "declared"] {
                approve().await.unwrap();
                let (starting, resume) = sessions.starting_gate().arm_any();
                let create = async { sessions.create(&ctx, req.clone()).await.unwrap().id };
                let replace = async {
                    starting.await.unwrap();
                    let rows = service.approvals(&ctx, None).await.unwrap().rows;
                    let mut ids = rows.iter().filter_map(|row| match row.key.scope {
                        ApprovalScope::Session(id) => Some(id),
                        ApprovalScope::Project(_) => None,
                    });
                    let id = ids.find(|id| *id != parent && !own.contains(id)).unwrap();
                    let change = async |patch| {
                        let patch = SelectionChange::Patch(from_value(patch).unwrap());
                        let target = Target::for_kind(HarnessKind::Fake);
                        let change = service.change_session_selection(id, target, patch);
                        change.await.unwrap().0
                    };
                    let review = |op, mode| {
                        json!({"extensions":[{"op":op, "id":"checklist", "mode":mode,
                            "digest":entry.root, "grants":["tools"]}]})
                    };
                    for patch in [
                        json!({"disable":["checklist"]}),
                        json!({"enable":["checklist"]}),
                        review("set_mode", "tools_only"),
                    ] {
                        let copy = change(patch).await.selection.extensions.remove(0);
                        assert_eq!(copy.stamp.pending_from, Some(project));
                    }
                    let record = change(review("enable", mode)).await;
                    assert_eq!(record.selection.extensions[0].stamp.pending_from, None);
                    let withdraw = json!({"extensions":[{"op":"disable", "id":"checklist"}]});
                    let withdraw = SelectionChange::Patch(from_value(withdraw).unwrap());
                    let withdraw = service.change_project_selection(project, withdraw);
                    withdraw.await.unwrap();
                    let saved = service.session_selection(id).await.unwrap().unwrap();
                    assert_eq!(saved, record);
                    resume.send(()).unwrap();
                    record
                };
                let both = async { tokio::join!(Box::pin(create), Box::pin(replace)) };
                let (id, record) = Box::pin(tokio::time::timeout(wait, both)).await.unwrap();
                let scope = SelectionScope::Session(id);
                let restore = WriteCmd::PutPluginSelection { scope, record };
                service.db.write(restore).await.unwrap();
                own.push(id);
            }

            // A store failure at the first Idle leaves the copy for the next Idle.
            let raw = rusqlite::Connection::open(Paths::new(tmp.path().join("home")).db).unwrap();
            for (fail, heal) in [
                (
                    "CREATE TABLE saved AS SELECT * FROM plugin_selections;
                     UPDATE plugin_selections SET data='{' WHERE scope='session';",
                    "UPDATE plugin_selections SET data=(SELECT data FROM saved WHERE
                        saved.scope=plugin_selections.scope
                        AND saved.scope_id=plugin_selections.scope_id);
                     DROP TABLE saved;",
                ),
                (
                    "CREATE TRIGGER refuse_settle BEFORE UPDATE ON plugin_selections
                     WHEN instr(OLD.data,'pending_from') AND NOT instr(NEW.data,'pending_from')
                     BEGIN SELECT RAISE(ABORT,'refused'); END;",
                    "DROP TRIGGER refuse_settle;",
                ),
            ] {
                approve().await.unwrap();
                let events = subscribe();
                let gate = sessions.starting_gate();
                let (starting, resume) = gate.arm_any();
                let create = async { sessions.create(&ctx, req.clone()).await.unwrap().id };
                let refuse = async {
                    starting.await.unwrap();
                    let (ready, publish) = gate.arm_any();
                    resume.send(()).unwrap();
                    ready.await.unwrap();
                    raw.execute_batch(fail).unwrap();
                    publish.send(()).unwrap();
                };
                let both = async { tokio::join!(Box::pin(create), Box::pin(refuse)) };
                let (id, ()) = Box::pin(tokio::time::timeout(wait, both)).await.unwrap();
                service.db.flush().await.unwrap();
                raw.execute_batch(heal).unwrap();
                let saved = service.session_selection(id).await.unwrap().unwrap();
                let copy = &saved.selection.extensions[0];
                assert_eq!(copy.stamp.pending_from, Some(project));
                assert_eq!(announcements(events, id), Vec::<SelectionRecord>::new());
                let events = subscribe();
                let (settled, release) = sessions.turn_idle_pause().arm(id);
                let input = fleet_core::event::TurnInput::text("retry");
                sessions.send_turn(&ctx, id, input).await.unwrap();
                tokio::time::timeout(wait, settled).await.unwrap().unwrap();
                release.send(()).unwrap();
                let saved = service.session_selection(id).await.unwrap().unwrap();
                let copy = saved.selection.active_extension(&entry).unwrap();
                assert_eq!(copy.stamp.inherited_from, Some(project));
                assert_eq!(announcements(events, id), [saved]);
                own.push(id);
            }
            drop(raw);

            let (id, mut record) = interrupted.unwrap();
            let scope = SelectionScope::Session(id);
            let mut other = direct.selection.extensions[0].clone();
            other.id = "other".into();
            record.selection.extensions.push(other.clone());
            let mixed = WriteCmd::PutPluginSelection {
                scope,
                record: record.clone(),
            };
            service.db.write(mixed).await.unwrap();
            let patch = json!({"extensions":[{"op":"disable", "id":"checklist"}]});
            let disable = SelectionChange::Patch(from_value(patch).unwrap());
            let change = service.change_project_selection(project, disable);
            change.await.unwrap();
            let remaining = service.session_selection(id).await.unwrap().unwrap();
            assert_eq!(remaining.selection.extensions, [other.clone()]);
            let saved_parent = service.session_selection(parent).await.unwrap();
            assert_eq!(saved_parent, Some(direct));
            let restore = WriteCmd::PutPluginSelection { scope, record };
            service.db.write(restore).await.unwrap();

            let patch = json!({"enable":["checklist"], "extensions":[{"op":"enable",
                "id":"checklist", "mode":"tools_only", "digest":entry.root,"grants":["tools"]}]});
            let narrow = SelectionChange::Patch(from_value(patch).unwrap());
            let narrow = service.change_project_selection(project, narrow);
            narrow.await.unwrap();
            let copy = sessions.create(&ctx, req).await.unwrap().id;
            let ready = service.selection_for_open(copy).await.unwrap().unwrap();
            assert_eq!(ready.selection.extensions[0].mode.as_str(), "tools_only");
            mark_seen(copy, ready.generation).await.unwrap();
            let approve = service.change_session_selection(copy, target, grant);
            let (approved, _) = approve.await.unwrap();
            assert!(!approved.selection.extensions[0].stamp.seen);
            kernel.shutdown().await;
            let restarted = open().await.unwrap();
            let service = &restarted.deps.plugins;
            for session in known {
                let saved = service.session_selection(session).await.unwrap().unwrap();
                if session == id {
                    assert_eq!(saved.selection.extensions, [other.clone()]);
                } else {
                    assert_eq!(saved.selection.extensions.is_empty(), session != parent);
                }
            }
            for id in own {
                let saved = service.session_selection(id).await.unwrap().unwrap();
                assert!(saved.selection.active_extension(&entry).is_some());
            }
            restarted.shutdown().await;
        }

        #[tokio::test]
        async fn consent_binding() {
            use serde_json::{json, to_value};
            let (tmp, dir, _store) = fixture();
            let paths = Paths::new(tmp.path().join("fleet"));
            let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
            let kernel = crate::Kernel::open_after_sweep(
                paths,
                crate::DaemonConfig {
                    vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                    ..Default::default()
                },
                crate::DriverRegistry::new(),
                fleet_proc::Supervisor::new(),
                crate::endpoints::RoutingConfig::default(),
                &fleet_proc::SweepReport::default(),
                &lock,
            )
            .await
            .unwrap();
            let service = &kernel.deps.plugins;
            manifest(&dir, "api='0.1'\ngrants=['tools']");
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let root = service.add(source(&dir)).await.unwrap().0.root;
            let project = crate::test_support::selection_project(&kernel)
                .await
                .unwrap();
            let change = |op: &str, digest: &str, grants: &[&str], mode: &str| {
                let patch = serde_json::from_value(json!({"extensions":[{
                    "op":op,"id":"checklist","mode":mode,"digest":digest,"grants":grants
                }]}))
                .unwrap();
                service.change_project_selection(project, SelectionChange::Patch(patch))
            };
            let tools = &["tools"][..];
            let valid = || change("enable", &root, tools, "declared");
            let approved = valid().await.unwrap();
            for bad in [
                change("enable", &"0".repeat(64), tools, "declared"),
                change("enable", &root, &[], "declared"),
                change("enable", &root, &["tools", "ui.session_panel"], "declared"),
                change("enable", &root, &["tools", "tools"], "declared"),
                change("set_mode", &root, tools, "panel_only"),
            ] {
                assert!(
                    bad.await.is_err(),
                    "approval must match the reviewed member"
                );
            }
            service.update("checklist").await.unwrap();
            assert_eq!(service.project_selection(project).await.unwrap(), approved);
            manifest(&dir, "api='0.1'\ngrants=[]");
            service.update("checklist").await.unwrap();
            let updated = service.get("checklist").await.unwrap();
            assert!(!approved.selection.extensions[0].matches(&updated));
            manifest(&dir, "api='0.1'\ngrants=['tools']");
            service.update("checklist").await.unwrap();
            let stale = service.project_selection(project).await.unwrap();
            let restored = service.get("checklist").await.unwrap();
            let previous = &stale.selection.extensions[0];
            assert!(!previous.matches(&restored));
            assert_eq!(previous.stamp.origin.as_deref(), Some("catalog"));
            assert_eq!(
                to_value(stale.selection).unwrap()["extensions"][0]["stale"],
                true
            );
            assert!(
                change("set_mode", &root, tools, "tools_only")
                    .await
                    .is_err()
            );
            assert!(valid().await.unwrap().selection.extensions[0].matches(&restored));
            let mut extended = to_value(&approved).unwrap();
            extended["selection"]["extensions"][0]["restriction"] = json!(true);
            service
                .db
                .write(WriteCmd::PutPluginSelection {
                    scope: SelectionScope::Project(project),
                    record: serde_json::from_value(extended).unwrap(),
                })
                .await
                .unwrap();
            assert!(
                change("set_mode", &root, tools, "tools_only")
                    .await
                    .is_err()
            );
            assert!(valid().await.unwrap().selection.extensions[0].matches(&restored));
            kernel.shutdown().await;
        }

        fn assert_omitted(files: &FileMap) {
            assert!(!files.contains_key("fleet-extension.toml"));
            assert!(!files.contains_key("extension.wasm"));
            assert!(files.contains_key("skills/example/SKILL.md"));
        }

        fn assert_refused(entry: &PluginEntry, code: &str) {
            let warnings: Vec<_> = entry
                .warnings
                .iter()
                .filter(|warning| warning.starts_with("extension ignored ["))
                .collect();
            assert_eq!(warnings.len(), 1, "expected {code}");
            assert!(warnings[0].starts_with(&format!("extension ignored [{code}]: ")));
            assert!(warnings[0].is_ascii() && warnings[0].len() <= 128);
            assert!(
                serde_json::to_value(&entry.inventory)
                    .unwrap()
                    .get("extension")
                    .is_none()
            );
            assert_eq!(entry.inventory.skills[0].name, "example");
        }

        #[test]
        fn ingest_keeps_component_name_without_exact_manifest() {
            let (_tmp, dir, store) = fixture();
            let assets = [
                ("extension.wasm", "asset"),
                ("Fleet-Extension.toml", "metadata"),
            ];
            for (path, contents) in assets {
                std::fs::write(dir.join(path), contents).unwrap();
            }
            let entry = ingest_blocking(&store, &dir, "checklist", source(&dir)).unwrap();
            assert!(entry.warnings.is_empty(), "{:?}", entry.warnings);
            assert!(entry.inventory.extension.is_none());
            let stored = store.read_root(&plugin_ref(&entry).unwrap()).unwrap();
            for (path, contents) in assets {
                assert_eq!(&stored[path][..], contents.as_bytes());
            }
        }

        #[test]
        fn ingest_keeps_component_directory_without_manifest() {
            let (_tmp, dir, store) = fixture();
            let asset = "Extension.wasm/assets/data.txt";
            std::fs::create_dir_all(dir.join("Extension.wasm/assets")).unwrap();
            std::fs::write(dir.join(asset), "asset").unwrap();
            let entry = ingest_blocking(&store, &dir, "checklist", source(&dir)).unwrap();
            assert!(entry.warnings.is_empty(), "{:?}", entry.warnings);
            assert!(entry.inventory.extension.is_none());
            let stored = store.read_root(&plugin_ref(&entry).unwrap()).unwrap();
            assert_eq!(&stored[asset][..], b"asset");
        }

        #[test]
        fn effective_root_keeps_stored_assets_without_manifest() {
            for path in ["extension.wasm", "Extension.wasm/assets/data.txt"] {
                let (_tmp, dir, store) = fixture();
                let asset = dir.join(path);
                std::fs::create_dir_all(asset.parent().unwrap()).unwrap();
                std::fs::write(asset, "asset").unwrap();
                let root = store.ingest_dir(&dir).unwrap();
                let built =
                    build_effective(&store, &root, Layout::Claude, &BTreeSet::new()).unwrap();
                let effective = store.read_root(&built.plugin).unwrap();
                assert_eq!(
                    effective.get(path).map(bytes::Bytes::as_ref),
                    Some(b"asset".as_slice())
                );
                assert!(built.warnings.is_empty(), "{:?}", built.warnings);
            }
        }

        #[test]
        fn a_mixed_plugin_keeps_its_extension_out_of_harness_roots() {
            let (_tmp, dir, store) = fixture();
            manifest(
                &dir,
                &format!("api = '0.1'\ngrants = ['tools', 'ui.session_panel']\n{TOOL}{TAB}"),
            );
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let entry = ingest_blocking(&store, &dir, "checklist", source(&dir)).unwrap();
            let root = plugin_ref(&entry).unwrap();
            for layout in [Layout::Claude, Layout::Codex, Layout::Agy] {
                let built = if layout == Layout::Agy {
                    build_effective_for_agents_dir(&store, &root, layout, &BTreeSet::new())
                } else {
                    build_effective(&store, &root, layout, &BTreeSet::new())
                }
                .unwrap();
                assert_omitted(&store.read_root(&built.plugin).unwrap());
            }
            let files = store.read_root(&root).unwrap();
            assert!(files.contains_key("fleet-extension.toml"));
            assert_eq!(&files["extension.wasm"][..], COMPONENT);
            assert_eq!(
                serde_json::to_value(&entry.inventory).unwrap()["extension"],
                serde_json::json!({"id": "checklist", "executable": true, "grants": ["tools", "ui.session_panel"]}),
            );
        }

        #[test]
        fn a_duplicate_tool_refuses_only_the_extension() {
            let (_tmp, dir, store) = fixture();
            manifest(&dir, &format!("api = '0.1'\n{TOOL}{TOOL}"));
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
            assert_refused(
                &entry_of(&inspected, source(&dir), &root),
                "duplicate_tool_id",
            );
            assert!(!store.contains(&root));
            let added = ingest_blocking(&store, &dir, "checklist", source(&dir)).unwrap();
            assert_eq!(added.name, "checklist");
            assert_eq!(added.root, root.id().to_hex());
            assert_omitted(&store.read_root(&root).unwrap());
        }

        #[test]
        fn component_size_limit_refuses_only_the_extension() {
            let (_tmp, dir, store) = fixture();
            manifest(&dir, "api = '0.1'");
            let path = dir.join("extension.wasm");
            std::fs::write(&path, COMPONENT).unwrap();
            let component = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            component.set_len(16 * 1024 * 1024 + 1).unwrap();
            let added = ingest_blocking(&store, &dir, "checklist", source(&dir))
                .expect("the ordinary plugin is published");
            assert_refused(&added, "component_too_large");
            assert_omitted(&store.read_root(&plugin_ref(&added).unwrap()).unwrap());
            component.set_len(16 * 1024 * 1024).unwrap();
            let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
            let entry = entry_of(&inspected, source(&dir), &root);
            assert_eq!(
                serde_json::to_value(entry.inventory).unwrap()["extension"]["executable"],
                true
            );
        }

        #[test]
        fn manifest_size_limit_is_inclusive() {
            let (_tmp, dir, _store) = fixture();
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let header = "api = '0.1'\n";
            let mut body = format!("{header}{}", " ".repeat(1024 * 1024 - header.len()));
            manifest(&dir, &body);
            let (files, problem) = read_catalog_dir(&dir).unwrap();
            assert!(problem.is_none());
            assert_eq!(
                validate_extension(&files, "checklist").unwrap(),
                Some(vec![])
            );

            body.push(' ');
            manifest(&dir, &body);
            let warning = "[manifest_too_large]: The extension manifest is larger than 1048576 bytes and is ignored.";
            let (files, problem) = read_catalog_dir(&dir).unwrap();
            assert_eq!(
                problem.map(|error| error.to_string()).as_deref(),
                Some(warning)
            );
            assert_omitted(&files);
            let options = fleet_plugins::ReadDirOptions::default();
            let full = fleet_plugins::read_dir(&dir, &options).unwrap();
            assert_eq!(
                validate_extension(&full, "checklist")
                    .unwrap_err()
                    .to_string(),
                warning
            );
        }

        #[test]
        fn manifest_nesting_is_bounded() {
            let (_tmp, dir, _store) = fixture();
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            let header = "api = '0.1'\n[[tools]]\nname = 'item'\ndescription = 'Item'\n";
            let schema = "[tools.input_schema]\ntype = 'object'\n";
            for depth in [2, 28] {
                let keys = "item.".repeat(depth);
                let inline = "{item = ".repeat(depth);
                for body in [
                    format!("{schema}[tools.input_schema.{keys}leaf]\nvalue = true"),
                    format!("{schema}[[tools.input_schema.{keys}leaf]]\nvalue = true"),
                    format!("{schema}{keys}leaf = true"),
                    format!(
                        "input_schema = {{type = 'object', item = {inline}true{}}}",
                        "}".repeat(depth)
                    ),
                    format!(
                        "{schema}item = {}true{}",
                        "[".repeat(depth),
                        "]".repeat(depth)
                    ),
                ] {
                    let contents = format!("{header}{body}\n");
                    assert!(contents.len() < 1024 * 1024);
                    manifest(&dir, &contents);
                    let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
                    let entry = entry_of(&inspected, source(&dir), &root);
                    if depth == 2 {
                        assert!(entry.inventory.extension.is_some(), "{body}");
                    } else {
                        assert_refused(&entry, "invalid_manifest");
                    }
                }
            }
        }

        #[test]
        fn schema_table_checks_use_its_fields() {
            let (_tmp, dir, _store) = fixture();
            std::fs::write(dir.join("extension.wasm"), COMPONENT).unwrap();
            for value in ["nan", "1979-05-27"] {
                let tool = TOOL.replace(
                    "type = \"object\"",
                    &format!("type = 'object', properties = {{ item = {{ default = {value} }} }}"),
                );
                manifest(&dir, &format!("api = '0.1'\n{tool}"));
                let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
                assert_refused(&entry_of(&inspected, source(&dir), &root), "invalid_schema");
            }
        }

        #[test]
        fn manifest_limits_and_field_types_are_checked() {
            let (_tmp, dir, _store) = fixture();
            let path = dir.join("extension.wasm");
            std::fs::write(&path, COMPONENT).unwrap();
            let schema = |size: usize| {
                format!(
                    "[[tools]]\nname = 'a'\ndescription = 'A'\ninput_schema = {{ type = 'object', title = '{}' }}",
                    "a".repeat(size - 28)
                )
            };
            for (code, body) in [
                ("unknown_grant", "grants = ['unknown']".into()),
                ("invalid_manifest", "component = '../other.wasm'".into()),
                (
                    "invalid_tool_name",
                    TOOL.replace("add_item", &"a".repeat(25)),
                ),
                ("invalid_tab_id", TAB.replace("checklist", "../tab")),
                ("duplicate_tab_id", TAB.repeat(2)),
                ("too_many_tabs", TAB.repeat(5)),
                ("too_many_tools", TOOL.repeat(33)),
                ("invalid_schema", TOOL.replace("object", "array")),
                ("schema_too_large", schema(16 * 1024 + 1)),
            ] {
                manifest(&dir, &format!("api = '0.1'\n{body}"));
                let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
                assert_refused(&entry_of(&inspected, source(&dir), &root), code);
            }
            for (code, body, bytes) in [
                ("unsupported_api", "api = '0.2'", COMPONENT),
                (
                    "invalid_component",
                    "api = '0.1'",
                    b"\0asm\x01\0\0\0".as_slice(),
                ),
            ] {
                manifest(&dir, body);
                std::fs::write(&path, bytes).unwrap();
                let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
                assert_refused(&entry_of(&inspected, source(&dir), &root), code);
            }
            let (_missing_tmp, missing, _missing_store) = fixture();
            manifest(&missing, "api = '0.1'");
            let (inspected, root) = preview_blocking(&missing, "checklist").unwrap();
            assert_refused(
                &entry_of(&inspected, source(&missing), &root),
                "component_missing",
            );

            std::fs::write(&path, COMPONENT).unwrap();
            manifest(&dir, &format!("api = '0.1'\n{}", schema(16 * 1024)));
            let (inspected, root) = preview_blocking(&dir, "checklist").unwrap();
            let entry = entry_of(&inspected, source(&dir), &root);
            assert_eq!(
                serde_json::to_value(entry.inventory).unwrap()["extension"]["executable"],
                true
            );
        }

        #[cfg(unix)]
        #[test]
        fn an_unsafe_component_entry_refuses_only_the_extension() {
            let (tmp, dir, store) = fixture();
            manifest(&dir, "api = '0.1'");
            let target = tmp.path().join("component");
            std::fs::write(&target, COMPONENT).unwrap();
            std::os::unix::fs::symlink(target, dir.join("extension.wasm")).unwrap();
            let added = ingest_blocking(&store, &dir, "checklist", source(&dir))
                .expect("the ordinary plugin is published");
            assert_refused(&added, "unsafe_path");
            assert_omitted(&store.read_root(&plugin_ref(&added).unwrap()).unwrap());
        }
    }

    #[test]
    fn names_are_validated() {
        assert!(valid_plugin_name("ud-perf"));
        assert!(valid_plugin_name("a.b_c-1"));
        assert!(!valid_plugin_name(""));
        assert!(!valid_plugin_name("-x"));
        assert!(!valid_plugin_name(".x"));
        assert!(!valid_plugin_name("a b"));
        assert!(!valid_plugin_name("a:b"));
        assert!(!valid_plugin_name(&"a".repeat(MAX_PLUGIN_NAME + 1)));
    }

    #[test]
    fn mcp_keys_are_short_unique_and_readable() {
        assert_eq!(mcp_key("ud-perf", "perf-mcp"), "plugin-ud-perf--perf-mcp");
        let long = mcp_key(
            "a-very-long-plugin-name-indeed",
            "an-even-longer-server-name-here",
        );
        assert!(long.len() <= MAX_MCP_KEY, "{long}");
        assert_ne!(
            mcp_key(
                "a-very-long-plugin-name-indeed",
                "an-even-longer-server-name-here-1"
            ),
            mcp_key(
                "a-very-long-plugin-name-indeed",
                "an-even-longer-server-name-here-2"
            )
        );
    }

    #[test]
    fn urls_with_credentials_are_redacted_in_errors() {
        assert_eq!(
            redact("https://user:tok@github.com/x/y.git"),
            "https://***@github.com/x/y.git"
        );
        assert_eq!(
            redact("https://github.com/x/y.git"),
            "https://github.com/x/y.git"
        );
        assert_eq!(redact("https://made/up-key@h/r"), "https://***");
        assert_eq!(redact("/local/path"), "/local/path");
    }

    #[test]
    fn fingerprints_ignore_secrets_but_see_commands() {
        let target = Target::for_kind(HarnessKind::Claude);
        let id = fleet_plugins::PluginRef::for_files(&fleet_plugins::FileMap::new()).id();
        let spec = |token: &str, command: &str| McpServerSpec {
            name: "s".into(),
            transport: SpecTransport::Stdio {
                command: command.into(),
                args: vec![],
                env: vec![("TOKEN".into(), token.into())],
            },
        };
        let f = |s: &McpServerSpec| {
            fingerprint(target, [("p", id)].into_iter(), std::slice::from_ref(s))
        };
        assert_eq!(f(&spec("one", "run")), f(&spec("two", "run")));
        assert_ne!(f(&spec("one", "run")), f(&spec("one", "other")));
        assert_ne!(
            fingerprint(target, [("p", id)].into_iter(), &[]),
            fingerprint(
                Target::for_kind(HarnessKind::Codex),
                [("p", id)].into_iter(),
                &[]
            )
        );
    }

    #[test]
    fn a_marketplace_plugin_is_recorded_under_the_marketplaces_source() {
        let root = Path::new("/clone");
        let candidate = Path::new("/clone/plugins/ud-perf");
        assert_eq!(
            candidate_source(
                &PluginSource::Path {
                    path: "/src".into(),
                    root: None,
                },
                root,
                candidate
            ),
            PluginSource::Path {
                path: candidate.to_path_buf(),
                root: Some(root.to_path_buf()),
            }
        );
        let repo = |subdir: Option<&str>| PluginSource::Git {
            url: "https://example.com/a.git".into(),
            rev: Some("main".into()),
            subdir: subdir.map(Into::into),
        };
        // The marketplace's own sub-directory is kept in front.
        assert_eq!(
            candidate_source(&repo(Some("catalog")), root, candidate),
            repo(Some("catalog/plugins/ud-perf"))
        );
        assert_eq!(
            candidate_source(&repo(None), root, candidate),
            repo(Some("plugins/ud-perf"))
        );
    }

    #[test]
    fn a_failed_clone_names_the_repository_and_git_but_not_the_scratch_path() {
        use fleet_git::GitError;
        let failed = GitError::Failed {
            argv: "git clone --quiet -- https://***@example.com/a.git /h/plugins/tmp/clone-1"
                .into(),
            code: Some(128),
            stderr: "fatal: repository not found\n".into(),
        };
        let text = clone_failure("https://user:tok@example.com/a.git", Some("v1"), &failed);
        assert!(
            text.starts_with(
                "cloning https://***@example.com/a.git at `v1`: fatal: repository not found"
            ),
            "{text}"
        );
        assert!(!text.contains("tok") && !text.contains("clone-"), "{text}");
        let timeout = GitError::Timeout {
            argv: "git clone /h/plugins/tmp/clone-1".into(),
            timeout: Duration::from_secs(300),
        };
        let text = clone_failure("https://example.com/a.git", None, &timeout);
        assert_eq!(
            text,
            "cloning https://example.com/a.git: timed out after 300s"
        );
    }

    #[test]
    fn a_source_in_a_message_carries_no_credentials() {
        let source = PluginSource::Git {
            url: "https://user:token@example.com/a.git?key=token".into(),
            rev: Some("v1".into()),
            subdir: Some("p".into()),
        };
        let text = describe_source(&source);
        assert_eq!(text, "https://***@example.com/a.git?***@v1#p");
        assert!(!text.contains("token"));
    }

    /// Gate item 3: a symlink at any component of a git sub-directory, or a
    /// local plugin folder that is a symlink, is refused.
    #[cfg(unix)]
    #[tokio::test]
    async fn plugin_sources_are_read_without_following_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let clone = tmp.path().join("clone");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(clone.join("a/b")).unwrap();
        std::fs::create_dir_all(outside.join("b")).unwrap();
        std::os::unix::fs::symlink(&outside, clone.join("link")).unwrap();
        assert_eq!(
            real_subdir(&clone, Path::new("a/b")).unwrap(),
            clone.join("a/b")
        );
        for sub in ["link", "link/b"] {
            let error = real_subdir(&clone, Path::new(sub)).unwrap_err();
            assert!(error.contains("symlink"), "{sub}: {error}");
        }
        assert!(local_source(&clone).await.is_ok());
        let error = local_source(&clone.join("link")).await.unwrap_err();
        assert!(error.contains("is a symlink"), "{error}");
    }

    /// Gate re-check item 2: marketplace discovery never follows a symlink
    /// (at `plugins/`, a candidate, a marker, or any component of a listed
    /// `source`), and caps the `marketplace.json` read.
    #[cfg(unix)]
    #[test]
    fn marketplace_candidates_never_follow_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(outside.join("p")).unwrap();
        std::fs::write(outside.join("p/plugin.yaml"), "name: p\n").unwrap();
        let link = |from: &Path, to: &Path| std::os::unix::fs::symlink(from, to).unwrap();

        // `plugins/` itself is a symlink: nothing.
        let m1 = tmp.path().join("m1");
        std::fs::create_dir(&m1).unwrap();
        link(&outside, &m1.join("plugins"));
        assert_eq!(marketplace_candidates(&m1), Vec::<PathBuf>::new());

        // A candidate or its marker is a symlink: only the real one counts.
        let m2 = tmp.path().join("m2");
        std::fs::create_dir_all(m2.join("plugins/real")).unwrap();
        std::fs::write(m2.join("plugins/real/plugin.yaml"), "name: real\n").unwrap();
        link(&outside.join("p"), &m2.join("plugins/linked"));
        std::fs::create_dir_all(m2.join("plugins/marker")).unwrap();
        link(
            &outside.join("p/plugin.yaml"),
            &m2.join("plugins/marker/plugin.yaml"),
        );
        assert_eq!(marketplace_candidates(&m2), vec![m2.join("plugins/real")]);

        // A listed source through a symlinked folder is refused.
        let m3 = tmp.path().join("m3");
        std::fs::create_dir_all(m3.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(m3.join("good")).unwrap();
        link(&outside, &m3.join("via"));
        std::fs::write(
            m3.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"./good"},{"source":"./via/p"}]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&m3), vec![m3.join("good")]);

        // An oversized marketplace.json is not read.
        let m4 = tmp.path().join("m4");
        std::fs::create_dir_all(m4.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(m4.join("good")).unwrap();
        let mut big = String::from(r#"{"plugins":[{"source":"./good"}],"pad":""#);
        big.push_str(&" ".repeat(usize::try_from(MAX_MARKETPLACE_BYTES).unwrap()));
        big.push_str("\"}");
        std::fs::write(m4.join(".claude-plugin/marketplace.json"), big).unwrap();
        assert!(marketplace_json(&m4).is_none());
    }

    /// A FIFO handle stays a FIFO after the path names a regular file.
    #[cfg(unix)]
    #[test]
    fn marketplace_json_checks_the_opened_handle() {
        use rustix::fs::{CWD, Mode, OFlags, openat};

        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join(".claude-plugin")).unwrap();
        let file = tmp.path().join(".claude-plugin/marketplace.json");
        let made = std::process::Command::new("/usr/bin/mkfifo")
            .arg(&file)
            .status()
            .unwrap()
            .success();
        assert!(made);
        assert!(marketplace_json(tmp.path()).is_none());
        let opened_fifo =
            openat(CWD, &file, OFlags::RDONLY | OFlags::NONBLOCK, Mode::empty()).unwrap();
        std::fs::rename(&file, tmp.path().join("old-fifo")).unwrap();
        let real = tmp.path().join("real.json");
        std::fs::write(&real, r#"{"plugins":[]}"#).unwrap();
        std::os::unix::fs::symlink(&real, &file).unwrap();
        assert!(marketplace_json(tmp.path()).is_none());
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, r#"{"plugins":[]}"#).unwrap();
        assert_eq!(
            marketplace_json(tmp.path()).as_deref(),
            Some(r#"{"plugins":[]}"#)
        );
        assert!(read_marketplace_json(opened_fifo.into()).is_none());
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_marketplace_manifest_and_real_subdir_behavior() {
        let tmp = tempfile::tempdir().unwrap();
        let empty = tmp.path().join("empty-manifest");
        std::fs::create_dir_all(empty.join(".claude-plugin")).unwrap();
        std::fs::write(empty.join("plugin.yaml"), "name: root-plug\n").unwrap();
        std::fs::write(
            empty.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&empty), Vec::<PathBuf>::new());
        std::fs::write(
            empty.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"./missing"}]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&empty), Vec::<PathBuf>::new());

        let colon_mkt = tmp.path().join("colon-manifest");
        let colon_dir = colon_mkt.join("plugins/team:tools");
        std::fs::create_dir_all(colon_mkt.join(".claude-plugin")).unwrap();
        std::fs::create_dir_all(colon_dir.join(".claude-plugin")).unwrap();
        std::fs::write(
            colon_dir.join(".claude-plugin/plugin.json"),
            r#"{"name":"team-tools"}"#,
        )
        .unwrap();
        assert_eq!(
            real_subdir(&colon_mkt, Path::new("plugins/team:tools")).unwrap(),
            colon_dir
        );
        std::fs::write(
            colon_mkt.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"./plugins/team:tools"}]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&colon_mkt), vec![colon_dir.clone()]);
        std::fs::write(
            colon_mkt.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"plugins/team:tools"}]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&colon_mkt), vec![colon_dir]);
    }

    #[cfg(windows)]
    #[test]
    fn windows_marketplace_sources_match_unix_rules_and_refuse_escape_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("escape");
        std::fs::create_dir(&outside).unwrap();

        // `"."` is refused matching Unix.
        let dot = tmp.path().join("dot");
        std::fs::create_dir_all(dot.join(".claude-plugin")).unwrap();
        std::fs::write(dot.join("plugin.yaml"), "name: root-plug\n").unwrap();
        std::fs::write(
            dot.join(".claude-plugin/marketplace.json"),
            r#"{"plugins":[{"source":"."}]}"#,
        )
        .unwrap();
        assert_eq!(marketplace_candidates(&dot), Vec::<PathBuf>::new());

        // Empty or filtered manifests with a root marker return no candidates matching Unix.
        let empty = tmp.path().join("empty-manifest");
        std::fs::create_dir_all(empty.join(".claude-plugin")).unwrap();
        std::fs::write(empty.join("plugin.yaml"), "name: root-plug\n").unwrap();
        for manifest in [
            r#"{"plugins":[]}"#,
            r#"{"plugins":[{"source":"./missing"}]}"#,
            r#"{"plugins":[{"source":"C:escape"},{"source":"..\\escape"},{"source":"../escape"}]}"#,
        ] {
            std::fs::write(empty.join(".claude-plugin/marketplace.json"), manifest).unwrap();
            assert_eq!(marketplace_candidates(&empty), Vec::<PathBuf>::new());
        }

        // Drive, root, backslash, colon, and parent paths are refused while `./good` resolves.
        let market = tmp.path().join("market");
        let meta = market.join(".claude-plugin");
        std::fs::create_dir_all(&meta).unwrap();
        std::fs::create_dir(market.join("good")).unwrap();
        let abs_out = outside.display().to_string().replace('\\', "\\\\");
        let doc = format!(
            r#"{{"plugins":[{{"source":"./good"}},{{"source":"C:escape"}},{{"source":"C:\\escape"}},{{"source":"{abs_out}"}},{{"source":"\\escape"}},{{"source":"/escape"}},{{"source":"..\\escape"}},{{"source":"../escape"}},{{"source":"./..\\escape"}}]}}"#
        );
        std::fs::write(meta.join("marketplace.json"), &doc).unwrap();
        assert_eq!(marketplace_candidates(&market), vec![market.join("good")]);
        for bad in [
            "C:escape",
            r"C:\escape",
            r"\escape",
            r"..\escape",
            "../escape",
            "plugins/team:tools",
        ] {
            assert!(real_subdir(&market, Path::new(bad)).is_err(), "{bad}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_marketplace_json_reads_regular_file_and_enforces_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let market = tmp.path().join("market");
        let meta = market.join(".claude-plugin");
        std::fs::create_dir_all(&meta).unwrap();
        std::fs::create_dir(market.join("good")).unwrap();
        let json_path = meta.join("marketplace.json");
        let doc = r#"{"plugins":[{"source":"./good"}]}"#;
        std::fs::write(&json_path, doc).unwrap();
        assert_eq!(marketplace_json(&market).as_deref(), Some(doc));
        assert_eq!(marketplace_candidates(&market), vec![market.join("good")]);
        let mut big = String::from(r#"{"plugins":[],"pad":""#);
        big.push_str(&" ".repeat(usize::try_from(MAX_MARKETPLACE_BYTES).unwrap()));
        big.push_str("\"}");
        std::fs::write(&json_path, big).unwrap();
        assert!(marketplace_json(&market).is_none());
        std::fs::remove_file(&json_path).unwrap();
        std::fs::create_dir(&json_path).unwrap();
        assert!(marketplace_json(&market).is_none());
    }

    #[test]
    fn marketplace_root_sources_match_across_platforms() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root-market");
        std::fs::create_dir_all(root.join(".claude-plugin")).unwrap();
        for (src, want) in [("", true), ("./", true), ("././", true), (".", false)] {
            let body = format!(r#"{{"plugins":[{{"source":"{src}"}}]}}"#);
            std::fs::write(root.join(".claude-plugin/marketplace.json"), body).unwrap();
            assert_eq!(marketplace_candidates(&root).contains(&root), want, "{src}");
        }
    }

    #[tokio::test]
    async fn retired_link_collision_requests_restart_and_active_collision_is_refused_before_save() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(base.path());
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..crate::config::DaemonConfig::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await
        .unwrap();

        let src_dir = tempfile::tempdir().unwrap();
        let make_plugin = |dir_name: &str, plugin_name: &str, skill_name: &str| {
            let dir = src_dir.path().join(dir_name);
            std::fs::create_dir_all(dir.join(".claude-plugin")).unwrap();
            std::fs::create_dir_all(dir.join(format!("skills/{skill_name}"))).unwrap();
            std::fs::write(
                dir.join(".claude-plugin/plugin.json"),
                format!(r#"{{"name":"{plugin_name}","version":"1.0.0"}}"#),
            )
            .unwrap();
            std::fs::write(
                dir.join(format!("skills/{skill_name}/SKILL.md")),
                format!("---\nname: {skill_name}\ndescription: {skill_name}\n---\n"),
            )
            .unwrap();
            dir
        };
        let service = &kernel.deps.plugins;
        let first_name = ".demo";
        let colliding = format!(
            "demo-{}",
            HEXLOWER.encode(&Sha256::digest(first_name.as_bytes())[..4])
        );
        for (dir_name, plugin_name, skill_name) in [
            ("loaded", "loaded", "loaded-skill"),
            ("second", colliding.as_str(), "demo-second"),
        ] {
            service
                .add(PluginSource::Path {
                    path: make_plugin(dir_name, plugin_name, skill_name),
                    root: None,
                })
                .await
                .unwrap();
        }
        // Seed a stored catalog entry whose leading dot is stripped and hashed by
        // `link_name` on every platform, colliding with `colliding`.
        let (mut first_entry, _) = service
            .add(PluginSource::Path {
                path: make_plugin("first-seed", "demo-seed", "demo-first"),
                root: None,
            })
            .await
            .unwrap();
        let first_dir = make_plugin("first", first_name, "demo-first");
        let first_files =
            fleet_plugins::read_dir(&first_dir, &fleet_plugins::ReadDirOptions::default()).unwrap();
        let first_root = service
            .store()
            .ingest_map_pinned(&first_files, &format!("catalog:{first_name}"))
            .unwrap();
        first_entry.name = first_name.into();
        first_entry.root = first_root.id().to_hex();
        first_entry.source = PluginSource::Path {
            path: first_dir,
            root: None,
        };
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::DeletePlugin("demo-seed".into()))
            .await
            .unwrap();
        kernel
            .deps
            .store
            .write(fleet_store::WriteCmd::UpsertPlugin(first_entry))
            .await
            .unwrap();

        // Active-link collision is refused before saving on LinkFarm-backed targets,
        // while non-LinkFarm targets such as Codex and project defaults accept it.
        let sid = SessionId::new();
        let initial = SelectionRecord {
            selection: PluginSelection::of(["loaded"]),
            generation: 0,
        };
        let target = LINKED_CLAUDE;
        let codex_target = Target::for_kind(HarnessKind::Codex);
        service
            .put_session_selection_for_target(sid, None, target, initial.clone())
            .await
            .unwrap();
        let patch_err = service
            .change_session_selection(
                sid,
                target,
                SelectionChange::Patch(PluginPatch {
                    disable: vec!["loaded".into()],
                    enable: vec![first_name.into(), colliding.as_str().into()],
                    ..PluginPatch::default()
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(patch_err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(
            patch_err.message.contains("conflicting plugin link names"),
            "{}",
            patch_err.message
        );
        assert_eq!(service.session_selection(sid).await.unwrap(), Some(initial));

        let codex_sid = SessionId::new();
        let codex_sel = PluginSelection::of([first_name, colliding.as_str()]);
        service
            .put_session_selection_for_target(
                codex_sid,
                None,
                codex_target,
                SelectionRecord {
                    selection: codex_sel.clone(),
                    generation: 0,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            service
                .session_selection(codex_sid)
                .await
                .unwrap()
                .map(|r| r.selection),
            Some(codex_sel.clone())
        );

        let pid = crate::test_support::selection_project(&kernel)
            .await
            .unwrap();
        let proj = service
            .change_project_selection(pid, SelectionChange::Replace(codex_sel.clone()))
            .await
            .unwrap();
        assert_eq!(proj.selection, codex_sel);

        let lease = PluginLease::new(service, sid);
        lease
            .state
            .lock()
            .linked
            .insert(first_name.to_owned(), PathBuf::from("retired-demo"));

        let swap = PluginSelection::of([colliding.as_str()]);
        let materialized = service.materialize(&lease, target, &swap).await.unwrap();
        assert!(materialized.restart_required);
        assert_eq!(materialized.change.pins.len(), 0);
        assert_eq!(materialized.change.links.len(), 0);
        assert!(lease.state.lock().linked.contains_key(first_name));
        assert!(!lease.state.lock().linked.contains_key(&colliding));

        let both = PluginSelection::of([first_name, colliding.as_str()]);
        let err = service
            .materialize(&lease, target, &both)
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(
            err.message.contains("conflicting plugin link names"),
            "{}",
            err.message
        );

        kernel.deps.shutdown.cancel();
        drop((materialized, lease, kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_codex_session_allows_aux_link_pair_while_claude_refuses_it() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(base.path());
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..crate::config::DaemonConfig::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await
        .unwrap();

        let src_dir = crate::test_tempdir::tempdir().unwrap();
        let make_plugin = |dir_name: &str, plugin_name: &str, skill_name: &str| {
            let dir = src_dir.path().join(dir_name);
            std::fs::create_dir_all(dir.join(".claude-plugin")).unwrap();
            std::fs::create_dir_all(dir.join(format!("skills/{skill_name}"))).unwrap();
            std::fs::write(
                dir.join(".claude-plugin/plugin.json"),
                format!(r#"{{"name":"{plugin_name}","version":"1.0.0"}}"#),
            )
            .unwrap();
            std::fs::write(
                dir.join(format!("skills/{skill_name}/SKILL.md")),
                format!("---\nname: {skill_name}\ndescription: demo\n---\nbody\n"),
            )
            .unwrap();
            dir
        };

        let service = &kernel.deps.plugins;
        let colliding = format!("aux-{}", HEXLOWER.encode(&Sha256::digest(b"aux")[..4]));
        for (dir_name, plugin_name, skill_name) in [
            ("first", "aux", "aux-first"),
            ("second", colliding.as_str(), "aux-second"),
        ] {
            service
                .add(PluginSource::Path {
                    path: make_plugin(dir_name, plugin_name, skill_name),
                    root: None,
                })
                .await
                .unwrap();
        }

        let pair = PluginSelection::of(["aux", colliding.as_str()]);
        let codex = Target::for_kind(HarnessKind::Codex);
        let claude = LINKED_CLAUDE;

        let codex_sid = SessionId::new();
        service
            .put_session_selection_for_target(
                codex_sid,
                None,
                codex,
                SelectionRecord {
                    selection: PluginSelection::of(["aux"]),
                    generation: 0,
                },
            )
            .await
            .unwrap();
        let (updated, changed) = service
            .change_session_selection(
                codex_sid,
                codex,
                SelectionChange::Patch(PluginPatch {
                    enable: vec![colliding.as_str().into()],
                    ..PluginPatch::default()
                }),
            )
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(updated.selection, pair);

        let claude_sid = SessionId::new();
        let err = service
            .put_session_selection_for_target(
                claude_sid,
                None,
                claude,
                SelectionRecord {
                    selection: pair,
                    generation: 0,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(
            err.message.contains("conflicting plugin link names"),
            "{}",
            err.message
        );
        assert_eq!(service.session_selection(claude_sid).await.unwrap(), None);

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_claude_save_skips_native_only_antigravity_link_collisions() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::config::Paths::new(base.path());
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..crate::config::DaemonConfig::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await
        .unwrap();

        let src_dir = crate::test_tempdir::tempdir().unwrap();
        let make_plugin =
            |dir_name: &str, marker_dir: &str, plugin_name: &str, skill_name: &str| {
                let dir = src_dir.path().join(dir_name);
                std::fs::create_dir_all(dir.join(marker_dir)).unwrap();
                std::fs::create_dir_all(dir.join(format!("skills/{skill_name}"))).unwrap();
                std::fs::write(
                    dir.join(format!("{marker_dir}/plugin.json")),
                    format!(r#"{{"name":"{plugin_name}","version":"1.0.0"}}"#),
                )
                .unwrap();
                std::fs::write(
                    dir.join(format!("skills/{skill_name}/SKILL.md")),
                    format!("---\nname: {skill_name}\ndescription: demo\n---\nbody\n"),
                )
                .unwrap();
                dir
            };

        let service = &kernel.deps.plugins;
        let aux_hash = format!("aux-{}", HEXLOWER.encode(&Sha256::digest(b"aux")[..4]));
        let con_hash = format!("con-{}", HEXLOWER.encode(&Sha256::digest(b"con")[..4]));
        for (dir_name, marker_dir, plugin_name, skill_name) in [
            ("agy-aux", ".antigravity-plugin", "aux", "agy-skill"),
            (
                "claude-aux-hash",
                ".claude-plugin",
                aux_hash.as_str(),
                "claude-aux",
            ),
            ("claude-con", ".claude-plugin", "con", "con-first"),
            (
                "claude-con-hash",
                ".claude-plugin",
                con_hash.as_str(),
                "con-second",
            ),
        ] {
            service
                .add(PluginSource::Path {
                    path: make_plugin(dir_name, marker_dir, plugin_name, skill_name),
                    root: None,
                })
                .await
                .unwrap();
        }

        let claude = LINKED_CLAUDE;
        let mixed = PluginSelection::of(["aux", aux_hash.as_str()]);
        let sid = SessionId::new();
        service
            .put_session_selection_for_target(
                sid,
                None,
                claude,
                SelectionRecord {
                    selection: PluginSelection::of(["aux"]),
                    generation: 0,
                },
            )
            .await
            .unwrap();
        let (updated, changed) = service
            .change_session_selection(
                sid,
                claude,
                SelectionChange::Patch(PluginPatch {
                    enable: vec![aux_hash.as_str().into()],
                    ..PluginPatch::default()
                }),
            )
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(updated.selection, mixed);
        assert_eq!(
            service
                .session_selection(sid)
                .await
                .unwrap()
                .map(|r| r.selection),
            Some(mixed.clone())
        );

        let lease = PluginLease::new(service, sid);
        let materialized = service.materialize(&lease, claude, &mixed).await.unwrap();
        assert!(
            materialized
                .warnings
                .iter()
                .any(|w| w.contains("plugin `aux` is native to Antigravity and was skipped")),
            "{:?}",
            materialized.warnings
        );

        let both_claude = PluginSelection::of(["con", con_hash.as_str()]);
        let claude_sid2 = SessionId::new();
        let err = service
            .put_session_selection_for_target(
                claude_sid2,
                None,
                claude,
                SelectionRecord {
                    selection: both_claude,
                    generation: 0,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(
            err.message.contains("conflicting plugin link names"),
            "{}",
            err.message
        );
        assert_eq!(service.session_selection(claude_sid2).await.unwrap(), None);

        kernel.deps.shutdown.cancel();
        drop((materialized, lease, kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_plugin_add_rejects_userinfo_file_url_without_echoing_token() {
        use crate::projects::canonicalize_path as cp;
        use crate::win_fs::tests::create_raw_ntfs_junction as rj;
        use fleet_core::{SessionId, model::SessionState, win_fs as wf};
        use fleet_protocol::response::AttachOutcome::Failed;
        use fleet_protocol::{PageRequest as Pr, SessionFilter as Sf, TurnInput as Ti};
        use serde_json::{from_value, json};
        use std::fs;
        let (tmp, sup) = (tempfile::tempdir().unwrap(), fleet_proc::Supervisor::new());
        let (p, cfg) = (
            Paths::new(tmp.path().join("f")),
            crate::DaemonConfig::default(),
        );
        std::fs::create_dir_all(&p.home).unwrap();
        let pid = ProjectId::new();
        let pj = format!(
            r#"{{"id":"{pid}","slug":"d","name":"d","source":{{"kind":"remote","url":"https://e.invalid/r.git"}},"mirror_path":"C:\\m","default_branch":"main","state":{{"state":"ready"}},"created_at":0}}"#
        );
        let st = fleet_store::Store::open(&p.db, fleet_store::StoreConfig::default()).unwrap();
        let pr: fleet_core::model::Project = serde_json::from_str(&pj).unwrap();
        st.write(WriteCmd::UpsertProject(pr)).await.unwrap();
        drop(st);
        let drv =
            crate::DriverRegistry::new().with(Arc::new(fleet_harness::fake::FakeDriver::default()));
        let k = crate::test_support::open(p, cfg, drv, sup).await.unwrap();
        let (url, rev, subdir) = ("file://token@host/share/repo".into(), None, None);
        let src = PluginSource::Git { url, rev, subdir };
        let err = k.deps.plugins.add(src).await.unwrap_err();
        let bad = "token|plain path|local drive path";
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(bad.split('|').all(|b| !err.message.contains(b)), "{err}");
        let (inv, ctx) = (
            fleet_protocol::ErrorCode::InvalidRequest,
            crate::ctx::RequestCtx::internal(),
        );
        let urls = concat!(
            "https://sec.invalid/r\u{0007}|",
            r"\\192.0.2.1\sec\r|file:///C:/sec:tok/r"
        );
        for u in urls.split('|') {
            let (url, rev, subdir) = (u.into(), None, None);
            let s = PluginSource::Git { url, rev, subdir };
            let e = k.deps.plugins.add(s).await.unwrap_err();
            assert!(e.code == inv && !e.message.contains("sec"), "{u} -> {e}");
            assert!(!e.message.starts_with("invalid arg"), "{u} -> {e}");
        }
        for raw in [r"\\192.0.2.1\s\r", "https://user:pass@h/r", r"C:\w\repo."] {
            let pb = PathBuf::from(raw);
            assert!(local_source(&pb).await.is_err());
            let (path, root) = (pb.clone(), None);
            let ps = PluginSource::Path { path, root };
            let (path, root) = (pb.clone(), Some(tmp.path().into()));
            let rp = PluginSource::Path { path, root };
            let args = serde_json::json!({"harness":{"kind":"fake"}, "cwd": raw});
            let req = serde_json::from_value(args).unwrap();
            let e_att = k.worktrees.attach(&ctx, pid, pb.clone(), None).await;
            let e_upd = k.projects.update(pid, Some(pb.clone())).await;
            for e in [
                k.deps.plugins.add(ps).await.unwrap_err(),
                k.deps.plugins.add(rp).await.unwrap_err(),
                k.sessions.create(&ctx, req).await.unwrap_err(),
                e_att.unwrap_err(),
                e_upd.unwrap_err(),
                k.imports.detect(None, vec![pb]).await.unwrap_err(),
            ] {
                assert!(e.code == inv && !e.message.contains(raw), "{raw} -> {e}");
            }
        }
        let pts = [r"\\192.0.2.1\sec\r", "https://u:sec@h/r"].map(PathBuf::from);
        let res = k.worktrees.attach_many(&ctx, pid, pts.into()).await;
        for r in res.unwrap() {
            assert!(r.path.as_os_str().is_empty());
            assert!(matches!(r.outcome, Failed(f) if f.code == inv && !f.message.contains("sec")));
        }
        let (base, link) = (tmp.path().canonicalize().unwrap(), tmp.path().join("link"));
        let dot = PathBuf::from(format!(r"{}\dir.", base.display()));
        let (sub, child) = (dot.join("sub"), link.join("sub"));
        std::fs::create_dir_all(&sub).unwrap();
        fleet_core::win_fs::create_ntfs_junction(&link, &dot).unwrap();
        assert!(fleet_core::check_local_path(&child, true, true).is_ok());
        assert_eq!(tokio::fs::canonicalize(&child).await.unwrap(), sub);
        let req = serde_json::json!({"harness":{"kind":"fake"}, "cwd": &child});
        let req = serde_json::from_value(req).unwrap();
        let ps = |path, root| PluginSource::Path { path, root };
        let (un, rt) = (ps(child.clone(), None), ps(child.join("p"), Some(child)));
        for err in [
            k.sessions.create(&ctx, req).await.unwrap_err(),
            k.deps.plugins.add(un).await.unwrap_err(),
            k.deps.plugins.add(rt).await.unwrap_err(),
        ] {
            let (msg, blk) = (&err.message, ["dir.", "link", "sub"]);
            let ok = msg.contains("dot or space") && blk.iter().all(|s| !msg.contains(s));
            assert!(err.code == inv && ok, "{err}");
        }
        let _ = (std::fs::remove_dir(&link), std::fs::remove_dir_all(&dot));
        let (tp, lj) = (tmp.path(), wf::create_ntfs_junction);
        let (nt, unc) = (r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r");
        let (real, uj, lo, sd) = (tp.join("r0"), tp.join("u"), tp.join("l"), tp.join("r0/s"));
        for d in ["p", "m/p", "s"] {
            fs::create_dir_all(real.join(d)).unwrap();
        }
        fs::write(real.join("p/plugin.json"), r#"{"name":"p1"}"#).unwrap();
        fs::write(real.join("m/p/plugin.json"), r#"{"name":"p2"}"#).unwrap();
        let _ = (rj(&uj, nt, unc).unwrap(), lj(&lo, &real).unwrap());
        let ce = cp(&uj).await.unwrap_err();
        let rq = |c: &Path| from_value(json!({"harness":{"kind":"fake"},"cwd":c})).unwrap();
        let (sm, pl) = (&k.sessions, &k.deps.plugins);
        let e1 = sm.create(&ctx, rq(&uj)).await.unwrap_err();
        let s1 = sm.create(&ctx, rq(&lo.join("s"))).await.unwrap();
        assert!(ce.kind() == std::io::ErrorKind::InvalidInput && e1.code == inv);
        assert_eq!(s1.cwd, cp(&sd).await.unwrap());
        let (up, lp, um, lm) = (uj.join("p"), lo.join("p"), uj.join("m"), lo.join("m"));
        let lse = local_source(&up).await.unwrap_err();
        let lp_ok = local_source(&lp).await.is_ok();
        let ok_l = |s: &str| s.contains("local drive") && !s.contains("192.0.2.1");
        assert!(lse.contains(&up.display().to_string()) && ok_l(&lse) && lp_ok);
        let e2 = pl.add(ps(up.clone(), None)).await.unwrap_err();
        let e3 = pl.add(ps(um.join("p"), Some(um))).await.unwrap_err();
        let (mut u0, mut l0) = (ps(up, None), ps(lp.clone(), None));
        let e4 = pl.resolve_source(&mut u0, false).await.unwrap_err();
        let (uc, _) = pl.resolve_source(&mut l0, false).await.unwrap();
        assert_eq!(uc, cp(&real.join("p")).await.unwrap());
        pl.add(ps(lp, None)).await.unwrap();
        pl.add(ps(lm.join("p"), Some(lm))).await.unwrap();
        let bg = fleet_protocol::request::BackgroundAction::Start { argv: vec![] };
        let bge = sm.background_job(&k.reach, &ctx, s1.id, bg).await;
        let bad = |e: &ServiceError| e.code == inv && ok_l(&e.message);
        assert!(bad(&e1) && bad(&e2) && bad(&e3) && bad(&e4) && bge.is_err());
        let (git, repo) = (&k.deps.git, tp.join("r"));
        fs::create_dir(&repo).unwrap();
        let g = "init -b main|-c user.name=a -c user.email=a@b commit --allow-empty -m x|worktree add -q -b b1 ../wl|worktree add -q -b b2 ../wu|worktree add -q -b b3 ../wv";
        for a in g.split('|') {
            let c = GitCall::new(a.split(' ')).cwd(&repo);
            git.run(c).await.unwrap();
        }
        let src = fleet_core::model::ProjectSource::Local { path: repo };
        let pid2 = k.projects.add(&ctx, None, src, None).await.unwrap().id;
        let (wl, wlr, wu) = (tp.join("wl"), tp.join("wlr"), tp.join("wu"));
        let (wv, wvr) = (tp.join("wv"), tp.join("wvr"));
        let _ = (fs::rename(&wl, &wlr).unwrap(), lj(&wl, &wlr).unwrap());
        let _ = (fs::remove_dir_all(&wu).unwrap(), rj(&wu, nt, unc).unwrap());
        fs::rename(&wv, &wvr).unwrap();
        let vt = crate::win_fs::tests::vol_guid_target(&wvr);
        rj(&wv, &vt, &vt).unwrap();
        let found = k.worktrees.discover(pid2).await.unwrap();
        let (wc, wvc) = (cp(&wlr).await.unwrap(), cp(&wvr).await.unwrap());
        let ok_f = found.iter().any(|c| c.path == wc) && !found.iter().any(|c| c.path == wvc);
        assert!(ok_f && !format!("{found:?}").contains("192.0.2.1"));
        sm.stop(s1.id).await.unwrap();
        let _ = (fs::remove_dir(&sd).unwrap(), rj(&sd, nt, unc).unwrap());
        let eu = sm.send_turn(&ctx, s1.id, Ti::text("u")).await.unwrap_err();
        let _ = (fs::remove_dir(&sd).unwrap(), lj(&sd, &real).unwrap());
        sm.send_turn(&ctx, s1.id, Ti::text("ok")).await.unwrap();
        let el = wf::ensure_local_drive_letter;
        let nm = |d: &u8| el(*d).is_err_and(|e| e.to_string() == "drive not mounted");
        let drv = (b'M'..=b'Z').rev().find(nm).unwrap();
        let mut s3 = sm.get(s1.id).await.unwrap();
        (s3.id, s3.state) = (SessionId::new(), SessionState::Stopped);
        let md = PathBuf::from(format!(r"{}:\missing-drive-folder", char::from(drv)));
        let nf = crate::projects::canonicalize_local_sync(&md, false).unwrap_err();
        let rm = wf::is_local_drive_type(wf::DRIVE_REMOVABLE);
        assert!(
            nf.kind() == std::io::ErrorKind::NotFound && rm && eu.code == inv && ok_l(&eu.message)
        );
        for cwd in [md, tp.join("no-such-folder")] {
            s3.cwd = cwd;
            let w = WriteCmd::UpsertSession(s3.clone());
            k.deps.store.write(w).await.unwrap();
            let lst = sm.list(Sf::default(), Pr::default()).await.unwrap();
            let eg = sm.send_turn(&ctx, s3.id, Ti::text("g")).await.unwrap_err();
            let gone = eg.code == fleet_protocol::error::ErrorCode::Conflict;
            assert!(lst.items.iter().any(|x| x.id == s3.id) && gone);
            assert!(eg.message.contains("no longer exists"));
            assert_eq!(sm.get(s3.id).await.unwrap().cwd, s3.cwd);
        }
        k.deps.shutdown.cancel();
    }

    #[tokio::test]
    async fn daemon_local_path_doors_and_inventory() {
        const PATH_DOORS: &str = concat!(
            "add_project update_project attach_worktree attach_worktrees create_session ",
            "create_session_with_turn create_session_with_turn_and_subscribe send_turn steer ",
            "schedule_send add_plugin add_marketplace preview_marketplace detect_imports ",
            "scan_import apply_import background_command"
        );
        let ms = fleet_protocol::RequestBody::METHODS;
        assert_eq!((ms.len(), PATH_DOORS.split_whitespace().count()), (152, 17));
        assert!(PATH_DOORS.split_whitespace().all(|m| ms.contains(&m)));
        #[cfg(not(windows))]
        {
            use fleet_protocol::response::AttachOutcome::Failed;
            let (tmp, sup) = (tempfile::tempdir().unwrap(), fleet_proc::Supervisor::new());
            let p = Paths::new(tmp.path().join("f"));
            let cfg = crate::DaemonConfig::default();
            let drv = crate::DriverRegistry::new();
            let drv = drv.with(Arc::new(fleet_harness::fake::FakeDriver::default()));
            let k = crate::test_support::open(p, cfg, drv, sup).await.unwrap();
            let d = tmp.path().join("a@b:1.");
            let ctx = crate::ctx::RequestCtx::internal();
            std::fs::create_dir(&d).unwrap();
            std::fs::write(d.join("plugin.json"), r#"{"name":"demo"}"#).unwrap();
            std::fs::write(d.join("projects.json"), "{}").unwrap();
            let (path, root) = (d.clone(), None);
            let ps = PluginSource::Path { path, root };
            k.deps.plugins.add(ps).await.unwrap();
            std::fs::create_dir_all(d.join("m/.claude-plugin")).unwrap();
            std::fs::write(d.join("m/.claude-plugin/plugin.json"), r#"{"name":"mp"}"#).unwrap();
            let (pl, path, root) = (&k.deps.plugins, d.clone(), None);
            let ps = PluginSource::Path { path, root };
            pl.preview_marketplace(ps.clone()).await.unwrap();
            pl.add_marketplace(ps, &[]).await.unwrap();
            let ci = "init -b main|-c user.name=a -c user.email=a@b commit --allow-empty -m x";
            for args in ci.split('|') {
                let c = GitCall::new(args.split(' ')).cwd(&d);
                k.deps.git.run(c).await.unwrap();
            }
            let req = serde_json::json!({"harness":{"kind":"fake"}, "cwd": d});
            let req = serde_json::from_value(req).unwrap();
            k.sessions.create(&ctx, req).await.unwrap();
            let src = fleet_core::model::ProjectSource::Local { path: d.clone() };
            let pr = k.projects.add(&ctx, Some("demo".into()), src, None).await;
            let pid = pr.unwrap().id;
            k.projects.update(pid, Some(d.clone())).await.unwrap();
            assert!(k.worktrees.attach(&ctx, pid, d.clone(), None).await.is_ok());
            let many = k.worktrees.attach_many(&ctx, pid, vec![d.clone()]).await;
            assert!(matches!(many.unwrap().as_slice(), [x0] if !matches!(x0.outcome, Failed(_))));
            k.imports.detect(None, vec![d.clone()]).await.unwrap();
            let kind = fleet_core::import::ImportSourceKind::Canopy;
            k.imports.scan(kind, &d).await.unwrap();
            let opt = fleet_core::import::ImportOptions::default();
            k.imports.apply(&ctx, kind, &d, vec![], opt).await.unwrap();
            k.shutdown().await;
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_marketplace_paths_use_forward_slashes() {
        use crate::test_support::{open, selection_project};
        use std::fs::{create_dir_all as md, write as wr};
        let (tmp, sup) = (tempfile::tempdir().unwrap(), fleet_proc::Supervisor::new());
        let (repo, plug) = (tmp.path().join("r"), tmp.path().join("r/plugins/p"));
        let bad = repo.join("plugins/broken");
        md(&plug).unwrap();
        md(&bad).unwrap();
        wr(plug.join("plugin.json"), r#"{"name":"p"}"#).unwrap();
        wr(plug.join("fleet-extension.toml"), "api='0.1'\ngrants=[]").unwrap();
        wr(plug.join("extension.wasm"), b"\0asm\x0d\0\x01\0").unwrap();
        wr(bad.join("plugin.json"), "{").unwrap();
        let drv = crate::DriverRegistry::new();
        let drv = drv.with(Arc::new(fleet_harness::fake::FakeDriver::default()));
        let cfg = crate::DaemonConfig::default();
        let app = open(Paths::new(tmp.path().join("h")), cfg, drv, sup)
            .await
            .unwrap();
        let cmds = "init -qb main|add .|-c user.name=a -c user.email=a@b commit -qm i";
        for arg in cmds.split('|') {
            let call = GitCall::new(arg.split(' ')).cwd(&repo);
            app.deps.git.run(call).await.unwrap();
        }
        let (url, pl) = (repo.to_string_lossy().into_owned(), &app.deps.plugins);
        let src = |sub: Option<&str>| {
            let (url, rev, subdir) = (url.clone(), None, sub.map(str::to_owned));
            PluginSource::Git { url, rev, subdir }
        };
        let (direct, _) = pl.add(src(Some(r"plugins\p"))).await.unwrap();
        let proj = selection_project(&app).await.unwrap();
        let raw = serde_json::json!({"extensions":[{
            "op":"enable","id":"p","mode":"declared","digest":direct.root,"grants":[]
        }]});
        let chg = SelectionChange::Patch(serde_json::from_value(raw).unwrap());
        let approved = pl.change_project_selection(proj, chg).await.unwrap();
        let prev = pl.preview_marketplace(src(None)).await.unwrap();
        let (mp, _) = pl.add_marketplace(src(None), &["p".into()]).await.unwrap();
        let after = pl.project_selection(proj).await.unwrap();
        let (want, stale) = (src(Some("plugins/p")), after.selection.extensions[0].stale);
        assert_eq!(
            (&direct.source, &mp[0].source, stale),
            (&want, &want, false)
        );
        assert_eq!(after, approved);
        let sk = &prev.skipped[0];
        assert!(sk.path == "plugins/broken" && sk.reason.contains("`plugins/broken`"));
        assert!(!sk.reason.contains('\\'));
        app.shutdown().await;
        let (rel, dir) = (Path::new("plugins").join("nested"), Path::new(r"C:\m"));
        let (cand, bs) = (dir.join("plugins").join("broken"), Some(r"base\sub\"));
        let sk = skipped_candidate(dir, &cand, "bad".into());
        let cases = [
            (join_subdir(None, &rel), "plugins/nested"),
            (join_subdir(Some(""), &rel), "plugins/nested"),
            (join_subdir(Some("base/"), &rel), "base/plugins/nested"),
            (join_subdir(bs, &rel), "base/sub/plugins/nested"),
            (sk.path, "plugins/broken"),
            (display_dir(Some(dir), &cand), "`plugins/broken`"),
        ];
        assert!(sk.reason == "bad" && cases.iter().all(|(g, w)| g == w && !g.contains('\\')));
    }
}
