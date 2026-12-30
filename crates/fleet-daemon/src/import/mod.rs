//! Import from other tools: detect, scan into a plan, apply.
//!
//! The readers live in `fleet-import` (one per tool, synchronous, read-only).
//! This service is the part that knows fleet:
//!
//! * **detect** asks the readers which data roots exist on this machine;
//! * **scan** reads one root and judges every item against what fleet has
//!   (projects by checkout and remote, plugins by catalog name and wrapper
//!   ledger, MCP servers by import provenance), answering a plan an interface
//!   can show as a checklist;
//! * **apply** imports the items the caller names, one at a time and each on
//!   its own, through the services interfaces already use (`ProjectService`,
//!   `WorktreeService`, `PluginService`, `McpServerService`), and answers one
//!   result per item.
//!
//! Applying is idempotent: the judgement is made again from the source and
//! from fleet's current state, an item that is already there is reported as
//! such, and a failed item can simply be tried again. The source is never
//! written to; writes go to fleet's own project, plugin and MCP catalogs and
//! wrapper-plugin staging under `$FLEET_HOME/imports`.
//!
//! See ARCHITECTURE section 10 ("Importing from another tool") for how
//! standalone skills and MCP servers are represented.

mod exec;
mod plan;
mod wrapper;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use data_encoding::HEXLOWER;
use fleet_core::import::{
    ImportInstall, ImportItem, ImportItemId, ImportItemKind, ImportNote, ImportOptions,
    ImportOutcome, ImportPlan, ImportReport, ImportSourceKind, ImportState, MAX_IMPORT_ITEMS,
    MAX_PLAN_ITEMS,
};
use fleet_import::{DetectEnv, Intent, SourceItem, SourceScan};
use fleet_store::{MAX_PAGE_LIMIT, Page, projects};
use futures::StreamExt as _;
use parking_lot::Mutex as SyncMutex;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use self::plan::{Action, FleetView, Judged, Probe, ProjectIndex, judge};
pub(crate) use self::wrapper::retire;
use crate::ctx::RequestCtx;
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::Deps;
use crate::projects::{CheckoutKey, ProjectService, checkout_key, require_absolute};
use crate::sessions::SessionManager;
use crate::worktrees::WorktreeService;

/// Git probes of checkouts that run at once while planning.
const PROBE_CONCURRENCY: usize = 8;

/// How long a scan nobody asked for again is kept for the next apply.
///
/// An interface that shows progress sends one `ApplyImport` per item, and
/// each would otherwise read the whole data root again (every workspace and
/// server file, every skill directory): N items, N full reads. A stepwise
/// apply keeps hitting the entry, so this only has to outlast the gap
/// between two of its steps.
const SCAN_IDLE: Duration = Duration::from_secs(120);

/// A scan kept for the requests that follow it.
#[derive(Debug)]
struct CachedScan {
    kind: ImportSourceKind,
    root: PathBuf,
    /// `ImportSource::stamp` of the root when it was read.
    stamp: u64,
    /// When the entry was made or last used.
    used: Instant,
    scan: Arc<SourceScan>,
}

/// Everything `run` needs besides the item.
#[derive(Debug)]
pub(super) struct RunCtx {
    /// Identifies the data root in idempotency keys.
    pub(super) root_key: String,
    /// Canonical `$FLEET_HOME` root used to validate staging components.
    pub(super) home: PathBuf,
    /// Source directory name under `$FLEET_HOME/imports`.
    pub(super) source: &'static str,
    /// Where this source's wrapper plugins are staged.
    pub(super) staging: PathBuf,
    /// The scan used for this plan/apply. MCP migration facts are recomputed
    /// against staged wrappers instead of cached with the source scan.
    pub(super) scan: Arc<SourceScan>,
    /// Attach the known worktrees of imported projects.
    pub(super) attach_worktrees: bool,
}

/// Detects, plans and applies imports.
#[derive(Debug)]
pub struct ImportService {
    pub(crate) deps: Deps,
    pub(crate) projects: Arc<ProjectService>,
    pub(crate) worktrees: Arc<WorktreeService>,
    pub(crate) sessions: Arc<SessionManager>,
    /// One apply at a time: wrapper plugins are staged on disk and a plan
    /// must not be judged while another apply is half done.
    apply_lock: Mutex<()>,
    /// The latest scan of one root (see [`SCAN_IDLE`]).
    scans: SyncMutex<Option<CachedScan>>,
}

impl ImportService {
    /// Creates the service.
    #[must_use]
    pub fn new(
        deps: Deps,
        projects: Arc<ProjectService>,
        worktrees: Arc<WorktreeService>,
        sessions: Arc<SessionManager>,
    ) -> Self {
        Self {
            deps,
            projects,
            worktrees,
            sessions,
            apply_lock: Mutex::new(()),
            scans: SyncMutex::new(None),
        }
    }

    /// The data roots of `source` (every source if `None`) on this machine:
    /// the standard locations of this process's user, plus `extra_roots`.
    pub async fn detect(
        &self,
        source: Option<ImportSourceKind>,
        extra_roots: Vec<PathBuf>,
    ) -> ServiceResult<Vec<ImportInstall>> {
        #[cfg(windows)]
        source.map(Self::refuse_canopy).transpose()?;
        for root in &extra_roots {
            #[cfg(windows)]
            fleet_core::check_local_path(root, true, true)
                .map_err(|e| ServiceError::invalid(e.to_string()))?;
            require_absolute(root, "import root")?;
        }
        self.detect_with(source, DetectEnv::from_process(extra_roots))
            .await
    }

    #[cfg(windows)]
    fn refuse_canopy(kind: ImportSourceKind) -> ServiceResult<()> {
        let msg = "Import from Canopy is not available on Windows yet";
        (kind != ImportSourceKind::Canopy)
            .then_some(())
            .ok_or_else(|| ServiceError::unsupported(msg))
    }

    /// [`Self::detect`] for an explicit environment (tests point it at a
    /// temporary home).
    pub async fn detect_with(
        &self,
        source: Option<ImportSourceKind>,
        env: DetectEnv,
    ) -> ServiceResult<Vec<ImportInstall>> {
        #[cfg(windows)]
        source.map(Self::refuse_canopy).transpose()?;
        tokio::task::spawn_blocking(move || {
            fleet_import::all_sources()
                .into_iter()
                .filter(|s| {
                    (!cfg!(windows) || s.kind() != ImportSourceKind::Canopy)
                        && source.is_none_or(|kind| s.kind() == kind)
                })
                .flat_map(|s| s.detect(&env))
                .collect()
        })
        .await
        .map_err(|e| ServiceError::internal(format!("detect task failed: {e}")))
    }

    /// Reads `root` and judges every item against fleet.
    pub async fn scan(&self, kind: ImportSourceKind, root: &Path) -> ServiceResult<ImportPlan> {
        #[cfg(windows)]
        Self::refuse_canopy(kind)?;
        // Always afresh: this is what the user is about to choose from, and
        // it is what the applies that follow reuse.
        let (scan, home) = self.read_source(kind, root, false).await?;
        let probes = self.probe_projects(&scan.items, None).await;
        let view = self
            .view(&scan, home, needs_checkout_index(&probes), checkout_key)
            .await?;
        let judged = judge(&view, &scan.items, &probes);
        let mut items: Vec<ImportItem> = judged.iter().map(Judged::to_item).collect();
        let truncated = items.len().saturating_sub(MAX_PLAN_ITEMS);
        items.truncate(MAX_PLAN_ITEMS);
        Ok(ImportPlan {
            source: kind,
            install: scan.install.clone(),
            items,
            notes: scan.notes.clone(),
            truncated: u32::try_from(truncated).unwrap_or(u32::MAX),
        })
    }

    /// Imports the items `ids` names, in request order, and reports each.
    /// With `options.dry_run` nothing changes and the report says what would.
    pub async fn apply(
        &self,
        ctx: &RequestCtx,
        kind: ImportSourceKind,
        root: &Path,
        ids: Vec<ImportItemId>,
        options: ImportOptions,
    ) -> ServiceResult<ImportReport> {
        self.apply_with_key_fn(ctx, kind, root, ids, options, checkout_key)
            .await
    }

    async fn apply_with_key_fn(
        &self,
        ctx: &RequestCtx,
        kind: ImportSourceKind,
        root: &Path,
        ids: Vec<ImportItemId>,
        options: ImportOptions,
        key_fn: fn(&Path) -> CheckoutKey,
    ) -> ServiceResult<ImportReport> {
        #[cfg(windows)]
        Self::refuse_canopy(kind)?;
        if ids.len() > MAX_IMPORT_ITEMS {
            return Err(ServiceError::invalid(format!(
                "at most {MAX_IMPORT_ITEMS} items per request ({} sent)",
                ids.len()
            )));
        }
        if let Some(bad) = ids.iter().find(|id| !id.is_valid()) {
            return Err(ServiceError::invalid(format!(
                "invalid item id {:?}",
                bad.as_str().chars().take(40).collect::<String>()
            )));
        }
        let _applying = if options.dry_run {
            None
        } else {
            Some(self.apply_lock.lock().await)
        };
        let (mut scan, mut home, reused) = self.read_source_checked(kind, root, true).await?;
        let wanted: HashSet<&str> = ids.iter().map(ImportItemId::as_str).collect();
        if reused
            && scan.items.iter().any(|item| {
                wanted.contains(item.id.as_str())
                    && item.unavailable.is_some()
                    && matches!(item.intent, Intent::Skill(_))
            })
        {
            (scan, home) = self.read_source(kind, root, false).await?;
        }
        let wanted_at: HashSet<usize> = scan
            .items
            .iter()
            .enumerate()
            .filter(|(_, item)| wanted.contains(item.id.as_str()))
            .map(|(index, _)| index)
            .collect();
        let probes = self.probe_projects(&scan.items, Some(&wanted_at)).await;
        let include_checkouts = needs_checkout_index(&probes);
        let view = self.view(&scan, home, include_checkouts, key_fn).await?;
        let judged = judge(&view, &scan.items, &probes);
        let by_id: HashMap<&str, &Judged<'_>> =
            judged.iter().map(|j| (j.item.id.as_str(), j)).collect();
        let run = RunCtx {
            root_key: format!("{kind}:{}", root.display()),
            home: view.home.clone(),
            source: kind.as_str(),
            staging: view.staging.clone(),
            scan: Arc::clone(&scan),
            attach_worktrees: options.attach_worktrees,
        };

        let mut results: Vec<Option<fleet_core::import::ImportItemResult>> = vec![None; ids.len()];
        let mut skills: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for (n, id) in ids.iter().enumerate() {
            if !seen.insert(id.as_str()) {
                results[n] = Some(skipped_unknown(id, "listed more than once"));
                continue;
            }
            let Some(judged) = by_id.get(id.as_str()) else {
                results[n] = Some(skipped_unknown(id, &format!("no longer in {kind}")));
                continue;
            };
            if let Some(result) = self.settle(ctx, judged, options).await {
                results[n] = Some(result);
            } else if let Action::AddSkill = judged.action {
                if let Some(plugin) = exec::skill_plugin(judged.item) {
                    skills.entry(plugin.to_owned()).or_default().push(n);
                }
            } else {
                results[n] = Some(self.run(ctx, &run, judged).await);
            }
        }
        for (plugin, indices) in skills {
            let group: Vec<&Judged<'_>> = indices
                .iter()
                .filter_map(|n| by_id.get(ids[*n].as_str()).copied())
                .collect();
            for (n, result) in indices
                .into_iter()
                .zip(self.add_skills(&run, &view, &plugin, &group).await)
            {
                results[n] = Some(result);
            }
        }
        Ok(ImportReport {
            source: kind,
            dry_run: options.dry_run,
            results: results
                .into_iter()
                .zip(&ids)
                .map(|(result, id)| result.unwrap_or_else(|| skipped_unknown(id, "not attempted")))
                .collect(),
        })
    }

    /// The result of an item that needs no work (settled, or a dry run);
    /// `None` when it has to be executed.
    async fn settle(
        &self,
        ctx: &RequestCtx,
        judged: &Judged<'_>,
        options: ImportOptions,
    ) -> Option<fleet_core::import::ImportItemResult> {
        match judged.state {
            ImportState::New if options.dry_run => {
                let mut result = exec::result_for(judged, ImportOutcome::WouldImport);
                result.notes.clone_from(&judged.item.notes);
                Some(result)
            }
            ImportState::New => None,
            ImportState::AlreadyImported => {
                let mut result = exec::result_for(judged, ImportOutcome::AlreadyImported);
                result.message.clone_from(&judged.reason);
                if options.attach_worktrees
                    && !options.dry_run
                    && let Some(project) = judged.existing_project
                    && let Some((stats, notes)) =
                        self.attach_to_existing(ctx, judged, project).await
                {
                    result.worktrees = Some(stats);
                    result.notes.extend(notes);
                }
                Some(result)
            }
            ImportState::Conflict | ImportState::Unavailable | ImportState::Unknown => {
                let mut result = exec::result_for(judged, ImportOutcome::Skipped);
                result.message = Some(
                    judged
                        .reason
                        .clone()
                        .or_else(|| judged.item.unavailable.clone())
                        .unwrap_or_else(|| "cannot be imported".to_owned()),
                );
                Some(result)
            }
        }
    }

    // ---- inputs ----------------------------------------------------------------

    /// Reads `root`. With `reuse`, a scan of the same root made (or used)
    /// within [`SCAN_IDLE`] is returned instead, provided the root's
    /// structural files are unchanged since (`ImportSource::stamp`); a source
    /// that cannot stamp is always read.
    async fn read_source(
        &self,
        kind: ImportSourceKind,
        root: &Path,
        reuse: bool,
    ) -> ServiceResult<(Arc<SourceScan>, PathBuf)> {
        let (scan, home, _) = self.read_source_checked(kind, root, reuse).await?;
        Ok((scan, home))
    }

    /// [`Self::read_source`], with whether an earlier scan was used again.
    async fn read_source_checked(
        &self,
        kind: ImportSourceKind,
        root: &Path,
        reuse: bool,
    ) -> ServiceResult<(Arc<SourceScan>, PathBuf, bool)> {
        #[cfg(windows)]
        fleet_core::check_local_path(root, true, true)
            .map_err(|e| ServiceError::invalid(e.to_string()))?;
        require_absolute(root, "import root")?;
        if !fleet_import::is_valid_local_root(root) {
            return Err(ServiceError::invalid(
                "import root must be an absolute local drive path",
            ));
        }
        let source = fleet_import::source_for(kind).ok_or_else(|| {
            ServiceError::unsupported(format!("this daemon cannot import from `{kind}`"))
        })?;
        let home = tokio::fs::canonicalize(&self.deps.paths.home)
            .await
            .map_err(|error| ServiceError::internal(format!("resolving Fleet home: {error}")))?;
        let root = root.to_owned();
        let kept = reuse.then(|| self.kept_scan(kind, &root)).flatten();
        let (source_scan, stamp, reused) = {
            let root = root.clone();
            tokio::task::spawn_blocking(move || {
                let stamp = source.stamp(&root);
                if let (Some((kept, was)), Some(now)) = (kept, stamp)
                    && was == now
                {
                    return Ok((kept, stamp, true));
                }
                source
                    .scan(&root)
                    .map(|scan| (Arc::new(scan), stamp, false))
            })
            .await
            .map_err(|e| ServiceError::internal(format!("scan task failed: {e}")))?
            .map_err(|e| ServiceError::invalid(e.to_string()))?
        };
        *self.scans.lock() = stamp.map(|stamp| CachedScan {
            kind,
            root: root.clone(),
            stamp,
            used: Instant::now(),
            scan: Arc::clone(&source_scan),
        });
        if kind == ImportSourceKind::Canopy {
            // Wrapper plugins are fleet-owned and user-editable, so the
            // migration parser must run on every plan/apply. Keep these items
            // out of CachedScan so edits under `$FLEET_HOME/imports` appear
            // even when Canopy's source scan is reused.
            let staging = wrapper::source_dir(&home, kind.as_str());
            let scan = Arc::clone(&source_scan);
            let (migrations, notes) = tokio::task::spawn_blocking(move || {
                fleet_import::canopy::mcp_migrations_with_notes(&scan, &staging)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("MCP migration scan failed: {e}")))?;
            let mut combined = (*source_scan).clone();
            combined.items.extend(migrations);
            combined.notes.extend(notes);
            Ok((Arc::new(combined), home, reused))
        } else {
            Ok((source_scan, home, reused))
        }
    }

    /// The kept scan of `root`, with the stamp it was made under, if it is
    /// recent enough to be tried.
    fn kept_scan(&self, kind: ImportSourceKind, root: &Path) -> Option<(Arc<SourceScan>, u64)> {
        let kept = self.scans.lock();
        let kept = kept.as_ref()?;
        (kept.kind == kind && kept.root == root && kept.used.elapsed() < SCAN_IDLE)
            .then(|| (Arc::clone(&kept.scan), kept.stamp))
    }

    /// What fleet has now.
    async fn view(
        &self,
        scan: &Arc<SourceScan>,
        canonical_home: PathBuf,
        include_checkouts: bool,
        key_fn: fn(&Path) -> CheckoutKey,
    ) -> ServiceResult<FleetView> {
        let projects = self
            .deps
            .store
            .read(|conn| {
                let mut out = Vec::new();
                let mut cursor = None;
                loop {
                    let page = projects::list(
                        conn,
                        &Page {
                            after: cursor.take(),
                            limit: MAX_PAGE_LIMIT,
                        },
                    )?;
                    out.extend(page.rows);
                    match page.next {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                Ok(out)
            })
            .await?;
        let plugins: HashMap<_, _> = self
            .deps
            .plugins
            .list_shown()
            .await?
            .into_iter()
            .map(|entry| (entry.name.to_string(), entry))
            .collect();
        let mcp_servers = self
            .deps
            .mcp_servers
            .list()
            .await?
            .into_iter()
            .map(|entry| (entry.config.name.to_string(), entry))
            .collect();
        let kind = scan.install.source;
        let configured_staging = self.staging_dir(kind);
        let ledger_home = canonical_home.clone();
        let scan = Arc::clone(scan);
        let source = kind.as_str();
        let (ledger_index, conflicts, plugins, configured_staging) =
            tokio::task::spawn_blocking(move || {
                let index = wrapper::read_ledger_index_in_home(&ledger_home, source);
                let staging = index.staging_path.as_deref().unwrap_or(&configured_staging);
                let conflicts =
                    wrapper::conflicts(&ledger_home, &scan.items, &index.names, |name| {
                        plugins.get(name).is_some_and(|entry| {
                            wrapper::owns(entry, name, staging, &configured_staging)
                        })
                    });
                (index, conflicts, plugins, configured_staging)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("ledger task failed: {e}")))?;
        let staging = ledger_index
            .staging_path
            .unwrap_or_else(|| wrapper::source_dir(&canonical_home, kind.as_str()));
        #[cfg(windows)]
        let (projects, index) = if include_checkouts {
            tokio::task::spawn_blocking(move || {
                let index = ProjectIndex::build_with(&projects, true, key_fn);
                (projects, index)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("project index task failed: {e}")))?
        } else {
            let index = ProjectIndex::build_with(&projects, false, key_fn);
            (projects, index)
        };
        #[cfg(not(windows))]
        let index = ProjectIndex::build_with(&projects, include_checkouts, key_fn);
        Ok(FleetView {
            index,
            projects,
            plugins,
            mcp_servers,
            staging,
            configured_staging,
            ledgers: ledger_index.items,
            conflicts,
            rejected_ledgers: ledger_index.rejected,
            staging_ledger_error: ledger_index.staging_error,
            home: canonical_home,
            seeding: Self::seeding_supported(),
        })
    }

    /// Whether `AddProject` can build a remote project's mirror from a local
    /// clone (hardlinks, `origin` set to the real remote), so a clone Canopy
    /// keeps privately is not downloaded again.
    ///
    /// This is a property of the daemon build, not of a connection, and it
    /// is the capability `add_project` advertises as the
    /// `add_project.seed_from` manifest feature: the plan only promises
    /// "Seeded from Canopy's clone (no download)" when `exec::add_project`
    /// can hand the seed on. (A seed that turns out unusable at run time is
    /// not a failure: the project is cloned from its remote and the result
    /// says so.)
    #[must_use]
    pub(crate) fn seeding_supported() -> bool {
        fleet_protocol::handshake::feature::serves(
            fleet_protocol::handshake::feature::ADD_PROJECT_SEED_FROM,
        )
    }

    fn staging_dir(&self, kind: ImportSourceKind) -> PathBuf {
        wrapper::source_dir(&self.deps.paths.home, kind.as_str())
    }

    /// Git probes of the project items (those in `only`, or all).
    async fn probe_projects(
        &self,
        items: &[SourceItem],
        only: Option<&HashSet<usize>>,
    ) -> HashMap<usize, Probe> {
        let targets: Vec<(usize, PathBuf)> = items
            .iter()
            .enumerate()
            .filter(|(index, item)| {
                item.unavailable.is_none() && only.is_none_or(|o| o.contains(index))
            })
            .filter_map(|(index, item)| match &item.intent {
                Intent::Project(p) => p.repo.clone().map(|repo| (index, repo)),
                _ => None,
            })
            .collect();
        futures::stream::iter(targets)
            .map(|(index, repo)| async move { (index, plan::probe(&self.deps, &repo).await) })
            .buffer_unordered(PROBE_CONCURRENCY)
            .collect()
            .await
    }
}

fn skipped_unknown(id: &ImportItemId, why: &str) -> fleet_core::import::ImportItemResult {
    fleet_core::import::ImportItemResult {
        id: id.clone(),
        kind: ImportItemKind::Other,
        name: id.to_string(),
        outcome: ImportOutcome::Skipped,
        message: Some(why.to_owned()),
        fleet_ref: None,
        notes: Vec::<ImportNote>::new(),
        worktrees: None,
    }
}

fn needs_checkout_index(probes: &HashMap<usize, Probe>) -> bool {
    probes.values().any(|p| p.canonical.is_some())
}

/// First eight hex digits of the SHA-256 of `text`.
pub(crate) fn short_hash(text: &str) -> String {
    HEXLOWER.encode(&Sha256::digest(text.as_bytes())[..4])
}

#[cfg(test)]
#[cfg(not(windows))]
pub(crate) mod tests {
    #[cfg(windows)]
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(windows)]
    use compact_str::CompactString;
    #[cfg(windows)]
    use fleet_core::import::{ImportCounts, ImportInstall};
    #[cfg(windows)]
    use fleet_core::mcp_servers::McpAuth;
    #[cfg(windows)]
    use fleet_core::model::{Project, ProjectSource, ProjectState, WorktreeReuse};
    #[cfg(windows)]
    use fleet_core::{ProjectId, Slug, Timestamp};
    #[cfg(windows)]
    use fleet_import::{McpIntent, McpSpec, ProjectIntent};
    use fleet_proc::Supervisor;
    #[cfg(windows)]
    use fleet_store::WriteCmd;

    use super::*;
    use crate::DriverRegistry;
    use crate::config::{DaemonConfig, Paths};
    use crate::endpoints::RoutingConfig;
    use crate::kernel::Kernel;
    use crate::secrets::sealed::VaultKeys;

    async fn open_test_kernel(
        base: &Path,
    ) -> Result<(Arc<Kernel>, crate::server::InstanceLock), Box<dyn std::error::Error>> {
        std::fs::create_dir_all(base)?;
        let paths = Paths::new(base);
        let lock = crate::server::InstanceLock::acquire(&paths).await?;
        let cfg = DaemonConfig {
            vault_keys: VaultKeys::Ephemeral,
            canopy_roots: Some(Vec::new()),
            ..DaemonConfig::default()
        };
        let kernel = Kernel::open_after_sweep(
            paths,
            cfg,
            DriverRegistry::new(),
            Supervisor::new(),
            RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await?;
        Ok((kernel, lock))
    }

    #[cfg(windows)]
    fn make_junction(link: &Path, target: &Path) {
        use std::os::windows::process::CommandExt as _;
        use std::process::{Command, Stdio};
        let status = Command::new("powershell.exe")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
            ])
            .env("FLEET_TEST_LINK", link)
            .env("FLEET_TEST_TARGET", target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(0x0800_0000)
            .status()
            .unwrap();
        assert!(status.success(), "junction creation failed: {status}");
    }

    #[cfg(any(unix, windows))]
    use super::wrapper::tests::create_dir_link;

    struct CanopyEnv {
        kernel: Arc<Kernel>,
        _lock: crate::server::InstanceLock,
        home: PathBuf,
        canopy: PathBuf,
        base: tempfile::TempDir,
    }

    impl CanopyEnv {
        async fn open(servers: &[(&str, &str)], precreate_imports: Option<&str>) -> Self {
            let base = crate::test_tempdir::tempdir().unwrap();
            let home = base.path().join("fleet");
            let canopy = base.path().join("canopy");
            if let Some(dir) = precreate_imports {
                std::fs::create_dir_all(home.join(dir).join("canopy")).unwrap();
            }
            write_sample_canopy(&canopy, servers);
            let (kernel, lock) = open_test_kernel(&home).await.unwrap();
            Self {
                kernel,
                _lock: lock,
                home,
                canopy,
                base,
            }
        }

        async fn view(&self) -> FleetView {
            let imports = &self.kernel.imports;
            let (scan, home) = imports
                .read_source(ImportSourceKind::Canopy, &self.canopy, false)
                .await
                .unwrap();
            imports
                .view(&scan, home, false, checkout_key)
                .await
                .unwrap()
        }

        async fn scan(&self) -> ImportPlan {
            self.kernel
                .imports
                .scan(ImportSourceKind::Canopy, &self.canopy)
                .await
                .unwrap()
        }

        async fn apply(&self, ids: &[ImportItemId], dry_run: bool) -> ImportReport {
            self.kernel
                .imports
                .apply(
                    &RequestCtx::internal(),
                    ImportSourceKind::Canopy,
                    &self.canopy,
                    ids.to_vec(),
                    ImportOptions {
                        dry_run,
                        ..ImportOptions::default()
                    },
                )
                .await
                .unwrap()
        }

        async fn stage_mcp(&self, imports_root: &Path, source_item: &str) -> PathBuf {
            use fleet_core::plugins::PluginSource;

            let wrapper = imports_root.join("canopy").join("canopy-mcp-search");
            let tree = wrapper.join("plugin");
            std::fs::create_dir_all(tree.join(".claude-plugin")).unwrap();
            std::fs::write(
                tree.join(".claude-plugin/plugin.json"),
                r#"{"name":"canopy-mcp-search","description":"legacy wrapper"}"#,
            )
            .unwrap();
            std::fs::write(
                tree.join(".mcp.json"),
                r#"{"mcpServers":{"search":{"command":"npx","args":["-y","sample-mcp"]}}}"#,
            )
            .unwrap();
            write_ledger_json(&wrapper.join("import.json"), source_item, None);
            self.kernel
                .deps
                .plugins
                .add(PluginSource::Path {
                    path: tree,
                    root: None,
                })
                .await
                .unwrap();
            wrapper
        }

        async fn skill_conflict(&self, ids: &[ImportItemId], want: &[&str]) {
            self.assert_conflict(ids, want, &[]).await;
            let dry = self.apply(ids, true).await;
            assert_eq!(dry.results[0].outcome, ImportOutcome::Skipped);
        }

        async fn assert_conflict(&self, ids: &[ImportItemId], want: &[&str], forbid: &[&str]) {
            let plan = self.scan().await;
            let report = self.apply(ids, false).await;
            for (id, res) in ids.iter().zip(&report.results) {
                let entry = plan.item(id).unwrap();
                assert_eq!(entry.state, ImportState::Conflict);
                assert_eq!(res.outcome, ImportOutcome::Skipped);
                for text in [
                    entry.reason.as_deref().unwrap_or_default(),
                    res.message.as_deref().unwrap_or_default(),
                ] {
                    for w in want {
                        assert!(text.contains(w), "missing {w}: {text}");
                    }
                    for f in forbid {
                        assert!(!text.contains(f), "unexpected {f}: {text}");
                    }
                }
            }
        }
    }

    impl Drop for CanopyEnv {
        fn drop(&mut self) {
            self.kernel.deps.shutdown.cancel();
        }
    }

    #[cfg(windows)]
    fn cache_scan(kernel: &Kernel, root: &Path, stamp: u64, items: Vec<SourceItem>) {
        *kernel.imports.scans.lock() = Some(CachedScan {
            kind: ImportSourceKind::Canopy,
            root: root.to_path_buf(),
            stamp,
            used: Instant::now(),
            scan: Arc::new(SourceScan {
                install: ImportInstall {
                    source: ImportSourceKind::Canopy,
                    root: root.to_path_buf(),
                    label: "Cached".to_owned(),
                    counts: ImportCounts::default(),
                    notes: Vec::new(),
                },
                items,
                notes: Vec::new(),
            }),
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wrapper_import_and_removal_accept_parent_component_home() {
        for linked in [false, true] {
            let base = crate::test_tempdir::tempdir().unwrap();
            let child = base.path().join("fleet/child");
            std::fs::create_dir_all(&child).unwrap();
            let home = if linked {
                let link = base.path().join("home");
                create_dir_link(&link, &child);
                link
            } else {
                child.join("..")
            };
            let canopy = base.path().join("canopy");
            write_sample_canopy(&canopy, &[]);
            let (kernel, lock) = open_test_kernel(&home).await.unwrap();
            let env = CanopyEnv {
                kernel,
                _lock: lock,
                home,
                canopy,
                base,
            };
            let report = env
                .apply(&[ImportItemId::from("skill:custom:app/demo")], false)
                .await;
            let result = &report.results[0];
            assert_eq!(result.outcome, ImportOutcome::Imported, "{result:?}");
            let name = result.fleet_ref.as_deref().unwrap();
            let wrapper = env.home.join("imports/canopy").join(name);
            assert!(wrapper.join("import.json").is_file());
            env.kernel.deps.plugins.remove(name).await.unwrap();
            assert!(!wrapper.exists());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wrapper_conflict_after_failed_cleanup() {
        use std::fs;

        let env = CanopyEnv::open(&[], None).await;
        let ids = [ImportItemId::from("skill:custom:app/demo")];
        let path = "imports/canopy/canopy-custom-skills";
        let skill = env.canopy.join("skills/custom%3Aapp/demo");
        let faults = [skill.join("fail-cleanup"), skill.join("fail-open")];
        for file in &faults {
            fs::write(file, "fault").unwrap();
        }
        let first = env.apply(&ids, false).await;
        assert_eq!(first.results[0].outcome, ImportOutcome::Failed);
        let message = first.results[0].message.as_ref().unwrap();
        for part in ["copying the skill", "cleaning up the batch", path] {
            assert!(message.contains(part), "{message}");
        }
        for file in faults {
            fs::remove_file(file).unwrap();
        }
        env.skill_conflict(&ids, &[path, "move it aside", "only copy"])
            .await;
        fs::remove_dir_all(env.home.join(path)).unwrap();
        let retry = env.apply(&ids, false).await;
        assert_eq!(retry.results[0].outcome, ImportOutcome::Imported);
    }

    #[tokio::test]
    async fn wrapper_checks_tree_and_manifest_before_import() {
        use std::fs;

        let env = CanopyEnv::open(&[], None).await;
        let ids = [ImportItemId::from("skill:custom:app/demo")];
        let first = env.apply(&ids, false).await;
        assert_eq!(first.results[0].outcome, ImportOutcome::Imported);
        let tree = env.home.join("imports/canopy/canopy-custom-skills/plugin");
        let manifest = tree.join(".claude-plugin/plugin.json");
        fs::rename(&manifest, tree.join("saved")).unwrap();
        fs::create_dir(manifest).unwrap();
        env.skill_conflict(&ids, &["staging path"]).await;
        fs::rename(&tree, tree.with_extension("saved")).unwrap();
        fs::write(tree, "not a directory").unwrap();
        env.skill_conflict(&ids, &["staging path"]).await;
    }

    #[tokio::test]
    async fn wrapper_lookup_respects_disk_case() {
        use std::fs;

        let env = CanopyEnv::open(&[], Some("imports")).await;
        let staging = env.home.join("imports/canopy");
        let name = "canopy-custom-skills";
        let alias = staging.join("Canopy-Custom-Skills");
        fs::create_dir(&alias).unwrap();
        if !staging.join(name).try_exists().unwrap() {
            eprintln!("skipping wrapper alias checks on a case-sensitive disk");
            return;
        }
        let ids = [ImportItemId::from("skill:custom:app/demo")];
        env.skill_conflict(&ids, &["rescan"]).await;
        let saved = staging.join("saved");
        fs::rename(&alias, &saved).unwrap();
        assert_eq!(
            env.apply(&ids, false).await.results[0].outcome,
            ImportOutcome::Imported
        );
        fs::rename(staging.join(name), staging.join("original")).unwrap();
        fs::rename(saved, &alias).unwrap();
        env.skill_conflict(&ids, &["name differs"]).await;
        assert!(env.kernel.deps.plugins.remove(name).await.is_err());
        assert!(alias.is_dir());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn wrapper_refuses_skills_junction() {
        use std::fs;
        use wrapper::tests::snapshot_tree as snapshot;

        let env = CanopyEnv::open(&[], None).await;
        let dir = env.canopy.join("skills/custom%3Aapp/second");
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("SKILL.md"), "---\nname: second\n---\n").unwrap();
        let first = env
            .apply(&[ImportItemId::from("skill:custom:app/demo")], false)
            .await;
        assert_eq!(first.results[0].outcome, ImportOutcome::Imported);
        let staging = env.home.join("imports/canopy");
        let skills = staging.join("canopy-custom-skills/plugin/skills");
        let outside = env.base.path().join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("sentinel"), "keep").unwrap();
        crate::win_fs::create_test_junction(&skills.join("demo/linked"), &outside);
        let before = (snapshot(&staging), snapshot(&outside));
        let catalog = env.kernel.deps.plugins.list().await.unwrap();
        let second = env
            .apply(&[ImportItemId::from("skill:custom:app/second")], false)
            .await;
        assert_eq!((snapshot(&staging), snapshot(&outside)), before);
        assert_eq!(env.kernel.deps.plugins.list().await.unwrap(), catalog);
        assert_eq!(second.results[0].outcome, ImportOutcome::Failed);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_read_source_rejects_unc_before_cache_or_stamp() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let (kernel, lock) = open_test_kernel(base.path()).await.unwrap();

        let unc = PathBuf::from(r"\\192.0.2.1\share\canopy");
        cache_scan(&kernel, &unc, 42, Vec::new());

        let err = kernel
            .imports
            .read_source(ImportSourceKind::Canopy, &unc, true)
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(
            err.message.contains("UNC") && !err.message.contains("192.0.2.1"),
            "unexpected error: {err}"
        );
        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    fn write_ledger_json(path: &Path, item: &str, pad_to: Option<usize>) {
        let mut bytes = serde_json::to_vec(&serde_json::json!({
            "version": 1, "source": "canopy", "items": [item],
        }))
        .unwrap();
        if let Some(len) = pad_to {
            bytes.resize(len, b' ');
        }
        std::fs::write(path, bytes).unwrap();
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn apply_refuses_linked_staging_ancestor_without_writing_target() {
        let env = CanopyEnv::open(&[], None).await;
        let id = ImportItemId::from("skill:custom:app/demo");
        assert_eq!(
            env.apply(std::slice::from_ref(&id), false).await.results[0].outcome,
            ImportOutcome::Imported
        );

        let imports_dir = env.home.join("imports");
        std::fs::remove_dir_all(&imports_dir).unwrap();
        for (link_at, outside, expected) in [
            (
                imports_dir.clone(),
                env.base.path().join("outside-imports"),
                "imports staging directory",
            ),
            (
                imports_dir.join("canopy"),
                env.base.path().join("outside-source"),
                "source staging directory",
            ),
        ] {
            if let Some(parent) = link_at.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::create_dir_all(&outside).unwrap();
            create_dir_link(&link_at, &outside);

            let view = env.view().await;
            assert_eq!(view.staging, view.home.join("imports").join("canopy"));
            assert!(view.ledgers.is_empty());
            env.assert_conflict(
                std::slice::from_ref(&id),
                &[expected],
                &["1 MiB", "import.json"],
            )
            .await;
            assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
            let _ = std::fs::remove_dir(&link_at).or_else(|_| std::fs::remove_file(&link_at));
        }
    }

    #[tokio::test]
    async fn oversized_legacy_wrapper_ledger_conflicts_instead_of_offering_fresh_import() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], None).await;
        let plugin = "canopy-mcp-search";
        let source_item = "mcp:search-tool/default";
        let migration_id = ImportItemId::new("mcp_migration:canopy-mcp-search");
        let server_id = ImportItemId::new(source_item);
        let wrapper = env.stage_mcp(&env.home.join("imports"), source_item).await;
        let ledger_path = wrapper.join("import.json");
        let cap = usize::try_from(fleet_import::canopy::MAX_WRAPPER_LEDGER_BYTES).unwrap();
        write_ledger_json(&ledger_path, source_item, Some(cap));

        // At the exact 1 MiB cap, migration discovery and import planning agree.
        let at_cap = env.scan().await;
        assert_eq!(at_cap.item(&migration_id).unwrap().state, ImportState::New);
        assert_eq!(
            at_cap.item(&server_id).unwrap().state,
            ImportState::Conflict
        );

        // One byte over the 1 MiB cap, both reject and surface conflict guidance.
        write_ledger_json(&ledger_path, source_item, Some(cap + 1));
        assert!(env.scan().await.item(&migration_id).is_none());
        env.assert_conflict(
            std::slice::from_ref(&server_id),
            &[plugin, "size limit", "import.json", "1 MiB", "rescan"],
            &[],
        )
        .await;
        assert_eq!(
            env.kernel.deps.mcp_servers.list().await.unwrap(),
            Vec::<fleet_core::mcp_servers::McpServerEntry>::new()
        );
        assert!(env.kernel.deps.plugins.get(plugin).await.is_ok());

        // Returning the ledger within cap enables migration discovery again.
        write_ledger_json(&ledger_path, source_item, None);
        let valid = env.scan().await;
        assert_eq!(valid.item(&migration_id).unwrap().state, ImportState::New);
        assert_eq!(valid.item(&server_id).unwrap().state, ImportState::Conflict);
    }

    #[tokio::test]
    async fn saved_lists_stop_wrapper_migration_and_removal_before_retirement() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], None).await;
        let wrapper = env
            .stage_mcp(&env.home.join("imports"), "mcp:search-tool/default")
            .await;
        let plugin = "canopy-mcp-search";
        let session = fleet_core::SessionId::new();
        rusqlite::Connection::open(&env.kernel.deps.paths.db)
            .unwrap()
            .execute(
                "INSERT INTO sessions(id,root_id,harness,state,data,created_at,last_active_at)
             VALUES (?1,?1,'claude','idle','{}',1,1)",
                [session.as_bytes()],
            )
            .unwrap();
        let store = &env.kernel.deps.store;
        store
            .write(fleet_store::WriteCmd::SaveExtensionState(
                session,
                plugin.into(),
                fleet_store::plugins::ExtensionState::default(),
            ))
            .await
            .unwrap();
        let report = env
            .apply(
                &[ImportItemId::from("mcp_migration:canopy-mcp-search")],
                false,
            )
            .await;
        let result = &report.results[0];
        assert_eq!(result.outcome, ImportOutcome::Failed, "{result:?}");
        assert!(result.message.as_ref().unwrap().contains("1 saved list"));
        let ledger = wrapper.join("import.json");
        std::fs::write(&ledger, "invalid ledger").unwrap();
        let error = env.kernel.deps.plugins.remove(plugin).await.unwrap_err();
        assert!(error.message.contains("1 saved list"), "{error:?}");
        assert_eq!(std::fs::read_to_string(ledger).unwrap(), "invalid ledger");
        assert!(
            store
                .read(move |conn| fleet_store::plugins::extension_state(conn, session, plugin))
                .await
                .unwrap()
                .is_some()
        );
    }

    /// An unreadable plugin is not absent: nothing is imported beside or over it.
    #[tokio::test]
    async fn an_unreadable_wrapper_refuses_its_skill_server_and_migration() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], None).await;
        let server = "mcp:search-tool/default";
        env.stage_mcp(&env.home.join("imports"), server).await;
        std::fs::create_dir(env.home.join("imports/canopy/canopy-custom-skills")).unwrap();
        let db = rusqlite::Connection::open(&env.kernel.deps.paths.db).unwrap();
        db.execute_batch(
            "UPDATE plugins SET data = '{}' WHERE name = 'canopy-mcp-search';
             INSERT INTO plugins VALUES ('canopy-custom-skills', '{}', 0);",
        )
        .unwrap();
        let ids = [
            "skill:custom:app/demo",
            server,
            "mcp_migration:canopy-mcp-search",
        ]
        .map(ImportItemId::new);
        env.assert_conflict(&ids, &["is unreadable"], &["remove", "move it"])
            .await;
        let removed = env.kernel.deps.plugins.remove("canopy-mcp-search").await;
        removed.unwrap();
        let ledger = "imports/canopy/canopy-mcp-search/import.json";
        assert!(env.home.join(ledger).is_file());
    }

    pub(crate) fn write_sample_canopy(root: &Path, server_ids: &[(&str, &str)]) {
        use serde_json::json;

        let skill_dir = root.join("skills/custom%3Aapp/demo");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            root.join("skills/skills-lock.json"),
            r#"{"version":2,"skills":{}}"#,
        )
        .unwrap();
        std::fs::write(skill_dir.join("SKILL.md"), "---\nname: demo\n---\nbody\n").unwrap();

        let servers = root.join("mcp-servers");
        std::fs::create_dir_all(&servers).unwrap();
        let index_entries: Vec<_> = server_ids.iter().map(|(id, _)| json!({"id": id})).collect();
        std::fs::write(
            servers.join("index.json"),
            serde_json::to_vec(&json!({
                "version": 1,
                "servers": index_entries,
            }))
            .unwrap(),
        )
        .unwrap();
        for (id, name) in server_ids {
            std::fs::write(
                servers.join(format!("server-{id}.json")),
                serde_json::to_vec(&json!({
                    "version": 1,
                    "server": {
                        "definition": {
                            "id": id,
                            "name": name,
                            "description": "Sample server",
                            "type": "command",
                            "command": "npx",
                            "args": ["-y", "sample-mcp"]
                        },
                        "configs": [{
                            "id": "default",
                            "name": "default",
                            "enabled": true,
                            "envVars": {},
                            "extraArgs": [],
                            "extraHeaders": {}
                        }]
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn all_five_staging_states_scan_and_apply_with_distinct_guidance() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], None).await;
        let skill_id = ImportItemId::from("skill:custom:app/demo");
        let mcp_id = ImportItemId::from("mcp:search-tool/default");
        let mig_id = ImportItemId::from("mcp_migration:canopy-mcp-search");
        let both = [skill_id.clone(), mcp_id.clone()];

        // 1. Absent.
        let absent_scan = env.scan().await;
        assert_eq!(absent_scan.item(&skill_id).unwrap().state, ImportState::New);
        assert_eq!(absent_scan.item(&mcp_id).unwrap().state, ImportState::New);
        let absent_apply = env.apply(&both, true).await;
        assert_eq!(absent_apply.results[0].outcome, ImportOutcome::WouldImport);
        assert_eq!(absent_apply.results[1].outcome, ImportOutcome::WouldImport);

        // 2. Staged.
        let stage_skill = env.apply(std::slice::from_ref(&skill_id), false).await;
        assert_eq!(stage_skill.results[0].outcome, ImportOutcome::Imported);
        let mcp_wrapper = env
            .stage_mcp(&env.home.join("imports"), mcp_id.as_str())
            .await;
        let staged_scan = env.scan().await;
        assert_eq!(
            staged_scan.item(&skill_id).unwrap().state,
            ImportState::AlreadyImported
        );
        assert_eq!(
            staged_scan.item(&mcp_id).unwrap().state,
            ImportState::Conflict
        );
        assert_eq!(staged_scan.item(&mig_id).unwrap().state, ImportState::New);
        let staged_apply = env.apply(&both, false).await;
        assert_eq!(
            staged_apply.results[0].outcome,
            ImportOutcome::AlreadyImported
        );
        assert_eq!(staged_apply.results[1].outcome, ImportOutcome::Skipped);

        // 3. RejectedLedger.
        let cap = usize::try_from(fleet_import::canopy::MAX_WRAPPER_LEDGER_BYTES).unwrap();
        let skill_plugin = staged_scan
            .item(&skill_id)
            .unwrap()
            .fleet_ref
            .clone()
            .unwrap();
        let skill_wrapper = env.home.join("imports").join("canopy").join(&skill_plugin);
        write_ledger_json(
            &mcp_wrapper.join("import.json"),
            mcp_id.as_str(),
            Some(cap + 1),
        );
        write_ledger_json(
            &skill_wrapper.join("import.json"),
            mcp_id.as_str(),
            Some(cap + 1),
        );
        env.assert_conflict(&both, &["import.json", "1 MiB"], &[])
            .await;
        let plugins = &env.kernel.deps.plugins;
        let catalog = plugins.list().await.unwrap();
        let snapshot = || wrapper::tests::snapshot_tree(&env.home.join("imports/canopy"));
        let before = snapshot();
        for name in [skill_plugin.as_str(), "canopy-mcp-search"] {
            let error = plugins.remove(name).await.unwrap_err().message;
            assert!(error.contains("import.json") && error.contains("move aside"));
            assert_eq!(plugins.list().await.unwrap(), catalog);
            assert_eq!(snapshot(), before);
        }

        // 4. RefusedLink.
        let outside_a = env.base.path().join("outside-mcp-wrap");
        let outside_b = env.base.path().join("outside-skill-wrap");
        std::fs::create_dir_all(&outside_a).unwrap();
        std::fs::create_dir_all(&outside_b).unwrap();
        std::fs::remove_dir_all(&mcp_wrapper).unwrap();
        std::fs::remove_dir_all(&skill_wrapper).unwrap();
        create_dir_link(&mcp_wrapper, &outside_a);
        create_dir_link(&skill_wrapper, &outside_b);
        env.assert_conflict(
            &both,
            &["symbolic link or reparse point"],
            &["1 MiB", "import.json"],
        )
        .await;
        assert_eq!(std::fs::read_dir(&outside_a).unwrap().count(), 0);
        assert_eq!(std::fs::read_dir(&outside_b).unwrap().count(), 0);

        // 5. StagingDirUnreadable.
        let _ = std::fs::remove_dir(&mcp_wrapper).or_else(|_| std::fs::remove_file(&mcp_wrapper));
        let _ =
            std::fs::remove_dir(&skill_wrapper).or_else(|_| std::fs::remove_file(&skill_wrapper));
        let staging_dir = env.home.join("imports").join("canopy");
        std::fs::remove_dir_all(&staging_dir).unwrap();
        let outside_staging = env.base.path().join("outside-staging");
        std::fs::create_dir_all(&outside_staging).unwrap();
        create_dir_link(&staging_dir, &outside_staging);
        env.assert_conflict(
            &both,
            &["source staging directory"],
            &["1 MiB", "import.json"],
        )
        .await;
        assert_eq!(std::fs::read_dir(&outside_staging).unwrap().count(), 0);
        assert_eq!(
            env.kernel.deps.mcp_servers.list().await.unwrap(),
            Vec::<fleet_core::mcp_servers::McpServerEntry>::new()
        );
        let _ = std::fs::remove_dir(&staging_dir).or_else(|_| std::fs::remove_file(&staging_dir));
    }

    #[tokio::test]
    async fn malformed_ledger_values_never_appear_in_scan_apply_or_stage_errors() {
        let env =
            CanopyEnv::open(&[("search-tool", "Search"), ("other-tool", "Other")], None).await;
        let skill_id = ImportItemId::from("skill:custom:app/demo");
        let search_id = ImportItemId::from("mcp:search-tool/default");
        let other_id = ImportItemId::from("mcp:other-tool/default");

        let mcp_wrapper = env
            .stage_mcp(&env.home.join("imports"), search_id.as_str())
            .await;
        let marker_typed = "DISTINCTIVE_TYPED_MARKER_91827";
        let marker_syntax = "DISTINCTIVE_SYNTAX_MARKER_64532";
        let typed_json = format!(r#"{{"version":1,"source":"canopy","items":"{marker_typed}"}}"#);

        std::fs::write(mcp_wrapper.join("import.json"), &typed_json).unwrap();
        let plan = env.scan().await;
        assert_eq!(plan.item(&search_id).unwrap().state, ImportState::Conflict);
        assert_eq!(plan.item(&other_id).unwrap().state, ImportState::Conflict);
        assert!(
            plan.item(&search_id)
                .unwrap()
                .reason
                .as_deref()
                .unwrap()
                .contains("invalid staging ledger (data at line")
        );
        let plan_debug = format!("{plan:?}");
        assert!(!plan_debug.contains(marker_typed), "{plan_debug}");

        let report = env.apply(&[search_id, other_id], false).await;
        assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
        assert_eq!(report.results[1].outcome, ImportOutcome::Skipped);
        let report_debug = format!("{report:?}");
        assert!(!report_debug.contains(marker_typed), "{report_debug}");

        // Direct post-scan stage_skills failure also uses the bounded formatter.
        let initial_skill = env.apply(std::slice::from_ref(&skill_id), false).await;
        assert_eq!(initial_skill.results[0].outcome, ImportOutcome::Imported);
        let skill_plugin = initial_skill.results[0].fleet_ref.clone().unwrap();
        let skill_wrapper = env.home.join("imports").join("canopy").join(&skill_plugin);
        let skill_input = wrapper::SkillInput {
            item: skill_id.to_string(),
            skill: "demo".to_owned(),
            dir: env.canopy.join("skills/custom%3Aapp/demo"),
        };

        for (payload, expected_msg, marker) in [
            (
                typed_json,
                "invalid staging ledger (data at line",
                marker_typed,
            ),
            (
                format!(r#"{{"version":1,"source":"canopy","items":["{marker_syntax}"#),
                "invalid staging ledger (eof at line",
                marker_syntax,
            ),
        ] {
            std::fs::write(skill_wrapper.join("import.json"), payload).unwrap();
            let err = wrapper::stage_skills(
                &env.home.canonicalize().unwrap(),
                "canopy",
                &skill_plugin,
                "desc",
                std::slice::from_ref(&skill_input),
                wrapper::Target::Owned(fleet_plugins::FileMap::new()),
            )
            .unwrap_err();
            assert!(err.contains(expected_msg), "{err}");
            assert!(!err.contains(marker), "{err}");
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn linked_imports_dir_conflicts_legacy_mcp_wrapper_under_link_target() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], None).await;
        let linked_imports = env.base.path().join("linked-imports");
        std::fs::create_dir_all(&linked_imports).unwrap();
        let mcp_id = ImportItemId::from("mcp:search-tool/default");
        let imports_link = env.home.join("imports");
        create_dir_link(&imports_link, &linked_imports);
        let _ = env.stage_mcp(&linked_imports, mcp_id.as_str()).await;

        env.assert_conflict(
            std::slice::from_ref(&mcp_id),
            &[
                "imports staging directory",
                "symbolic link or reparse point",
            ],
            &["1 MiB", "import.json"],
        )
        .await;
        assert_eq!(
            env.kernel.deps.mcp_servers.list().await.unwrap(),
            Vec::<fleet_core::mcp_servers::McpServerEntry>::new()
        );
        let _ = std::fs::remove_dir(&imports_link).or_else(|_| std::fs::remove_file(&imports_link));
    }

    #[cfg(any(windows, target_os = "macos"))]
    #[tokio::test]
    async fn mixed_case_imports_dir_keeps_wrapper_ownership() {
        let env = CanopyEnv::open(&[("search-tool", "Search")], Some("Imports")).await;
        if !env.home.join("imports").exists() {
            return;
        }
        let skill_id = ImportItemId::from("skill:custom:app/demo");
        let mcp_id = ImportItemId::from("mcp:search-tool/default");
        let mig_id = ImportItemId::from("mcp_migration:canopy-mcp-search");
        let expected_suffix = Path::new("Imports").join("canopy");

        let skill_apply = env.apply(std::slice::from_ref(&skill_id), false).await;
        assert_eq!(skill_apply.results[0].outcome, ImportOutcome::Imported);
        let _ = env
            .stage_mcp(&env.home.join("Imports"), mcp_id.as_str())
            .await;

        let view = env.view().await;
        assert!(view.staging.ends_with(&expected_suffix));
        assert!(view.is_owned(&view.plugins["canopy-mcp-search"], "canopy-mcp-search"));

        let plan = env.scan().await;
        assert_eq!(
            plan.item(&skill_id).unwrap().state,
            ImportState::AlreadyImported
        );
        assert_eq!(plan.item(&mig_id).unwrap().state, ImportState::New);
        assert!(
            plan.item(&mcp_id)
                .unwrap()
                .reason
                .as_deref()
                .unwrap()
                .contains("select its MCP migration item instead")
        );

        // Removing <source> under `Imports` keeps `Imports` casing for ownership checks.
        std::fs::remove_dir_all(env.home.join("Imports").join("canopy")).unwrap();
        let after = env.view().await;
        assert!(after.staging.ends_with(&expected_suffix));
        assert!(after.is_owned(&after.plugins["canopy-mcp-search"], "canopy-mcp-search"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_plan_surfaces_mcp_staging_warnings() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let (kernel, lock) = open_test_kernel(base.path()).await.unwrap();

        let canopy_root = base.path().join("canopy-root");
        std::fs::create_dir_all(canopy_root.join("workspaces")).unwrap();
        std::fs::write(
            canopy_root.join("workspaces").join("index.json"),
            r#"{"version":1,"workspaces":[]}"#,
        )
        .unwrap();

        let staging = kernel.deps.paths.home.join("imports").join("canopy");
        let outside = base.path().join("outside-wrapper");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(
            outside.join("import.json"),
            r#"{"version":1,"source":"canopy","items":["mcp:s/c"]}"#,
        )
        .unwrap();
        make_junction(&staging.join("canopy-mcp-linked"), &outside);

        let plan = kernel
            .imports
            .scan(ImportSourceKind::Canopy, &canopy_root)
            .await
            .unwrap();
        assert!(
            plan.notes.iter().any(|n| {
                n.text
                    == "mcp-migrations/canopy-mcp-linked: is a symbolic link, which fleet does not follow; skipped"
            }),
            "{:?}",
            plan.notes
        );

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_apply_rechecks_cached_unreadable_skill_descriptor() {
        use std::os::windows::fs::OpenOptionsExt as _;

        let base = crate::test_tempdir::tempdir().unwrap();
        let (kernel, lock) = open_test_kernel(base.path()).await.unwrap();
        let canopy_root = base.path().join("canopy-root");
        let source_dir = canopy_root.join("skills").join("custom%3Aapp");
        let skill_dir = source_dir.join("recovering");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::create_dir_all(canopy_root.join("workspaces")).unwrap();
        std::fs::write(
            canopy_root.join("workspaces").join("index.json"),
            r#"{"version":1,"workspaces":[]}"#,
        )
        .unwrap();
        let skill_md = skill_dir.join("SKILL.md");
        std::fs::write(&skill_md, "---\nname: recovered-member\n---\nbody\n").unwrap();

        let held = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&skill_md)
            .unwrap();
        let plan = kernel
            .imports
            .scan(ImportSourceKind::Canopy, &canopy_root)
            .await
            .unwrap();
        let item = plan
            .items
            .iter()
            .find(|item| item.name == "recovering")
            .unwrap();
        assert_eq!(item.state, ImportState::Unavailable);
        let skill_id = item.id.clone();
        drop(held);

        let ctx = RequestCtx::internal();
        let opts = |dry_run| ImportOptions {
            dry_run,
            attach_worktrees: false,
        };
        let dry = kernel
            .imports
            .apply(
                &ctx,
                ImportSourceKind::Canopy,
                &canopy_root,
                vec![skill_id.clone()],
                opts(true),
            )
            .await
            .unwrap();
        assert_eq!(
            dry.results[0].outcome,
            ImportOutcome::WouldImport,
            "{:?}",
            dry.results[0]
        );
        let applied = kernel
            .imports
            .apply(
                &ctx,
                ImportSourceKind::Canopy,
                &canopy_root,
                vec![skill_id],
                opts(false),
            )
            .await
            .unwrap();
        assert_eq!(
            applied.results[0].outcome,
            ImportOutcome::Imported,
            "{:?}",
            applied.results[0]
        );

        // Removing a nested link inside a cached unavailable skill recovers on apply.
        let linked_skill = source_dir.join("unlinked");
        let outside = base.path().join("outside-nested");
        std::fs::create_dir_all(&linked_skill).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(linked_skill.join("SKILL.md"), "body\n").unwrap();
        let nested_link = linked_skill.join("nested");
        make_junction(&nested_link, &outside);

        let plan2 = kernel
            .imports
            .scan(ImportSourceKind::Canopy, &canopy_root)
            .await
            .unwrap();
        let unlinked_item = plan2
            .items
            .iter()
            .find(|item| item.name == "unlinked")
            .unwrap();
        assert_eq!(unlinked_item.state, ImportState::Unavailable);
        std::fs::remove_dir(&nested_link).unwrap();
        let recovered = kernel
            .imports
            .apply(
                &ctx,
                ImportSourceKind::Canopy,
                &canopy_root,
                vec![unlinked_item.id.clone()],
                opts(true),
            )
            .await
            .unwrap();
        assert_eq!(
            recovered.results[0].outcome,
            ImportOutcome::WouldImport,
            "{:?}",
            recovered.results[0]
        );

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_apply_skips_checkout_index_for_mcp_and_deduplicates_paths() {
        static KEY_CALLS: AtomicUsize = AtomicUsize::new(0);
        fn counting_checkout_key(path: &Path) -> CheckoutKey {
            KEY_CALLS.fetch_add(1, Ordering::Relaxed);
            checkout_key(path)
        }

        let base = crate::test_tempdir::tempdir().unwrap();
        let repo_root = crate::test_tempdir::tempdir().unwrap();
        let (kernel, lock) = open_test_kernel(base.path()).await.unwrap();

        let repo = repo_root.path().join("demo-repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let repo_canon = std::fs::canonicalize(&repo).unwrap();
        let stored = Project {
            rank: None,
            id: ProjectId::new(),
            slug: Slug::parse("demo").unwrap(),
            name: CompactString::from("demo"),
            source: ProjectSource::Local {
                path: repo_canon.clone(),
            },
            mirror_path: base.path().join("repos").join("demo.git"),
            default_branch: CompactString::from("main"),
            local_repo: Some(repo_canon),
            state: ProjectState::Ready,
            created_at: Timestamp::now(),
            reuse: WorktreeReuse::default(),
        };
        kernel
            .deps
            .store
            .write(WriteCmd::UpsertProject(stored))
            .await
            .unwrap();

        let canopy_root = repo_root.path().join("canopy");
        std::fs::create_dir_all(&canopy_root).unwrap();
        let stamp = fleet_import::source_for(ImportSourceKind::Canopy)
            .unwrap()
            .stamp(&canopy_root)
            .unwrap();
        let (mcp_id, proj_id) = (
            ImportItemId::new("mcp:demo"),
            ImportItemId::new("project:demo"),
        );
        let item = |id, kind, intent| SourceItem {
            id,
            kind,
            name: "demo".to_owned(),
            group: None,
            facts: Vec::new(),
            notes: Vec::new(),
            selected: true,
            unavailable: None,
            intent,
        };
        cache_scan(
            &kernel,
            &canopy_root,
            stamp,
            vec![
                item(
                    mcp_id.clone(),
                    ImportItemKind::McpServer,
                    Intent::McpServer(McpIntent {
                        name: "demo".to_owned(),
                        description: String::new(),
                        spec: McpSpec::Http {
                            url: "https://mcp.example.invalid".to_owned(),
                            headers: BTreeMap::new(),
                        },
                        auth: McpAuth::None,
                    }),
                ),
                item(
                    proj_id.clone(),
                    ImportItemKind::Project,
                    Intent::Project(ProjectIntent {
                        name: "demo".to_owned(),
                        repo: Some(repo),
                        remote_hint: None,
                        managed_by_source: false,
                        worktrees: Vec::new(),
                    }),
                ),
            ],
        );

        let opts = ImportOptions {
            dry_run: true,
            attach_worktrees: false,
        };
        let ctx = RequestCtx::internal();
        for (id, want_calls, want_outcome) in [
            (mcp_id, 0, ImportOutcome::WouldImport),
            (proj_id, 1, ImportOutcome::AlreadyImported),
        ] {
            KEY_CALLS.store(0, Ordering::Relaxed);
            let report = kernel
                .imports
                .apply_with_key_fn(
                    &ctx,
                    ImportSourceKind::Canopy,
                    &canopy_root,
                    vec![id],
                    opts,
                    counting_checkout_key,
                )
                .await
                .unwrap();
            assert_eq!(KEY_CALLS.load(Ordering::Relaxed), want_calls);
            assert_eq!(report.results[0].outcome, want_outcome);
        }

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }
}

#[cfg(test)]
#[cfg(windows)]
mod win_tests {
    use super::*;
    use crate::config::{DaemonConfig, Paths};
    use crate::{DriverRegistry, test_support::open};

    #[tokio::test]
    async fn windows_refuses_canopy_import_without_side_effects() {
        let tmp = tempfile::tempdir().unwrap();
        let (home, canopy) = (tmp.path().join("home"), tmp.path().join("canopy"));
        std::fs::create_dir_all(&canopy).unwrap();
        let (cfg, dr) = (DaemonConfig::default(), DriverRegistry::new());
        let sup = fleet_proc::Supervisor::new();
        let k = open(Paths::new(&home), cfg, dr, sup).await.unwrap();
        let (imp, src) = (&k.imports, ImportSourceKind::Canopy);
        let env = DetectEnv::from_process(vec![canopy.clone()]);
        assert_eq!(imp.detect_with(None, env.clone()).await.unwrap().len(), 0);
        let msg = "Import from Canopy is not available on Windows yet";
        let u = fleet_protocol::ErrorCode::Unsupported;
        let chk = |e: ServiceError| assert_eq!((e.code, e.message.as_str()), (u, msg));
        chk(imp.detect(Some(src), vec!["rel".into()]).await.unwrap_err());
        chk(imp.detect_with(Some(src), env).await.unwrap_err());
        chk(imp.scan(src, &canopy).await.unwrap_err());
        let (ctx, opt) = (RequestCtx::internal(), ImportOptions::default());
        let ids = vec![ImportItemId::new("project:demo")];
        chk(imp.apply(&ctx, src, &canopy, ids, opt).await.unwrap_err());
        let p = fleet_protocol::PageRequest::default();
        assert_eq!(k.projects.list(p.clone()).await.unwrap().items.len(), 0);
        assert_eq!(k.worktrees.list(None, p).await.unwrap().items.len(), 0);
        assert!(!home.join("imports").exists());
        k.shutdown().await;
    }
}
