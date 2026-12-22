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
        for root in &extra_roots {
            require_absolute(root, "import root")?;
        }
        self.detect_with(source, DetectEnv::from_process(extra_roots))
            .await
    }

    /// [`Self::detect`] for an explicit environment (tests point it at a
    /// temporary home).
    pub async fn detect_with(
        &self,
        source: Option<ImportSourceKind>,
        env: DetectEnv,
    ) -> ServiceResult<Vec<ImportInstall>> {
        tokio::task::spawn_blocking(move || {
            fleet_import::all_sources()
                .into_iter()
                .filter(|s| source.is_none_or(|kind| s.kind() == kind))
                .flat_map(|s| s.detect(&env))
                .collect()
        })
        .await
        .map_err(|e| ServiceError::internal(format!("detect task failed: {e}")))
    }

    /// Reads `root` and judges every item against fleet.
    pub async fn scan(&self, kind: ImportSourceKind, root: &Path) -> ServiceResult<ImportPlan> {
        // Always afresh: this is what the user is about to choose from, and
        // it is what the applies that follow reuse.
        let scan = self.read_source(kind, root, false).await?;
        let probes = self.probe_projects(&scan.items, None).await;
        let view = self
            .view(kind, needs_checkout_index(&probes), checkout_key)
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
        let (mut scan, reused) = self.read_source_checked(kind, root, true).await?;
        let wanted: HashSet<&str> = ids.iter().map(ImportItemId::as_str).collect();
        if reused
            && scan.items.iter().any(|item| {
                wanted.contains(item.id.as_str())
                    && item.unavailable.is_some()
                    && matches!(item.intent, Intent::Skill(_))
            })
        {
            scan = self.read_source(kind, root, false).await?;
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
        let view = self.view(kind, include_checkouts, key_fn).await?;
        let judged = judge(&view, &scan.items, &probes);
        let by_id: HashMap<&str, &Judged<'_>> =
            judged.iter().map(|j| (j.item.id.as_str(), j)).collect();
        let run = RunCtx {
            root_key: format!("{kind}:{}", root.display()),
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
                .zip(self.add_skills(&run, &plugin, &group).await)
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
    ) -> ServiceResult<Arc<SourceScan>> {
        self.read_source_checked(kind, root, reuse)
            .await
            .map(|(scan, _)| scan)
    }

    async fn read_source_checked(
        &self,
        kind: ImportSourceKind,
        root: &Path,
        reuse: bool,
    ) -> ServiceResult<(Arc<SourceScan>, bool)> {
        require_absolute(root, "import root")?;
        if !fleet_import::is_valid_local_root(root) {
            return Err(ServiceError::invalid(
                "import root must be an absolute local drive path",
            ));
        }
        let source = fleet_import::source_for(kind).ok_or_else(|| {
            ServiceError::unsupported(format!("this daemon cannot import from `{kind}`"))
        })?;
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
            let staging = self.staging_dir(kind);
            let scan = Arc::clone(&source_scan);
            let (migrations, notes) = tokio::task::spawn_blocking(move || {
                fleet_import::canopy::mcp_migrations_with_notes(&scan, &staging)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("MCP migration scan failed: {e}")))?;
            let mut combined = (*source_scan).clone();
            combined.items.extend(migrations);
            combined.notes.extend(notes);
            Ok((Arc::new(combined), reused))
        } else {
            Ok((source_scan, reused))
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
        kind: ImportSourceKind,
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
        let plugins = self
            .deps
            .plugins
            .list()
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
        let configured_staging = self.staging_dir(kind);
        let staging = tokio::fs::canonicalize(&configured_staging)
            .await
            .unwrap_or_else(|_| configured_staging.clone());
        let dir = staging.clone();
        let ledgers = tokio::task::spawn_blocking(move || wrapper::read_ledgers(&dir))
            .await
            .map_err(|e| ServiceError::internal(format!("ledger task failed: {e}")))?;
        let home = &self.deps.paths.home;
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
            ledgers,
            home: tokio::fs::canonicalize(home)
                .await
                .unwrap_or_else(|_| home.clone()),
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

#[cfg(all(test, windows))]
#[allow(clippy::unwrap_used, reason = "test helpers")]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use compact_str::CompactString;
    use fleet_core::import::{ImportCounts, ImportInstall};
    use fleet_core::mcp_servers::McpAuth;
    use fleet_core::model::{Project, ProjectSource, ProjectState, WorktreeReuse};
    use fleet_core::{ProjectId, Slug, Timestamp};
    use fleet_import::{McpIntent, McpSpec, ProjectIntent};
    use fleet_proc::Supervisor;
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
        let paths = Paths::new(base);
        let lock = crate::server::InstanceLock::acquire(&paths).await?;
        let cfg = DaemonConfig {
            vault_keys: VaultKeys::Ephemeral,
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
            err.message.contains("local drive path"),
            "unexpected error: {err}"
        );
        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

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
