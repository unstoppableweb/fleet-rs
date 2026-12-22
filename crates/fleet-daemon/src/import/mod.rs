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
use crate::projects::{ProjectService, require_absolute};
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
        let view = self.view(kind).await?;
        let probes = self.probe_projects(&scan.items, None).await;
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
        let scan = self.read_source(kind, root, true).await?;
        let view = self.view(kind).await?;
        let wanted: HashSet<&str> = ids.iter().map(ImportItemId::as_str).collect();
        let wanted_at: HashSet<usize> = scan
            .items
            .iter()
            .enumerate()
            .filter(|(_, item)| wanted.contains(item.id.as_str()))
            .map(|(index, _)| index)
            .collect();
        let probes = self.probe_projects(&scan.items, Some(&wanted_at)).await;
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
        let (source_scan, stamp) = {
            let root = root.clone();
            tokio::task::spawn_blocking(move || {
                let stamp = source.stamp(&root);
                if let (Some((kept, was)), Some(now)) = (kept, stamp)
                    && was == now
                {
                    return Ok((kept, stamp));
                }
                source.scan(&root).map(|scan| (Arc::new(scan), stamp))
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
            let migrations = tokio::task::spawn_blocking(move || {
                fleet_import::canopy::mcp_migrations(&scan, &staging)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("MCP migration scan failed: {e}")))?;
            let mut combined = (*source_scan).clone();
            combined.items.extend(migrations);
            Ok(Arc::new(combined))
        } else {
            Ok(source_scan)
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
    async fn view(&self, kind: ImportSourceKind) -> ServiceResult<FleetView> {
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
        let home = &self.deps.paths.home;
        let canonical_home = tokio::fs::canonicalize(home)
            .await
            .unwrap_or_else(|_| home.clone());
        let configured_staging = self.staging_dir(kind);
        let staging = wrapper::source_dir(&canonical_home, kind.as_str());
        let ledger_home = canonical_home.clone();
        let source = kind.as_str();
        let ledger_index = tokio::task::spawn_blocking(move || {
            wrapper::read_ledger_index_in_home(&ledger_home, source)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("ledger task failed: {e}")))?;
        Ok(FleetView {
            index: ProjectIndex::build(&projects),
            projects,
            plugins,
            mcp_servers,
            staging,
            configured_staging,
            ledgers: ledger_index.items,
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

/// First eight hex digits of the SHA-256 of `text`.
pub(crate) fn short_hash(text: &str) -> String {
    HEXLOWER.encode(&Sha256::digest(text.as_bytes())[..4])
}

#[cfg(test)]
mod tests {
    use fleet_proc::Supervisor;

    use super::*;
    use crate::DriverRegistry;
    use crate::config::{DaemonConfig, Paths};
    use crate::endpoints::RoutingConfig;
    use crate::kernel::Kernel;
    use crate::secrets::sealed::VaultKeys;

    async fn open_test_kernel(home: &Path) -> (Arc<Kernel>, crate::server::InstanceLock) {
        std::fs::create_dir_all(home).unwrap();
        let paths = Paths::new(home);
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = Kernel::open_after_sweep(
            paths,
            DaemonConfig {
                vault_keys: VaultKeys::Ephemeral,
                canopy_roots: Some(Vec::new()),
                ..DaemonConfig::default()
            },
            DriverRegistry::new(),
            Supervisor::new(),
            RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await
        .unwrap();
        (kernel, lock)
    }

    #[cfg(unix)]
    fn create_dir_link(link: &Path, target: &Path) {
        std::os::unix::fs::symlink(target, link).unwrap();
    }

    #[cfg(windows)]
    fn create_dir_link(link: &Path, target: &Path) {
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

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_read_source_rejects_unc_before_cache_or_stamp() {
        use fleet_core::import::{ImportCounts, ImportInstall};

        let base = crate::test_tempdir::tempdir().unwrap();
        let (kernel, lock) = open_test_kernel(base.path()).await;

        let unc = PathBuf::from(r"\\192.0.2.1\share\canopy");
        let cached = Arc::new(SourceScan {
            install: ImportInstall {
                source: ImportSourceKind::Canopy,
                root: unc.clone(),
                label: "Cached".to_owned(),
                counts: ImportCounts::default(),
                notes: Vec::new(),
            },
            items: Vec::new(),
            notes: Vec::new(),
        });
        *kernel.imports.scans.lock() = Some(CachedScan {
            kind: ImportSourceKind::Canopy,
            root: unc.clone(),
            stamp: 42,
            used: Instant::now(),
            scan: cached,
        });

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

    async fn scan_canopy(kernel: &Kernel, canopy: &Path) -> ImportPlan {
        kernel
            .imports
            .scan(ImportSourceKind::Canopy, canopy)
            .await
            .unwrap()
    }

    async fn apply_ids(
        kernel: &Kernel,
        canopy: &Path,
        ids: &[ImportItemId],
        dry_run: bool,
    ) -> ImportReport {
        kernel
            .imports
            .apply(
                &RequestCtx::internal(),
                ImportSourceKind::Canopy,
                canopy,
                ids.to_vec(),
                ImportOptions {
                    dry_run,
                    ..ImportOptions::default()
                },
            )
            .await
            .unwrap()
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
        let base = crate::test_tempdir::tempdir().unwrap();
        let home = base.path().join("fleet");
        let canopy = base.path().join("canopy");
        write_sample_canopy(&canopy, &[]);

        let (kernel, lock) = open_test_kernel(&home).await;
        let id = ImportItemId::from("skill:custom:app/demo");
        let initial = apply_ids(&kernel, &canopy, std::slice::from_ref(&id), false).await;
        assert_eq!(initial.results[0].outcome, ImportOutcome::Imported);

        // Replace <home>/imports with a link to an outside directory and retry apply.
        let imports_dir = home.join("imports");
        std::fs::remove_dir_all(&imports_dir).unwrap();
        let outside_imports = base.path().join("outside-imports");
        std::fs::create_dir_all(&outside_imports).unwrap();
        create_dir_link(&imports_dir, &outside_imports);

        let view = kernel.imports.view(ImportSourceKind::Canopy).await.unwrap();
        assert_eq!(view.staging, view.home.join("imports").join("canopy"));
        assert!(view.ledgers.is_empty());

        let report = apply_ids(&kernel, &canopy, std::slice::from_ref(&id), false).await;
        assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
        let msg_a = report.results[0].message.as_deref().unwrap_or_default();
        assert!(msg_a.contains("imports staging directory"), "{msg_a}");
        assert!(!msg_a.contains("1 MiB") && !msg_a.contains("import.json"));
        assert_eq!(std::fs::read_dir(&outside_imports).unwrap().count(), 0);

        // Replace <home>/imports/canopy with a link to another outside directory and retry apply.
        let _ = std::fs::remove_dir(&imports_dir).or_else(|_| std::fs::remove_file(&imports_dir));
        std::fs::create_dir_all(&imports_dir).unwrap();
        let outside_source = base.path().join("outside-source");
        std::fs::create_dir_all(&outside_source).unwrap();
        let canopy_staging = imports_dir.join("canopy");
        create_dir_link(&canopy_staging, &outside_source);

        let view = kernel.imports.view(ImportSourceKind::Canopy).await.unwrap();
        assert_eq!(view.staging, view.home.join("imports").join("canopy"));
        assert!(view.ledgers.is_empty());

        let report = apply_ids(&kernel, &canopy, &[id], false).await;
        assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
        let msg_b = report.results[0].message.as_deref().unwrap_or_default();
        assert!(msg_b.contains("source staging directory"), "{msg_b}");
        assert!(!msg_b.contains("1 MiB") && !msg_b.contains("import.json"));
        assert_eq!(std::fs::read_dir(&outside_source).unwrap().count(), 0);

        let _ =
            std::fs::remove_dir(&canopy_staging).or_else(|_| std::fs::remove_file(&canopy_staging));
        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[tokio::test]
    async fn oversized_legacy_wrapper_ledger_conflicts_instead_of_offering_fresh_import() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let home = base.path().join("fleet");
        let canopy = base.path().join("canopy");
        write_sample_canopy(&canopy, &[("search-tool", "Search")]);

        let (kernel, lock) = open_test_kernel(&home).await;
        let plugin = "canopy-mcp-search";
        let source_item = "mcp:search-tool/default";
        let migration_id = ImportItemId::new("mcp_migration:canopy-mcp-search");
        let server_id = ImportItemId::new(source_item);
        let wrapper = stage_sample_mcp_wrapper(&kernel, &home, plugin, "search", source_item).await;
        let ledger_path = wrapper.join("import.json");
        let cap = usize::try_from(fleet_import::canopy::MAX_WRAPPER_LEDGER_BYTES).unwrap();
        write_ledger_json(&ledger_path, source_item, Some(cap));

        // At the exact 1 MiB cap, migration discovery and import planning agree.
        let at_cap = scan_canopy(&kernel, &canopy).await;
        assert_eq!(at_cap.item(&migration_id).unwrap().state, ImportState::New);
        assert_eq!(
            at_cap.item(&server_id).unwrap().state,
            ImportState::Conflict
        );

        // One byte over the 1 MiB cap, both reject and surface conflict guidance.
        write_ledger_json(&ledger_path, source_item, Some(cap + 1));
        let over_cap = scan_canopy(&kernel, &canopy).await;
        assert!(over_cap.item(&migration_id).is_none());
        let reason = over_cap
            .item(&server_id)
            .unwrap()
            .reason
            .as_deref()
            .unwrap_or_default();
        assert_eq!(
            over_cap.item(&server_id).unwrap().state,
            ImportState::Conflict
        );
        for expected in [plugin, "size limit", "import.json", "1 MiB", "rescan"] {
            assert!(reason.contains(expected), "missing {expected}: {reason}");
        }

        let report = apply_ids(&kernel, &canopy, std::slice::from_ref(&server_id), false).await;
        assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
        assert!(
            report.results[0]
                .message
                .as_deref()
                .unwrap_or_default()
                .contains("import.json")
        );
        assert_eq!(
            kernel.deps.mcp_servers.list().await.unwrap(),
            Vec::<fleet_core::mcp_servers::McpServerEntry>::new()
        );
        assert!(kernel.deps.plugins.get(plugin).await.is_ok());

        // Repairing the ledger restores migration discovery.
        write_ledger_json(&ledger_path, source_item, None);
        let repaired = scan_canopy(&kernel, &canopy).await;
        assert_eq!(
            repaired.item(&migration_id).unwrap().state,
            ImportState::New
        );
        assert_eq!(
            repaired.item(&server_id).unwrap().state,
            ImportState::Conflict
        );

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    fn write_sample_canopy(root: &Path, server_ids: &[(&str, &str)]) {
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

    async fn stage_sample_mcp_wrapper(
        kernel: &Kernel,
        home: &Path,
        plugin: &str,
        server_key: &str,
        source_item: &str,
    ) -> PathBuf {
        use fleet_core::plugins::PluginSource;
        use serde_json::json;

        let wrapper = home.join("imports").join("canopy").join(plugin);
        let tree = wrapper.join("plugin");
        std::fs::create_dir_all(tree.join(".claude-plugin")).unwrap();
        std::fs::write(
            tree.join(".claude-plugin/plugin.json"),
            serde_json::to_vec(&json!({"name": plugin, "description": "legacy wrapper"})).unwrap(),
        )
        .unwrap();
        std::fs::write(
            tree.join(".mcp.json"),
            serde_json::to_vec(&json!({
                "mcpServers": {
                    server_key: {
                        "command": "npx",
                        "args": ["-y", "sample-mcp"]
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            wrapper.join("import.json"),
            serde_json::to_vec(&json!({
                "version": 1,
                "source": "canopy",
                "items": [source_item],
            }))
            .unwrap(),
        )
        .unwrap();
        kernel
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

    async fn assert_conflict_and_skipped(
        kernel: &Kernel,
        canopy: &Path,
        ids: &[ImportItemId],
        must_contain: &[&str],
        must_omit: &[&str],
    ) {
        let plan = scan_canopy(kernel, canopy).await;
        let report = apply_ids(kernel, canopy, ids, false).await;
        for (id, res) in ids.iter().zip(&report.results) {
            let entry = plan.item(id).unwrap();
            assert_eq!(entry.state, ImportState::Conflict);
            assert_eq!(res.outcome, ImportOutcome::Skipped);
            for text in [
                entry.reason.as_deref().unwrap_or_default(),
                res.message.as_deref().unwrap_or_default(),
            ] {
                for want in must_contain {
                    assert!(text.contains(want), "missing {want}: {text}");
                }
                for forbid in must_omit {
                    assert!(!text.contains(forbid), "unexpected {forbid}: {text}");
                }
            }
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn all_five_staging_states_scan_and_apply_with_distinct_guidance() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let home = base.path().join("fleet");
        let canopy = base.path().join("canopy");
        write_sample_canopy(&canopy, &[("search-tool", "Search")]);

        let (kernel, lock) = open_test_kernel(&home).await;
        let skill_id = ImportItemId::from("skill:custom:app/demo");
        let mcp_id = ImportItemId::from("mcp:search-tool/default");
        let mig_id = ImportItemId::from("mcp_migration:canopy-mcp-search");
        let both = [skill_id.clone(), mcp_id.clone()];

        // 1. Absent.
        let absent_scan = scan_canopy(&kernel, &canopy).await;
        assert_eq!(absent_scan.item(&skill_id).unwrap().state, ImportState::New);
        assert_eq!(absent_scan.item(&mcp_id).unwrap().state, ImportState::New);
        let absent_apply = apply_ids(&kernel, &canopy, &both, true).await;
        assert_eq!(absent_apply.results[0].outcome, ImportOutcome::WouldImport);
        assert_eq!(absent_apply.results[1].outcome, ImportOutcome::WouldImport);

        // 2. Staged.
        let stage_skill = apply_ids(&kernel, &canopy, std::slice::from_ref(&skill_id), false).await;
        assert_eq!(stage_skill.results[0].outcome, ImportOutcome::Imported);
        let mcp_wrapper = stage_sample_mcp_wrapper(
            &kernel,
            &home,
            "canopy-mcp-search",
            "search",
            mcp_id.as_str(),
        )
        .await;
        let staged_scan = scan_canopy(&kernel, &canopy).await;
        assert_eq!(
            staged_scan.item(&skill_id).unwrap().state,
            ImportState::AlreadyImported
        );
        assert_eq!(
            staged_scan.item(&mcp_id).unwrap().state,
            ImportState::Conflict
        );
        assert_eq!(staged_scan.item(&mig_id).unwrap().state, ImportState::New);
        let staged_apply = apply_ids(&kernel, &canopy, &both, false).await;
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
        let skill_wrapper = home.join("imports").join("canopy").join(&skill_plugin);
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
        assert_conflict_and_skipped(&kernel, &canopy, &both, &["import.json", "1 MiB"], &[]).await;

        // 4. RefusedLink.
        let outside_a = base.path().join("outside-mcp-wrap");
        let outside_b = base.path().join("outside-skill-wrap");
        std::fs::create_dir_all(&outside_a).unwrap();
        std::fs::create_dir_all(&outside_b).unwrap();
        std::fs::remove_dir_all(&mcp_wrapper).unwrap();
        std::fs::remove_dir_all(&skill_wrapper).unwrap();
        create_dir_link(&mcp_wrapper, &outside_a);
        create_dir_link(&skill_wrapper, &outside_b);
        assert_conflict_and_skipped(
            &kernel,
            &canopy,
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
        let staging_dir = home.join("imports").join("canopy");
        std::fs::remove_dir_all(&staging_dir).unwrap();
        let outside_staging = base.path().join("outside-staging");
        std::fs::create_dir_all(&outside_staging).unwrap();
        create_dir_link(&staging_dir, &outside_staging);
        assert_conflict_and_skipped(
            &kernel,
            &canopy,
            &both,
            &["source staging directory"],
            &["1 MiB", "import.json"],
        )
        .await;
        assert_eq!(std::fs::read_dir(&outside_staging).unwrap().count(), 0);
        assert_eq!(
            kernel.deps.mcp_servers.list().await.unwrap(),
            Vec::<fleet_core::mcp_servers::McpServerEntry>::new()
        );

        let _ = std::fs::remove_dir(&staging_dir).or_else(|_| std::fs::remove_file(&staging_dir));
        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[tokio::test]
    async fn malformed_ledger_values_never_appear_in_scan_apply_or_stage_errors() {
        let base = crate::test_tempdir::tempdir().unwrap();
        let home = base.path().join("fleet");
        let canopy = base.path().join("canopy");
        write_sample_canopy(
            &canopy,
            &[("search-tool", "Search"), ("other-tool", "Other")],
        );

        let (kernel, lock) = open_test_kernel(&home).await;
        let skill_id = ImportItemId::from("skill:custom:app/demo");
        let search_id = ImportItemId::from("mcp:search-tool/default");
        let other_id = ImportItemId::from("mcp:other-tool/default");

        let mcp_wrapper = stage_sample_mcp_wrapper(
            &kernel,
            &home,
            "canopy-mcp-search",
            "search",
            search_id.as_str(),
        )
        .await;
        let marker_typed = "DISTINCTIVE_TYPED_MARKER_91827";
        let marker_syntax = "DISTINCTIVE_SYNTAX_MARKER_64532";
        let typed_json = format!(r#"{{"version":1,"source":"canopy","items":"{marker_typed}"}}"#);

        std::fs::write(mcp_wrapper.join("import.json"), &typed_json).unwrap();
        let plan = scan_canopy(&kernel, &canopy).await;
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

        let report = apply_ids(&kernel, &canopy, &[search_id, other_id], false).await;
        assert_eq!(report.results[0].outcome, ImportOutcome::Skipped);
        assert_eq!(report.results[1].outcome, ImportOutcome::Skipped);
        let report_debug = format!("{report:?}");
        assert!(!report_debug.contains(marker_typed), "{report_debug}");

        // Direct post-scan stage_skills failure also uses the bounded formatter.
        let initial_skill =
            apply_ids(&kernel, &canopy, std::slice::from_ref(&skill_id), false).await;
        assert_eq!(initial_skill.results[0].outcome, ImportOutcome::Imported);
        let skill_plugin = initial_skill.results[0].fleet_ref.clone().unwrap();
        let skill_wrapper = home.join("imports").join("canopy").join(&skill_plugin);
        let skill_input = wrapper::SkillInput {
            item: skill_id.to_string(),
            skill: "demo".to_owned(),
            dir: canopy.join("skills/custom%3Aapp/demo"),
        };

        std::fs::write(skill_wrapper.join("import.json"), &typed_json).unwrap();
        let err_typed = wrapper::stage_skills(
            &home,
            "canopy",
            &skill_plugin,
            "desc",
            std::slice::from_ref(&skill_input),
            None,
        )
        .unwrap_err();
        assert!(
            err_typed.contains("invalid staging ledger (data at line"),
            "{err_typed}"
        );
        assert!(!err_typed.contains(marker_typed), "{err_typed}");

        std::fs::write(
            skill_wrapper.join("import.json"),
            format!(r#"{{"version":1,"source":"canopy","items":["{marker_syntax}"#),
        )
        .unwrap();
        let err_eof =
            wrapper::stage_skills(&home, "canopy", &skill_plugin, "desc", &[skill_input], None)
                .unwrap_err();
        assert!(
            err_eof.contains("invalid staging ledger (eof at line"),
            "{err_eof}"
        );
        assert!(!err_eof.contains(marker_syntax), "{err_eof}");

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }
}
