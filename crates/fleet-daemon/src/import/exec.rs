//! Executing the actions of judged items through fleet's own services.
//!
//! Nothing here writes outside `$FLEET_HOME`, and nothing talks to another
//! tool's data: projects go through `ProjectService::add` (the same path as
//! `fleet project add`, so they get its clone, its ledger and its progress),
//! worktrees through `WorktreeService::attach_many`, plugins through
//! `PluginService`. A failure is a message on the item, never an error for
//! the request.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::ProjectId;
use fleet_core::import::{ImportItemResult, ImportNote, ImportOutcome, ImportWorktrees};
use fleet_core::mcp_servers::{
    McpAuth, McpServerConfig, McpServerName, McpServerSource, McpServerTransport, SecretSlot,
};
use fleet_core::model::{CreationKind, Project, ProjectSource};
use fleet_core::plugins::{PluginEntry, PluginSource};
use fleet_import::{GitOrigin, Intent, McpIntent, McpSpec, SourceItem, SourceScan, WorktreeIntent};
use fleet_protocol::AttachOutcome;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::{MAX_ATTACH_PATHS, RequestMeta};
use fleet_store::{SelectionScope, WriteCmd};
use sha2::{Digest, Sha256};

use super::plan::{Action, FleetView, Judged};
use super::wrapper::{self, SkillInput, Target};
use super::{ImportService, RunCtx};
use crate::ctx::RequestCtx;
use crate::error::ServiceError;
use crate::worktrees::creation_origin;

/// The result of an item that was not attempted.
pub(super) fn result_for(judged: &Judged<'_>, outcome: ImportOutcome) -> ImportItemResult {
    let item = judged.to_item();
    let mut result = ImportItemResult::new(&item, outcome);
    result.fleet_ref.clone_from(&judged.fleet_ref);
    result
}

fn failed(judged: &Judged<'_>, message: impl Into<String>) -> ImportItemResult {
    let mut result = result_for(judged, ImportOutcome::Failed);
    result.message = Some(message.into());
    result
}

impl ImportService {
    /// Runs one non-skill action.
    pub(super) async fn run(
        &self,
        ctx: &RequestCtx,
        run: &RunCtx,
        judged: &Judged<'_>,
    ) -> ImportItemResult {
        match &judged.action {
            Action::AddProject { source, seed_from } => {
                self.add_project(ctx, run, judged, source.clone(), seed_from.as_deref())
                    .await
            }
            Action::AddMarketplace { url } => self.add_marketplace(judged, url).await,
            Action::AddPlugin { origin } => self.add_plugin(judged, origin).await,
            Action::AddMcp { name } => self.add_mcp(judged, name).await,
            Action::MigrateMcp {
                plugin,
                expected_root,
                source_item,
            } => {
                self.migrate_mcp(run, judged, plugin, expected_root, source_item)
                    .await
            }
            // Skills are staged in groups by the caller; settled items never get here.
            Action::AddSkill | Action::None => failed(judged, "nothing to do for this item"),
        }
    }

    // ---- projects ------------------------------------------------------------

    async fn add_project(
        &self,
        ctx: &RequestCtx,
        run: &RunCtx,
        judged: &Judged<'_>,
        source: ProjectSource,
        seed_from: Option<&Path>,
    ) -> ImportItemResult {
        let Intent::Project(intent) = &judged.item.intent else {
            return failed(judged, "not a project");
        };
        let key = idempotency_key(&run.root_key, judged.item.id.as_str());
        let ctx = RequestCtx {
            meta: RequestMeta::idempotent(key),
            ..ctx.clone()
        };
        let name = CompactString::from(intent.name.trim());
        let name = (!name.is_empty()).then_some(name);
        // A seed (Canopy's own clone of a remote project) builds the mirror
        // with no download. The plan only sets it while `seeding_supported`.
        let seed = seed_from.map(Path::to_path_buf);
        // The seed only builds the mirror: it is another tool's clone, so it
        // is not kept as the project's local repository.
        match self.projects.add_imported(&ctx, name, source, seed).await {
            Ok(added) => {
                let project = added.project;
                let mut result = result_for(judged, ImportOutcome::Imported);
                result.fleet_ref = Some(project.slug.to_string());
                // The daemon falls back to cloning from the remote when a seed
                // cannot be used: the import still worked, but not as
                // planned, so say so.
                if added.seed_used == Some(false) {
                    result.notes.push(ImportNote::warning(
                        "Canopy's clone could not be used to build the mirror (the daemon log \
                         says why); the repository was cloned from its remote instead",
                    ));
                }
                if run.attach_worktrees {
                    result.worktrees = self
                        .attach(&ctx, &project, &intent.worktrees, &mut result.notes)
                        .await;
                }
                result
            }
            Err(e) => failed(judged, e.message.clone()),
        }
    }

    /// Attaches a project's known worktrees. Idempotent per path.
    pub(super) async fn attach_to_existing(
        &self,
        ctx: &RequestCtx,
        judged: &Judged<'_>,
        project: ProjectId,
    ) -> Option<(ImportWorktrees, Vec<ImportNote>)> {
        let Intent::Project(intent) = &judged.item.intent else {
            return None;
        };
        if intent.worktrees.is_empty() {
            return None;
        }
        let project = self.projects.get(project).await.ok()?;
        let mut notes = Vec::new();
        let stats = self
            .attach(ctx, &project, &intent.worktrees, &mut notes)
            .await?;
        Some((stats, notes))
    }

    /// Attaches `worktrees` to `project`. A worktree the source's user named
    /// gets that name as its label when it is newly tracked; one already
    /// tracked keeps whatever its label is (fleet's, never the source's).
    async fn attach(
        &self,
        ctx: &RequestCtx,
        project: &Project,
        worktrees: &[WorktreeIntent],
        notes: &mut Vec<ImportNote>,
    ) -> Option<ImportWorktrees> {
        if worktrees.is_empty() {
            return None;
        }
        let mut stats = ImportWorktrees {
            found: u32::try_from(worktrees.len()).unwrap_or(u32::MAX),
            ..ImportWorktrees::default()
        };
        #[cfg(windows)]
        let checked_worktrees =
            filter_windows_worktrees_with(worktrees, &mut stats, notes, None).await;
        #[cfg(windows)]
        let worktrees = checked_worktrees.as_slice();
        for chunk in worktrees.chunks(MAX_ATTACH_PATHS) {
            let labelled = chunk
                .iter()
                .map(|wt| (wt.path.clone(), wt.label.clone()))
                .collect();
            match self
                .worktrees
                .attach_many_labelled(
                    creation_origin(ctx, CreationKind::Import),
                    project.id,
                    labelled,
                )
                .await
            {
                Ok(results) => {
                    for result in results {
                        match result.outcome {
                            AttachOutcome::Attached(_) => stats.attached += 1,
                            AttachOutcome::AlreadyAttached(_) => stats.already += 1,
                            AttachOutcome::Failed(error) => {
                                stats.failed += 1;
                                if stats.failed == 1 {
                                    notes.push(ImportNote::warning(format!(
                                        "A worktree was not attached: {}",
                                        error.message
                                    )));
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    stats.failed = stats
                        .failed
                        .saturating_add(u32::try_from(chunk.len()).unwrap_or(u32::MAX));
                    notes.push(ImportNote::warning(format!(
                        "Worktrees were not attached: {}",
                        e.message.clone()
                    )));
                }
            }
        }
        Some(stats)
    }

    // ---- plugins -------------------------------------------------------------

    async fn add_marketplace(&self, judged: &Judged<'_>, url: &str) -> ImportItemResult {
        let source = PluginSource::Git {
            url: url.to_owned(),
            rev: None,
            subdir: None,
        };
        match self.deps.plugins.add_marketplace(source, &[]).await {
            Ok((entries, change)) => {
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                let mut result = result_for(judged, ImportOutcome::Imported);
                result.message = Some(format!(
                    "{} plugin(s) added to the catalog; enable them per project or session",
                    entries.len()
                ));
                result
            }
            Err(e) => failed(judged, e.message.clone()),
        }
    }

    async fn add_plugin(&self, judged: &Judged<'_>, origin: &GitOrigin) -> ImportItemResult {
        let source = PluginSource::Git {
            url: origin.url.clone(),
            rev: origin.rev.clone(),
            subdir: origin.subdir.clone(),
        };
        match self.deps.plugins.add(source).await {
            Ok((entry, change)) => {
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                let mut result = result_for(judged, ImportOutcome::Imported);
                result.fleet_ref = Some(entry.name.to_string());
                result.message = Some(added_message(&entry));
                result
            }
            Err(e) => failed(judged, e.message.clone()),
        }
    }

    async fn add_mcp(&self, judged: &Judged<'_>, name: &str) -> ImportItemResult {
        let Intent::McpServer(intent) = &judged.item.intent else {
            return failed(judged, "not an MCP server");
        };
        let config = match imported_mcp_config(intent, name, judged.item.id.as_str(), false) {
            Ok(config) => config,
            Err(message) => return failed(judged, message),
        };
        match self.deps.mcp_servers.put(config, None).await {
            Ok(entry) => {
                let mut result = result_for(judged, ImportOutcome::Imported);
                result.fleet_ref = Some(entry.config.name.to_string());
                result.message = Some(format!(
                    "Added managed MCP server `{}`; fill its secret values or sign in before using it",
                    entry.config.name
                ));
                result.notes.clone_from(&judged.item.notes);
                result
            }
            Err(error) if error.code == ErrorCode::Conflict => {
                if let Ok(server_name) = McpServerName::new(name.to_owned())
                    && let Ok(entry) = self.deps.mcp_servers.get(&server_name).await
                    && imported_source_matches(&entry, judged.item.id.as_str())
                {
                    let mut result = result_for(judged, ImportOutcome::AlreadyImported);
                    result.fleet_ref = Some(entry.config.name.to_string());
                    result.message = Some("Already imported as a managed MCP server".into());
                    return result;
                }
                let mut result = result_for(judged, ImportOutcome::Skipped);
                result.message = Some(format!(
                    "A managed MCP server named `{name}` already exists and was not replaced"
                ));
                result
            }
            Err(error) => failed(judged, error.message),
        }
    }

    async fn migrate_mcp(
        &self,
        run: &RunCtx,
        judged: &Judged<'_>,
        plugin: &str,
        expected_root: &str,
        source_item: &str,
    ) -> ImportItemResult {
        let deps = self.deps.clone();
        let scan = Arc::clone(&run.scan);
        let staging = run.staging.clone();
        let (plugin, expected_root, source_item) = (
            plugin.to_owned(),
            expected_root.to_owned(),
            source_item.to_owned(),
        );
        let display_plugin = plugin.clone();
        // Once admitted, a migration must finish its transaction and all
        // post-commit notifications even if the requesting client disconnects.
        match tokio::spawn(async move {
            migrate_mcp_atomic(deps, scan, staging, plugin, expected_root, source_item).await
        })
        .await
        {
            Ok(Ok(MigrationResult::Migrated(entry))) => {
                let mut result = result_for(judged, ImportOutcome::Imported);
                result.fleet_ref = Some(entry.config.name.to_string());
                result.message = Some(format!(
                    "Migrated `{display_plugin}` to managed MCP server `{}`",
                    entry.config.name
                ));
                result.notes.clone_from(&judged.item.notes);
                result
            }
            Ok(Ok(MigrationResult::AlreadyImported(entry))) => {
                let mut result = result_for(judged, ImportOutcome::AlreadyImported);
                result.fleet_ref = Some(entry.config.name.to_string());
                result.message = Some("Already imported as a managed MCP server".into());
                result
            }
            Ok(Ok(MigrationResult::Skipped(message))) => {
                let mut result = result_for(judged, ImportOutcome::Skipped);
                result.message = Some(message);
                result
            }
            Ok(Err(error)) => failed(judged, error.message),
            Err(error) => failed(judged, format!("MCP migration task failed: {error}")),
        }
    }

    /// Adds skills to their wrapper plugin: one staging and one ingestion for
    /// the group. Results are in the order of `group`.
    pub(super) async fn add_skills(
        &self,
        run: &RunCtx,
        view: &FleetView,
        plugin: &str,
        group: &[&Judged<'_>],
    ) -> Vec<ImportItemResult> {
        let Some(Intent::Skill(first)) = group.first().map(|j| &j.item.intent) else {
            return Vec::new();
        };
        let inputs: Vec<SkillInput> = group
            .iter()
            .filter_map(|j| match &j.item.intent {
                Intent::Skill(s) => Some(SkillInput {
                    item: j.item.id.to_string(),
                    skill: s.skill.clone(),
                    dir: s.dir.clone(),
                }),
                _ => None,
            })
            .collect();
        let refuse = |message: String| {
            group
                .iter()
                .map(|item| failed(item, message.clone()))
                .collect()
        };
        let plugins = &self.deps.plugins;
        let guard = plugins.lock_catalog().await;
        let entry = match plugins.get(plugin).await {
            Ok(entry) if view.is_owned(&entry, plugin) => Some(entry),
            Ok(_) => return refuse(format!("The catalog entry for `{plugin}` changed")),
            Err(error) if error.code == ErrorCode::NotFound => None,
            Err(error) => return refuse(error.message),
        };
        let (home, source, name, description) = (
            run.home.clone(),
            run.source,
            plugin.to_owned(),
            first.plugin_description.clone(),
        );
        let store = plugins.store().clone();
        let staged = tokio::task::spawn_blocking(move || {
            let target = match entry {
                None => Target::New,
                Some(entry) => {
                    let reference =
                        crate::plugins::plugin_ref(&entry).map_err(|err| err.message)?;
                    Target::Owned(store.read_root(&reference).map_err(|err| err.to_string())?)
                }
            };
            let staged =
                wrapper::stage_skills(&home, source, &name, &description, &inputs, target)?;
            Ok::<_, String>((staged, guard))
        })
        .await;
        let (staged, guard) = match staged {
            Ok(Ok(staged)) => staged,
            Ok(Err(message)) => return refuse(message),
            Err(error) => return refuse(format!("staging task failed: {error}")),
        };
        let any_staged = staged.results.iter().any(Result::is_ok);
        let ingested = if any_staged {
            let tree = run.staging.join(plugin).join("plugin");
            Some(
                self.ingest_wrapper(staged.tree, (plugin, &tree), staged.created, guard)
                    .await,
            )
        } else {
            None
        };
        group
            .iter()
            .zip(staged.results)
            .map(|(judged, staged)| match (staged, &ingested) {
                (Err(message), _) => failed(judged, message),
                (Ok(()), Some(Ok(entry))) => {
                    let mut result = result_for(judged, ImportOutcome::Imported);
                    result.fleet_ref = Some(entry.name.to_string());
                    result.message = Some(format!("Added to the plugin `{}`", entry.name));
                    result
                }
                (Ok(()), Some(Err(e))) => failed(judged, e.message.clone()),
                (Ok(()), None) => failed(judged, "nothing was staged"),
            })
            .collect()
    }

    /// Ingests a staged wrapper plugin into the catalog.
    async fn ingest_wrapper(
        &self,
        tree: PathBuf,
        expected: (&str, &Path),
        created: Option<wrapper::CreatedWrapper>,
        guard: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<PluginEntry, ServiceError> {
        let plugins = &self.deps.plugins;
        let added = plugins
            .add_locked(
                PluginSource::Path {
                    path: tree,
                    root: None,
                },
                Some(expected),
            )
            .await;
        let (entry, change) = match added {
            Ok(added) => added,
            Err(mut error) => {
                if let Some(created) = created
                    && plugins
                        .get(expected.0)
                        .await
                        .is_err_and(|err| err.code == ErrorCode::NotFound)
                {
                    let plugin = expected.0.to_owned();
                    let rollback = tokio::task::spawn_blocking(move || {
                        let _guard = guard;
                        created.rollback(&plugin)
                    })
                    .await
                    .unwrap_or_else(|_| Err(wrapper::occupied_message(expected.0)));
                    if let Err(reason) = rollback {
                        error.message.push_str("; ");
                        error.message.push_str(&reason);
                    }
                }
                return Err(error);
            }
        };
        drop(created);
        drop(guard);
        self.sessions
            .plugins_catalog_changed(change.affected_sessions)
            .await;
        Ok(entry)
    }
}

enum MigrationResult {
    Migrated(fleet_core::mcp_servers::McpServerEntry),
    AlreadyImported(fleet_core::mcp_servers::McpServerEntry),
    Skipped(String),
}

async fn migrate_mcp_atomic(
    deps: crate::kernel::Deps,
    scan: Arc<SourceScan>,
    staging: PathBuf,
    plugin: String,
    expected_root: String,
    source_item: String,
) -> Result<MigrationResult, ServiceError> {
    // Catalog mutations consistently take catalog -> server -> selection.
    // Holding all three through the batch prevents a plugin replacement,
    // competing MCP write or selection edit from invalidating the checks.
    let _catalog_guard = deps.plugins.lock_catalog().await;
    let first = match migration_intent(
        Arc::clone(&scan),
        staging.clone(),
        plugin.clone(),
        source_item.clone(),
    )
    .await
    {
        Ok(intent) => intent,
        Err(reason) => return Ok(MigrationResult::Skipped(reason)),
    };
    let name = match McpServerName::new(first.name.clone()) {
        Ok(name) => name,
        Err(error) => {
            return Ok(MigrationResult::Skipped(error.to_string()));
        }
    };
    let server_lock = deps.mcp_servers.lock_for_migration(&name);
    let _server_guard = server_lock.mutex.lock().await;
    let selection_lock = deps.plugins.selection_lock();
    let selection_guard = selection_lock.lock().await;

    // Re-parse after all locks are held. Staged wrappers are user-editable
    // and are deliberately not retained in the source-scan cache.
    let intent = match migration_intent(
        Arc::clone(&scan),
        staging.clone(),
        plugin.clone(),
        source_item.clone(),
    )
    .await
    {
        Ok(intent) => intent,
        Err(reason) => return Ok(MigrationResult::Skipped(reason)),
    };
    if intent.name != name.as_str() {
        return Ok(MigrationResult::Skipped(
            "The wrapper changed while it was being planned; rescan before migrating".into(),
        ));
    }

    if let Some(entry) = imported_mcp_server(&deps, &source_item).await? {
        return Ok(MigrationResult::AlreadyImported(entry));
    }

    let plugin_entry = match deps.plugins.get(&plugin).await {
        Ok(entry) => entry,
        Err(error) if error.code == ErrorCode::NotFound => {
            return Ok(MigrationResult::Skipped(format!(
                "The wrapper plugin `{plugin}` is no longer in the catalog"
            )));
        }
        Err(error) => return Err(error),
    };
    if plugin_entry.root != expected_root {
        return Ok(MigrationResult::Skipped(format!(
            "The wrapper plugin `{plugin}` changed since the plan; rescan before migrating"
        )));
    }
    let Ok(expected_path) = tokio::fs::canonicalize(staging.join(&plugin).join("plugin")).await
    else {
        return Ok(MigrationResult::Skipped(format!(
            "The staged wrapper for `{plugin}` is missing or unreadable"
        )));
    };
    let source_matches = match &plugin_entry.source {
        PluginSource::Path { path, .. } => tokio::fs::canonicalize(path)
            .await
            .is_ok_and(|path| path == expected_path),
        PluginSource::Git { .. } => false,
    };
    if !source_matches {
        return Ok(MigrationResult::Skipped(format!(
            "A plugin named `{plugin}` is not the exact staged importer-owned wrapper"
        )));
    }

    let config = match imported_mcp_config(&intent, &intent.name, &source_item, true) {
        Ok(config) => config,
        Err(reason) => return Ok(MigrationResult::Skipped(reason)),
    };
    let entry = match deps.mcp_servers.prepare_migration_entry(config).await {
        Ok(entry) => entry,
        Err(error) if error.code == ErrorCode::Conflict => {
            return Ok(MigrationResult::Skipped(format!(
                "A managed MCP server named `{name}` already exists and was not replaced"
            )));
        }
        Err(error) if error.code == ErrorCode::InvalidRequest => {
            return Ok(MigrationResult::Skipped(error.message));
        }
        Err(error) => return Err(error),
    };

    deps.plugins.check_removal(&plugin).await?;
    let rows = deps.store.read(fleet_store::plugins::selections).await?;
    let mut writes = Vec::with_capacity(rows.len() + 2);
    let mut affected_sessions = Vec::new();
    let mut affected_projects = Vec::new();
    for (scope, id, mut record) in rows {
        let enables_plugin = record.selection.is_enabled(&plugin);
        let disables_skill = record
            .selection
            .disabled_skills
            .iter()
            .any(|skill| skill.plugin == plugin);
        if !enables_plugin && !disables_skill && record.selection.consent(&plugin).is_none() {
            continue;
        }
        record
            .selection
            .extensions
            .retain(|approval| approval.id.as_str() != plugin);
        if enables_plugin {
            record
                .selection
                .enabled
                .retain(|enabled| enabled.as_str() != plugin);
            record
                .selection
                .mcp_servers
                .push(CompactString::from(name.as_str()));
        }
        record
            .selection
            .disabled_skills
            .retain(|skill| skill.plugin.as_str() != plugin);
        record.selection.normalize();
        if let Err(reason) = record.selection.validate() {
            return Ok(MigrationResult::Skipped(format!(
                "The selection cannot enable managed MCP server `{name}`: {reason}"
            )));
        }
        record.generation = record
            .generation
            .checked_add(1)
            .ok_or_else(|| ServiceError::conflict("plugin selection generation exhausted"))?;
        let uuid = uuid::Uuid::from_bytes(id);
        let scope = match scope.as_str() {
            "session" => {
                let session = fleet_core::SessionId::from_uuid(uuid);
                deps.plugins.selection_changing(session, &record.selection);
                affected_sessions.push(session);
                SelectionScope::Session(session)
            }
            "project" => {
                let project = ProjectId::from_uuid(uuid);
                affected_projects.push(project);
                SelectionScope::Project(project)
            }
            _ => continue,
        };
        writes.push(WriteCmd::UpdatePluginSelection {
            scope,
            record,
            required: true,
        });
    }
    writes.sort_by_key(|write| match write {
        WriteCmd::UpdatePluginSelection {
            scope: SelectionScope::Project(project),
            ..
        } => (0_u8, project.to_string()),
        WriteCmd::UpdatePluginSelection {
            scope: SelectionScope::Session(session),
            ..
        } => (1_u8, session.to_string()),
        _ => (2_u8, String::new()),
    });
    writes.insert(
        0,
        WriteCmd::PutMcpServer {
            entry: entry.clone(),
            expected_revision: None,
        },
    );
    writes.push(WriteCmd::DeletePlugin(plugin.clone()));

    // A SQL failure in any later write rolls back the server insert, all
    // selection generations and the plugin deletion as one savepoint.
    deps.store
        .write(WriteCmd::BatchOneRowEach(writes))
        .await
        .map_err(|error| match error {
            fleet_store::StoreError::SelectionMissing => ServiceError::conflict(
                "a project or session changed during the migration; nothing was changed, try again",
            ),
            other => ServiceError::from(other),
        })?;

    affected_sessions.sort_unstable();
    affected_sessions.dedup();
    affected_projects.sort_unstable();
    affected_projects.dedup();
    drop(selection_guard);

    // These effects only describe committed state. This task is detached from
    // the request future above, so cancellation cannot strand them.
    let entry = deps
        .mcp_servers
        .migration_committed(entry, &affected_sessions)
        .await;
    deps.plugins
        .mcp_migration_committed(&plugin_entry, &affected_projects)
        .await;
    Ok(MigrationResult::Migrated(entry))
}

async fn migration_intent(
    scan: Arc<SourceScan>,
    staging: PathBuf,
    plugin: String,
    expected_source_item: String,
) -> Result<McpIntent, String> {
    tokio::task::spawn_blocking(move || {
        let migration_id = format!("mcp_migration:{plugin}");
        let items = fleet_import::canopy::mcp_migrations(&scan, &staging);
        let Some(item) = items
            .into_iter()
            .find(|item| item.id.as_str() == migration_id)
        else {
            return Err(format!(
                "The migration item for `{plugin}` is no longer available"
            ));
        };
        let source_item = item
            .facts
            .iter()
            .find(|fact| fact.label == "Source item")
            .map(|fact| fact.value.as_str());
        if source_item != Some(expected_source_item.as_str()) {
            return Err(format!(
                "The wrapper `{plugin}` no longer matches its original MCP item"
            ));
        }
        if let Some(reason) = item.unavailable {
            return Err(reason);
        }
        match item.intent {
            Intent::McpMigration {
                plugin: found_plugin,
                server: Ok(intent),
            } if found_plugin == plugin => Ok(intent),
            Intent::McpMigration {
                plugin: found_plugin,
                server: Err(reason),
            } if found_plugin == plugin => Err(reason),
            _ => Err(format!(
                "The wrapper `{plugin}` is no longer a valid MCP migration"
            )),
        }
    })
    .await
    .map_err(|_| "MCP wrapper parser was interrupted".to_owned())?
}

async fn imported_mcp_server(
    deps: &crate::kernel::Deps,
    source_item: &str,
) -> Result<Option<fleet_core::mcp_servers::McpServerEntry>, ServiceError> {
    Ok(deps
        .mcp_servers
        .list()
        .await?
        .into_iter()
        .find(|entry| imported_source_matches(entry, source_item)))
}

fn imported_source_matches(
    entry: &fleet_core::mcp_servers::McpServerEntry,
    source_item: &str,
) -> bool {
    matches!(
        &entry.config.source,
        McpServerSource::Import { tool, item }
            if tool == "canopy" && item == source_item
    )
}

fn imported_mcp_config(
    intent: &McpIntent,
    name: &str,
    source_item: &str,
    preserve_refs: bool,
) -> Result<McpServerConfig, String> {
    let name = McpServerName::new(name.to_owned()).map_err(|error| error.to_string())?;
    let slot = |slot: &SecretSlot| match (preserve_refs, slot) {
        (false, _) | (true, SecretSlot::Unset) => Ok(SecretSlot::Unset),
        (true, SecretSlot::Ref(reference)) => Ok(SecretSlot::Ref(reference.clone())),
        (true, SecretSlot::Stored) => {
            Err("a wrapper references a fleet-stored value that cannot be migrated".to_owned())
        }
    };
    let transport = match &intent.spec {
        McpSpec::Stdio { command, args, env } => McpServerTransport::Stdio {
            command: command.clone(),
            args: args.clone(),
            env: env
                .iter()
                .map(|(key, value)| Ok((key.clone(), slot(value)?)))
                .collect::<Result<_, String>>()?,
        },
        McpSpec::Http { url, headers } => McpServerTransport::Http {
            url: url.clone(),
            headers: headers
                .iter()
                .map(|(name, value)| Ok((name.clone(), slot(value)?)))
                .collect::<Result<_, String>>()?,
        },
    };
    let auth = match &intent.auth {
        McpAuth::None => McpAuth::None,
        McpAuth::Bearer { secret } => McpAuth::Bearer {
            secret: slot(secret)?,
        },
        McpAuth::OAuth {
            scopes,
            client_id,
            client_secret,
            callback,
        } => McpAuth::OAuth {
            scopes: scopes.clone(),
            client_id: client_id.clone(),
            client_secret: slot(client_secret)?,
            callback: callback.clone(),
        },
    };
    Ok(McpServerConfig {
        name,
        description: (!intent.description.is_empty()).then(|| intent.description.clone()),
        transport,
        auth,
        source: McpServerSource::Import {
            tool: "canopy".into(),
            item: source_item.to_owned(),
        },
    })
}

fn added_message(entry: &PluginEntry) -> String {
    format!(
        "Added to the plugin catalog as `{}`; enable it per project or session",
        entry.name
    )
}

/// A key short enough for the ledger that is the same on every run for the
/// same root and item.
fn idempotency_key(root_key: &str, item: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(root_key.as_bytes());
    hasher.update([0]);
    hasher.update(item.as_bytes());
    let digest = hasher.finalize();
    format!("import:{}", data_encoding::HEXLOWER.encode(&digest[..12]))
}

/// The items among `judged` that are skills, grouped by wrapper plugin.
pub(super) fn skill_plugin(item: &SourceItem) -> Option<&str> {
    match &item.intent {
        Intent::Skill(s) => Some(s.plugin.as_str()),
        _ => None,
    }
}

#[cfg(windows)]
async fn filter_windows_worktrees_with(
    worktrees: &[WorktreeIntent],
    stats: &mut ImportWorktrees,
    notes: &mut Vec<ImportNote>,
    override_drive: Option<fn(u8) -> bool>,
) -> Vec<WorktreeIntent> {
    let paths: Vec<std::path::PathBuf> = worktrees.iter().map(|wt| wt.path.clone()).collect();
    let checks = tokio::task::spawn_blocking(move || {
        paths
            .into_iter()
            .map(|p| {
                crate::projects::resolve_local_checkout_with_config(&p, override_drive)
                    .map(|(c, _, _)| c)
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap_or_else(|_| {
        (0..worktrees.len())
            .map(|_| Err(std::io::Error::other("cannot inspect checkout path")))
            .collect()
    });
    let mut allowed = Vec::with_capacity(worktrees.len());
    for (wt, check) in worktrees.iter().zip(checks) {
        match check {
            Ok(canon) => allowed.push(WorktreeIntent {
                path: canon,
                label: wt.label.clone(),
            }),
            Err(e) => {
                stats.failed = stats.failed.saturating_add(1);
                if stats.failed == 1 {
                    let reason = fleet_import::windows_checkout_refusal(&e)
                        .map_or_else(|| format!("{}: {e}", wt.path.display()), str::to_owned);
                    notes.push(ImportNote::warning(format!(
                        "A worktree was not attached: {reason}"
                    )));
                }
            }
        }
    }
    allowed
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "Canopy import is not available on Windows yet"]
    async fn windows_worktree_attach_preflight_skips_disallowed_gitdir_and_commondir() {
        let tmp = tempfile::tempdir().unwrap();
        let unc = r"\\192.0.2.1\share\repo\.git";

        let bad_gitdir = tmp.path().join("bad_gitdir_wt");
        std::fs::create_dir_all(&bad_gitdir).unwrap();
        std::fs::write(bad_gitdir.join(".git"), format!("gitdir: {unc}\n")).unwrap();

        let bad_common = tmp.path().join("bad_common_wt");
        let bad_admin = tmp.path().join("bad_admin");
        std::fs::create_dir_all(&bad_common).unwrap();
        std::fs::create_dir_all(&bad_admin).unwrap();
        std::fs::write(bad_common.join(".git"), "gitdir: ../bad_admin\n").unwrap();
        std::fs::write(bad_admin.join("commondir"), format!("{unc}\n")).unwrap();

        let ok_repo = tmp.path().join("ok_repo");
        let ok_admin = ok_repo.join(".git").join("worktrees").join("wt1");
        let ok_wt = tmp.path().join("ok_wt");
        std::fs::create_dir_all(&ok_admin).unwrap();
        std::fs::create_dir_all(&ok_wt).unwrap();
        std::fs::write(
            ok_wt.join(".git"),
            "gitdir: ../ok_repo/.git/worktrees/wt1\n",
        )
        .unwrap();
        std::fs::write(ok_admin.join("commondir"), "../..\n").unwrap();
        std::fs::write(
            ok_repo.join(".git").join("config"),
            "[remote \"origin\"]\n\turl = https://example.invalid/o/r.git\n",
        )
        .unwrap();

        let input = vec![
            WorktreeIntent {
                path: bad_gitdir,
                label: None,
            },
            WorktreeIntent {
                path: bad_common,
                label: None,
            },
            WorktreeIntent {
                path: ok_wt.clone(),
                label: None,
            },
        ];
        let mut stats = ImportWorktrees {
            found: 3,
            ..ImportWorktrees::default()
        };
        let mut notes = Vec::new();
        let allowed = filter_windows_worktrees_with(&input, &mut stats, &mut notes, None).await;
        let expected_canon = std::fs::canonicalize(&ok_wt).unwrap();
        assert_eq!(allowed.len(), 1);
        assert_eq!(allowed[0].path, expected_canon);
        assert_eq!(stats.failed, 2);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].text.contains("non-removable local drive"));
        let (mut gs, mut gn, cfg) = (ImportWorktrees::default(), Vec::new(), tmp.path().join("c"));
        std::fs::create_dir_all(cfg.join(".git")).unwrap();
        std::fs::write(cfg.join(".git/config"), "[core]\nworktree = x\n").unwrap();
        let g = [
            WorktreeIntent {
                path: cfg,
                label: None,
            },
            WorktreeIntent {
                path: tmp.path().join("no_wt"),
                label: None,
            },
        ];
        let kept = filter_windows_worktrees_with(&g, &mut gs, &mut gn, None).await;
        assert!(
            kept.is_empty()
                && gs.failed == 2
                && gn[0].text.contains(fleet_import::WINDOWS_GIT_CONFIG_ERROR)
        );

        // Rejecting the drive skips the valid worktree as well.
        let mut stats2 = ImportWorktrees {
            found: 1,
            ..ImportWorktrees::default()
        };
        let mut notes2 = Vec::new();
        let rejected =
            filter_windows_worktrees_with(&allowed, &mut stats2, &mut notes2, Some(|_| false))
                .await;
        assert_eq!(rejected.len(), 0);
        assert_eq!(stats2.failed, 1);
        assert_eq!(notes2.len(), 1);
    }
}
