//! Demo mode's plugin catalog and selections: the daemon's role for the
//! plugins & skills panel, with the catalog of the `fleet-plugins` fixtures.
//!
//! A change to a live session's selection stays *pending* until the session's
//! next turn starts, as the real daemon does (settle at the turn boundary).

use std::collections::{BTreeMap, HashMap};

use compact_str::CompactString;
use fleet_core::plugins::{
    CatalogEffect, MAX_USAGE_SESSIONS, MarketplacePreview, PluginEntry, PluginInventory,
    PluginLayoutKind, PluginMcpServer, PluginMember, PluginPatch, PluginPreview, PluginSelection,
    PluginSource, PluginUpdate, PluginUsage, SessionPluginsInfo, SkippedPlugin,
};
use fleet_core::{ProjectId, SessionId, Timestamp};

use crate::model::{PluginDone, PluginRequest, PluginTarget, source_summary};

fn member(name: &str, description: &str) -> PluginMember {
    PluginMember {
        name: name.into(),
        description: description.to_owned(),
    }
}

fn mcp(name: &str) -> PluginMcpServer {
    PluginMcpServer {
        name: name.into(),
        transport: "stdio".into(),
    }
}

fn entry(
    name: &str,
    version: &str,
    description: &str,
    layout: PluginLayoutKind,
    inventory: PluginInventory,
) -> PluginEntry {
    PluginEntry {
        builtin: false,
        name: name.into(),
        version: Some(version.to_owned()),
        description: Some(description.to_owned()),
        source: PluginSource::Path {
            path: format!("/src/agent-plugins/plugins/{name}").into(),
            root: None,
        },
        root: format!("{:064x}", name.len() * 7919),
        layouts: vec![layout],
        agy_layout: false,
        inventory,
        warnings: Vec::new(),
        added_at: Timestamp(0),
    }
}

/// The demo catalog: three plugins shaped like the agent-plugins fixtures
/// (skills, commands and agents; a skill-only plugin; an MCP-only bundle).
#[must_use]
pub fn demo_plugin_catalog() -> Vec<PluginEntry> {
    vec![
        entry(
            "ud-canopy-data",
            "1.0.0",
            "Answer questions about a sample bookstore database",
            PluginLayoutKind::Source,
            PluginInventory {
                skills: vec![member(
                    "canopy-data",
                    "Answer bookstore-data questions with the right table and filters",
                )],
                ..PluginInventory::default()
            },
        ),
        entry(
            "ud-internal-mcps",
            "1.0.0",
            "Demo MCP server bundle",
            PluginLayoutKind::Source,
            PluginInventory {
                mcp_servers: vec![
                    mcp("demo-notes-mcp-staging"),
                    mcp("demo-notes-mcp-prod"),
                    mcp("demo-files-mcp-test"),
                ],
                ..PluginInventory::default()
            },
        ),
        entry(
            "ud-perf",
            "1.0.1",
            "Frontend performance audits for memory leaks and CPU thrashing",
            PluginLayoutKind::Source,
            PluginInventory {
                skills: vec![member(
                    "react-memory-patterns",
                    "Guidance on React memory leak anti-patterns",
                )],
                commands: vec![member("memory-audit", "Scan the frontend for leaks")],
                agents: vec![member(
                    "memory-auditor",
                    "Audit a codebase for memory leaks",
                )],
                ..PluginInventory::default()
            },
        ),
    ]
}

#[derive(Debug, Default, Clone)]
struct Stored {
    selection: PluginSelection,
    generation: u64,
    pending: bool,
}

/// The synthetic daemon's plugin state.
#[derive(Debug)]
pub(super) struct DemoPlugins {
    catalog: Vec<PluginEntry>,
    sessions: HashMap<SessionId, Stored>,
    projects: HashMap<ProjectId, PluginSelection>,
}

impl DemoPlugins {
    pub(super) fn new() -> Self {
        Self {
            catalog: demo_plugin_catalog(),
            sessions: HashMap::new(),
            projects: HashMap::new(),
        }
    }

    pub(super) fn catalog(&self) -> Vec<PluginEntry> {
        self.catalog.clone()
    }

    pub(super) fn session(&self, id: SessionId) -> SessionPluginsInfo {
        let stored = self.sessions.get(&id).cloned().unwrap_or_default();
        SessionPluginsInfo {
            session: id,
            project: None,
            selection: stored.selection,
            generation: stored.generation,
            pending: stored.pending,
            supported: true,
        }
    }

    /// Applies a patch; a live session's harness is behind until its next turn.
    pub(super) fn update_session(
        &mut self,
        id: SessionId,
        patch: &PluginPatch,
        live: bool,
    ) -> SessionPluginsInfo {
        let stored = self.sessions.entry(id).or_default();
        let before = stored.selection.clone();
        stored.selection.apply(patch);
        if stored.selection != before {
            stored.generation += 1;
            stored.pending = live;
        }
        self.session(id)
    }

    /// A turn started: the pending selection was applied right before it.
    pub(super) fn turn_started(&mut self, id: SessionId) -> Option<SessionPluginsInfo> {
        let stored = self.sessions.get_mut(&id)?;
        if !std::mem::take(&mut stored.pending) {
            return None;
        }
        Some(self.session(id))
    }

    pub(super) fn project(&self, id: ProjectId) -> PluginSelection {
        self.projects.get(&id).cloned().unwrap_or_default()
    }

    pub(super) fn update_project(&mut self, id: ProjectId, patch: &PluginPatch) -> PluginSelection {
        let selection = self.projects.entry(id).or_default();
        selection.apply(patch);
        selection.clone()
    }

    /// Where each plugin is selected (only plugins something selects).
    pub(super) fn usage(&self, is_live: impl Fn(SessionId) -> bool) -> Vec<PluginUsage> {
        let blank = |plugin: &CompactString| PluginUsage {
            plugin: plugin.clone(),
            projects: Vec::new(),
            sessions: Vec::new(),
            sessions_total: 0,
            sessions_live: 0,
        };
        let mut by_plugin: BTreeMap<&str, PluginUsage> = BTreeMap::new();
        for (project, selection) in &self.projects {
            for plugin in &selection.enabled {
                by_plugin
                    .entry(plugin.as_str())
                    .or_insert_with(|| blank(plugin))
                    .projects
                    .push(*project);
            }
        }
        for (session, stored) in &self.sessions {
            for plugin in &stored.selection.enabled {
                let usage = by_plugin
                    .entry(plugin.as_str())
                    .or_insert_with(|| blank(plugin));
                usage.sessions.push(*session);
                usage.sessions_total += 1;
                usage.sessions_live += u32::from(is_live(*session));
            }
        }
        by_plugin
            .into_values()
            .map(|mut usage| {
                usage.projects.sort_unstable();
                usage.sessions.sort_unstable_by(|a, b| b.cmp(a));
                usage.sessions.truncate(MAX_USAGE_SESSIONS);
                usage
            })
            .collect()
    }

    #[cfg(test)]
    fn run(&mut self, request: PluginRequest) -> Result<PluginDone, String> {
        self.run_with_liveness(request, |_| false)
    }

    /// Runs a manager operation the way the daemon would, minus the disk:
    /// folders and repositories are not read, so a plugin is named after its
    /// source's last component and gets a small inventory.
    pub(super) fn run_with_liveness(
        &mut self,
        request: PluginRequest,
        is_live: impl Fn(SessionId) -> bool,
    ) -> Result<PluginDone, String> {
        match request {
            PluginRequest::Enable(offer) => {
                let patch = PluginPatch {
                    enable: offer.names.clone(),
                    ..PluginPatch::default()
                };
                match offer.target {
                    PluginTarget::Project(id) => {
                        self.update_project(id, &patch);
                    }
                    PluginTarget::Session(id) => {
                        self.update_session(id, &patch, is_live(id));
                    }
                }
                Ok(PluginDone::Enabled(offer))
            }
            PluginRequest::Add { source } => {
                let entry = Self::read(&source)?;
                self.put(entry.clone());
                Ok(PluginDone::Added(entry))
            }
            PluginRequest::Preview { source } => {
                Self::read(&source)?;
                Ok(PluginDone::Previewed(self.preview(&source)))
            }
            PluginRequest::AddMarketplace { source, only } => {
                let preview = self.preview(&source);
                let missing: Vec<&str> = only
                    .iter()
                    .filter(|n| preview.plugins.iter().all(|p| p.name != **n))
                    .map(CompactString::as_str)
                    .collect();
                if !missing.is_empty() {
                    return Err(format!(
                        "the marketplace has no plugin called {}",
                        missing.join(", ")
                    ));
                }
                let mut added = Vec::new();
                for plugin in preview
                    .plugins
                    .into_iter()
                    .filter(|p| only.is_empty() || only.contains(&p.name))
                {
                    let entry = entry_from_preview(plugin);
                    self.put(entry.clone());
                    added.push(entry);
                }
                Ok(PluginDone::MarketplaceAdded(added))
            }
            PluginRequest::Update { name } => {
                let entry = self
                    .catalog
                    .iter()
                    .find(|p| p.name == name)
                    .cloned()
                    .ok_or_else(|| format!("plugin `{name}` is not in the catalog"))?;
                Ok(PluginDone::Updated(PluginUpdate {
                    plugin: entry,
                    changed: false,
                }))
            }
            PluginRequest::Remove { name, .. } => {
                let before = self.catalog.len();
                self.catalog.retain(|p| p.name != name);
                if self.catalog.len() == before {
                    return Err(format!("plugin `{name}` is not in the catalog"));
                }
                for selection in self.projects.values_mut() {
                    selection.enabled.retain(|p| *p != name);
                    selection.disabled_skills.retain(|s| s.plugin != name);
                }
                for stored in self.sessions.values_mut() {
                    stored.selection.enabled.retain(|p| *p != name);
                    stored
                        .selection
                        .disabled_skills
                        .retain(|s| s.plugin != name);
                    stored.generation += 1;
                }
                Ok(PluginDone::Removed(name))
            }
        }
    }

    fn put(&mut self, entry: PluginEntry) {
        if let Some(slot) = self.catalog.iter_mut().find(|p| p.name == entry.name) {
            *slot = entry;
            return;
        }
        self.catalog.push(entry);
        self.catalog.sort_by(|a, b| a.name.cmp(&b.name));
    }

    /// "Reads" a source: a folder whose name says it is missing fails, as a
    /// folder that does not exist does.
    fn read(source: &PluginSource) -> Result<PluginEntry, String> {
        let text = source_summary(source);
        let name = last_component(&text);
        if name.is_empty() || name == "missing" {
            return Err(match source {
                PluginSource::Path { path, .. } => {
                    format!("{}: No such file or directory (os error 2)", path.display())
                }
                PluginSource::Git { .. } => format!(
                    "cloning {text}: repository not found. Check the URL and that you can reach it."
                ),
            });
        }
        let mut found = entry(
            &name,
            "0.1.0",
            &format!("Added from {text}"),
            PluginLayoutKind::Claude,
            PluginInventory {
                skills: vec![member(&format!("{name}-guide"), "How to use it")],
                commands: vec![member(&format!("{name}-run"), "Run it")],
                ..PluginInventory::default()
            },
        );
        found.source = source.clone();
        Ok(found)
    }

    /// The demo marketplace: five plugins, one of them in the catalog
    /// already, and a directory that is not a plugin.
    fn preview(&self, source: &PluginSource) -> MarketplacePreview {
        let sub = |name: &str| match source {
            PluginSource::Path { path, .. } => PluginSource::Path {
                path: path.join("plugins").join(name),
                root: None,
            },
            PluginSource::Git { url, rev, subdir } => PluginSource::Git {
                url: url.clone(),
                rev: rev.clone(),
                subdir: Some(match subdir {
                    Some(base) => format!("{base}/plugins/{name}"),
                    None => format!("plugins/{name}"),
                }),
            },
        };
        let plugin = |name: &str, description: &str, inventory: PluginInventory| {
            let existing = self.catalog.iter().find(|p| p.name == name);
            PluginPreview {
                name: name.into(),
                version: Some("1.0.0".to_owned()),
                description: Some(description.to_owned()),
                source: sub(name),
                layouts: vec![PluginLayoutKind::Source],
                agy_layout: false,
                effect: match existing {
                    None => CatalogEffect::New,
                    Some(e) if e.inventory == inventory => CatalogEffect::Unchanged,
                    Some(_) => CatalogEffect::Replaces,
                },
                inventory,
                warnings: Vec::new(),
            }
        };
        let perf = demo_plugin_catalog()
            .into_iter()
            .find(|p| p.name == "ud-perf")
            .map(|p| p.inventory)
            .unwrap_or_default();
        MarketplacePreview {
            plugins: vec![
                plugin(
                    "ud-api-design",
                    "Review REST and GraphQL designs against house conventions",
                    PluginInventory {
                        skills: vec![member("api-review", "Check an API design")],
                        agents: vec![member("api-reviewer", "Review a design end to end")],
                        ..PluginInventory::default()
                    },
                ),
                plugin(
                    "ud-docs-sync",
                    "Keep the docs in step with the code",
                    PluginInventory {
                        skills: vec![
                            member("docs-drift", "Find stale docs"),
                            member("docs-update", "Rewrite what drifted"),
                        ],
                        commands: vec![member("sync-docs", "Update the docs now")],
                        ..PluginInventory::default()
                    },
                ),
                plugin("ud-perf", "Frontend performance audits", perf),
                plugin(
                    "staging-mcps",
                    "Staging MCP server bundle",
                    PluginInventory {
                        mcp_servers: vec![mcp("staging-admin"), mcp("staging-gcp")],
                        ..PluginInventory::default()
                    },
                ),
            ],
            skipped: vec![SkippedPlugin {
                path: "plugins/wip".to_owned(),
                reason: "plugins/wip is not a plugin: expected `.claude-plugin/plugin.json`, \
                         `.codex-plugin/plugin.json` or `plugin.yaml`"
                    .to_owned(),
            }],
            truncated: false,
        }
    }
}

fn entry_from_preview(p: PluginPreview) -> PluginEntry {
    PluginEntry {
        builtin: false,
        name: p.name.clone(),
        version: p.version,
        description: p.description,
        source: p.source,
        root: format!("{:064x}", p.name.len() * 104_729),
        layouts: p.layouts,
        agy_layout: p.agy_layout,
        inventory: p.inventory,
        warnings: p.warnings,
        added_at: Timestamp(0),
    }
}

/// The last non-empty component of a path or URL, lower-cased and reduced to
/// what a plugin name may hold.
fn last_component(text: &str) -> String {
    let base = text
        .split(['#', '@'])
        .next()
        .unwrap_or(text)
        .trim_end_matches('/')
        .rsplit(['/', ':'])
        .next()
        .unwrap_or("")
        .trim_end_matches(".git");
    base.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>()
        .trim_matches('-')
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_live_sessions_change_is_pending_until_its_next_turn() {
        let mut demo = DemoPlugins::new();
        let id = SessionId::new();
        let patch = PluginPatch {
            enable: vec!["ud-perf".into()],
            ..PluginPatch::default()
        };
        let info = demo.update_session(id, &patch, true);
        assert!(info.pending && info.generation == 1);
        // A change that changes nothing does not move the generation.
        assert_eq!(demo.update_session(id, &patch, true).generation, 1);
        let applied = demo.turn_started(id).expect("was pending");
        assert!(!applied.pending && applied.generation == 1);
        assert!(demo.turn_started(id).is_none());
        // A parked session has nothing to wait for.
        let parked = demo.update_session(
            id,
            &PluginPatch {
                disable: vec!["ud-perf".into()],
                ..PluginPatch::default()
            },
            false,
        );
        assert!(!parked.pending);
    }

    fn folder(path: &str) -> PluginSource {
        PluginSource::Path {
            path: path.into(),
            root: None,
        }
    }

    #[test]
    fn adding_names_the_plugin_after_its_source_and_a_missing_folder_fails_like_the_daemon() {
        let mut demo = DemoPlugins::new();
        let Ok(PluginDone::Added(entry)) = demo.run(PluginRequest::Add {
            source: folder("/code/Agent Tools"),
        }) else {
            panic!("a folder is added");
        };
        assert_eq!(entry.name, "agent-tools");
        assert!(demo.catalog().iter().any(|p| p.name == "agent-tools"));
        let err = demo
            .run(PluginRequest::Add {
                source: folder("/code/missing"),
            })
            .unwrap_err();
        assert!(err.contains("No such file or directory"), "{err}");
        let git = demo
            .run(PluginRequest::Add {
                source: PluginSource::Git {
                    url: "https://example.com/team/missing".into(),
                    rev: None,
                    subdir: None,
                },
            })
            .unwrap_err();
        assert!(git.contains("repository not found"), "{git}");
    }

    #[test]
    fn a_preview_stores_nothing_and_the_add_takes_only_what_was_chosen() {
        let mut demo = DemoPlugins::new();
        let before = demo.catalog().len();
        let source = folder("/code/market");
        let Ok(PluginDone::Previewed(preview)) = demo.run(PluginRequest::Preview {
            source: source.clone(),
        }) else {
            panic!("a preview answers with the plugins");
        };
        assert_eq!(demo.catalog().len(), before, "a preview adds nothing");
        let effect = |name: &str| {
            preview
                .plugins
                .iter()
                .find(|p| p.name == name)
                .map(|p| p.effect)
        };
        assert_eq!(effect("ud-api-design"), Some(CatalogEffect::New));
        assert_eq!(effect("ud-perf"), Some(CatalogEffect::Unchanged));
        assert_eq!(preview.skipped.len(), 1);

        let Ok(PluginDone::MarketplaceAdded(added)) = demo.run(PluginRequest::AddMarketplace {
            source: source.clone(),
            only: vec!["ud-api-design".into()],
        }) else {
            panic!("the chosen plugin is added");
        };
        assert_eq!(added.len(), 1);
        assert_eq!(demo.catalog().len(), before + 1);
        let err = demo
            .run(PluginRequest::AddMarketplace {
                source,
                only: vec!["nope".into()],
            })
            .unwrap_err();
        assert!(err.contains("nope"), "{err}");
        assert_eq!(demo.catalog().len(), before + 1, "nothing was added");
    }

    #[test]
    fn removing_scrubs_selections_and_usage_counts_who_has_a_plugin_on() {
        let mut demo = DemoPlugins::new();
        let (project, live, ended) = (ProjectId::new(), SessionId::new(), SessionId::new());
        let on = PluginPatch {
            enable: vec!["ud-perf".into()],
            ..PluginPatch::default()
        };
        demo.update_project(project, &on);
        demo.update_session(live, &on, true);
        demo.update_session(ended, &on, false);
        let usage = demo.usage(|s| s == live);
        let perf = usage.iter().find(|u| u.plugin == "ud-perf").expect("used");
        assert_eq!(perf.projects, [project]);
        assert_eq!((perf.sessions_total, perf.sessions_live), (2, 1));
        assert!(
            usage.iter().all(|u| u.plugin == "ud-perf"),
            "only used ones"
        );

        let Ok(PluginDone::Removed(name)) = demo.run(PluginRequest::Remove {
            name: "ud-perf".into(),
            delete_lists: false,
        }) else {
            panic!("it was in the catalog");
        };
        assert_eq!(name, "ud-perf");
        assert_eq!(demo.usage(|_| true).len(), 0);
        assert!(!demo.project(project).is_enabled("ud-perf"));
        assert!(
            demo.run(PluginRequest::Remove {
                name: "ud-perf".into(),
                delete_lists: false,
            })
            .is_err(),
            "a second removal finds nothing"
        );
    }

    #[test]
    fn an_update_of_a_known_plugin_changes_nothing_and_an_unknown_one_is_refused() {
        let mut demo = DemoPlugins::new();
        let Ok(PluginDone::Updated(update)) = demo.run(PluginRequest::Update {
            name: "ud-perf".into(),
        }) else {
            panic!("a catalog plugin updates");
        };
        assert!(!update.changed);
        assert!(
            demo.run(PluginRequest::Update { name: "x".into() })
                .is_err()
        );
    }

    #[test]
    fn the_demo_catalog_has_members_to_toggle() {
        let catalog = demo_plugin_catalog();
        assert_eq!(catalog.len(), 3);
        assert!(
            catalog
                .iter()
                .any(|p| p.inventory.has_member("memory-audit"))
        );
        assert!(catalog.iter().any(|p| !p.inventory.mcp_servers.is_empty()));
    }

    #[test]
    fn enabling_from_the_manager_updates_the_target_and_preserves_live_session_pending() {
        let mut demo = DemoPlugins::new();
        let project = ProjectId::new();
        let session = SessionId::new();
        for target in [
            PluginTarget::Project(project),
            PluginTarget::Session(session),
        ] {
            let offer = crate::model::EnableOffer {
                target,
                names: vec!["ud-perf".into()],
            };
            assert_eq!(
                demo.run_with_liveness(PluginRequest::Enable(offer.clone()), |s| s == session),
                Ok(PluginDone::Enabled(offer))
            );
        }
        assert!(demo.project(project).is_enabled("ud-perf"));
        let info = demo.session(session);
        assert!(info.selection.is_enabled("ud-perf"));
        assert!(
            info.pending,
            "a live session still applies its plugins at the next turn"
        );
        assert_eq!(demo.usage(|s| s == session)[0].projects, [project]);
    }
}
