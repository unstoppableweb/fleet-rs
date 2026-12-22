//! The plugins & skills panel's state: the catalog, the selection being
//! edited (a session's or a project's default) and the toggles that edit it.
//! Pure Rust: no GPUI.
//!
//! The panel edits through *patches* (`PluginPatch`), one per click, which the
//! daemon applies to the stored selection; the GUI never sends a whole
//! selection, so two clients toggling different skills cannot overwrite each
//! other. A click also applies its patch to the local copy at once
//! (optimistic), and whatever the daemon answers (the reply, or a
//! `session_plugins` event) replaces the local copy as long as it is not older
//! than what we already know.

use compact_str::CompactString;
use fleet_core::plugins::{
    PluginEntry, PluginInventory, PluginPatch, PluginSelection, SessionPluginsInfo, SkillRef,
};
use fleet_core::{ProjectId, SessionId};

/// What the panel edits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginTarget {
    /// One session's selection (applies at its next turn).
    Session(SessionId),
    /// A project's default selection (what new sessions start with).
    Project(ProjectId),
}

/// What kind of thing a toggleable member is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberKind {
    /// A `skills/<name>/SKILL.md`.
    Skill,
    /// A `commands/*.md`.
    Command,
    /// An `agents/*.md`.
    Agent,
}

impl MemberKind {
    /// The lower-case word for the row.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Skill => "skill",
            Self::Command => "command",
            Self::Agent => "agent",
        }
    }
}

/// One toggleable member of a plugin, as a row shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberView<'a> {
    /// Name (what a `SkillRef` refers to).
    pub name: &'a str,
    /// One-line description; empty when the plugin gave none.
    pub description: &'a str,
    /// Skill, command or agent.
    pub kind: MemberKind,
    /// Whether the member is switched on (independent of its plugin).
    pub on: bool,
}

/// One catalog plugin with its state in the selection being edited.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginView<'a> {
    /// The catalog entry.
    pub entry: &'a PluginEntry,
    /// Whether the plugin is switched on.
    pub enabled: bool,
    /// Its toggleable members, skills first, each name once.
    pub members: Vec<MemberView<'a>>,
}

impl PluginView<'_> {
    /// Members that are on (and so active while the plugin is).
    #[must_use]
    pub fn members_on(&self) -> usize {
        self.members.iter().filter(|m| m.on).count()
    }
}

/// The skills, commands and agents of a plugin, each name once (toggling a
/// name switches off every member that carries it).
fn members<'a>(
    inventory: &'a PluginInventory,
    selection: &PluginSelection,
    plugin: &str,
) -> Vec<MemberView<'a>> {
    let mut out: Vec<MemberView<'a>> = Vec::new();
    for (kind, list) in [
        (MemberKind::Skill, &inventory.skills),
        (MemberKind::Command, &inventory.commands),
        (MemberKind::Agent, &inventory.agents),
    ] {
        for member in list {
            if out.iter().any(|m| m.name == member.name) {
                continue;
            }
            out.push(MemberView {
                name: &member.name,
                description: &member.description,
                kind,
                on: !selection.is_skill_disabled(plugin, &member.name),
            });
        }
    }
    out
}

/// The panel's data. Lives in `AppState`; one target at a time.
#[derive(Debug, Default)]
pub struct PluginsModel {
    target: Option<PluginTarget>,
    /// The catalog as last listed (`None` until the first answer).
    catalog: Option<Vec<PluginEntry>>,
    /// The open session's selection and whether its harness caught up.
    session: Option<SessionPluginsInfo>,
    /// The open project's default selection.
    project: Option<(ProjectId, PluginSelection)>,
    /// Whether the panel is on screen (what it edited stays known after it
    /// closes, so reopening it shows something at once).
    open: bool,
}

impl PluginsModel {
    /// Starts editing `target`. A selection left over from another target is
    /// dropped (it would show the wrong plugins until the daemon answers);
    /// the catalog stays, it is the same for everyone.
    pub fn begin(&mut self, target: PluginTarget) {
        if self.target != Some(target) {
            self.session = None;
            self.project = None;
        }
        self.target = Some(target);
        self.open = true;
    }

    /// The panel editing `target` closed (a panel for another target that
    /// opened meanwhile stays open).
    pub fn end(&mut self, target: PluginTarget) {
        if self.target == Some(target) {
            self.open = false;
        }
    }

    /// What is being edited.
    #[must_use]
    pub const fn target(&self) -> Option<PluginTarget> {
        self.target
    }

    /// What the panel on screen edits; `None` while no panel is open.
    #[must_use]
    pub const fn showing(&self) -> Option<PluginTarget> {
        if self.open { self.target } else { None }
    }

    /// Replaces the catalog.
    pub fn set_catalog(&mut self, catalog: Vec<PluginEntry>) {
        self.catalog = Some(catalog);
    }

    /// Takes an entry the daemon just stored (the answer to an add or an
    /// update made here), in name order, replacing one of the same name.
    /// Nothing happens before the catalog was first listed.
    pub fn upsert_entry(&mut self, entry: PluginEntry) {
        let Some(catalog) = &mut self.catalog else {
            return;
        };
        match catalog.binary_search_by(|e| e.name.cmp(&entry.name)) {
            Ok(ix) => catalog[ix] = entry,
            Err(ix) => catalog.insert(ix, entry),
        }
    }

    /// Drops the entry `name` (the daemon just removed it here).
    pub fn remove_entry(&mut self, name: &str) {
        if let Some(catalog) = &mut self.catalog {
            catalog.retain(|e| e.name != name);
        }
    }

    /// Whether the catalog has been listed.
    #[must_use]
    pub const fn catalog_loaded(&self) -> bool {
        self.catalog.is_some()
    }

    /// The catalog as last listed (`None` until the first answer), ordered by
    /// name as the daemon sends it.
    #[must_use]
    pub fn catalog(&self) -> Option<&[PluginEntry]> {
        self.catalog.as_deref()
    }

    /// Takes a session's selection from the daemon (a reply or an event).
    /// Ignored when it is for another session or older than what is known;
    /// returns whether it was taken.
    pub fn apply_session(&mut self, info: SessionPluginsInfo) -> bool {
        if self.target != Some(PluginTarget::Session(info.session)) {
            return false;
        }
        if self
            .session
            .as_ref()
            .is_some_and(|known| known.generation > info.generation)
        {
            return false;
        }
        self.session = Some(info);
        true
    }

    /// Takes a project's default selection from the daemon's reply.
    pub fn apply_project(&mut self, project: ProjectId, selection: PluginSelection) -> bool {
        if self.target != Some(PluginTarget::Project(project)) {
            return false;
        }
        self.project = Some((project, selection));
        true
    }

    /// The selection being edited, once the daemon has sent it.
    #[must_use]
    pub fn selection(&self) -> Option<&PluginSelection> {
        match self.target? {
            PluginTarget::Session(id) => self
                .session
                .as_ref()
                .filter(|i| i.session == id)
                .map(|i| &i.selection),
            PluginTarget::Project(id) => self
                .project
                .as_ref()
                .filter(|(p, _)| *p == id)
                .map(|(_, s)| s),
        }
    }

    /// A live harness is still running an older selection (a session only).
    #[must_use]
    pub fn pending(&self) -> bool {
        self.session_info().is_some_and(|i| i.pending)
    }

    /// The session's harness cannot load plugins at all. `false` until the
    /// daemon has answered, and for a project.
    #[must_use]
    pub fn unsupported(&self) -> bool {
        self.session_info().is_some_and(|i| !i.supported)
    }

    fn session_info(&self) -> Option<&SessionPluginsInfo> {
        match (self.target?, self.session.as_ref()) {
            (PluginTarget::Session(id), Some(info)) if info.session == id => Some(info),
            _ => None,
        }
    }

    /// Every catalog plugin with its state, or `None` until both the catalog
    /// and the selection are known.
    #[must_use]
    pub fn plugins(&self) -> Option<Vec<PluginView<'_>>> {
        let catalog = self.catalog.as_ref()?;
        let selection = self.selection()?;
        Some(
            catalog
                .iter()
                .map(|entry| PluginView {
                    entry,
                    enabled: selection.is_enabled(&entry.name),
                    members: members(&entry.inventory, selection, &entry.name),
                })
                .collect(),
        )
    }

    /// The patch that flips `plugin`: off if it is on, on if it is off.
    #[must_use]
    pub fn plugin_patch(&self, plugin: &str) -> Option<PluginPatch> {
        let selection = self.selection()?;
        let name = CompactString::from(plugin);
        Some(if selection.is_enabled(plugin) {
            PluginPatch {
                disable: vec![name],
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                enable: vec![name],
                ..PluginPatch::default()
            }
        })
    }

    /// The patch that flips managed MCP server `server` in the selection.
    #[must_use]
    pub fn mcp_patch(&self, server: &str) -> Option<PluginPatch> {
        let selection = self.selection()?;
        let name = CompactString::from(server);
        Some(if selection.mcp_servers.contains(&name) {
            PluginPatch {
                disable_mcp: vec![name],
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                enable_mcp: vec![name],
                ..PluginPatch::default()
            }
        })
    }

    /// The patch that flips one skill of a plugin.
    #[must_use]
    pub fn skill_patch(&self, plugin: &str, skill: &str) -> Option<PluginPatch> {
        let selection = self.selection()?;
        let skill_ref = SkillRef::new(plugin, skill);
        Some(if selection.is_skill_disabled(plugin, skill) {
            PluginPatch {
                enable_skills: vec![skill_ref],
                ..PluginPatch::default()
            }
        } else {
            PluginPatch {
                disable_skills: vec![skill_ref],
                ..PluginPatch::default()
            }
        })
    }

    /// Applies `patch` to the local copy of the selection (the optimistic
    /// half of a click). The generation and the pending flag stay as the
    /// daemon last said: only its answer moves them.
    pub fn apply_local(&mut self, patch: &PluginPatch) {
        let selection = match self.target {
            Some(PluginTarget::Session(id)) => self
                .session
                .as_mut()
                .filter(|i| i.session == id)
                .map(|i| &mut i.selection),
            Some(PluginTarget::Project(id)) => self
                .project
                .as_mut()
                .filter(|(p, _)| *p == id)
                .map(|(_, s)| s),
            None => None,
        };
        if let Some(selection) = selection {
            selection.apply(patch);
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::plugins::{PluginLayoutKind, PluginMcpServer, PluginMember, PluginSource};

    use super::*;

    fn member(name: &str) -> PluginMember {
        PluginMember {
            name: name.into(),
            description: format!("the {name} member"),
        }
    }

    fn entry(name: &str, skills: &[&str], commands: &[&str]) -> PluginEntry {
        PluginEntry {
            builtin: false,
            name: name.into(),
            version: None,
            description: None,
            source: PluginSource::Path {
                path: format!("/plugins/{name}").into(),
                root: None,
            },
            root: "ab".repeat(32),
            layouts: vec![PluginLayoutKind::Claude],
            agy_layout: false,
            inventory: PluginInventory {
                skills: skills.iter().map(|s| member(s)).collect(),
                commands: commands.iter().map(|s| member(s)).collect(),
                agents: Vec::new(),
                mcp_servers: vec![PluginMcpServer {
                    name: format!("{name}-mcp").into(),
                    transport: "stdio".into(),
                }],
                hooks: 0,
                extension: None,
            },
            warnings: Vec::new(),
            added_at: Timestamp(0),
        }
    }

    fn info(
        session: SessionId,
        enabled: &[&str],
        off: &[&str],
        generation: u64,
        pending: bool,
    ) -> SessionPluginsInfo {
        let mut selection = PluginSelection {
            extensions: Vec::new(),
            mcp_servers: Vec::new(),
            enabled: enabled.iter().map(|p| (*p).into()).collect(),
            disabled_skills: off
                .iter()
                .map(|s| s.parse().expect("plugin:skill"))
                .collect(),
        };
        selection.normalize();
        SessionPluginsInfo {
            session,
            project: None,
            selection,
            generation,
            pending,
            supported: true,
        }
    }

    fn open_session() -> (PluginsModel, SessionId) {
        let id = SessionId::new();
        let mut m = PluginsModel::default();
        m.begin(PluginTarget::Session(id));
        m.set_catalog(vec![
            entry("ud-perf", &["react-memory-patterns"], &["memory-audit"]),
            entry("ud-git", &["worktrees"], &[]),
        ]);
        (m, id)
    }

    #[test]
    fn the_answer_to_a_change_made_here_updates_the_catalog_in_place() {
        let mut m = PluginsModel::default();
        m.upsert_entry(entry("b", &[], &[]));
        assert!(m.catalog().is_none(), "nothing before the first listing");
        m.set_catalog(vec![entry("a", &[], &[]), entry("c", &[], &[])]);
        m.upsert_entry(entry("b", &["x"], &[]));
        m.upsert_entry(entry("c", &["y"], &[]));
        let names: Vec<&str> = m
            .catalog()
            .unwrap()
            .iter()
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(names, ["a", "b", "c"], "in name order, replaced in place");
        assert_eq!(m.catalog().unwrap()[2].inventory.skills[0].name, "y");
        m.remove_entry("b");
        let names: Vec<&str> = m
            .catalog()
            .unwrap()
            .iter()
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(names, ["a", "c"]);
    }

    #[test]
    fn the_panel_shows_its_target_only_while_it_is_open() {
        let (a, b) = (
            PluginTarget::Project(ProjectId::new()),
            PluginTarget::Session(SessionId::new()),
        );
        let mut m = PluginsModel::default();
        assert_eq!(m.showing(), None);
        m.begin(a);
        assert_eq!(m.showing(), Some(a));
        // The panel for `a` closing after one for `b` opened leaves `b` open.
        m.begin(b);
        m.end(a);
        assert_eq!(m.showing(), Some(b));
        m.end(b);
        assert_eq!(m.showing(), None);
        assert_eq!(m.target(), Some(b), "what it edited stays known");
    }

    #[test]
    fn nothing_is_shown_until_catalog_and_selection_are_known() {
        let id = SessionId::new();
        let mut m = PluginsModel::default();
        m.begin(PluginTarget::Session(id));
        assert!(m.plugins().is_none());
        m.set_catalog(vec![entry("a", &["x"], &[])]);
        assert!(m.plugins().is_none(), "the selection is still unknown");
        assert!(
            m.plugin_patch("a").is_none(),
            "no toggle without a selection"
        );
        assert!(m.apply_session(info(id, &["a"], &[], 0, false)));
        assert_eq!(m.plugins().map(|p| p.len()), Some(1));
    }

    #[test]
    fn rows_follow_the_selection_and_default_skills_to_on() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &["ud-perf"], &["ud-perf:memory-audit"], 2, true));
        let rows = m.plugins().expect("known");
        let perf = rows
            .iter()
            .find(|p| p.entry.name == "ud-perf")
            .expect("row");
        assert!(perf.enabled);
        let on: Vec<(&str, bool, MemberKind)> = perf
            .members
            .iter()
            .map(|x| (x.name, x.on, x.kind))
            .collect();
        assert_eq!(
            on,
            [
                ("react-memory-patterns", true, MemberKind::Skill),
                ("memory-audit", false, MemberKind::Command),
            ]
        );
        assert_eq!(perf.members_on(), 1);
        let git = rows.iter().find(|p| p.entry.name == "ud-git").expect("row");
        assert!(!git.enabled);
        assert!(git.members.iter().all(|x| x.on), "skills default on");
    }

    #[test]
    fn a_name_shared_by_a_skill_and_a_command_is_listed_once() {
        let id = SessionId::new();
        let mut m = PluginsModel::default();
        m.begin(PluginTarget::Session(id));
        m.set_catalog(vec![entry("p", &["same", "other"], &["same"])]);
        m.apply_session(info(id, &["p"], &[], 0, false));
        let rows = m.plugins().expect("known");
        let names: Vec<&str> = rows[0].members.iter().map(|x| x.name).collect();
        assert_eq!(names, ["same", "other"]);
        assert_eq!(rows[0].members[0].kind, MemberKind::Skill);
    }

    #[test]
    fn a_click_is_a_one_entry_patch_that_flips_the_current_state() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &["ud-perf"], &["ud-perf:memory-audit"], 1, false));
        assert_eq!(
            m.plugin_patch("ud-perf"),
            Some(PluginPatch {
                disable: vec!["ud-perf".into()],
                ..PluginPatch::default()
            })
        );
        assert_eq!(
            m.plugin_patch("ud-git"),
            Some(PluginPatch {
                enable: vec!["ud-git".into()],
                ..PluginPatch::default()
            })
        );
        assert_eq!(
            m.skill_patch("ud-perf", "memory-audit"),
            Some(PluginPatch {
                enable_skills: vec![SkillRef::new("ud-perf", "memory-audit")],
                ..PluginPatch::default()
            })
        );
        assert_eq!(
            m.skill_patch("ud-perf", "react-memory-patterns"),
            Some(PluginPatch {
                disable_skills: vec![SkillRef::new("ud-perf", "react-memory-patterns")],
                ..PluginPatch::default()
            })
        );
    }

    #[test]
    fn a_local_patch_updates_the_rows_but_not_the_daemon_facts() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &[], &[], 4, false));
        let patch = m.plugin_patch("ud-git").expect("selection known");
        m.apply_local(&patch);
        let rows = m.plugins().expect("known");
        assert!(
            rows.iter()
                .find(|p| p.entry.name == "ud-git")
                .expect("row")
                .enabled
        );
        // Generation and pending are the daemon's to move.
        assert!(!m.pending());
        let skill = m.skill_patch("ud-git", "worktrees").expect("known");
        m.apply_local(&skill);
        let rows = m.plugins().expect("known");
        assert!(!rows[1].members[0].on);
        // Flipping again restores it.
        let again = m.skill_patch("ud-git", "worktrees").expect("known");
        assert_eq!(again.enable_skills, [SkillRef::new("ud-git", "worktrees")]);
    }

    #[test]
    fn the_daemons_answer_replaces_the_optimistic_copy() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &[], &[], 1, false));
        m.apply_local(&m.plugin_patch("ud-git").expect("known"));
        // The daemon accepted the click and says the harness is behind.
        assert!(m.apply_session(info(id, &["ud-git"], &[], 2, true)));
        assert!(m.pending());
        assert_eq!(m.selection().map(|s| s.enabled.len()), Some(1));
        // The harness caught up at its next turn: same generation, no longer pending.
        assert!(m.apply_session(info(id, &["ud-git"], &[], 2, false)));
        assert!(!m.pending());
    }

    #[test]
    fn a_daemon_correction_wins_over_the_guess() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &[], &[], 1, false));
        m.apply_local(&m.plugin_patch("ud-git").expect("known"));
        // Someone else's change arrived first: our guess is not what is stored.
        assert!(m.apply_session(info(id, &["ud-perf"], &[], 2, true)));
        let rows = m.plugins().expect("known");
        assert!(
            !rows
                .iter()
                .find(|p| p.entry.name == "ud-git")
                .expect("row")
                .enabled
        );
        assert!(
            rows.iter()
                .find(|p| p.entry.name == "ud-perf")
                .expect("row")
                .enabled
        );
    }

    #[test]
    fn stale_and_foreign_infos_are_ignored() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &["ud-perf"], &[], 5, false));
        assert!(
            !m.apply_session(info(id, &[], &[], 4, true)),
            "older generation"
        );
        assert_eq!(m.selection().map(|s| s.enabled.len()), Some(1));
        assert!(
            !m.apply_session(info(SessionId::new(), &[], &[], 9, true)),
            "another session"
        );
        assert!(!m.pending());
    }

    #[test]
    fn switching_target_drops_the_old_selection_but_keeps_the_catalog() {
        let (mut m, id) = open_session();
        m.apply_session(info(id, &["ud-perf"], &[], 1, true));
        let project = ProjectId::new();
        m.begin(PluginTarget::Project(project));
        assert!(m.catalog_loaded());
        assert!(m.selection().is_none());
        assert!(!m.pending(), "a project has no harness to be behind");
        assert!(!m.apply_session(info(id, &["ud-perf"], &[], 2, true)));
        assert!(m.apply_project(project, PluginSelection::of(["ud-git"])));
        assert!(m.plugins().expect("known").iter().any(|p| p.enabled));
        // Beginning the same target again keeps what is known (a reopen).
        m.begin(PluginTarget::Project(project));
        assert!(m.selection().is_some());
    }

    #[test]
    fn a_harness_without_plugin_support_is_flagged() {
        let (mut m, id) = open_session();
        assert!(!m.unsupported(), "unknown until the daemon says");
        let mut i = info(id, &[], &[], 0, false);
        i.supported = false;
        m.apply_session(i);
        assert!(m.unsupported());
    }

    #[test]
    fn project_defaults_are_patched_the_same_way() {
        let project = ProjectId::new();
        let mut m = PluginsModel::default();
        m.begin(PluginTarget::Project(project));
        m.set_catalog(vec![entry("ud-git", &["worktrees"], &[])]);
        m.apply_project(project, PluginSelection::none());
        let patch = m.skill_patch("ud-git", "worktrees").expect("known");
        m.apply_local(&patch);
        let selection = m.selection().expect("known");
        assert!(selection.is_skill_disabled("ud-git", "worktrees"));
        // A reply for another project is not ours.
        assert!(!m.apply_project(ProjectId::new(), PluginSelection::none()));
    }

    #[test]
    fn a_managed_server_flips_with_a_one_entry_mcp_patch_and_shows_pending() {
        let (mut model, session) = open_session();
        model.set_catalog(vec![]);
        assert!(model.apply_session(info(session, &[], &[], 1, false)));
        let patch = model.mcp_patch("docs").unwrap();
        assert_eq!(patch.enable_mcp, ["docs"]);
        assert!(patch.enable.is_empty() && patch.disable_mcp.is_empty());
        model.apply_local(&patch);
        assert_eq!(model.selection().unwrap().mcp_servers, ["docs"]);
        assert_eq!(model.mcp_patch("docs").unwrap().disable_mcp, ["docs"]);
        assert!(
            !model.pending(),
            "only the daemon says the harness is behind"
        );
        let mut behind = info(session, &[], &[], 2, true);
        behind.selection.mcp_servers.push("docs".into());
        assert!(model.apply_session(behind));
        assert!(model.pending());
    }
}
