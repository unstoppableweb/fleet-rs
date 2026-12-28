//! The skills and commands a session offers: what the composer's `/` menu
//! (and `$` on Codex) lists.
//!
//! A harness reports a [`CommandReport`] whenever it learns its list: Claude
//! Code's `initialize` answer and `commands_changed`, Codex's `skills/list`,
//! an ACP agent's `available_commands_update`. The daemon turns the report
//! into a session's [`SessionCommands`] by laying the session's plugin
//! selection over it (a skill switched off is gone and a plugin switched on is
//! there before the harness has applied either), stamps it with a revision and
//! pushes it to the clients that asked for it.
//!
//! The list is small and bounded on purpose ([`MAX_COMMANDS`]): it is built
//! once per change, cloned to a few subscribers, and searched on every
//! keystroke by the GUI.

use std::cmp::Ordering;
use std::collections::{BTreeSet, HashSet};

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::plugins::{PluginEntry, PluginSelection, generated_skill_name};
use crate::{ProjectId, SessionId};

/// Most entries one set carries; the rest are dropped (alphabetically last
/// first) and the set says so ([`CommandReport::truncated`]).
pub const MAX_COMMANDS: usize = 256;

/// Longest command name kept, in bytes. A longer name cannot be typed after
/// the trigger in practice and is a harness bug, so the entry is skipped.
pub const MAX_NAME_BYTES: usize = 96;

/// Longest description kept, in characters (the rest is cut with an ellipsis).
pub const MAX_DESCRIPTION_CHARS: usize = 160;

/// Longest argument hint kept, in characters.
pub const MAX_HINT_CHARS: usize = 64;

/// How a harness spells an invocation, and so which characters open the menu
/// and which one it inserts.
///
/// The syntax belongs to the set (not to the GUI) so no client branches on a
/// harness name: whatever the harness is, the menu does what its set says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandSyntax {
    /// `$name`: `/` and `$` both open the menu and `$name ` is inserted
    /// whichever was typed (Codex skills).
    Dollar,
    /// `/name`: only `/` opens the menu and `/name ` is inserted (Claude
    /// Code, ACP agents). Also what a syntax newer than this build reads as.
    #[default]
    #[serde(other)]
    Slash,
}

impl CommandSyntax {
    /// The character inserted before the name.
    #[must_use]
    pub const fn sigil(self) -> char {
        match self {
            Self::Slash => '/',
            Self::Dollar => '$',
        }
    }

    /// Whether typing `c` opens the menu.
    #[must_use]
    pub const fn opens_on(self, c: char) -> bool {
        c == '/' || (c == '$' && matches!(self, Self::Dollar))
    }
}

/// What an entry is, for its icon.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandKind {
    /// A skill.
    Skill,
    /// A command (a prompt template, a built-in, an MCP prompt). Also what a
    /// kind newer than this build reads as.
    #[default]
    #[serde(other)]
    Command,
}

/// One skill or command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInfo {
    /// What follows the trigger: `review`, or `plugin:skill` for a plugin's
    /// member. Never empty, never contains whitespace.
    pub name: CompactString,
    /// One line of description (at most [`MAX_DESCRIPTION_CHARS`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// What arguments it takes, as the harness spells them (`<file>`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub argument_hint: String,
    /// Skill or command.
    #[serde(default)]
    pub kind: CommandKind,
}

impl CommandInfo {
    /// An entry with no description.
    #[must_use]
    pub fn new(name: impl Into<CompactString>, kind: CommandKind) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            argument_hint: String::new(),
            kind,
        }
    }

    /// Sets the description.
    #[must_use]
    pub fn described(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the argument hint.
    #[must_use]
    pub fn hinted(mut self, hint: impl Into<String>) -> Self {
        self.argument_hint = hint.into();
        self
    }

    /// The plugin namespace (`plugin` of `plugin:member`), if the name has
    /// one. A namespace that names no catalog plugin is just part of the name.
    #[must_use]
    pub fn namespace(&self) -> Option<&str> {
        self.name
            .split_once(':')
            .map(|(namespace, _)| namespace)
            .filter(|n| !n.is_empty())
    }

    /// The part after the namespace (the whole name without one).
    #[must_use]
    pub fn member(&self) -> &str {
        self.name
            .split_once(':')
            .map_or(self.name.as_str(), |(_, member)| member)
    }

    /// Whether the name can be typed after a trigger and is meant to be:
    /// non-empty, short, free of whitespace and control characters, and not
    /// internal (Claude Code lists plumbing such as `__remote-workflow`; a
    /// leading `__` marks it).
    fn is_typeable(&self) -> bool {
        !self.name.is_empty()
            && self.name.len() <= MAX_NAME_BYTES
            && !self.name.starts_with("__")
            && !self
                .name
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
    }

    /// Cuts the free text to its bounds and folds it to one line.
    fn bounded(mut self) -> Self {
        self.description = one_line(&self.description, MAX_DESCRIPTION_CHARS);
        crate::session_credential::redact(&mut self.description);
        // Too short for a session credential: a cut removes it.
        self.argument_hint = one_line(&self.argument_hint, MAX_HINT_CHARS);
        self
    }
}

/// `text` on one line (runs of whitespace folded to one space, control
/// characters dropped), at most `max` characters, ending in `…` when cut.
/// Stops reading once the cut is certain, so a multi-kilobyte skill
/// description costs a `max`-sized allocation, not its own length.
pub(crate) fn one_line(text: &str, max: usize) -> String {
    let mut out = String::new();
    let mut count = 0;
    let mut gap = false;
    for c in text.chars() {
        if c.is_whitespace() {
            gap = true;
            continue;
        }
        if c.is_control() {
            continue;
        }
        if gap && count > 0 {
            out.push(' ');
            count += 1;
            if count > max {
                break;
            }
        }
        gap = false;
        out.push(c);
        count += 1;
        if count > max {
            break;
        }
    }
    if count > max {
        // `out` holds max + 1 characters: keep max - 1 and the ellipsis.
        let keep = out
            .char_indices()
            .nth(max.saturating_sub(1))
            .map_or(out.len(), |(i, _)| i);
        out.truncate(crate::session_credential::cut_end(&out, keep));
        out.push('…');
    }
    out
}

/// Alphabetical, case-insensitive; ties by the exact spelling.
fn by_name(a: &CommandInfo, b: &CommandInfo) -> Ordering {
    let (x, y) = (a.name.as_str(), b.name.as_str());
    x.chars()
        .flat_map(char::to_lowercase)
        .cmp(y.chars().flat_map(char::to_lowercase))
        .then_with(|| x.cmp(y))
}

/// What a harness knows of its commands, normalized: sorted by name,
/// de-duplicated (the first of a name wins), bounded.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandReport {
    /// How the harness spells an invocation.
    pub syntax: CommandSyntax,
    /// The entries, sorted case-insensitively by name.
    pub commands: Vec<CommandInfo>,
    /// More than [`MAX_COMMANDS`] were reported; the alphabetically last were
    /// dropped.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

impl CommandReport {
    /// Normalizes `commands` into a report: entries that cannot be typed are
    /// skipped, free text is bounded, names are de-duplicated (first wins),
    /// sorted, and cut to [`MAX_COMMANDS`].
    #[must_use]
    pub fn new(syntax: CommandSyntax, commands: impl IntoIterator<Item = CommandInfo>) -> Self {
        let mut seen: HashSet<CompactString> = HashSet::new();
        let mut kept: Vec<CommandInfo> = commands
            .into_iter()
            .filter(CommandInfo::is_typeable)
            .filter(|c| seen.insert(c.name.clone()))
            .map(CommandInfo::bounded)
            .collect();
        kept.sort_by(by_name);
        let truncated = kept.len() > MAX_COMMANDS;
        kept.truncate(MAX_COMMANDS);
        Self {
            syntax,
            commands: kept,
            truncated,
        }
    }

    /// This report as a session sees it through its plugin selection.
    ///
    /// Only plugins in `catalog` are touched (a plugin the user installed into
    /// the harness by other means is not ours to hide):
    ///
    /// * an entry `plugin:member` of a catalog plugin that is off, or whose
    ///   member is switched off, is removed;
    /// * a skill or command of an enabled catalog plugin that the report does
    ///   not list is added under the name `plugin:member` (what Claude Code and
    ///   Codex call it). Dollar menus use the projected skill name and kind.
    ///
    /// Agents of a plugin are not invocable from the menu and never appear.
    ///
    /// A namespace is the only evidence of ownership, so a command the user
    /// wrote themselves that is named `<catalog plugin>:<x>` is treated as that
    /// plugin's and hidden while the plugin is off (Claude Code does namespace
    /// a user's commands by their directory, so this needs a directory named
    /// like a catalog plugin). Asking the harness which plugin a command came
    /// from is not in either protocol.
    #[must_use]
    pub fn through_plugins(&self, selection: &PluginSelection, catalog: &[PluginEntry]) -> Self {
        let owned = |namespace: &str| catalog.iter().any(|p| p.name == namespace);
        let mut stale = HashSet::new();
        let mut additions = Vec::new();
        for plugin in catalog.iter().filter(|p| selection.is_enabled(&p.name)) {
            let mut add = |name: &str, kind, description: &str| {
                let name = format!("{}:{name}", plugin.name);
                additions.push(CommandInfo::new(name, kind).described(description));
            };
            let project =
                self.syntax == CommandSyntax::Dollar && !plugin.inventory.commands.is_empty();
            let mut used = BTreeSet::new();
            for skill in &plugin.inventory.skills {
                if disabled(selection, &plugin.name, &skill.name) {
                    #[cfg(windows)]
                    if project && crate::slug::is_windows_reserved_name(&skill.name) {
                        used.insert(skill.name.to_string());
                    }
                    continue;
                }
                if project {
                    used.insert(skill.name.to_string());
                }
                add(&skill.name, CommandKind::Skill, &skill.description);
            }
            if !project {
                for command in &plugin.inventory.commands {
                    if !disabled(selection, &plugin.name, &command.name) {
                        add(&command.name, CommandKind::Command, &command.description);
                    }
                }
                continue;
            }
            let mut unfiltered = (!self.commands.is_empty()
                && selection.disabled_of(&plugin.name).next().is_some())
            .then(|| {
                plugin
                    .inventory
                    .skills
                    .iter()
                    .map(|skill| skill.name.to_string())
                    .collect()
            });
            let mut commands: Vec<_> = plugin.inventory.commands.iter().collect();
            commands.sort_by(|left, right| left.name.cmp(&right.name));
            commands.dedup_by(|left, right| left.name == right.name);
            for command in commands {
                let current = if disabled(selection, &plugin.name, &command.name) {
                    #[cfg(windows)]
                    {
                        let mut probe = used.clone();
                        let reserved = generated_skill_name(&command.name, &mut probe);
                        if crate::slug::is_windows_reserved_name(&reserved) {
                            used.insert(reserved);
                        }
                    }
                    None
                } else {
                    Some(generated_skill_name(&command.name, &mut used))
                };
                #[cfg(windows)]
                let current = current.filter(|name| {
                    if crate::slug::is_windows_reserved_name(name) {
                        stale.insert(format!("{}:{name}", plugin.name));
                        false
                    } else {
                        true
                    }
                });
                if let Some(all) = &mut unfiltered {
                    let original = generated_skill_name(&command.name, all);
                    if current.as_ref() != Some(&original) {
                        stale.insert(format!("{}:{original}", plugin.name));
                    }
                }
                if let Some(name) = current {
                    add(&name, CommandKind::Skill, &command.description);
                }
            }
        }
        // The report's own entries come first, so a harness-reported entry
        // beats a catalog one of the same name.
        let reported = self.commands.iter().filter(|entry| {
            entry.namespace().is_none_or(|ns| {
                !owned(ns)
                    || (selection.is_enabled(ns)
                        && !disabled(selection, ns, entry.member())
                        && !stale.contains(entry.name.as_str()))
            })
        });
        Self::new(self.syntax, reported.cloned().chain(additions))
    }
}

fn disabled(selection: &PluginSelection, plugin: &str, member: &str) -> bool {
    selection.is_skill_disabled(plugin, member)
}

/// A session's commands, as served and pushed to clients.
///
/// Sent as the answer to `get_session_commands`, inside `open_session`, and as
/// the `session_commands` event whenever it changes. Clients keep the highest
/// [`rev`](Self::rev) they have seen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCommands {
    /// The session.
    pub session: SessionId,
    /// Its project (carried so subscription filtering needs no lookup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    /// Increases on every change of this session's set, daemon-wide
    /// monotonic (so a snapshot taken later never has a lower value than an
    /// event sent earlier).
    pub rev: u64,
    /// Whether the harness has reported yet. `false` means the list is only
    /// what the plugin selection implies, and the menu says it is still
    /// discovering.
    pub loaded: bool,
    /// How an invocation is spelled.
    pub syntax: CommandSyntax,
    /// The entries, sorted case-insensitively by name.
    pub commands: Vec<CommandInfo>,
    /// The list was cut at [`MAX_COMMANDS`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

#[cfg(test)]
mod tests {
    use compact_str::CompactString;

    use super::*;
    use crate::plugins::{PluginInventory, PluginMember, PluginSource, SkillRef};
    use crate::time::Timestamp;

    fn cmd(name: &str) -> CommandInfo {
        CommandInfo::new(name, CommandKind::Command)
    }

    fn names(report: &CommandReport) -> Vec<&str> {
        report.commands.iter().map(|c| c.name.as_str()).collect()
    }

    fn plugin(name: &str, skills: &[&str], commands: &[&str]) -> PluginEntry {
        let member = |n: &&str| PluginMember {
            name: CompactString::from(*n),
            description: format!("{n} of {name}"),
        };
        PluginEntry {
            builtin: false,
            name: name.into(),
            version: None,
            description: None,
            source: PluginSource::Path {
                path: "/x".into(),
                root: None,
            },
            root: String::new(),
            layouts: Vec::new(),
            agy_layout: false,
            inventory: PluginInventory {
                skills: skills.iter().map(member).collect(),
                commands: commands.iter().map(member).collect(),
                ..PluginInventory::default()
            },
            warnings: Vec::new(),
            added_at: Timestamp(0),
        }
    }

    #[test]
    fn syntax_decides_the_triggers_and_the_inserted_sigil() {
        assert!(CommandSyntax::Slash.opens_on('/'));
        assert!(!CommandSyntax::Slash.opens_on('$'));
        assert!(CommandSyntax::Dollar.opens_on('/'));
        assert!(CommandSyntax::Dollar.opens_on('$'));
        assert!(!CommandSyntax::Dollar.opens_on('@'));
        assert_eq!(CommandSyntax::Slash.sigil(), '/');
        assert_eq!(CommandSyntax::Dollar.sigil(), '$');
    }

    #[test]
    fn a_report_is_sorted_case_insensitively_and_deduplicated_first_wins() {
        let report = CommandReport::new(
            CommandSyntax::Slash,
            [
                cmd("zeta"),
                cmd("Alpha"),
                cmd("beta").described("first"),
                cmd("beta").described("second"),
                cmd("alpha-2"),
            ],
        );
        assert_eq!(names(&report), ["Alpha", "alpha-2", "beta", "zeta"]);
        assert_eq!(report.commands[2].description, "first");
        assert!(!report.truncated);
    }

    #[test]
    fn names_that_cannot_be_typed_are_skipped() {
        let long = "x".repeat(MAX_NAME_BYTES + 1);
        let report = CommandReport::new(
            CommandSyntax::Slash,
            [
                cmd(""),
                cmd("has space"),
                cmd("tab\tbed"),
                cmd("nl\n"),
                cmd(&long),
                cmd("__remote-workflow"),
                cmd("fine:name_1.2"),
                cmd("_single-underscore-is-fine"),
            ],
        );
        assert_eq!(
            names(&report),
            ["_single-underscore-is-fine", "fine:name_1.2"]
        );
    }

    #[test]
    fn free_text_is_folded_to_one_line_and_cut_on_a_character_boundary() {
        let long = "é".repeat(MAX_DESCRIPTION_CHARS + 20);
        let report = CommandReport::new(
            CommandSyntax::Slash,
            [
                cmd("a").described("  first line\n\tsecond   line \n"),
                cmd("b").described(long),
                cmd("c").hinted(format!("<{}>", "h".repeat(200))),
            ],
        );
        assert_eq!(report.commands[0].description, "first line second line");
        let cut = &report.commands[1].description;
        assert_eq!(cut.chars().count(), MAX_DESCRIPTION_CHARS);
        assert!(cut.ends_with('…'));
        assert_eq!(
            report.commands[2].argument_hint.chars().count(),
            MAX_HINT_CHARS
        );
    }

    #[test]
    fn a_huge_report_is_cut_and_says_so() {
        let many = (0..MAX_COMMANDS + 40).map(|i| cmd(&format!("c{i:04}")));
        let report = CommandReport::new(CommandSyntax::Slash, many);
        assert_eq!(report.commands.len(), MAX_COMMANDS);
        assert!(report.truncated);
        assert_eq!(report.commands[0].name, "c0000");
    }

    #[test]
    fn namespace_and_member_split_on_the_first_colon() {
        let c = cmd("docs:write:long");
        assert_eq!(c.namespace(), Some("docs"));
        assert_eq!(c.member(), "write:long");
        assert_eq!(cmd("review").namespace(), None);
        assert_eq!(cmd("review").member(), "review");
        assert_eq!(cmd(":odd").namespace(), None);
    }

    #[test]
    fn a_switched_off_plugin_or_skill_disappears_before_the_harness_catches_up() {
        let catalog = [plugin("docs", &["write", "lint"], &["fmt"])];
        let report = CommandReport::new(
            CommandSyntax::Slash,
            [
                cmd("docs:write"),
                cmd("docs:lint"),
                cmd("docs:fmt"),
                cmd("review"),
                cmd("other:thing"),
            ],
        );
        // The plugin is off for this session: all three of its entries go,
        // the harness's own and a plugin we do not manage stay.
        let off = report.through_plugins(&PluginSelection::none(), &catalog);
        assert_eq!(names(&off), ["other:thing", "review"]);
        // One skill off: only that one goes.
        let mut selection = PluginSelection::of(["docs"]);
        selection
            .disabled_skills
            .push(SkillRef::new("docs", "lint"));
        selection.normalize();
        let some = report.through_plugins(&selection, &catalog);
        assert_eq!(
            names(&some),
            ["docs:fmt", "docs:write", "other:thing", "review"]
        );
    }

    #[test]
    fn a_switched_on_plugin_appears_before_the_harness_reports_it() {
        let catalog = [
            plugin("docs", &["write"], &["fmt"]),
            plugin("ops", &["deploy"], &[]),
        ];
        let empty = CommandReport::new(CommandSyntax::Slash, []);
        let on = empty.through_plugins(&PluginSelection::of(["docs"]), &catalog);
        assert_eq!(names(&on), ["docs:fmt", "docs:write"]);
        let write = on.commands.iter().find(|c| c.name == "docs:write").unwrap();
        assert_eq!(write.kind, CommandKind::Skill);
        assert_eq!(write.description, "write of docs");
        let fmt = on.commands.iter().find(|c| c.name == "docs:fmt").unwrap();
        assert_eq!(fmt.kind, CommandKind::Command);
    }

    #[test]
    fn dollar_menu_uses_projected_skill_names_and_authored_toggles() {
        let catalog = [plugin("demo", &["ship"], &["open_pr", "ship"])];
        let mut selection = PluginSelection::of(["demo"]);
        let report = CommandReport::new(CommandSyntax::Dollar, []);
        let on = report.through_plugins(&selection, &catalog);
        assert_eq!(names(&on), ["demo:open-pr", "demo:ship", "demo:ship-2"]);
        assert!(
            on.commands
                .iter()
                .all(|entry| entry.kind == CommandKind::Skill)
        );
        selection
            .disabled_skills
            .push(SkillRef::new("demo", "ship"));
        assert_eq!(
            names(&report.through_plugins(&selection, &catalog)),
            ["demo:open-pr"]
        );
    }

    #[test]
    fn dollar_menu_removes_reported_aliases_without_hiding_enabled_members() {
        let catalog = [plugin(
            "demo",
            &["ship-it"],
            &["open_pr", "ship_it", "verify"],
        )];
        let report = CommandReport::new(
            CommandSyntax::Dollar,
            [
                "demo:open-pr",
                "demo:ship-it",
                "demo:ship-it-2",
                "demo:verify",
            ]
            .map(|name| CommandInfo::new(name, CommandKind::Skill).described("reported")),
        );
        let mut selection = PluginSelection::of(["demo"]);
        selection.disabled_skills = vec![
            SkillRef::new("demo", "open_pr"),
            SkillRef::new("demo", "ship_it"),
        ];
        let filtered = report.through_plugins(&selection, &catalog);
        assert_eq!(names(&filtered), ["demo:ship-it", "demo:verify"]);
        assert!(
            filtered
                .commands
                .iter()
                .all(|entry| entry.description == "reported")
        );
    }

    #[test]
    fn dollar_menu_assigns_suffixes_in_authored_order_and_reclaims_them_on_disable() {
        let unsorted = [plugin("demo", &[], &["open_pr", "open-pr"])];
        let sorted = [plugin("demo", &[], &["open-pr", "open_pr"])];
        let mut selection = PluginSelection::of(["demo"]);
        let report = CommandReport::new(CommandSyntax::Dollar, []);
        let on = report.through_plugins(&selection, &unsorted);
        assert_eq!(on, report.through_plugins(&selection, &sorted));
        assert_eq!(names(&on), ["demo:open-pr", "demo:open-pr-2"]);
        assert_eq!(on.commands[0].description, "open-pr of demo");
        assert_eq!(on.commands[1].description, "open_pr of demo");
        selection
            .disabled_skills
            .push(SkillRef::new("demo", "open-pr"));
        let remaining = on.through_plugins(&selection, &unsorted);
        assert_eq!(names(&remaining), ["demo:open-pr"]);
        assert_eq!(remaining.commands[0].description, "open_pr of demo");
    }

    #[test]
    fn a_harness_reported_entry_beats_the_catalog_one_of_the_same_name() {
        let catalog = [plugin("docs", &["write"], &[])];
        let report = CommandReport::new(
            CommandSyntax::Dollar,
            [CommandInfo::new("docs:write", CommandKind::Skill).described("from the harness")],
        );
        let merged = report.through_plugins(&PluginSelection::of(["docs"]), &catalog);
        assert_eq!(merged.commands.len(), 1);
        assert_eq!(merged.commands[0].description, "from the harness");
        assert_eq!(merged.syntax, CommandSyntax::Dollar);
    }

    #[test]
    fn plugin_agents_never_become_commands() {
        let mut entry = plugin("docs", &[], &[]);
        entry.inventory.agents.push(PluginMember {
            name: "reviewer".into(),
            description: String::new(),
        });
        let merged =
            CommandReport::default().through_plugins(&PluginSelection::of(["docs"]), &[entry]);
        assert_eq!(names(&merged), [] as [&str; 0]);
    }

    #[test]
    fn wire_forms_round_trip_and_tolerate_unknown_leaf_values() {
        let set = SessionCommands {
            session: SessionId::new(),
            project: None,
            rev: 7,
            loaded: true,
            syntax: CommandSyntax::Dollar,
            commands: vec![
                CommandInfo::new("a", CommandKind::Skill)
                    .described("d")
                    .hinted("<x>"),
                cmd("b"),
            ],
            truncated: false,
        };
        let json = serde_json::to_string(&set).unwrap();
        assert_eq!(serde_json::from_str::<SessionCommands>(&json).unwrap(), set);
        let pack = rmp_serde::to_vec_named(&set).unwrap();
        assert_eq!(
            rmp_serde::from_slice::<SessionCommands>(&pack).unwrap(),
            set
        );
        // Leaf enums fall back instead of failing.
        let value: CommandSyntax = serde_json::from_str("\"from_the_future\"").unwrap();
        assert_eq!(value, CommandSyntax::Slash);
        let kind: CommandKind = serde_json::from_str("\"agent\"").unwrap();
        assert_eq!(kind, CommandKind::Command);
        // Optional fields default.
        let minimal = format!(
            r#"{{"session":"{}","rev":1,"loaded":false,"syntax":"slash","commands":[{{"name":"x"}}]}}"#,
            set.session
        );
        let parsed: SessionCommands = serde_json::from_str(&minimal).unwrap();
        assert_eq!(parsed.commands[0].kind, CommandKind::Command);
        assert!(parsed.project.is_none() && !parsed.truncated);
    }

    #[cfg(windows)]
    #[test]
    fn windows_dollar_menu_omits_reserved_commands_and_keeps_surviving_names() {
        let catalog = [plugin("demo", &[], &["_aux_", "aux_", "ok"])];
        let selection = PluginSelection::of(["demo"]);
        let dollar = CommandReport::new(
            CommandSyntax::Dollar,
            [CommandInfo::new("demo:aux", CommandKind::Skill).described("reported")],
        );
        let merged = dollar.through_plugins(&selection, &catalog);
        assert_eq!(names(&merged), ["demo:aux-2", "demo:ok"]);
        assert_eq!(merged.commands[0].description, "aux_ of demo");
        assert_eq!(merged.commands[1].description, "ok of demo");

        let slash = CommandReport::new(CommandSyntax::Slash, []);
        let slash_merged = slash.through_plugins(&selection, &catalog);
        assert_eq!(names(&slash_merged), ["demo:_aux_", "demo:aux_", "demo:ok"]);

        // Disabling `_aux_` keeps the Windows reserved name claimed so `aux_`
        // stays at `aux-2` instead of collapsing onto reserved `aux`.
        let mut disabled_first = PluginSelection::of(["demo"]);
        disabled_first
            .disabled_skills
            .push(SkillRef::new("demo", "_aux_"));
        let after_disable = merged.through_plugins(&disabled_first, &catalog);
        assert_eq!(names(&after_disable), ["demo:aux-2", "demo:ok"]);
        assert_eq!(after_disable.commands[0].description, "aux_ of demo");
        assert_eq!(after_disable.commands[1].description, "ok of demo");

        // Disabling an authored skill whose name is Windows reserved also keeps
        // that name claimed for surviving commands.
        let skill_catalog = [plugin("demo", &["aux"], &["aux_"])];
        let mut disabled_skill = PluginSelection::of(["demo"]);
        disabled_skill
            .disabled_skills
            .push(SkillRef::new("demo", "aux"));
        let skill_after = CommandReport::new(CommandSyntax::Dollar, [])
            .through_plugins(&disabled_skill, &skill_catalog);
        assert_eq!(names(&skill_after), ["demo:aux-2"]);
        assert_eq!(skill_after.commands[0].description, "aux_ of demo");
    }
}
