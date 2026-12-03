//! The skills and commands Claude Code lists, as [`CommandReport`]s.
//!
//! Four messages carry the list, and the tracker turns each into "what to
//! report now, if anything":
//!
//! * the `initialize` answer's `commands` (descriptions, argument hints; no
//!   skill marker): the first and fullest list, known before any turn;
//! * `system/init`'s `slash_commands` and `skills` (bare names, every turn):
//!   `skills` says which entries are skills, so kinds are refined once and
//!   names the list lacks are added;
//! * `system/commands_changed`'s `commands`: a new list (a skill file changed
//!   on disk, a plugin was reloaded);
//! * the `reload_plugins` answer's `commands`: the list after a plugin switch.
//!
//! A report is returned only when it differs from the last one returned, so
//! the same list arriving by two routes (a reload answer and the
//! `commands_changed` it triggers) is announced once, and a turn's `init`
//! that knows nothing new costs one scan and no event.

use std::collections::HashSet;

use compact_str::CompactString;
use fleet_core::commands::{CommandInfo, CommandKind, CommandReport, CommandSyntax};

use crate::wire::SlashCommandWire;

/// What the adapter has reported so far and what it has learned about kinds.
#[derive(Debug, Default)]
pub(crate) struct CommandTracker {
    /// The last report returned.
    last: Option<CommandReport>,
    /// The names `system/init.skills` last listed; `None` before any `init`
    /// said (then every entry is a plain command).
    skills: Option<HashSet<CompactString>>,
}

impl CommandTracker {
    /// A full list from `initialize`, `commands_changed` or `reload_plugins`.
    /// Entries are kept as listed; kinds come from the skill names the last
    /// `init` gave. `None` when the list is the one already reported (or is
    /// empty and nothing was reported before).
    pub(crate) fn listed(&mut self, entries: Vec<SlashCommandWire>) -> Option<CommandReport> {
        let infos = entries.into_iter().map(|e| {
            let kind = self.kind_of(&e.name, CommandKind::Command);
            CommandInfo::new(e.name, kind)
                .described(e.description)
                .hinted(e.argument_hint)
        });
        let report = CommandReport::new(CommandSyntax::Slash, infos);
        self.accept(report)
    }

    /// The bare names of one `system/init`. `skills` fixes which entries are
    /// skills; names the last report lacks are added without a description.
    /// `None` unless that changes the list or a kind.
    pub(crate) fn init(
        &mut self,
        names: Option<&[CompactString]>,
        skills: Option<&[CompactString]>,
    ) -> Option<CommandReport> {
        if names.is_none() && skills.is_none() {
            return None;
        }
        if let Some(skills) = skills {
            self.skills = Some(skills.iter().cloned().collect());
        }
        let listed = || names.into_iter().chain(skills).flatten();
        let known: HashSet<&str> = self
            .last
            .iter()
            .flat_map(|r| r.commands.iter().map(|c| c.name.as_str()))
            .collect();
        let missing = listed().any(|n| !known.contains(n.as_str()));
        let kinds_differ = self.last.iter().flat_map(|r| &r.commands).any(|c| {
            let wanted = self.kind_of(&c.name, c.kind);
            wanted != c.kind
        });
        if !missing && !kinds_differ {
            return None;
        }
        let mut entries: Vec<CommandInfo> = self
            .last
            .iter()
            .flat_map(|r| r.commands.iter().cloned())
            .collect();
        let mut added: HashSet<&str> = HashSet::new();
        for name in listed() {
            if !known.contains(name.as_str()) && added.insert(name.as_str()) {
                entries.push(CommandInfo::new(name.clone(), CommandKind::Command));
            }
        }
        for entry in &mut entries {
            entry.kind = self.kind_of(&entry.name, entry.kind);
        }
        let report = CommandReport::new(CommandSyntax::Slash, entries);
        self.accept(report)
    }

    /// The kind `name` has: a skill if the last `init` listed it as one,
    /// else `otherwise` once `init` has spoken (it lists every skill, so an
    /// unlisted name is not one), else `otherwise`.
    fn kind_of(&self, name: &str, otherwise: CommandKind) -> CommandKind {
        match &self.skills {
            Some(skills) if skills.contains(name) => CommandKind::Skill,
            Some(_) => CommandKind::Command,
            None => otherwise,
        }
    }

    /// Records `report` and returns it unless it repeats the last one.
    fn accept(&mut self, report: CommandReport) -> Option<CommandReport> {
        if self.last.is_none() && report.commands.is_empty() {
            return None;
        }
        if self.last.as_ref() == Some(&report) {
            return None;
        }
        self.last = Some(report.clone());
        Some(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(name: &str, description: &str) -> SlashCommandWire {
        SlashCommandWire {
            name: name.to_owned(),
            description: description.to_owned(),
            argument_hint: String::new(),
        }
    }

    fn names(report: &CommandReport) -> Vec<(&str, CommandKind)> {
        report
            .commands
            .iter()
            .map(|c| (c.name.as_str(), c.kind))
            .collect()
    }

    fn strings(v: &[&str]) -> Vec<CompactString> {
        v.iter().map(|s| CompactString::from(*s)).collect()
    }

    #[test]
    fn an_empty_first_list_reports_nothing_and_a_repeat_reports_nothing() {
        let mut t = CommandTracker::default();
        assert!(t.listed(vec![]).is_none());
        assert!(t.listed(vec![wire("a", "x")]).is_some());
        assert!(t.listed(vec![wire("a", "x")]).is_none(), "same list");
        let cleared = t.listed(vec![]).expect("an empty list replaces a full one");
        assert_eq!(cleared.commands, Vec::new());
    }

    #[test]
    fn init_refines_kinds_once_and_adds_unknown_names() {
        let mut t = CommandTracker::default();
        t.listed(vec![wire("compact", "c"), wire("review", "r")])
            .unwrap();
        let skills = strings(&["review", "deploy"]);
        let all = strings(&["compact", "review", "deploy"]);
        let report = t.init(Some(&all), Some(&skills)).unwrap();
        assert_eq!(
            names(&report),
            [
                ("compact", CommandKind::Command),
                ("deploy", CommandKind::Skill),
                ("review", CommandKind::Skill),
            ]
        );
        // The description survived; the added name has none.
        assert_eq!(report.commands[2].description, "r");
        assert_eq!(report.commands[1].description, "");
        // The same init a turn later changes nothing.
        assert!(t.init(Some(&all), Some(&skills)).is_none());
        // A later `commands_changed` keeps the skill kinds.
        let again = t
            .listed(vec![wire("compact", "c"), wire("review", "r2")])
            .unwrap();
        assert_eq!(
            names(&again),
            [
                ("compact", CommandKind::Command),
                ("review", CommandKind::Skill)
            ]
        );
    }

    #[test]
    fn init_alone_builds_a_list_when_no_other_message_did() {
        let mut t = CommandTracker::default();
        let report = t
            .init(Some(&strings(&["compact", "clear"])), Some(&[]))
            .unwrap();
        assert_eq!(
            names(&report),
            [
                ("clear", CommandKind::Command),
                ("compact", CommandKind::Command)
            ]
        );
        assert!(
            t.init(Some(&strings(&["clear", "compact"])), Some(&[]))
                .is_none()
        );
    }

    #[test]
    fn an_init_without_lists_changes_nothing() {
        let mut t = CommandTracker::default();
        t.listed(vec![wire("a", "")]).unwrap();
        assert!(t.init(None, None).is_none());
    }

    #[test]
    fn a_skill_that_stops_being_listed_becomes_a_command() {
        let mut t = CommandTracker::default();
        t.listed(vec![wire("a", ""), wire("b", "")]).unwrap();
        let names_ab = strings(&["a", "b"]);
        t.init(Some(&names_ab), Some(&strings(&["a", "b"])))
            .unwrap();
        let report = t.init(Some(&names_ab), Some(&strings(&["b"]))).unwrap();
        assert_eq!(
            names(&report),
            [("a", CommandKind::Command), ("b", CommandKind::Skill)]
        );
    }
}
