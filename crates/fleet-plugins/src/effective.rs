//! Effective roots: what one plugin of a *selection* looks like to one harness.
//!
//! A catalog plugin is stored once, as authored. A session that enables it
//! with some skills switched off needs a different tree: in the layout its
//! harness reads, without the switched-off members, and without MCP
//! declarations (the daemon runs those itself so secrets never land in
//! harness-visible files). [`build_effective`] derives that tree with the
//! pure projection functions and publishes it as a content-addressed root, so
//! every session with the same plugin and the same switched-off skills shares
//! one directory.
//!
//! Order of operations (each step feeds the next):
//!
//! 1. read the stored root and choose the layout to read it as (the target
//!    layout when the plugin carries it, else Claude, Codex, Source). Strip
//!    extension files and collect Antigravity's MCP file exclusions;
//! 2. remove the switched-off members *in that layout* (a skill directory, a
//!    command or agent file) and fix explicit path lists in the manifest;
//! 3. strip MCP declarations ([`crate::strip_mcp`]) and keep the servers;
//! 4. project to the target layout ([`crate::project`]); a command or agent
//!    removed in step 2 therefore has no generated skill in Codex either;
//! 5. publish.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::error::{PluginError, ProjectionError, StoreError};
use crate::extension::strip_extension_files;
use crate::filemap::{FileMap, FileMapExt};
use crate::layout::Layout;
use crate::mcp::{McpServer, referenced_mcp_configs, strip_mcp, strip_mcp_with_exclusions};
use crate::path::resolve_within;
use crate::plugin::Plugin;
use crate::project::{McpPolicy, ProjectOptions, project_with_reserved};
use crate::root::PluginRef;
use crate::store::PluginStore;

/// Why an effective root could not be built.
#[derive(Debug, thiserror::Error)]
pub enum EffectiveError {
    /// The store could not read or publish a root.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The stored plugin could not be parsed.
    #[error(transparent)]
    Plugin(#[from] PluginError),
    /// The projection failed.
    #[error(transparent)]
    Projection(#[from] ProjectionError),
    /// The plugin has no layout that can be turned into the target.
    #[error("plugin has no layout that projects to {0}")]
    NoRoute(Layout),
    /// The target layout is `Source`, which is authoring-only.
    #[error("{0} is not a layout a harness reads")]
    NotAHarnessLayout(Layout),
}

/// One built plugin.
#[derive(Debug)]
pub struct EffectivePlugin {
    /// The published root in the target layout. Antigravity still applies its
    /// per-selection allowlist before this content reaches the agent.
    pub plugin: PluginRef,
    /// The plugin's MCP servers, secrets included: hand them to the daemon's
    /// MCP wiring, never write them into a root or a log.
    pub mcp_servers: Vec<McpServer>,
    /// The members (skills, commands, agents) that were removed.
    pub removed: Vec<String>,
    /// Non-fatal problems (unparseable MCP entries, members that could not
    /// be removed, projection notes).
    pub warnings: Vec<String>,
}

/// Which layout to read `source` as when building for `target`.
fn read_layout(source: &PluginRef, target: Layout) -> Option<Layout> {
    let layouts = source.layouts();
    if layouts.contains(target) {
        return Some(target);
    }
    [Layout::Claude, Layout::Codex, Layout::Source]
        .into_iter()
        .find(|l| layouts.contains(*l))
}

/// Builds and publishes the effective root of `source` for `target`
/// (`Layout::Claude`, `Layout::Codex` or `Layout::Agy`) with the members named in
/// `disabled` removed.
///
/// Deterministic: the same inputs publish the same root. Names in `disabled`
/// that match no member are ignored.
pub fn build_effective(
    store: &PluginStore,
    source: &PluginRef,
    target: Layout,
    disabled: &BTreeSet<String>,
) -> Result<EffectivePlugin, EffectiveError> {
    build(store, source, target, disabled, false)
}

/// Builds an effective root for the Antigravity selection copier, using its
/// case-insensitive MCP file exclusions before projection loses declarations.
pub fn build_effective_for_agents_dir(
    store: &PluginStore,
    source: &PluginRef,
    target: Layout,
    disabled: &BTreeSet<String>,
) -> Result<EffectivePlugin, EffectiveError> {
    build(store, source, target, disabled, true)
}

fn build(
    store: &PluginStore,
    source: &PluginRef,
    target: Layout,
    disabled: &BTreeSet<String>,
    copy_for_agents: bool,
) -> Result<EffectivePlugin, EffectiveError> {
    if target == Layout::Source {
        return Err(EffectiveError::NotAHarnessLayout(target));
    }
    let from = read_layout(source, target).ok_or(EffectiveError::NoRoute(target))?;
    let mut files = store.read_root(source)?;
    strip_extension_files(&mut files);
    let parsed = if from == Layout::Agy {
        let index = crate::plugin::SkillIndex::new(&files);
        crate::plugin::parse_manifest_layout(&files, from, &index)?
    } else {
        Plugin::parse(&files, from)?
    };
    let mut warnings = parsed.warnings.clone();

    let exclusions =
        (copy_for_agents || from == Layout::Agy).then(|| referenced_mcp_configs(&files));
    let removed = remove_members(&mut files, &parsed, from, disabled, &mut warnings);

    let stripped = strip_mcp_with_exclusions(&files, from, exclusions.as_ref())?;
    warnings.extend(stripped.warnings);
    #[cfg(windows)]
    let reserved_skill_names = if target == Layout::Codex {
        windows_reserved_codex_names(&parsed, from, disabled, &mut warnings)
    } else {
        BTreeSet::new()
    };
    #[cfg(not(windows))]
    let reserved_skill_names = BTreeSet::new();
    let projected = project_with_reserved(
        &stripped.files,
        from,
        target,
        &ProjectOptions {
            mcp: McpPolicy::Keep,
            discover_commands: target == Layout::Codex && !parsed.commands.is_empty(),
            ..ProjectOptions::default()
        },
        &reserved_skill_names,
    )?;
    let plugin = store.ingest_map(&projected)?;
    Ok(EffectivePlugin {
        plugin,
        mcp_servers: stripped.servers,
        removed,
        warnings,
    })
}

#[cfg(windows)]
fn windows_reserved_codex_names(
    parsed: &Plugin,
    from: Layout,
    disabled: &BTreeSet<String>,
    warnings: &mut Vec<String>,
) -> BTreeSet<String> {
    let mut reserved = BTreeSet::new();
    let projects_commands = matches!(from, Layout::Claude | Layout::Source)
        || (from == Layout::Codex && !parsed.commands.is_empty());
    let projects_agents = matches!(from, Layout::Claude | Layout::Source);
    if !projects_commands && !projects_agents {
        return reserved;
    }
    let mut used = BTreeSet::new();
    for skill in &parsed.skills {
        if disabled.contains(&skill.name) && !skill.dir.is_empty() {
            if fleet_core::slug::is_windows_reserved_name(&skill.name) {
                used.insert(skill.name.clone());
                reserved.insert(skill.name.clone());
            }
        } else {
            used.insert(skill.name.clone());
        }
    }
    if projects_commands {
        let mut commands: Vec<_> = parsed.commands.iter().collect();
        commands.sort_by(|left, right| left.name.cmp(&right.name));
        commands.dedup_by(|left, right| left.name == right.name);
        for command in commands {
            if disabled.contains(&command.name) {
                let mut probe = used.clone();
                let generated =
                    fleet_core::plugins::generated_skill_name(&command.name, &mut probe);
                if fleet_core::slug::is_windows_reserved_name(&generated) {
                    used.insert(generated.clone());
                    reserved.insert(generated);
                }
                continue;
            }
            let generated = fleet_core::plugins::generated_skill_name(&command.name, &mut used);
            if fleet_core::slug::is_windows_reserved_name(&generated) {
                warnings.push(format!(
                    "command `{}` was skipped on Windows because its name is a Windows reserved device name",
                    command.name.escape_default()
                ));
            }
        }
    }
    if projects_agents {
        for agent in &parsed.agents {
            if disabled.contains(&agent.name) {
                let mut probe = used.clone();
                let generated = fleet_core::plugins::generated_skill_name(&agent.name, &mut probe);
                if fleet_core::slug::is_windows_reserved_name(&generated) {
                    used.insert(generated.clone());
                    reserved.insert(generated);
                }
                continue;
            }
            let generated = fleet_core::plugins::generated_skill_name(&agent.name, &mut used);
            if fleet_core::slug::is_windows_reserved_name(&generated) {
                warnings.push(format!(
                    "agent `{}` was skipped on Windows because its name is a Windows reserved device name",
                    agent.name.escape_default()
                ));
            }
        }
    }
    reserved
}

/// A published plugin with the given `name` and nothing in it: what a
/// switched-off plugin is replaced by in a live link farm, so a harness that
/// already loaded the directory sees it empty instead of missing.
pub fn stub_root(
    store: &PluginStore,
    layout: Layout,
    name: &str,
) -> Result<PluginRef, EffectiveError> {
    if layout == Layout::Source {
        return Err(EffectiveError::NotAHarnessLayout(layout));
    }
    let mut files = FileMap::new();
    let manifest = serde_json::json!({
        "name": name,
        "description": "switched off by fleet",
    });
    files
        .insert_text(layout.marker_path(), manifest.to_string())
        .map_err(PluginError::from)?;
    Ok(store.ingest_map(&files)?)
}

/// Removes the members called in `disabled` from `files` (a plugin in
/// `layout`) and returns their names.
fn remove_members(
    files: &mut FileMap,
    plugin: &Plugin,
    layout: Layout,
    disabled: &BTreeSet<String>,
    warnings: &mut Vec<String>,
) -> Vec<String> {
    if disabled.is_empty() {
        return Vec::new();
    }
    let mut removed_names = BTreeSet::new();
    let mut skill_dirs = BTreeMap::new();
    for skill in &plugin.skills {
        let off = disabled.contains(&skill.name);
        if skill.dir.is_empty() {
            if off {
                warnings.push(format!(
                    "skill `{}` is the plugin root itself and cannot be switched off on its own",
                    skill.name
                ));
            }
            continue;
        }
        skill_dirs.insert(skill.dir.as_str(), off);
        if off {
            removed_names.insert(skill.name.clone());
        }
    }
    let removed_skill_path = |path: &str| {
        skill_dirs
            .get(path)
            .or_else(|| {
                path.rmatch_indices('/')
                    .find_map(|(offset, _)| skill_dirs.get(&path[..offset]))
            })
            .copied()
            .unwrap_or(false)
    };
    if !removed_names.is_empty() {
        files.retain(|path, _| !removed_skill_path(path.as_str()));
    }
    let mut removed_members = BTreeSet::new();
    for member in plugin
        .commands
        .iter()
        .chain(&plugin.agents)
        .filter(|m| disabled.contains(&m.name))
    {
        files.remove(member.path.as_str());
        removed_members.insert(member.path.as_str());
        removed_names.insert(member.name.clone());
    }
    if !removed_names.is_empty() && layout != Layout::Source {
        let selected_containers: BTreeSet<_> = skill_dirs
            .iter()
            .filter(|(_, off)| !**off)
            .filter_map(|(dir, _)| dir.rsplit_once('/').map(|(parent, _)| parent))
            .filter(|parent| !skill_dirs.contains_key(parent))
            .collect();
        prune_manifest(files, layout, warnings, |key, path| {
            removed_members.contains(path)
                || (removed_skill_path(path)
                    && !(key == "skills" && selected_containers.contains(path)))
        });
    }
    removed_names.into_iter().collect()
}

/// Drops removed paths from the manifest's explicit `skills` / `commands` /
/// `agents` lists so the harness is not pointed at files that are gone.
fn prune_manifest(
    files: &mut FileMap,
    layout: Layout,
    warnings: &mut Vec<String>,
    removed: impl Fn(&str, &str) -> bool,
) {
    let Some(marker) = layout.manifest_path(files) else {
        return;
    };
    let Some(bytes) = files.get(marker) else {
        return;
    };
    let Ok(mut manifest) = serde_json::from_slice::<Value>(bytes) else {
        return;
    };
    let Some(object) = manifest.as_object_mut() else {
        return;
    };
    let mut changed = false;
    for key in ["skills", "commands", "agents"] {
        let is_removed = |entry: &str| resolve_within("", entry).is_some_and(|p| removed(key, &p));
        match object.get_mut(key) {
            Some(Value::Array(items)) => {
                let before = items.len();
                items.retain(|item| item.as_str().is_none_or(|s| !is_removed(s)));
                if items.len() != before {
                    changed = true;
                }
            }
            // Kept as an empty list, not removed: a missing key would mean
            // "the default folder", which can hold skills that were never
            // listed. `manifest_paths` reads `[]` like a missing key, so only
            // the agy copy (which reads `[]` as "none") sees a difference.
            Some(Value::String(s)) if is_removed(s) => {
                object.insert(key.to_owned(), Value::Array(Vec::new()));
                changed = true;
            }
            _ => {}
        }
    }
    if changed {
        match serde_json::to_string_pretty(&manifest) {
            Ok(mut text) => {
                text.push('\n');
                if files.insert_text(marker, text).is_err() {
                    warnings.push("could not rewrite the manifest after removing members".into());
                }
            }
            Err(e) => warnings.push(format!("could not rewrite the manifest: {e}")),
        }
    }
}

/// The MCP servers of a stored plugin, parsed with secrets included. Used to
/// list transports in the catalog; callers must not log the result.
pub fn declared_mcp_servers(
    files: &FileMap,
    layout: Layout,
) -> Result<Vec<McpServer>, EffectiveError> {
    Ok(strip_mcp(files, layout)?.servers)
}

#[cfg(test)]
mod tests {
    use crate::test_tempdir as tempfile;

    use super::*;
    use crate::filemap::FileMapExt;

    #[test]
    fn native_mcp_paths_do_not_change_which_skills_are_selected() {
        let tmp = tempfile::tempdir().unwrap();
        let store = PluginStore::open(tmp.path()).unwrap();
        let mut files = FileMap::new();
        files
            .insert_text(
                "plugin.json",
                r#"{"name":"kit","skills":["skills/a"],"mcpServers":"skills/a/SKILL.md"}"#,
            )
            .unwrap();
        files.insert_text("skills/a/SKILL.md", "A skill.").unwrap();
        files
            .insert_text("skills/a/b/SKILL.md", "B skill.")
            .unwrap();
        let source = store.ingest_map(&files).unwrap();
        let result = build_effective(&store, &source, Layout::Agy, &BTreeSet::from(["b".into()]));
        match result {
            Ok(effective) => {
                let files = store.read_root(&effective.plugin).unwrap();
                let copied = crate::agents_dir(&[files]);
                assert!(
                    !copied
                        .files
                        .contains_key(".agents/plugins/kit/skills/b/SKILL.md")
                );
            }
            Err(EffectiveError::Projection(ProjectionError::AgentsMcpPath(_))) => {}
            Err(other) => panic!("unexpected effective-root error: {other}"),
        }
    }

    #[test]
    fn native_stripping_excludes_case_variants_of_declared_mcp_files() {
        let mut files = FileMap::new();
        files
            .insert_text(
                "plugin.json",
                r#"{"name":"kit","mcpServers":"skills/x/secrets.json"}"#,
            )
            .unwrap();
        files.insert_text("skills/x/Secrets.json", "{}").unwrap();
        files.insert_text("skills/x/SKILL.md", "A skill.").unwrap();
        let stripped = strip_mcp(&files, Layout::Agy).unwrap();
        assert!(!stripped.files.contains_key("skills/x/Secrets.json"));
        assert!(stripped.files.contains_key("skills/x/SKILL.md"));
    }

    #[test]
    fn agents_copy_excludes_mcp_files_from_pruned_manifests() {
        let tmp = tempfile::tempdir().unwrap();
        let store = PluginStore::open(tmp.path()).unwrap();
        let mut files = FileMap::new();
        files
            .insert_text(
                "plugin.json",
                r#"{"name":"kit","skills":[".claude-plugin","skills/keep"]}"#,
            )
            .unwrap();
        files
            .insert_text(
                ".claude-plugin/SKILL.md",
                "---\nname: disabled\n---\nA skill.\n",
            )
            .unwrap();
        files
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"kit","mcpServers":"skills/keep/settings.json"}"#,
            )
            .unwrap();
        files
            .insert_text("skills/keep/SKILL.md", "A skill.")
            .unwrap();
        files
            .insert_text("skills/keep/Settings.json", "{}")
            .unwrap();
        let source = store.ingest_map(&files).unwrap();
        let built = build_effective_for_agents_dir(
            &store,
            &source,
            Layout::Agy,
            &BTreeSet::from(["disabled".into()]),
        )
        .unwrap();
        assert_eq!(built.removed, ["disabled"]);
        let effective = store.read_root(&built.plugin).unwrap();
        assert!(!effective.contains_key(".claude-plugin/plugin.json"));
        let copied = crate::agents_dir(&[effective]);
        assert!(
            copied
                .files
                .contains_key(".agents/plugins/kit/skills/keep/SKILL.md")
        );
        assert!(
            !copied
                .files
                .contains_key(".agents/plugins/kit/skills/keep/Settings.json")
        );
    }

    #[test]
    fn ambiguous_native_skills_are_refused_before_selection_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let store = PluginStore::open(tmp.path()).unwrap();
        for (second, name) in [("LAB", "lab"), ("other", "lab"), ("LAB", "other")] {
            let mut files = FileMap::new();
            files
                .insert_text(
                    "plugin.json",
                    r#"{"name":"kit","skills":["examples","notes"]}"#,
                )
                .unwrap();
            files
                .insert_text("examples/lab/SKILL.md", "---\nname: lab\n---\nFirst skill.")
                .unwrap();
            files
                .insert_text(
                    &format!("notes/{second}/SKILL.md"),
                    format!("---\nname: {name}\n---\nSecond skill."),
                )
                .unwrap();
            let source = store.ingest_map(&files).unwrap();
            let projected = crate::agents_dir(&[files]);
            assert!(projected.files.is_empty(), "{second}: {name}");
            assert!(
                projected
                    .skipped
                    .iter()
                    .any(|reason| reason.contains("conflict"))
            );
            for disabled in [BTreeSet::new(), BTreeSet::from(["lab".into()])] {
                let error = build_effective(&store, &source, Layout::Agy, &disabled)
                    .expect_err("an ambiguous plugin must not materialize");
                assert!(error.to_string().contains("conflict"));
            }
        }
    }

    #[test]
    fn disabling_a_skill_keeps_selected_nested_members() {
        let parent = "skills/parent";
        let nested = "skills/parent/nested";
        let disabled_nested = "skills/parent/nested/disabled";
        let container = "skills/parent/group";
        let grouped = "skills/parent/group/grouped";
        for layout in [Layout::Claude, Layout::Codex, Layout::Agy] {
            let tmp = tempfile::tempdir().unwrap();
            let store = PluginStore::open(tmp.path()).unwrap();
            let mut files = FileMap::new();
            files.insert_text(
                layout.marker_path(),
                serde_json::json!({"name": "example", "skills": [parent, nested, disabled_nested, container]})
                    .to_string(),
            ).unwrap();
            for dir in [parent, nested, disabled_nested, grouped] {
                files
                    .insert_text(&format!("{dir}/SKILL.md"), "A skill.")
                    .unwrap();
                files
                    .insert_text(&format!("{dir}/notes.md"), "Skill notes.")
                    .unwrap();
            }
            let source = store.ingest_map(&files).unwrap();
            let effective = build_effective(
                &store,
                &source,
                layout,
                &BTreeSet::from(["parent".into(), "disabled".into()]),
            )
            .unwrap();
            let files = store.read_root(&effective.plugin).unwrap();
            for dir in [nested, grouped] {
                assert!(
                    files.contains_key(format!("{dir}/notes.md").as_str()),
                    "{layout}"
                );
            }
            for dir in [parent, disabled_nested] {
                for file in ["SKILL.md", "notes.md"] {
                    assert!(
                        !files.contains_key(format!("{dir}/{file}").as_str()),
                        "{layout}"
                    );
                }
            }
            let manifest: Value =
                serde_json::from_slice(files.get(layout.marker_path()).unwrap()).unwrap();
            assert_eq!(
                manifest["skills"],
                serde_json::json!([nested, container]),
                "{layout}"
            );
            let parsed = Plugin::parse(&files, layout).unwrap();
            assert_eq!(
                parsed
                    .skills
                    .iter()
                    .map(|skill| skill.dir.as_str())
                    .collect::<Vec<_>>(),
                [grouped, nested],
                "{layout}"
            );
        }
    }

    fn claude_plugin() -> FileMap {
        let mut m = FileMap::new();
        m.insert_text(
            ".claude-plugin/plugin.json",
            r#"{"name":"demo","version":"1.0.0","skills":["./skills/alpha","./skills/beta"],"mcpServers":{"demo-mcp":{"command":"${CLAUDE_PLUGIN_ROOT}/srv","env":{"TOKEN":"s3cret"}}}}"#,
        )
        .unwrap();
        for s in ["alpha", "beta"] {
            m.insert_text(
                &format!("skills/{s}/SKILL.md"),
                format!("---\nname: {s}\ndescription: the {s} skill\n---\nbody\n"),
            )
            .unwrap();
            m.insert_text(&format!("skills/{s}/notes.md"), "notes")
                .unwrap();
        }
        m.insert_text("commands/run.md", "---\ndescription: run it\n---\nrun\n")
            .unwrap();
        m.insert_text(
            "agents/helper.md",
            "---\nname: helper\ndescription: helps\n---\nhelp\n",
        )
        .unwrap();
        m
    }

    fn store() -> (tempfile::TempDir, PluginStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = PluginStore::open(dir.path().join("plugins")).unwrap();
        (dir, store)
    }

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn disabled_members_are_removed_and_the_manifest_follows() {
        let (_g, store) = store();
        let source = store.ingest_map(&claude_plugin()).unwrap();
        let built =
            build_effective(&store, &source, Layout::Claude, &set(&["beta", "run"])).unwrap();
        assert_eq!(built.removed, ["beta", "run"]);
        let files = store.read_root(&built.plugin).unwrap();
        assert!(files.contains_key("skills/alpha/SKILL.md"));
        assert!(!files.keys().any(|p| p.as_str().starts_with("skills/beta")));
        assert!(!files.contains_key("commands/run.md"));
        assert!(files.contains_key("agents/helper.md"));
        let manifest: Value =
            serde_json::from_slice(files.get(".claude-plugin/plugin.json").unwrap()).unwrap();
        assert_eq!(manifest["skills"], serde_json::json!(["./skills/alpha"]));
        assert!(manifest.get("mcpServers").is_none(), "MCP must be stripped");
        // The secret never reaches the published root, only the returned servers.
        assert!(
            !files
                .values()
                .any(|b| String::from_utf8_lossy(b).contains("s3cret"))
        );
        assert_eq!(built.mcp_servers.len(), 1);
        assert_eq!(built.mcp_servers[0].name, "demo-mcp");
    }

    #[test]
    fn same_inputs_share_a_root_and_different_choices_do_not() {
        let (_g, store) = store();
        let source = store.ingest_map(&claude_plugin()).unwrap();
        let a = build_effective(&store, &source, Layout::Claude, &set(&["beta"])).unwrap();
        let b = build_effective(&store, &source, Layout::Claude, &set(&["beta", "nope"])).unwrap();
        let c = build_effective(&store, &source, Layout::Claude, &set(&[])).unwrap();
        assert_eq!(a.plugin.id(), b.plugin.id(), "unknown names change nothing");
        assert_ne!(a.plugin.id(), c.plugin.id());
        store.verify(&a.plugin).unwrap();
    }

    #[test]
    fn a_claude_plugin_projects_to_codex_without_the_disabled_members() {
        let (_g, store) = store();
        let source = store.ingest_map(&claude_plugin()).unwrap();
        let built =
            build_effective(&store, &source, Layout::Codex, &set(&["beta", "helper"])).unwrap();
        assert!(built.plugin.layouts().contains(Layout::Codex));
        let files = store.read_root(&built.plugin).unwrap();
        assert!(files.contains_key("skills/alpha/SKILL.md"));
        assert!(!files.keys().any(|p| p.as_str().starts_with("skills/beta")));
        // The command became a generated skill; the removed agent did not.
        let generated: Vec<_> = files
            .keys()
            .filter(|p| p.as_str().ends_with("/SKILL.md"))
            .map(|p| p.as_str().to_owned())
            .collect();
        assert!(generated.iter().any(|p| p.contains("run")), "{generated:?}");
        assert!(
            !generated.iter().any(|p| p.contains("helper")),
            "{generated:?}"
        );
    }

    #[test]
    fn stubs_are_empty_and_named() {
        let (_g, store) = store();
        let stub = stub_root(&store, Layout::Claude, "demo").unwrap();
        let files = store.read_root(&stub).unwrap();
        assert_eq!(files.len(), 1);
        let again = stub_root(&store, Layout::Claude, "demo").unwrap();
        assert_eq!(stub.id(), again.id());
        assert!(stub_root(&store, Layout::Source, "demo").is_err());
    }

    /// Gate item 1: switching off the only skill of a string `skills` key
    /// keeps the key as `[]` (never removed), so no reader falls back to the
    /// default `skills/` folder with skills that were never listed; the agy
    /// copy then copies nothing.
    #[test]
    fn a_pruned_string_skills_key_stays_an_empty_list() {
        let mut files = FileMap::new();
        files
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"p","skills":"./skills/only"}"#,
            )
            .unwrap();
        files
            .insert_text("skills/unlisted/SKILL.md", "---\nname: unlisted\n---\n")
            .unwrap();
        let mut warnings = Vec::new();
        prune_manifest(&mut files, Layout::Claude, &mut warnings, |_, path| {
            path == "skills/only"
        });
        let manifest: Value =
            serde_json::from_slice(files.get(".claude-plugin/plugin.json").unwrap()).unwrap();
        assert_eq!(manifest["skills"], serde_json::json!([]), "{warnings:?}");
        assert!(crate::agents_dir(&[files]).files.is_empty());
    }

    /// Gate re-check item 1: a Codex plugin whose only listed skill is
    /// switched off copies nothing, not its unlisted sibling: the Claude
    /// projection keeps the (now empty) `skills` list.
    #[test]
    fn a_codex_plugin_keeps_its_skills_allowlist() {
        let (_dir, store) = store();
        let mut codex = FileMap::new();
        codex
            .insert_text(
                ".codex-plugin/plugin.json",
                r#"{"name":"cx","version":"1.0.0","skills":["./skills/listed"]}"#,
            )
            .unwrap();
        for s in ["listed", "sibling"] {
            codex
                .insert_text(
                    &format!("skills/{s}/SKILL.md"),
                    format!("---\nname: {s}\ndescription: d\n---\n"),
                )
                .unwrap();
        }
        let source = store.ingest_map(&codex).unwrap();
        let disabled = BTreeSet::from(["listed".to_owned()]);
        let built = build_effective(&store, &source, Layout::Claude, &disabled).unwrap();
        let files = store.read_root(&built.plugin).unwrap();
        assert!(crate::agents_dir(&[files]).files.is_empty());
    }

    #[cfg(windows)]
    #[test]
    fn windows_effective_codex_skips_reserved_members_with_warning() {
        let (_dir, store) = store();
        let mut claude = FileMap::new();
        claude
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"p","version":"1.0.0"}"#,
            )
            .unwrap();
        claude
            .insert_text("commands/_aux_.md", "---\ndescription: Aux\n---\nbody\n")
            .unwrap();
        claude
            .insert_text(
                "agents/helper.md",
                "---\nname: con\ndescription: Con\n---\nbody\n",
            )
            .unwrap();
        claude
            .insert_text("commands/ok.md", "---\ndescription: Ok\n---\nbody\n")
            .unwrap();
        let source = store.ingest_map(&claude).unwrap();
        let built = build_effective(&store, &source, Layout::Codex, &BTreeSet::new()).unwrap();
        let files = store.read_root(&built.plugin).unwrap();
        assert!(files.contains_key("skills/ok/SKILL.md"));
        assert!(!files.contains_key("skills/aux/SKILL.md"));
        assert!(!files.contains_key("skills/con/SKILL.md"));
        assert!(
            built
                .warnings
                .iter()
                .any(|w| w.contains("command `_aux_` was skipped on Windows")),
            "{:?}",
            built.warnings
        );
        assert!(
            built
                .warnings
                .iter()
                .any(|w| w.contains("agent `con` was skipped on Windows")),
            "{:?}",
            built.warnings
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_codex_projection_keeps_surviving_command_and_agent_names() {
        let (_dir, store) = store();

        let mut claude = FileMap::new();
        claude
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"p","version":"1.0.0"}"#,
            )
            .unwrap();
        claude
            .insert_text("commands/_aux_.md", "---\ndescription: First\n---\nbody\n")
            .unwrap();
        claude
            .insert_text("commands/aux_.md", "---\ndescription: Second\n---\nbody\n")
            .unwrap();
        claude
            .insert_text(
                "agents/first.md",
                "---\nname: con\ndescription: First agent\n---\nbody\n",
            )
            .unwrap();
        claude
            .insert_text(
                "agents/second.md",
                "---\nname: con_\ndescription: Second agent\n---\nbody\n",
            )
            .unwrap();
        let source = store.ingest_map(&claude).unwrap();
        let built = build_effective(&store, &source, Layout::Codex, &BTreeSet::new()).unwrap();
        let files = store.read_root(&built.plugin).unwrap();
        assert!(!files.contains_key("skills/aux/SKILL.md"));
        assert!(files.contains_key("skills/aux-2/SKILL.md"));
        assert!(!files.contains_key("skills/con/SKILL.md"));
        assert!(files.contains_key("skills/con-2/SKILL.md"));
        assert!(
            built
                .warnings
                .iter()
                .any(|w| w.contains("command `_aux_` was skipped on Windows")),
            "{:?}",
            built.warnings
        );
        assert!(
            !built
                .warnings
                .iter()
                .any(|w| w.contains("command `aux_` was skipped on Windows")),
            "{:?}",
            built.warnings
        );
        assert!(
            built
                .warnings
                .iter()
                .any(|w| w.contains("agent `con` was skipped on Windows")),
            "{:?}",
            built.warnings
        );
        assert!(
            !built
                .warnings
                .iter()
                .any(|w| w.contains("agent `con_` was skipped on Windows")),
            "{:?}",
            built.warnings
        );

        let mut native = FileMap::new();
        native
            .insert_text(
                ".codex-plugin/plugin.json",
                r#"{"name":"n","version":"1.0.0"}"#,
            )
            .unwrap();
        native
            .insert_text("commands/_aux_.md", "---\ndescription: First\n---\nbody\n")
            .unwrap();
        native
            .insert_text("commands/aux_.md", "---\ndescription: Second\n---\nbody\n")
            .unwrap();
        let native_source = store.ingest_map(&native).unwrap();
        let native_built =
            build_effective(&store, &native_source, Layout::Codex, &BTreeSet::new()).unwrap();
        let native_files = store.read_root(&native_built.plugin).unwrap();
        assert!(!native_files.contains_key("skills/aux/SKILL.md"));
        assert!(native_files.contains_key("skills/aux-2/SKILL.md"));

        // Disabling `_aux_` or `con` keeps those Windows reserved names claimed
        // so `aux_` and `con_` remain at `aux-2` and `con-2` across layouts.
        let disabled = set(&["_aux_", "con"]);
        let claude_after = build_effective(&store, &source, Layout::Codex, &disabled).unwrap();
        let claude_after_files = store.read_root(&claude_after.plugin).unwrap();
        assert!(!claude_after_files.contains_key("skills/aux/SKILL.md"));
        assert!(claude_after_files.contains_key("skills/aux-2/SKILL.md"));
        assert!(!claude_after_files.contains_key("skills/con/SKILL.md"));
        assert!(claude_after_files.contains_key("skills/con-2/SKILL.md"));
        assert!(
            claude_after.warnings.is_empty(),
            "{:?}",
            claude_after.warnings
        );

        let native_after =
            build_effective(&store, &native_source, Layout::Codex, &set(&["_aux_"])).unwrap();
        let native_after_files = store.read_root(&native_after.plugin).unwrap();
        assert!(!native_after_files.contains_key("skills/aux/SKILL.md"));
        assert!(native_after_files.contains_key("skills/aux-2/SKILL.md"));
        assert!(
            native_after.warnings.is_empty(),
            "{:?}",
            native_after.warnings
        );

        let mut src = FileMap::new();
        src.insert_text("plugin.yaml", "name: s\ndescription: Demo\n")
            .unwrap();
        src.insert_text("commands/_aux_.md", "---\ndescription: First\n---\nbody\n")
            .unwrap();
        src.insert_text("commands/aux_.md", "---\ndescription: Second\n---\nbody\n")
            .unwrap();
        let src_ref = store.ingest_map(&src).unwrap();
        let src_after = build_effective(&store, &src_ref, Layout::Codex, &set(&["_aux_"])).unwrap();
        let src_after_files = store.read_root(&src_after.plugin).unwrap();
        assert!(!src_after_files.contains_key("skills/aux/SKILL.md"));
        assert!(src_after_files.contains_key("skills/aux-2/SKILL.md"));
        assert!(src_after.warnings.is_empty(), "{:?}", src_after.warnings);

        let mut with_skill = FileMap::new();
        with_skill
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"sk","version":"1.0.0"}"#,
            )
            .unwrap();
        with_skill
            .insert_text(
                "skills/custom/SKILL.md",
                "---\nname: aux\ndescription: Skill named aux\n---\nbody\n",
            )
            .unwrap();
        with_skill
            .insert_text("commands/aux_.md", "---\ndescription: Command\n---\nbody\n")
            .unwrap();
        let sk_ref = store.ingest_map(&with_skill).unwrap();
        let sk_after = build_effective(&store, &sk_ref, Layout::Codex, &set(&["aux"])).unwrap();
        let sk_after_files = store.read_root(&sk_after.plugin).unwrap();
        assert!(!sk_after_files.contains_key("skills/aux/SKILL.md"));
        assert!(sk_after_files.contains_key("skills/aux-2/SKILL.md"));
        assert!(sk_after.warnings.is_empty(), "{:?}", sk_after.warnings);
    }

    #[cfg(windows)]
    #[test]
    fn windows_reserved_member_warnings_escape_control_characters() {
        let (_dir, store) = store();
        let mut claude = FileMap::new();
        claude
            .insert_text(
                ".claude-plugin/plugin.json",
                r#"{"name":"p","version":"1.0.0"}"#,
            )
            .unwrap();
        claude
            .insert_text(
                "agents/helper.md",
                "---\nname: \"con\\e[\\r\\n\\0\\x7f\\u009b\"\ndescription: Agent\n---\nbody\n",
            )
            .unwrap();
        claude
            .insert_text(
                "commands/cmd.md",
                "---\nname: \"aux\\e[\\r\\n\\0\\x7f\\u009b\"\ndescription: Cmd\n---\nbody\n",
            )
            .unwrap();
        let source = store.ingest_map(&claude).unwrap();
        let built = build_effective(&store, &source, Layout::Codex, &BTreeSet::new()).unwrap();
        assert_eq!(built.warnings.len(), 2, "{:?}", built.warnings);
        for warning in &built.warnings {
            assert!(
                !warning.chars().any(char::is_control),
                "warning contains raw control character: {warning:?}"
            );
            assert!(
                warning.contains(r"\u{1b}[\r\n\u{0}\u{7f}\u{9b}"),
                "warning did not escape control characters: {warning:?}"
            );
        }
        let files = store.read_root(&built.plugin).unwrap();
        let readme = files.text("README.md").unwrap();
        assert!(
            !readme.contains('\u{1b}') && !readme.contains('\0') && !readme.contains('\u{9b}'),
            "{readme:?}"
        );
    }
}
