//! The `.agents/` folder Antigravity (`agy`) reads in a workspace folder.
//!
//! `agy` loads `skills/<name>/SKILL.md` from plugin folders
//! `.agents/plugins/<dir>/` that have a `plugin.json`, and does not follow
//! symlinks there (checked against the live `agy` CLI).
//! [`agents_dir`] turns a selection's effective roots
//! (switched-off members and MCP already removed by `build_effective`) into
//! the files of that folder. It is an **allowlist**: the output holds only
//!
//! * the folders of the skills the plugin selects, copied to
//!   `.agents/plugins/<plugin>/skills/<dir>/`, and
//! * one `plugin.json` per plugin, generated from the plugin's name, version
//!   and description (never copied: a manifest can declare hooks and MCP
//!   servers).
//!
//! Nothing else of a plugin is copied: no hooks, MCP files, commands, agents,
//! rules or other files, so none of them needs to be matched by name. Each
//! plugin with files left out gets one line in [`AgentsDir::skipped`] naming
//! what it loses.
//!
//! Skill markers (`SKILL.md`) are matched without letter case. A selected
//! skill is copied only when its folder holds exactly one marker; a skill
//! whose folder is the plugin root is not copied. Every file goes with the
//! deepest folder above it that holds a marker, so a nested skill inside a
//! selected one is copied only when it is selected itself. An empty `skills`
//! list in a manifest selects no skill (no fallback to the default
//! `skills/` folder). A file inside a selected skill whose path has a part
//! that is not ASCII is left out and named with its escaped path, so ASCII
//! case folding is exact on a case-insensitive volume. Paths that differ only
//! in letter case never share a place, and no output file is placed twice.
//! Names in warnings are escaped.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use crate::filemap::{FileMap, FileMapExt};
use crate::layout::Layout;
use crate::mcp::{is_agents_mcp_file, referenced_mcp_configs, validate_agents_mcp_paths};
use crate::plugin::{Manifest, Skill, SkillIndex, manifest_paths, parse_manifest_layout};

/// Paths named one by one in a warning; the rest are counted.
const MAX_NAMED_PATHS: usize = 20;

/// The files of one `.agents/` folder, and what was left out.
#[derive(Debug, Default)]
pub struct AgentsDir {
    /// Paths relative to the folder that contains `.agents/`.
    pub files: FileMap,
    /// One line per plugin part that was not copied, for a warning.
    pub skipped: Vec<String>,
    /// A plugin name conflict prevents the entire selection from being copied.
    pub conflict: Option<String>,
}

/// Places already used: lower-cased path -> (path as written, is a folder).
type Taken = BTreeMap<String, (String, bool)>;

/// Projects effective roots (Claude layout, or `agy` layout) into one
/// `.agents/` folder. Deterministic: the same roots in the same order give
/// the same files. A plugin that cannot be projected is named in
/// [`AgentsDir::skipped`].
#[must_use]
pub fn agents_dir(plugins: &[FileMap]) -> AgentsDir {
    let mut out = AgentsDir::default();
    let mut taken = Taken::new();
    let mut names = BTreeSet::new();
    for files in plugins {
        let index = SkillIndex::new(files);
        let placed = parse(files, &index).and_then(|plugin| {
            let name = &plugin.name;
            let folded = name.to_ascii_lowercase();
            if folded == crate::BUILTIN_PLUGIN_NAME && name != crate::BUILTIN_PLUGIN_NAME {
                out.conflict = Some(format!(
                    "plugin `{name}` conflicts with the built-in plugin name"
                ));
                return Ok(());
            }
            if !names.insert(folded) {
                out.conflict = Some(format!(
                    "plugin `{}`: another plugin has the same name (letter case ignored)",
                    name.escape_default()
                ));
                return Ok(());
            }
            place_plugin(files, &index, &plugin, &mut taken, &mut out).map(drop)
        });
        if let Some(conflict) = out.conflict.take() {
            return AgentsDir {
                conflict: Some(conflict),
                ..AgentsDir::default()
            };
        }
        if let Err(reason) = placed {
            out.skipped.push(reason);
        }
    }
    out
}

/// What the projection needs from either manifest layout.
struct Parsed {
    name: String,
    version: Option<String>,
    description: Option<String>,
    /// Plugin-relative folders of the selected skills; `""` is the root.
    skills: BTreeSet<String>,
    /// Kinds the plugin declares that Antigravity does not get.
    lost: BTreeSet<&'static str>,
}

pub(crate) fn retain_projected_skills(
    files: &FileMap,
    index: &SkillIndex<'_>,
    manifest: &Manifest,
    skills: &mut Vec<Skill>,
) {
    if skills.is_empty() {
        return;
    }
    let plugin = Parsed {
        name: manifest.name.clone(),
        version: manifest.version.clone(),
        description: manifest.description.clone(),
        skills: skills.iter().map(|skill| skill.dir.clone()).collect(),
        lost: BTreeSet::new(),
    };
    let mut out = AgentsDir::default();
    let Ok(placed) = place_plugin(files, index, &plugin, &mut Taken::new(), &mut out) else {
        skills.clear();
        return;
    };
    skills.retain(|skill| {
        placed.get(skill.dir.as_str()).is_some_and(|dest| {
            index.unique_marker(&skill.dir).is_some_and(|marker| {
                out.files
                    .contains_key(format!("{dest}{}", &marker[skill.dir.len()..]).as_str())
            })
        })
    });
}

/// The skill folders a Claude manifest selects: each listed path (default
/// `skills`) that holds a marker, else its child folders that hold one. A
/// `skills` list with no path left (all switched off) selects none.
fn listed_skills(manifest: &Value, index: &SkillIndex<'_>) -> BTreeSet<String> {
    let declared = manifest.get("skills");
    manifest_paths(declared, declared.is_none().then_some("skills"))
        .iter()
        .flat_map(|root| index.dirs(root))
        .map(|dir| (*dir).to_owned())
        .collect()
}

fn parse(files: &FileMap, index: &SkillIndex<'_>) -> Result<Parsed, String> {
    let marker = Layout::Claude.marker_path();
    if files.contains_key(marker) {
        let plugin = parse_manifest_layout(files, Layout::Claude, index)
            .map_err(|e| format!("a plugin: {e}"))?;
        let manifest: Value = files
            .get(marker)
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(Value::Null);
        let lost = [
            ("commands", !plugin.commands.is_empty()),
            ("agents", !plugin.agents.is_empty()),
            ("hooks", !plugin.hooks.is_empty()),
        ]
        .into_iter()
        .filter_map(|(kind, has)| has.then_some(kind))
        .collect();
        // Only skills the catalog lists too (so they can be switched off):
        // listed by the manifest and parsed from a readable marker. A folder
        // with no marker or several stays, to be named as skipped.
        let parsed: BTreeSet<&str> = plugin.skills.iter().map(|s| s.dir.as_str()).collect();
        let skills = listed_skills(&manifest, index)
            .into_iter()
            .filter(|dir| index.count(dir) != 1 || parsed.contains(dir.as_str()))
            .collect();
        return Ok(Parsed {
            skills,
            name: plugin.manifest.name,
            version: plugin.manifest.version,
            description: plugin.manifest.description,
            lost,
        });
    }
    let (path, bytes) = Layout::Agy
        .manifest_path(files)
        .and_then(|path| files.get(path).map(|bytes| (path, bytes)))
        .ok_or("a plugin: no `.claude-plugin/plugin.json`, `plugin.json` or `.antigravity-plugin/plugin.json`")?;
    let manifest: Value =
        serde_json::from_slice(bytes).map_err(|e| format!("a plugin: `{path}`: {e}"))?;
    let plugin =
        parse_manifest_layout(files, Layout::Agy, index).map_err(|e| format!("a plugin: {e}"))?;
    let text = |key: &str| {
        manifest
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
    };
    let lost = [("hooks", "hooks"), ("mcpServers", "MCP servers")]
        .into_iter()
        .filter(|(key, _)| manifest.get(*key).is_some())
        .map(|(_, kind)| kind)
        .collect();
    Ok(Parsed {
        version: text("version"),
        description: text("description"),
        skills: plugin.skills.into_iter().map(|skill| skill.dir).collect(),
        lost,
        name: plugin.manifest.name,
    })
}

/// Claims `path` (and every folder above it) for this plugin: `false` when
/// it, or a folder above it, is taken under another letter case or as the
/// other kind (file or folder), or when the file is already placed.
fn claim(global: &Taken, local: &mut Taken, path: &str, is_dir: bool) -> bool {
    let mut places: Vec<(&str, bool)> = path
        .match_indices('/')
        .map(|(i, _)| (&path[..i], true))
        .collect();
    places.push((path, is_dir));
    for (place, dir) in places {
        let key = place.to_ascii_lowercase();
        match local.get(&key).or_else(|| global.get(&key)) {
            Some((written, was_dir)) if written != place || *was_dir != dir || !dir => {
                return false;
            }
            Some(_) => {}
            None => {
                local.insert(key, (place.to_owned(), dir));
            }
        }
    }
    true
}

fn place_plugin<'a>(
    files: &FileMap,
    index: &SkillIndex<'_>,
    plugin: &'a Parsed,
    taken: &mut Taken,
    out: &mut AgentsDir,
) -> Result<HashMap<&'a str, String>, String> {
    let name = plugin.name.as_str();
    if !is_folder_name(name) {
        return Err(format!(
            "plugin `{}`: its name is not a plain folder name",
            name.escape_default()
        ));
    }
    let base = format!(".agents/plugins/{name}");
    let mut local = Taken::new();
    if taken.contains_key(&base.to_ascii_lowercase()) || !claim(taken, &mut local, &base, true) {
        return Err(format!(
            "plugin `{name}`: another plugin has the same name (letter case ignored)"
        ));
    }
    let mut skipped = Vec::new();

    // Source skill folder -> destination folder, for each copied skill.
    let mut copied: HashMap<&str, String> = HashMap::new();
    for dir in &plugin.skills {
        let skill = dir.escape_default();
        if dir.is_empty() {
            skipped.push(format!(
                "plugin `{name}`: its root is a skill; Antigravity gets skill folders only, so \
                 the root was not copied"
            ));
            continue;
        }
        let count = index.count(dir);
        if count != 1 {
            skipped.push(format!(
                "plugin `{name}`: skill `{skill}` not copied: its folder has {count} \
                 `SKILL.md` files (letter case ignored), not one"
            ));
            continue;
        }
        let dir_name = dir.rsplit_once('/').map_or(dir.as_str(), |(_, n)| n);
        let dest = format!("{base}/skills/{dir_name}");
        let free = is_folder_name(dir_name)
            && !taken.contains_key(&dest.to_ascii_lowercase())
            && !local.contains_key(&dest.to_ascii_lowercase())
            && claim(taken, &mut local, &dest, true);
        if !free {
            skipped.push(format!(
                "plugin `{name}`: skill `{skill}` not copied: its folder name is not plain or \
                 is taken (letter case ignored)"
            ));
            continue;
        }
        copied.insert(dir.as_str(), dest);
    }
    if copied.is_empty() {
        skipped.push(format!(
            "plugin `{name}`: no selected skill to copy; Antigravity gets nothing of it"
        ));
        out.skipped.extend(skipped);
        return Ok(copied);
    }

    let mut placed = FileMap::new();
    let mut non_ascii = Vec::new();
    let mut left = 0usize;
    let mcp_configs = referenced_mcp_configs(files);
    validate_agents_mcp_paths(&mcp_configs).map_err(|error| format!("plugin `{name}`: {error}"))?;
    for (path, bytes) in files {
        if is_agents_mcp_file(&mcp_configs, path) {
            left += 1;
            continue;
        }
        let path = path.as_str();
        // The deepest marker folder above a file decides: a file of a nested
        // skill that is not selected is not copied with its outer skill.
        let Some((src, dst)) = index.owner(path).and_then(|d| copied.get_key_value(d)) else {
            if path != Layout::Claude.marker_path() && !Layout::Agy.marker_paths().contains(&path) {
                left += 1;
            }
            continue;
        };
        if !path.is_ascii() {
            non_ascii.push(format!("`{}`", path.escape_default()));
            continue;
        }
        let dest = format!("{dst}{}", &path[src.len()..]);
        if !claim(taken, &mut local, &dest, false) {
            return Err(format!(
                "plugin `{name}`: `{}` clashes with another file or folder (letter case \
                 ignored) or is placed twice",
                path.escape_default()
            ));
        }
        placed
            .insert_bytes(&dest, bytes.clone())
            .map_err(|e| format!("plugin `{name}`: {e}"))?;
    }
    let mut manifest = serde_json::Map::new();
    manifest.insert("name".into(), name.into());
    for (key, value) in [
        ("version", &plugin.version),
        ("description", &plugin.description),
    ] {
        if let Some(value) = value {
            manifest.insert(key.into(), value.as_str().into());
        }
    }
    let path = format!("{base}/plugin.json");
    if !claim(taken, &mut local, &path, false) {
        return Err(format!(
            "plugin `{name}`: its `plugin.json` clashes with a skill file"
        ));
    }
    placed
        .insert_text(&path, Value::Object(manifest).to_string())
        .map_err(|e| format!("plugin `{name}`: {e}"))?;

    out.files.extend(placed);
    taken.extend(local);
    out.skipped.extend(skipped);
    if left > 0 || !plugin.lost.is_empty() {
        let kinds: Vec<&str> = plugin.lost.iter().copied().collect();
        let kinds = if kinds.is_empty() {
            String::new()
        } else {
            format!(" (it loses its {})", kinds.join(", "))
        };
        out.skipped.push(format!(
            "plugin `{name}`: Antigravity gets only its selected skills; {left} other files \
             were not copied{kinds}"
        ));
    }
    if !non_ascii.is_empty() {
        let more = non_ascii.len().saturating_sub(MAX_NAMED_PATHS);
        non_ascii.truncate(MAX_NAMED_PATHS);
        let tail = if more > 0 {
            format!(" and {more} more")
        } else {
            String::new()
        };
        out.skipped.push(format!(
            "plugin `{name}`: files with a name that is not ASCII were not copied: {}{tail}",
            non_ascii.join(", ")
        ));
    }
    Ok(copied)
}

/// A name usable as one folder name: no separators, no leading dot.
fn is_folder_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::Plugin;

    fn map(entries: &[(&str, &str)]) -> FileMap {
        let mut files = FileMap::new();
        for (path, text) in entries {
            files.insert_text(path, *text).unwrap();
        }
        files
    }

    fn paths(files: &FileMap) -> Vec<&str> {
        files.keys().map(crate::RelPath::as_str).collect()
    }

    /// The allowlist: only the selected skill folders (also from a
    /// manifest's own path) and a generated `plugin.json` are copied; the
    /// warning names what the plugin loses.
    #[test]
    fn only_selected_skill_folders_are_copied() {
        let out = agents_dir(&[map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"tools","version":"1.2.0","description":"d","skills":["./skills/fmt","./extra/lint"]}"#,
            ),
            (
                "plugin.json",
                r#"{"name":"tools","hooks":{"PreToolUse":[]}}"#,
            ),
            ("skills/fmt/SKILL.md", "---\nname: fmt\n---\nbody"),
            ("skills/fmt/scripts/run.sh", "#!/bin/sh\n"),
            ("skills/off/SKILL.md", "---\nname: off\n---\n"),
            ("extra/lint/SKILL.md", "---\nname: lint\n---\n"),
            ("scripts/helper.py", "print(1)"),
            ("commands/go.md", "---\ndescription: go\n---\n"),
            ("agents/rev.md", "---\nname: rev\n---\n"),
            (
                "hooks/hooks.json",
                r#"{"hooks":{"PreToolUse":[{"hooks":[{"type":"command","command":"x"}]}]}}"#,
            ),
            (".mcp.json", "{}"),
        ])]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/tools/plugin.json",
                ".agents/plugins/tools/skills/fmt/SKILL.md",
                ".agents/plugins/tools/skills/fmt/scripts/run.sh",
                ".agents/plugins/tools/skills/lint/SKILL.md",
            ]
        );
        let manifest: Value =
            serde_json::from_slice(out.files.get(".agents/plugins/tools/plugin.json").unwrap())
                .unwrap();
        assert_eq!(
            manifest,
            serde_json::json!({"name":"tools","version":"1.2.0","description":"d"}),
            "generated, never the source manifest"
        );
        assert_eq!(
            out.skipped,
            [
                "plugin `tools`: Antigravity gets only its selected skills; 6 other files were \
                 not copied (it loses its agents, commands, hooks)"
            ]
        );
    }

    /// The bypasses of the old denylist copy nothing now: case-variant MCP
    /// and hook files, a hook name with a trailing space, an unselected skill
    /// with a lower-case `skill.md` marker, and a plugin whose only skill
    /// was switched off (an empty `skills` list has no default fallback).
    #[test]
    fn old_denylist_bypasses_copy_nothing() {
        let bypass = map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"b","skills":["./skills/ok"]}"#,
            ),
            ("skills/ok/SKILL.md", "---\nname: ok\n---\n"),
            (".MCP.json", "{}"),
            ("MCP_Config.json", "{}"),
            ("Hooks.json", "{}"),
            ("hooks.json ", "{}"),
            ("skills/sneaky/skill.md", "---\nname: sneaky\n---\n"),
        ]);
        let switched_off = map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"off","skills":[]}"#,
            ),
            ("skills/other/SKILL.md", "---\nname: other\n---\n"),
        ]);
        let out = agents_dir(&[bypass, switched_off]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/b/plugin.json",
                ".agents/plugins/b/skills/ok/SKILL.md",
            ]
        );
        assert_eq!(
            out.skipped,
            [
                "plugin `b`: Antigravity gets only its selected skills; 5 other files were not \
                 copied",
                "plugin `off`: no selected skill to copy; Antigravity gets nothing of it",
            ]
        );
    }

    /// A selected skill is copied only with exactly one marker (letter case
    /// ignored); a skill that is the plugin root is not copied; both are
    /// named.
    #[test]
    fn ambiguous_markers_and_root_skills_are_named() {
        let out = agents_dir(&[map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"m","skills":["./","./skills"]}"#,
            ),
            ("SKILL.md", "---\nname: root\n---\n"),
            ("skills/two/SKILL.md", "---\nname: two\n---\n"),
            ("skills/two/skill.md", "x"),
            ("skills/one/SKILL.md", "---\nname: one\n---\n"),
        ])]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/m/plugin.json",
                ".agents/plugins/m/skills/one/SKILL.md",
            ]
        );
        assert_eq!(out.skipped.len(), 3, "{:?}", out.skipped);
        assert!(
            out.skipped[0].contains("its root is a skill"),
            "{:?}",
            out.skipped
        );
        assert!(out.skipped[1].contains("skill `skills/two` not copied: its folder has 2"));
        assert!(out.skipped[2].contains("3 other files"));
    }

    /// A root with only an `agy` manifest: its skills are copied, its
    /// manifest is generated (never copied), the rest is left out.
    #[test]
    fn agy_layout_plugins_are_projected() {
        for marker in ["plugin.json", ".antigravity-plugin/plugin.json"] {
            let files = map(&[
                (
                    marker,
                    r#"{"name":"native","hooks":{},"mcpServers":{"x":{}}}"#,
                ),
                ("skills/a/SKILL.md", "---\nname: a\n---\n"),
                ("rules/r.md", "rule"),
                ("hooks.json", "{}"),
            ]);
            let parsed = Plugin::detect(&files).expect("catalog recognizes a native agy manifest");
            assert_eq!(parsed.manifest.name, "native");
            assert_eq!(
                parsed
                    .skills
                    .iter()
                    .map(|skill| skill.name.as_str())
                    .collect::<Vec<_>>(),
                ["a"]
            );
            assert!(parsed.hooks.is_empty() && parsed.mcp_servers.is_empty());
            let out = agents_dir(&[files]);
            assert_eq!(
                paths(&out.files),
                [
                    ".agents/plugins/native/plugin.json",
                    ".agents/plugins/native/skills/a/SKILL.md",
                ]
            );
            assert_eq!(
                out.files.text(".agents/plugins/native/plugin.json"),
                Some(r#"{"name":"native"}"#)
            );
            assert_eq!(
                out.skipped,
                [
                    "plugin `native`: Antigravity gets only its selected skills; 2 other files were \
                     not copied (it loses its MCP servers, hooks)"
                ]
            );
        }
    }

    /// Names that differ only in letter case never share a place: the later
    /// plugin (selection order) or skill (folder path order) is left out, and a
    /// plugin whose skill files clash is refused.
    #[test]
    fn copy_excludes_case_variants_of_declared_mcp_files() {
        for marker in [Layout::Agy.marker_path(), Layout::Claude.marker_path()] {
            let out = agents_dir(&[map(&[
                (
                    marker,
                    r#"{"name":"kit","mcpServers":"skills/x/secrets.json"}"#,
                ),
                ("skills/x/Secrets.json", "{}"),
                ("skills/x/SKILL.md", "A skill."),
            ])]);
            assert_eq!(
                paths(&out.files),
                [
                    ".agents/plugins/kit/plugin.json",
                    ".agents/plugins/kit/skills/x/SKILL.md"
                ]
            );
        }
    }

    #[test]
    fn case_only_differences_never_overwrite() {
        let first = map(&[
            (".claude-plugin/plugin.json", r#"{"name":"Tools"}"#),
            ("skills/Lint/SKILL.md", "first"),
        ]);
        let second = map(&[
            (".claude-plugin/plugin.json", r#"{"name":"tools"}"#),
            ("skills/x/SKILL.md", "second"),
        ]);
        let skills = map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"pair","skills":["./a/fmt","./b/FMT"]}"#,
            ),
            ("a/fmt/SKILL.md", "lower"),
            ("b/FMT/SKILL.md", "upper"),
        ]);
        let files = map(&[
            (".claude-plugin/plugin.json", r#"{"name":"docs"}"#),
            ("skills/d/SKILL.md", "d"),
            ("skills/d/Ref/a.md", "a"),
            ("skills/d/ref/b.md", "b"),
        ]);
        let conflict = agents_dir(&[first, second]);
        assert!(conflict.files.is_empty());
        assert!(conflict.conflict.unwrap().contains("same name"));
        let out = agents_dir(&[skills, files]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/pair/plugin.json",
                ".agents/plugins/pair/skills/fmt/SKILL.md",
            ]
        );
        assert_eq!(out.skipped.len(), 3, "{:?}", out.skipped);
        assert!(
            out.skipped[0].contains("skill `b/FMT`"),
            "skill folders sort by path"
        );
        assert!(out.skipped[2].contains("`docs`") && out.skipped[2].contains("letter case"));
    }

    /// An output file is never placed twice, within or across plugins.
    #[test]
    fn a_second_claim_of_an_output_file_is_refused() {
        let (mut global, mut local) = (Taken::new(), Taken::new());
        assert!(claim(&global, &mut local, "a/b.md", false));
        assert!(
            !claim(&global, &mut local, "a/b.md", false),
            "same file twice"
        );
        assert!(
            claim(&global, &mut local, "a/c.md", false),
            "same folder twice"
        );
        global.append(&mut local);
        assert!(
            !claim(&global, &mut local, "a/b.md", false),
            "across plugins"
        );
    }

    /// A file in a selected skill whose path has a part that is not ASCII
    /// is never copied and is named with its plugin and escaped path; past
    /// 20 the rest are counted.
    #[test]
    fn non_ascii_files_are_named_in_the_warning() {
        let mut entries = vec![
            (
                ".claude-plugin/plugin.json".to_owned(),
                r#"{"name":"many"}"#.to_owned(),
            ),
            ("skills/s/SKILL.md".to_owned(), "s".to_owned()),
            ("skills/s/hook\u{17f}.json".to_owned(), "{}".to_owned()),
        ];
        entries.extend((0..21).map(|n| (format!("skills/s/n\u{e9}{n:02}.md"), "x".to_owned())));
        let entries: Vec<(&str, &str)> = entries
            .iter()
            .map(|(p, t)| (p.as_str(), t.as_str()))
            .collect();
        let out = agents_dir(&[map(&entries)]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/many/plugin.json",
                ".agents/plugins/many/skills/s/SKILL.md",
            ]
        );
        assert_eq!(out.skipped.len(), 1, "{:?}", out.skipped);
        let line = &out.skipped[0];
        assert!(line.starts_with("plugin `many`: files with a name that is not ASCII"));
        assert!(line.contains("`skills/s/hook\\u{17f}.json`"), "{line}");
        assert!(line.contains("`skills/s/n\\u{e9}00.md`"), "{line}");
        assert!(!line.contains("n\\u{e9}19"), "{line}");
        assert!(line.ends_with(" and 2 more"), "{line}");
        assert!(line.is_ascii(), "the warning itself is plain ASCII");
    }

    /// Bad names and unparseable roots are skipped. Duplicate names prevent the copy.
    #[test]
    fn unusable_plugins_are_reported() {
        let ok = map(&[
            (".claude-plugin/plugin.json", r#"{"name":"a"}"#),
            ("skills/s/SKILL.md", "s"),
        ]);
        let conflict = agents_dir(&[ok.clone(), ok.clone()]);
        assert!(conflict.files.is_empty());
        assert!(conflict.conflict.unwrap().contains("same name"));
        let out = agents_dir(&[
            ok,
            map(&[(".claude-plugin/plugin.json", r#"{"name":"../up"}"#)]),
            map(&[("README.md", "no manifest")]),
        ]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/a/plugin.json",
                ".agents/plugins/a/skills/s/SKILL.md",
            ]
        );
        assert_eq!(out.skipped.len(), 2, "{:?}", out.skipped);
        assert!(out.skipped[0].contains("not a plain folder name"));
    }

    /// Markers are matched without letter case (a listed
    /// folder with a lower-case `skill.md` is a skill), and a nested skill
    /// inside a selected skill is copied only when it is selected itself.
    #[test]
    fn markers_ignore_case_and_nested_skills_need_their_own_selection() {
        let out = agents_dir(&[map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"n","skills":["./skills/outer","./skills/lower"]}"#,
            ),
            ("skills/outer/SKILL.md", "outer"),
            ("skills/outer/ref.md", "ref"),
            ("skills/outer/inner/SKILL.md", "inner"),
            ("skills/outer/inner/x.md", "x"),
            ("skills/lower/skill.md", "lower"),
        ])]);
        assert_eq!(
            paths(&out.files),
            [
                ".agents/plugins/n/plugin.json",
                ".agents/plugins/n/skills/lower/skill.md",
                ".agents/plugins/n/skills/outer/SKILL.md",
                ".agents/plugins/n/skills/outer/ref.md",
            ]
        );
        assert_eq!(
            out.skipped,
            [
                "plugin `n`: Antigravity gets only its selected skills; 2 other files were not \
              copied"
            ]
        );
    }

    /// Escape control characters in a skill folder name in the warning.
    #[test]
    fn skill_names_are_escaped_in_warnings() {
        let out = agents_dir(&[map(&[
            (".claude-plugin/plugin.json", r#"{"name":"e"}"#),
            ("skills/bad\u{7}\u{1b}[2J/SKILL.md", "x"),
        ])]);
        assert_eq!(out.skipped.len(), 2, "{:?}", out.skipped);
        assert!(
            out.skipped[0].contains("skill `skills/bad\\u{7}\\u{1b}[2J`"),
            "{:?}",
            out.skipped
        );
        assert!(out.skipped.iter().all(|l| !l.chars().any(char::is_control)));
    }

    /// Gate item 1: an absolute `skills` declaration selects nothing (the
    /// parser's rule), it is not read as a relative path.
    #[test]
    fn an_absolute_skills_declaration_selects_nothing() {
        let out = agents_dir(&[map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"abs","skills":["/skills/x"]}"#,
            ),
            ("skills/x/SKILL.md", "x"),
        ])]);
        assert_eq!(paths(&out.files), Vec::<&str>::new());
        assert_eq!(
            out.skipped,
            ["plugin `abs`: no selected skill to copy; Antigravity gets nothing of it"]
        );
    }

    /// Gate re-check item 1: a manifest path is not trimmed (`" ."` is not
    /// the plugin root), and a listed skill the parser does not list (an
    /// empty marker) is not copied.
    #[test]
    fn only_listed_and_parsed_skills_are_copied() {
        let out = agents_dir(&[map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"t","skills":[" ."]}"#,
            ),
            ("SKILL.md", "---\nname: root\n---\n"),
            ("skills/a/SKILL.md", "---\nname: a\n---\n"),
        ])]);
        assert_eq!(paths(&out.files), Vec::<&str>::new());
        assert_eq!(
            out.skipped,
            ["plugin `t`: no selected skill to copy; Antigravity gets nothing of it"],
            "` .` is not read as the plugin root"
        );
        let out = agents_dir(&[map(&[
            (".claude-plugin/plugin.json", r#"{"name":"e"}"#),
            ("skills/empty/SKILL.md", ""),
        ])]);
        assert_eq!(paths(&out.files), Vec::<&str>::new());
    }

    /// Gate re-check 2 item 4: an `agy` manifest follows the same rule as a
    /// Claude one: `skills: []` selects none, an unlisted or empty skill is
    /// not copied; and a declared path with two markers is a skill that is
    /// skipped, not a container whose children are read.
    #[test]
    fn agy_manifests_and_ambiguous_containers_follow_the_catalog_rule() {
        let none = map(&[
            ("plugin.json", r#"{"name":"none","skills":[]}"#),
            ("skills/a/SKILL.md", "---\nname: a\n---\n"),
        ]);
        let empty = map(&[
            ("plugin.json", r#"{"name":"empty"}"#),
            ("skills/e/SKILL.md", ""),
        ]);
        let container = map(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"box","skills":["./kit"]}"#,
            ),
            ("kit/SKILL.md", "one"),
            ("kit/skill.md", "two"),
            ("kit/inner/SKILL.md", "---\nname: inner\n---\n"),
        ]);
        let out = agents_dir(&[none, empty, container.clone()]);
        assert_eq!(paths(&out.files), Vec::<&str>::new());
        let parsed = Plugin::parse(&container, Layout::Claude).unwrap();
        assert!(
            parsed.skills.is_empty(),
            "the catalog reads `kit` the same way"
        );
    }
}
