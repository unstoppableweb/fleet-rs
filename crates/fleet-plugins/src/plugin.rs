//! The parsed [`Plugin`] model: manifest plus an inventory of what the plugin
//! provides.

use std::collections::{BTreeSet, HashMap};

use serde_json::Value;

use crate::error::PluginError;
use crate::filemap::{FileMap, FileMapExt};
use crate::frontmatter;
use crate::layout::{Layout, detect_layouts};
use crate::mcp::{McpServer, parse_servers};
use crate::path::resolve_within;
use crate::source::SourceConfig;

/// Manifest fields fleet cares about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// Plugin name (the namespace for `plugin:member` invocations).
    pub name: String,
    /// Version string, if declared.
    pub version: Option<String>,
    /// One-line description, if declared.
    pub description: Option<String>,
}

/// A skill directory with a `SKILL.md` marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skill {
    /// `name` from frontmatter, else the directory name.
    pub name: String,
    /// Frontmatter `description` (trimmed); empty when absent.
    pub description: String,
    /// Plugin-relative directory holding `SKILL.md` (`""` = plugin root).
    pub dir: String,
    /// `disable-model-invocation`, when present and boolean.
    pub disable_model_invocation: Option<bool>,
    /// `user-invocable`, when present and boolean.
    pub user_invocable: Option<bool>,
}

impl Skill {
    /// Final component of [`Self::dir`].
    #[must_use]
    pub fn dir_name(&self) -> &str {
        self.dir.rsplit_once('/').map_or(&self.dir, |(_, n)| n)
    }
}

/// A command or agent markdown file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    /// Frontmatter `name` (agents; commands in Claude layouts), else the file stem.
    pub name: String,
    /// Frontmatter `description` (trimmed); empty when absent.
    pub description: String,
    /// Plugin-relative path of the markdown file.
    pub path: String,
}

/// One configured hook command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookEntry {
    /// Event name, e.g. `PreToolUse`.
    pub event: String,
    /// Tool matcher, if any.
    pub matcher: Option<String>,
    /// Hook type (`command` by default).
    pub kind: String,
    /// The command line, if `kind == "command"`.
    pub command: Option<String>,
}

/// Everything fleet knows about a plugin without running it.
#[derive(Debug, Clone, PartialEq)]
pub struct Plugin {
    /// The layout this was parsed as.
    pub layout: Layout,
    /// Manifest fields.
    pub manifest: Manifest,
    /// Skills, sorted by name.
    pub skills: Vec<Skill>,
    /// Commands, sorted by name (Source layout) or path.
    pub commands: Vec<Member>,
    /// Agents, sorted by name (Source layout) or path.
    pub agents: Vec<Member>,
    /// Hook entries (declared, not executed).
    pub hooks: Vec<HookEntry>,
    /// MCP servers (secrets included; do not log).
    pub mcp_servers: Vec<McpServer>,
    /// Non-fatal parse problems.
    pub warnings: Vec<String>,
}

impl Plugin {
    /// Parses `files` as `layout`.
    pub fn parse(files: &FileMap, layout: Layout) -> Result<Self, PluginError> {
        match layout {
            Layout::Source => parse_source(files),
            Layout::Claude | Layout::Codex | Layout::Agy => {
                let index = SkillIndex::new(files);
                let mut plugin = parse_manifest_layout(files, layout, &index)?;
                if layout == Layout::Agy {
                    crate::agents_dir::retain_projected_skills(
                        files,
                        &index,
                        &plugin.manifest,
                        &mut plugin.skills,
                    );
                }
                Ok(plugin)
            }
        }
    }

    /// Detects the single layout of `files` and parses it. Fails with
    /// [`PluginError::UnrecognizedLayout`] when there is none; when several
    /// are present the first in Claude, Codex, Source, Antigravity order wins (use
    /// [`Self::parse`] to choose).
    pub fn detect(files: &FileMap) -> Result<Self, PluginError> {
        let layout = detect_layouts(files)
            .iter()
            .next()
            .ok_or(PluginError::UnrecognizedLayout)?;
        Self::parse(files, layout)
    }
}

// ── Source layout ──

fn parse_source(files: &FileMap) -> Result<Plugin, PluginError> {
    let yaml_text = files
        .text("plugin.yaml")
        .ok_or(PluginError::MissingManifest(Layout::Source))?;
    let config = SourceConfig::parse(yaml_text).map_err(|reason| PluginError::InvalidManifest {
        layout: Layout::Source,
        path: "plugin.yaml",
        reason,
    })?;
    let mut warnings = Vec::new();
    let mut skills = Vec::new();
    for dir in child_dirs(files, "skills") {
        let skill_path = format!("skills/{dir}/SKILL.md");
        let Some(text) = files.text(&skill_path) else {
            return Err(PluginError::MissingSkillFile(format!("skills/{dir}")));
        };
        skills.push(skill_from(text, &format!("skills/{dir}"), &dir, true));
    }
    skills.sort_by(|a, b| a.name.cmp(&b.name));
    let commands = markdown_members(files, "commands", true, false);
    let agents = markdown_members(files, "agents", true, true);
    let mut mcp_servers = Vec::new();
    for path in [".mcp.json", "mcp/.mcp.json"] {
        // agent-plugins prefers `.mcp.json` and only falls back to `mcp/.mcp.json`.
        if let Some(bytes) = files.get(path) {
            read_mcp(bytes, &mut mcp_servers, &mut warnings);
            break;
        }
    }
    Ok(Plugin {
        layout: Layout::Source,
        manifest: Manifest {
            name: config.name.clone(),
            version: config.version.clone(),
            description: config.description.clone(),
        },
        skills,
        commands,
        agents,
        hooks: Vec::new(),
        mcp_servers,
        warnings,
    })
}

// ── JSON manifest layouts ──

pub(crate) fn parse_manifest_layout(
    files: &FileMap,
    layout: Layout,
    index: &SkillIndex<'_>,
) -> Result<Plugin, PluginError> {
    let path = layout
        .manifest_path(files)
        .ok_or(PluginError::MissingManifest(layout))?;
    let bytes = files
        .get(path)
        .ok_or(PluginError::MissingManifest(layout))?;
    let invalid = |reason: String| PluginError::InvalidManifest {
        layout,
        path,
        reason,
    };
    let manifest_json: Value = serde_json::from_slice(bytes).map_err(|e| invalid(e.to_string()))?;
    let obj = manifest_json
        .as_object()
        .ok_or_else(|| invalid("not a JSON object".into()))?;
    let name = obj
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .ok_or_else(|| invalid("missing string field `name`".into()))?
        .to_owned();
    let text = |key: &str| obj.get(key).and_then(Value::as_str).map(str::to_owned);
    let manifest = Manifest {
        name,
        version: text("version"),
        description: text("description"),
    };

    let mut warnings = Vec::new();
    let mut skills = Vec::new();
    let mut seen_skill_dirs = BTreeSet::new();
    let declared_skills = obj.get("skills");
    let default_skills = (layout != Layout::Agy || declared_skills.is_none()).then_some("skills");
    for root in manifest_paths(declared_skills, default_skills) {
        #[cfg(test)]
        tests::record_skill_lookup(1, 0);
        // A configured path may be a skill itself or a directory of skills.
        // Any marker makes it a skill (an ambiguous one is skipped below),
        // never a container: the agy copy reads it the same way.
        for &dir in index.dirs(&root) {
            if layout == Layout::Agy && dir.is_empty() {
                continue;
            }
            if !seen_skill_dirs.insert(dir) {
                continue;
            }
            let Some(text) = index
                .unique_marker(dir)
                .and_then(|marker| files.text(marker))
            else {
                continue;
            };
            if text.is_empty() {
                continue;
            }
            let fallback = dir.rsplit_once('/').map_or(dir, |(_, name)| name);
            skills.push(skill_from(text, dir, fallback, false));
        }
    }
    skills.sort_by(|a, b| a.name.cmp(&b.name));

    if layout == Layout::Agy {
        let mut names = BTreeSet::new();
        let mut destinations = BTreeSet::new();
        for skill in &skills {
            if !names.insert(skill.name.to_ascii_lowercase())
                || !destinations.insert(skill.dir_name().to_ascii_lowercase())
            {
                return Err(PluginError::ConflictingNativeSkill(skill.dir.clone()));
            }
        }
        return Ok(Plugin {
            layout,
            manifest,
            skills,
            commands: Vec::new(),
            agents: Vec::new(),
            hooks: Vec::new(),
            mcp_servers: Vec::new(),
            warnings,
        });
    }

    let members = |key: &str, default: &str| -> Vec<Member> {
        let mut out = Vec::new();
        for root in manifest_paths(obj.get(key), Some(default)) {
            out.extend(markdown_members_at(files, &root, false));
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        out
    };
    let commands = members("commands", "commands");
    let agents = members("agents", "agents");

    let hooks = hook_configs(files, obj.get("hooks"), &mut warnings)
        .iter()
        .flat_map(flatten_hooks)
        .collect();

    let mut mcp_servers = Vec::new();
    match obj.get("mcpServers") {
        Some(Value::String(p)) => read_mcp_path(files, p, &mut mcp_servers, &mut warnings),
        Some(Value::Array(items)) => {
            for item in items {
                if let Value::String(p) = item {
                    read_mcp_path(files, p, &mut mcp_servers, &mut warnings);
                }
            }
        }
        Some(inline @ Value::Object(_)) => {
            let (found, warns) = parse_servers(inline);
            mcp_servers.extend(found);
            warnings.extend(warns);
        }
        _ => {
            if let Some(bytes) = files.get(".mcp.json") {
                read_mcp(bytes, &mut mcp_servers, &mut warnings);
            }
        }
    }

    Ok(Plugin {
        layout,
        manifest,
        skills,
        commands,
        agents,
        hooks,
        mcp_servers,
        warnings,
    })
}

/// Manifest component paths (string or list), normalized; `default` when unset.
pub(crate) fn manifest_paths(value: Option<&Value>, default: Option<&str>) -> Vec<String> {
    let configured: Vec<&str> = match value {
        Some(Value::String(s)) => vec![s.as_str()],
        Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let candidates = if configured.is_empty() {
        default.into_iter().collect()
    } else {
        configured
    };
    let mut seen = BTreeSet::new();
    candidates
        .into_iter()
        .filter_map(|p| {
            if p == "." || p == "./" {
                Some(String::new())
            } else {
                resolve_within("", p)
            }
        })
        .filter(|path| seen.insert(path.clone()))
        .collect()
}

/// Skill markers and their containing directories in one plugin root.
#[derive(Default)]
pub(crate) struct SkillIndex<'a> {
    markers: HashMap<&'a str, (usize, &'a str)>,
    children: HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> SkillIndex<'a> {
    pub(crate) fn new(files: &'a FileMap) -> Self {
        #[cfg(test)]
        tests::record_skill_lookup(0, 1);
        let mut index = Self::default();
        for path in files.keys() {
            if !path.file_name().eq_ignore_ascii_case("SKILL.md") {
                continue;
            }
            let dir = path.parent_str();
            let (count, _) = index.markers.entry(dir).or_insert((0, path.as_str()));
            *count += 1;
            if *count == 1 && !dir.is_empty() {
                let parent = dir.rsplit_once('/').map_or("", |(parent, _)| parent);
                index.children.entry(parent).or_default().push(dir);
            }
        }
        for dirs in index.children.values_mut() {
            dirs.sort_unstable();
        }
        index
    }

    pub(crate) fn dirs(&self, root: &str) -> &[&'a str] {
        if let Some((dir, _)) = self.markers.get_key_value(root) {
            std::slice::from_ref(dir)
        } else {
            self.children.get(root).map_or(&[], Vec::as_slice)
        }
    }

    pub(crate) fn count(&self, dir: &str) -> usize {
        self.markers.get(dir).map_or(0, |(count, _)| *count)
    }

    pub(crate) fn unique_marker(&self, dir: &str) -> Option<&'a str> {
        self.markers
            .get(dir)
            .and_then(|&(count, path)| (count == 1).then_some(path))
    }

    pub(crate) fn owner<'path>(&self, path: &'path str) -> Option<&'path str> {
        path.rmatch_indices('/')
            .map(|(offset, _)| &path[..offset])
            .chain([""])
            .find(|dir| self.markers.contains_key(dir))
    }
}

/// Names of direct child directories of `dir` that contain at least one file.
fn child_dirs(files: &FileMap, dir: &str) -> Vec<String> {
    let prefix = if dir.is_empty() {
        String::new()
    } else {
        format!("{dir}/")
    };
    let mut out = BTreeSet::new();
    for path in files.keys() {
        if let Some(rest) = path.as_str().strip_prefix(prefix.as_str())
            && let Some((child, _)) = rest.split_once('/')
        {
            out.insert(child.to_owned());
        }
    }
    out.into_iter().collect()
}

fn skill_from(text: &str, dir: &str, fallback_name: &str, source_semantics: bool) -> Skill {
    let (meta, body) = frontmatter::parse(text);
    let name = meta
        .str("name")
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(fallback_name)
        .to_owned();
    Skill {
        name,
        description: description_of(&meta, body, source_semantics),
        dir: dir.to_owned(),
        disable_model_invocation: meta.bool("disable-model-invocation"),
        user_invocable: meta.bool("user-invocable"),
    }
}

/// `description` trimmed. agent-plugins falls back to the first non-empty,
/// non-heading body line (`source_semantics`); Canopy leaves it empty.
fn description_of(meta: &frontmatter::Frontmatter, body: &str, source_semantics: bool) -> String {
    if let Some(d) = meta
        .str("description")
        .map(str::trim)
        .filter(|d| !d.is_empty())
    {
        return d.to_owned();
    }
    if source_semantics {
        return body
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty() && !l.starts_with('#'))
            .unwrap_or_default()
            .to_owned();
    }
    String::new()
}

fn markdown_members(
    files: &FileMap,
    dir: &str,
    source_semantics: bool,
    name_from_frontmatter: bool,
) -> Vec<Member> {
    let mut out = Vec::new();
    for (path, bytes) in files.direct_children(dir) {
        if path.file_name().strip_suffix(".md").is_none() {
            continue;
        }
        let Ok(text) = std::str::from_utf8(bytes) else {
            continue;
        };
        let (meta, body) = frontmatter::parse(text);
        let stem = path.file_name().trim_end_matches(".md");
        let name = if name_from_frontmatter {
            meta.str("name")
                .map(str::trim)
                .filter(|n| !n.is_empty())
                .unwrap_or(stem)
        } else {
            stem
        };
        out.push(Member {
            name: name.to_owned(),
            description: description_of(&meta, body, source_semantics),
            path: path.to_string(),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Claude-layout members: a path may be a directory of `.md` files or one file.
fn markdown_members_at(files: &FileMap, path: &str, source_semantics: bool) -> Vec<Member> {
    let mut out = Vec::new();
    let candidates: Vec<(String, &[u8])> = if let Some(bytes) = files.get(path) {
        if path.strip_suffix(".md").is_some() {
            vec![(path.to_owned(), bytes.as_ref())]
        } else {
            Vec::new()
        }
    } else {
        files
            .direct_children(path)
            .filter(|(p, _)| p.file_name().strip_suffix(".md").is_some())
            .map(|(p, b)| (p.to_string(), b.as_ref()))
            .collect()
    };
    for (file, bytes) in candidates {
        let Ok(text) = std::str::from_utf8(bytes) else {
            continue;
        };
        if text.is_empty() {
            continue;
        }
        let (meta, body) = frontmatter::parse(text);
        let stem = file
            .rsplit_once('/')
            .map_or(file.as_str(), |(_, n)| n)
            .trim_end_matches(".md")
            .to_owned();
        let name = meta
            .str("name")
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .map_or(stem, str::to_owned);
        out.push(Member {
            name,
            description: description_of(&meta, body, source_semantics),
            path: file,
        });
    }
    out
}

fn read_mcp(bytes: &[u8], servers: &mut Vec<McpServer>, warnings: &mut Vec<String>) {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(doc) => {
            let (found, warns) = parse_servers(&doc);
            servers.extend(found);
            warnings.extend(warns);
        }
        Err(e) => warnings.push(format!("MCP config is not valid JSON: {e}")),
    }
}

fn read_mcp_path(
    files: &FileMap,
    path: &str,
    servers: &mut Vec<McpServer>,
    warnings: &mut Vec<String>,
) {
    match resolve_within("", path).and_then(|p| files.get(p.as_str())) {
        Some(bytes) => read_mcp(bytes, servers, warnings),
        None => warnings.push(format!("MCP config `{path}` not found")),
    }
}

fn hook_configs(
    files: &FileMap,
    declared: Option<&Value>,
    warnings: &mut Vec<String>,
) -> Vec<Value> {
    let read = |path: &str, warnings: &mut Vec<String>| -> Option<Value> {
        let bytes = files.get(resolve_within("", path)?.as_str())?;
        match serde_json::from_slice(bytes) {
            Ok(v) => Some(v),
            Err(e) => {
                warnings.push(format!("hooks config `{path}` is not valid JSON: {e}"));
                None
            }
        }
    };
    match declared {
        Some(Value::String(p)) => read(p, warnings).into_iter().collect(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .filter_map(|p| read(p, warnings))
            .collect(),
        Some(inline @ Value::Object(_)) => vec![inline.clone()],
        _ => read("hooks/hooks.json", warnings).into_iter().collect(),
    }
}

fn flatten_hooks(config: &Value) -> Vec<HookEntry> {
    let Some(obj) = config.as_object() else {
        return Vec::new();
    };
    let table = obj.get("hooks").and_then(Value::as_object).unwrap_or(obj);
    let mut out = Vec::new();
    for (event, entries) in table {
        let Some(entries) = entries.as_array() else {
            continue;
        };
        for entry in entries.iter().filter_map(Value::as_object) {
            let nested: Vec<&Value> = match entry.get("hooks").and_then(Value::as_array) {
                Some(inner) => inner.iter().collect(),
                None => Vec::new(),
            };
            let hooks: Vec<&serde_json::Map<String, Value>> =
                if entry.get("hooks").is_some_and(Value::is_array) {
                    nested.into_iter().filter_map(Value::as_object).collect()
                } else {
                    vec![entry]
                };
            for hook in hooks {
                out.push(HookEntry {
                    event: event.clone(),
                    matcher: entry
                        .get("matcher")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    kind: hook
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("command")
                        .to_owned(),
                    command: hook
                        .get("command")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        static SKILL_LOOKUP_WORK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
    }

    pub(super) fn record_skill_lookup(roots: usize, passes: usize) {
        let (old_roots, old_passes) = SKILL_LOOKUP_WORK.get();
        SKILL_LOOKUP_WORK.set((old_roots + roots, old_passes + passes));
    }

    #[test]
    fn manifest_skill_discovery_reuses_one_index() {
        const ROOTS: usize = 64;
        for layout in [Layout::Claude, Layout::Codex, Layout::Agy] {
            let mut map = FileMap::new();
            let mut declarations = Vec::new();
            for index in 0..ROOTS {
                let root = format!("skills/group-{index}");
                map.insert_text(&format!("{root}/skill-{index}/SKILL.md"), "A skill.")
                    .unwrap();
                for _ in 0..16 {
                    declarations.extend([root.clone(), format!("./{root}/")]);
                }
            }
            let manifest = serde_json::json!({ "name": "example", "skills": declarations });
            map.insert_text(layout.marker_path(), manifest.to_string())
                .unwrap();
            SKILL_LOOKUP_WORK.set((0, 0));
            assert_eq!(Plugin::parse(&map, layout).unwrap().skills.len(), ROOTS);
            assert_eq!(SKILL_LOOKUP_WORK.get(), (ROOTS, 1), "{layout}");
        }
    }

    fn files(entries: &[(&str, &str)]) -> FileMap {
        let mut m = FileMap::new();
        for (p, c) in entries {
            m.insert_text(p, *c).unwrap();
        }
        m
    }

    #[test]
    fn native_inventory_matches_projected_skill_markers() {
        let map = files(&[
            (
                "plugin.json",
                r#"{"name":"demo","skills":["ascii","café"]}"#,
            ),
            ("ascii/keep/skill.md", "lowercase"),
            ("ascii/not plain/SKILL.md", "space"),
            ("café/unicode-ancestor/SKILL.md", "non-ASCII"),
        ]);
        let parsed = Plugin::parse(&map, Layout::Agy).unwrap();
        let projected = crate::agents_dir(std::slice::from_ref(&map));
        assert_eq!(
            projected
                .files
                .keys()
                .map(crate::RelPath::as_str)
                .collect::<Vec<_>>(),
            [
                ".agents/plugins/demo/plugin.json",
                ".agents/plugins/demo/skills/keep/skill.md"
            ]
        );
        assert_eq!(
            parsed
                .skills
                .iter()
                .map(|skill| skill.dir.as_str())
                .collect::<Vec<_>>(),
            ["ascii/keep"]
        );
    }

    #[test]
    fn parses_claude_layout_inventory() {
        let map = files(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"demo","version":"1.2.3","description":"Demo plugin"}"#,
            ),
            (
                "skills/b-skill/SKILL.md",
                "---\nname: b-skill\ndescription: \"  Does B  \"\ndisable-model-invocation: true\nuser-invocable: false\n---\nbody",
            ),
            (
                "skills/a-skill/SKILL.md",
                "---\ndescription: Does A\n---\nbody",
            ),
            ("skills/a-skill/references/r.md", "ref"),
            ("skills/no-skill-file/other.md", "x"),
            ("commands/open.md", "---\ndescription: Open it\n---\nText"),
            ("commands/nested/ignored.md", "x"),
            (
                "agents/reviewer.md",
                "---\nname: code-reviewer\ndescription: Reviews\n---\n",
            ),
            (
                "hooks/hooks.json",
                r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"./check.sh"}]}],"Stop":[{"hooks":[{"type":"prompt"}]}]}}"#,
            ),
            (".mcp.json", r#"{"mcpServers":{"s":{"command":"x"}}}"#),
        ]);
        let plugin = Plugin::detect(&map).unwrap();
        assert_eq!(plugin.layout, Layout::Claude);
        assert_eq!(
            plugin.manifest,
            Manifest {
                name: "demo".into(),
                version: Some("1.2.3".into()),
                description: Some("Demo plugin".into())
            }
        );
        assert_eq!(
            plugin
                .skills
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["a-skill", "b-skill"]
        );
        let b = &plugin.skills[1];
        assert_eq!(
            (
                b.description.as_str(),
                b.disable_model_invocation,
                b.user_invocable
            ),
            ("Does B", Some(true), Some(false))
        );
        assert_eq!(plugin.skills[0].disable_model_invocation, None);
        assert_eq!(
            plugin
                .commands
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ["open"]
        );
        assert_eq!(plugin.agents[0].name, "code-reviewer");
        assert_eq!(plugin.hooks.len(), 2);
        assert_eq!(
            plugin.hooks[0],
            HookEntry {
                event: "PreToolUse".into(),
                matcher: Some("Bash".into()),
                kind: "command".into(),
                command: Some("./check.sh".into())
            }
        );
        assert_eq!(plugin.hooks[1].kind, "prompt");
        assert_eq!(plugin.mcp_servers.len(), 1);
    }

    #[test]
    fn manifest_can_relocate_components() {
        let map = files(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"p","skills":["./custom/one","./pool"],"commands":"./cmds","agents":["./agents/x.md"],"mcpServers":{"inline":{"command":"c"}}}"#,
            ),
            ("custom/one/SKILL.md", "---\nname: one\n---\n"),
            ("pool/two/SKILL.md", "---\nname: two\n---\n"),
            ("cmds/go.md", "---\ndescription: d\n---\n"),
            ("agents/x.md", "body only"),
            ("skills/ignored/SKILL.md", "x"),
        ]);
        let plugin = Plugin::parse(&map, Layout::Claude).unwrap();
        assert_eq!(
            plugin
                .skills
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert_eq!(plugin.commands[0].path, "cmds/go.md");
        assert_eq!(plugin.agents[0].name, "x");
        assert_eq!(plugin.mcp_servers[0].name, "inline");
    }

    #[test]
    fn parses_codex_layout() {
        let map = files(&[
            (
                ".codex-plugin/plugin.json",
                r#"{"name":"c","version":"0.1.0","skills":"./skills/"}"#,
            ),
            ("skills/s/SKILL.md", "---\nname: s\ndescription: d\n---\n"),
        ]);
        let plugin = Plugin::detect(&map).unwrap();
        assert_eq!(plugin.layout, Layout::Codex);
        assert_eq!(plugin.skills.len(), 1);
    }

    #[test]
    fn parses_source_layout_with_agent_plugins_fallbacks() {
        let map = files(&[
            (
                "plugin.yaml",
                "name: demo\nversion: 2.0.0\ndescription: Demo\ncategory: development\n",
            ),
            (
                "skills/x/SKILL.md",
                "---\nname: x-skill\n---\n# Heading\n\nFirst real line.\n",
            ),
            ("commands/run-it.md", "# Run\nRuns things\n"),
            (
                "agents/helper.md",
                "---\nname: the-helper\ndescription: Helps\n---\nbody",
            ),
            (
                "mcp/.mcp.json",
                r#"{"mcpServers":{"m":{"url":"https://m"}}}"#,
            ),
        ]);
        let plugin = Plugin::detect(&map).unwrap();
        assert_eq!(plugin.layout, Layout::Source);
        assert_eq!(plugin.manifest.version.as_deref(), Some("2.0.0"));
        assert_eq!(plugin.skills[0].name, "x-skill");
        assert_eq!(plugin.skills[0].description, "First real line.");
        assert_eq!(plugin.skills[0].dir_name(), "x");
        assert_eq!(plugin.commands[0].name, "run-it");
        assert_eq!(plugin.commands[0].description, "Runs things");
        assert_eq!(plugin.agents[0].name, "the-helper");
        assert_eq!(plugin.mcp_servers[0].name, "m");
    }

    #[test]
    fn source_skill_dir_without_skill_md_is_an_error() {
        let map = files(&[
            ("plugin.yaml", "name: p\n"),
            ("skills/broken/notes.md", "x"),
        ]);
        assert!(
            matches!(Plugin::detect(&map), Err(PluginError::MissingSkillFile(d)) if d == "skills/broken")
        );
    }

    #[test]
    fn rejects_bad_manifests() {
        assert!(matches!(
            Plugin::detect(&files(&[("README.md", "x")])),
            Err(PluginError::UnrecognizedLayout)
        ));
        assert!(matches!(
            Plugin::detect(&files(&[(".claude-plugin/plugin.json", "{")])),
            Err(PluginError::InvalidManifest { .. })
        ));
        assert!(matches!(
            Plugin::detect(&files(&[(".claude-plugin/plugin.json", "{}")])),
            Err(PluginError::InvalidManifest { .. })
        ));
        assert!(matches!(
            Plugin::detect(&files(&[(".claude-plugin/plugin.json", "[1]")])),
            Err(PluginError::InvalidManifest { .. })
        ));
        assert!(matches!(
            Plugin::parse(
                &files(&[(".claude-plugin/plugin.json", r#"{"name":"x"}"#)]),
                Layout::Codex
            ),
            Err(PluginError::MissingManifest(Layout::Codex))
        ));
        assert!(matches!(
            Plugin::detect(&files(&[("plugin.yaml", "- not a map\n")])),
            Err(PluginError::InvalidManifest { .. })
        ));
    }

    #[test]
    fn path_traversal_in_manifest_is_ignored() {
        let map = files(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"p","skills":"../outside","mcpServers":"../../etc/x.json"}"#,
            ),
            ("secret/SKILL.md", "x"),
        ]);
        let plugin = Plugin::parse(&map, Layout::Claude).unwrap();
        assert!(
            plugin.skills.is_empty(),
            "paths escaping the plugin are ignored"
        );
    }

    #[test]
    fn dual_layout_prefers_claude_but_parse_can_choose() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"claude-name"}"#),
            (".codex-plugin/plugin.json", r#"{"name":"codex-name"}"#),
        ]);
        assert_eq!(Plugin::detect(&map).unwrap().manifest.name, "claude-name");
        assert_eq!(
            Plugin::parse(&map, Layout::Codex).unwrap().manifest.name,
            "codex-name"
        );
    }

    /// Gate item 1: a skill marker is found without letter case (exactly
    /// one), so the catalog lists the same skills the agy copy reads.
    #[test]
    fn skill_markers_ignore_letter_case() {
        let plugin = Plugin::parse(
            &files(&[
                (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
                ("skills/lower/skill.md", "---\nname: lower\n---\n"),
                ("skills/two/SKILL.md", "---\nname: two\n---\n"),
                ("skills/two/Skill.md", "---\nname: other\n---\n"),
            ]),
            Layout::Claude,
        )
        .unwrap();
        let names: Vec<&str> = plugin.skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            names,
            ["lower"],
            "two markers that differ in case are ambiguous"
        );
    }
}
