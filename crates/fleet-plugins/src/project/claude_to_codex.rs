//! Claude layout -> Codex layout.
//!
//! A port of Canopy's `projectClaudePluginForCodex`
//! (`packages/plugin-interop/src/projection.ts`).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde_json::Value;

use super::common::{
    CodexInterface, CodexManifest, is_canopy_text, is_markdown, is_openai_yaml, json_pretty,
    policy_yaml,
};
use super::{McpPolicy, ProjectOptions};
use crate::error::ProjectionError;
use crate::extension::{MANIFEST, is_extension_file};
use crate::filemap::{FileMap, FileMapExt, below};
use crate::frontmatter;
use crate::layout::Layout;
use crate::markdown::{
    AgentRef, Dialect, allocate_skill_names, normalize_generated, rewrite_agent_refs,
    rewrite_codex_invocations, rewrite_command_links, rewrite_qualified, rewrite_relative_links,
    set_ref, sort_refs, title_case_kebab,
};
use crate::mcp::{codex_mcp_config, render_codex_mcp_json};
use crate::path::RelPath;
use crate::plugin::{Member, Plugin};
use crate::source::Author;
use crate::yaml::EmitStyle;

const DIALECT: Dialect = Dialect::Canopy;
/// Canopy dumps with `lineWidth: -1`.
const YAML_STYLE: EmitStyle = EmitStyle::JsYaml { line_width: None };

struct Ctx<'a> {
    plugin: &'a Plugin,
    root: &'a str,
    command_names: BTreeMap<String, String>,
    command_dirs: BTreeMap<String, String>,
    agent_names: BTreeMap<String, String>,
    agent_dirs: BTreeMap<String, String>,
    refs: Vec<(String, String)>,
    renamed: Vec<(String, String)>,
}

impl Ctx<'_> {
    fn replace_root(&self, text: &str) -> String {
        text.replace("${CLAUDE_PLUGIN_ROOT}", self.root)
    }

    /// Canopy `transformMarkdown`.
    fn markdown(&self, content: &str, relink: Option<(&str, &str)>) -> String {
        let mut text = self.replace_root(content);
        if let Some((src, dst)) = relink {
            text = rewrite_relative_links(&text, src, dst);
        }
        text = rewrite_command_links(&text, &|n| self.command_dirs.get(n).cloned(), DIALECT);
        text = rewrite_codex_invocations(&text, &self.renamed);
        let agents: Vec<AgentRef<'_>> = self
            .agent_names
            .iter()
            .map(|(name, generated)| AgentRef { name, generated })
            .collect();
        text = rewrite_agent_refs(&text, &self.plugin.manifest.name, &agents, DIALECT);
        text = rewrite_qualified(&text, &self.refs);
        normalize_generated(&text, DIALECT)
    }

    /// Canopy `copyDirectory`: text files get the root substitution (markdown
    /// the full rewrite); everything else is copied untouched.
    fn copy_dir(
        &self,
        files: &FileMap,
        dir: &str,
        dest_dir: &str,
        out: &mut FileMap,
    ) -> Result<(), ProjectionError> {
        let strip_root_extension_entries = dir.is_empty() && files.contains_key(MANIFEST);
        for (path, rest, bytes) in below(files, dir) {
            let dest = if dest_dir.is_empty() {
                rest.to_owned()
            } else {
                format!("{dest_dir}/{rest}")
            };
            let dest = RelPath::new(dest)?;
            if strip_root_extension_entries
                && rest == dest.file_name()
                && is_extension_file(dest.file_name())
            {
                continue;
            }
            let data = self.file(path, dest.as_str(), bytes);
            out.insert(dest, data);
        }
        Ok(())
    }

    fn file(&self, src: &RelPath, dest: &str, bytes: &Bytes) -> Bytes {
        match std::str::from_utf8(bytes) {
            Ok(text) if is_markdown(src) => {
                Bytes::from(self.markdown(text, Some((src.as_str(), dest))))
            }
            Ok(text) if is_openai_yaml(src) => {
                let text = self.replace_root(text);
                Bytes::from(rewrite_codex_invocations(&text, &self.renamed))
            }
            Ok(text) if is_canopy_text(src) => Bytes::from(self.replace_root(text)),
            _ => bytes.clone(),
        }
    }
}

fn member_body<'a>(files: &'a FileMap, member: &Member) -> &'a str {
    files
        .text(&member.path)
        .map_or("", |raw| frontmatter::parse(raw).1)
}

pub(super) fn project(files: &FileMap, opts: &ProjectOptions) -> Result<FileMap, ProjectionError> {
    let mut plugin = Plugin::parse(files, Layout::Claude)?;
    if opts.discover_commands {
        super::common::order_commands(&mut plugin.commands);
    }
    let manifest_json: Value = serde_json::from_slice(&files[Layout::Claude.marker_path()])?;
    let name = plugin.manifest.name.as_str();

    // Names: skills keep theirs; commands then agents get deterministic generated names.
    let mut used: BTreeSet<String> = plugin
        .skills
        .iter()
        .map(|s| s.name.to_ascii_lowercase())
        .collect();
    let mut refs: Vec<(String, String)> = Vec::new();
    let mut renamed: Vec<(String, String)> = Vec::new();
    for skill in &plugin.skills {
        set_ref(
            &mut refs,
            format!("{name}:{}", skill.name),
            format!("${name}:{}", skill.name),
        );
    }
    let command_generated = allocate_skill_names(
        plugin.commands.iter().map(|command| command.name.as_str()),
        &mut used,
    );
    let agent_generated = allocate_skill_names(
        plugin.agents.iter().map(|agent| agent.name.as_str()),
        &mut used,
    );
    let mut occupied: BTreeSet<String> = plugin
        .skills
        .iter()
        .map(|skill| {
            let dir_name = if skill.dir.is_empty() {
                name
            } else {
                skill.dir_name()
            };
            dir_name.to_ascii_lowercase()
        })
        .collect();
    let generated_dirs = allocate_skill_names(
        command_generated
            .iter()
            .chain(&agent_generated)
            .map(String::as_str),
        &mut occupied,
    );
    let (cmd_dirs, ag_dirs) = generated_dirs.split_at(plugin.commands.len());
    let mut command_names = BTreeMap::new();
    let mut command_dirs = BTreeMap::new();
    for (command, (generated, dir)) in plugin
        .commands
        .iter()
        .zip(command_generated.iter().zip(cmd_dirs))
    {
        set_ref(
            &mut refs,
            format!("{name}:{}", command.name),
            format!("${name}:{generated}"),
        );
        if command.name != *generated {
            renamed.push((
                format!("{name}:{}", command.name),
                format!("{name}:{generated}"),
            ));
        }
        command_names.insert(command.name.clone(), generated.clone());
        command_dirs.insert(command.name.clone(), dir.clone());
    }
    let mut agent_names = BTreeMap::new();
    let mut agent_dirs = BTreeMap::new();
    for (agent, (generated, dir)) in plugin
        .agents
        .iter()
        .zip(agent_generated.iter().zip(ag_dirs))
    {
        set_ref(
            &mut refs,
            format!("{name}:{}", agent.name),
            format!("${name}:{generated}"),
        );
        if agent.name != *generated {
            renamed.push((
                format!("{name}:{}", agent.name),
                format!("{name}:{generated}"),
            ));
        }
        agent_names.insert(agent.name.clone(), generated.clone());
        agent_dirs.insert(agent.name.clone(), dir.clone());
    }
    let own: BTreeSet<String> = refs.iter().map(|(k, _)| k.clone()).collect();
    refs.extend(
        opts.extra_references
            .iter()
            .filter(|(k, _)| !own.contains(k))
            .cloned(),
    );
    sort_refs(&mut refs);
    let ctx = Ctx {
        plugin: &plugin,
        root: &opts.plugin_root,
        command_names,
        command_dirs,
        agent_names,
        agent_dirs,
        refs,
        renamed,
    };

    let mut out = FileMap::new();
    let mut projected: Vec<String> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    let mut consumed: BTreeSet<&str> = BTreeSet::new();
    consumed.insert(Layout::Claude.marker_path());

    for skill in &plugin.skills {
        let dir_name = if skill.dir.is_empty() {
            name
        } else {
            skill.dir_name()
        };
        let dest = format!("skills/{dir_name}");
        ctx.copy_dir(files, &skill.dir, &dest, &mut out)?;
        if let Some(yaml) = policy_yaml(
            skill.disable_model_invocation != Some(true),
            None,
            None,
            YAML_STYLE,
        ) {
            out.insert_text(&format!("{dest}/agents/openai.yaml"), yaml)?;
        }
        projected.push(skill.name.clone());
        if skill.user_invocable == Some(false) {
            notes.push(format!(
                "Skill \"{}\" sets user-invocable=false in Claude metadata. Codex compatibility keeps it as an explicitly invokable skill.",
                skill.name
            ));
        }
    }

    for command in &plugin.commands {
        consumed.insert(command.path.as_str());
        let generated = &ctx.command_names[&command.name];
        let dir = format!("skills/{}", ctx.command_dirs[&command.name]);
        projected.push(generated.clone());
        let dest = format!("{dir}/SKILL.md");
        let (meta, raw) = frontmatter::parse(files.text(&command.path).unwrap_or_default());
        let body = ctx.markdown(raw, Some((&command.path, &dest)));
        if opts.discover_commands {
            super::common::write_command_skill(&mut out, &dir, generated, command, &meta, &body)?;
            continue;
        }
        let invocation = format!("${name}:{generated}");
        let skill_body = format!(
            "# {} Command\n\nThis skill is generated from `{}`.\nUse it only through explicit `{invocation}` invocation. Codex will not invoke it implicitly.\n\n{}\n",
            title_case_kebab(&command.name, DIALECT),
            command.path,
            body.trim()
        );
        let description = format!(
            "{invocation} only. {}",
            if command.description.is_empty() {
                format!("Generated Codex wrapper for {}.", command.name)
            } else {
                command.description.clone()
            }
        );
        out.insert_text(
            &dest,
            frontmatter::render(
                &[("name", generated), ("description", &description)],
                &skill_body,
                None,
            ),
        )?;
        if let Some(yaml) = policy_yaml(
            false,
            Some(&title_case_kebab(&command.name, DIALECT)),
            Some(&command.description),
            YAML_STYLE,
        ) {
            out.insert_text(&format!("{dir}/agents/openai.yaml"), yaml)?;
        }
    }

    for agent in &plugin.agents {
        consumed.insert(agent.path.as_str());
        let generated = &ctx.agent_names[&agent.name];
        let dir = format!("skills/{}", ctx.agent_dirs[&agent.name]);
        let invocation = format!("${name}:{generated}");
        let body = ctx.markdown(member_body(files, agent), None);
        let skill_body = format!(
            "# {} Agent\n\nThis skill is generated from a Claude subagent definition.\nInvoke it explicitly with `{invocation}`. Codex will not auto-invoke it.\n\n{}\n",
            title_case_kebab(&agent.name, DIALECT),
            body.trim()
        );
        let description = format!(
            "{invocation} only. {}",
            if agent.description.is_empty() {
                format!("Generated Codex wrapper for {}.", agent.name)
            } else {
                agent.description.clone()
            }
        );
        out.insert_text(
            &format!("{dir}/SKILL.md"),
            frontmatter::render(
                &[("name", generated), ("description", &description)],
                &skill_body,
                None,
            ),
        )?;
        if let Some(yaml) = policy_yaml(
            false,
            Some(&title_case_kebab(&agent.name, DIALECT)),
            Some(&agent.description),
            YAML_STYLE,
        ) {
            out.insert_text(&format!("{dir}/agents/openai.yaml"), yaml)?;
        }
        notes.push(format!(
            "Agent \"{}\" is emitted as explicit skill \"{generated}\" because Codex plugin packaging is skill-based.",
            agent.name
        ));
        projected.push(generated.clone());
    }

    // references/, assets/, hooks/ then the optional top-level files.
    for dir in ["references", "assets", "hooks"] {
        ctx.copy_dir(files, dir, dir, &mut out)?;
    }
    for (src, dst) in [
        (".app.json", ".app.json"),
        ("index.md", "index.md"),
        ("README.md", "SOURCE_README.md"),
    ] {
        if let Some((path, bytes)) = files.get_key_value(src) {
            out.insert(RelPath::new(dst)?, ctx.file(path, dst, bytes));
        }
    }

    // Extension over Canopy: also carry every other file (scripts/, bin/, …)
    // so `${CLAUDE_PLUGIN_ROOT}`-relative references keep working when
    // `plugin_root` is `.`. MCP files are handled below and never copied.
    for (path, bytes) in files {
        let p = path.as_str();
        let handled = consumed.contains(p)
            || out.contains_key(p)
            || p == ".mcp.json"
            || p.starts_with("skills/")
            || p.starts_with("references/")
            || p.starts_with("assets/")
            || p.starts_with("hooks/")
            || matches!(p, ".app.json" | "index.md" | "README.md");
        if handled
            || plugin
                .skills
                .iter()
                .any(|s| !s.dir.is_empty() && p.starts_with(&format!("{}/", s.dir)))
        {
            continue;
        }
        let data = ctx.file(path, p, bytes);
        out.insert(path.clone(), data);
    }

    // MCP (Keep): converted like Canopy, minus secrets that would need `extraEnv`.
    let mut warnings = plugin.warnings.clone();
    let has_mcp = opts.mcp == McpPolicy::Keep && !plugin.mcp_servers.is_empty();
    if has_mcp {
        let converted = codex_mcp_config(name, &plugin.mcp_servers, &opts.plugin_root);
        out.insert(
            RelPath::new(".mcp.json")?,
            render_codex_mcp_json(&converted.config)?,
        );
    } else if opts.mcp == McpPolicy::Strip && !plugin.mcp_servers.is_empty() {
        warnings.push(format!(
            "{} MCP server(s) were not projected (McpPolicy::Strip)",
            plugin.mcp_servers.len()
        ));
    }
    let _ = warnings; // surfaced through `Plugin::parse` / `strip_mcp` for callers that need them

    let str_field = |key: &str| {
        manifest_json
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let author = manifest_json
        .get("author")
        .and_then(Value::as_object)
        .and_then(|a| {
            let name = a.get("name").and_then(Value::as_str)?.to_owned();
            Some(Author {
                name,
                email: a.get("email").and_then(Value::as_str).map(str::to_owned),
                url: a.get("url").and_then(Value::as_str).map(str::to_owned),
            })
        });
    let description = plugin
        .manifest
        .description
        .clone()
        .filter(|d| !d.is_empty());
    let manifest = CodexManifest {
        name: name.to_owned(),
        version: Some(
            plugin
                .manifest
                .version
                .clone()
                .unwrap_or_else(|| "0.0.0-compat".into()),
        ),
        description: description.clone(),
        author: author.clone(),
        homepage: str_field("homepage"),
        repository: str_field("repository"),
        license: str_field("license"),
        keywords: manifest_json
            .get("keywords")
            .and_then(Value::as_array)
            .and_then(|k| k.iter().map(|v| v.as_str().map(str::to_owned)).collect()),
        skills: (!projected.is_empty()).then_some("./skills/"),
        mcp_servers: has_mcp.then_some("./.mcp.json"),
        apps: out.contains_key(".app.json").then_some("./.app.json"),
        interface: CodexInterface {
            display_name: title_case_kebab(name, DIALECT),
            short_description: Some(plugin.manifest.description.clone().unwrap_or_default()),
            category: Some(category(&opts.category)),
            developer_name: author.map(|a| a.name).filter(|n| !n.is_empty()),
        },
    };
    out.insert_text(".codex-plugin/plugin.json", json_pretty(&manifest)?)?;
    out.insert_text("README.md", readme(name, &projected, &notes))?;
    Ok(out)
}

fn category(value: &str) -> String {
    let normalized = title_case_kebab(value, DIALECT);
    if normalized.is_empty() {
        "Development".into()
    } else {
        normalized
    }
}

fn readme(name: &str, projected: &[String], notes: &[String]) -> String {
    let mut lines = vec![
        "# Generated Codex Plugin".to_owned(),
        String::new(),
        format!("This compatibility projection was generated for `{name}`."),
        String::new(),
        "## Projected Skills".into(),
        String::new(),
    ];
    if projected.is_empty() {
        lines.push("No skills were projected for this plugin.".into());
    } else {
        lines.extend(projected.iter().map(|s| format!("- `{s}`")));
    }
    lines.push(String::new());
    lines.push("## Compatibility Notes".into());
    lines.push(String::new());
    if notes.is_empty() {
        lines.push("No compatibility notes.".into());
    } else {
        lines.extend(notes.iter().map(|n| format!("- {n}")));
    }
    lines.push(String::new());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn files(entries: &[(&str, &str)]) -> FileMap {
        let mut m = FileMap::new();
        for (p, c) in entries {
            m.insert_text(p, *c).unwrap();
        }
        m
    }

    fn sample() -> FileMap {
        files(&[
            (
                ".claude-plugin/plugin.json",
                r#"{"name":"demo","version":"1.0.0","description":"Demo","author":{"name":"Acme","email":"a@x.io"},"license":"MIT","keywords":["k"]}"#,
            ),
            (
                "skills/review/SKILL.md",
                "---\nname: review\ndescription: Reviews code\n---\nSee /demo:ship and ${CLAUDE_PLUGIN_ROOT}/scripts/x.sh. Use the Bash tool.\n",
            ),
            (
                "skills/manual/SKILL.md",
                "---\nname: manual\ndescription: Only by hand\ndisable-model-invocation: true\nuser-invocable: false\n---\nbody\n",
            ),
            (
                "skills/review/references/guide.md",
                "Guide: [cmd](../../../commands/ship.md)\n",
            ),
            (
                "commands/ship.md",
                "---\ndescription: Ship it\n---\n# Ship\nRun /demo:review first. [guide](../references/g.md)\n",
            ),
            (
                "agents/auditor.md",
                "---\nname: auditor\ndescription: Audits things\ntools: Read\n---\nYou audit. Spawn the **auditor** agent. Use Task tool with `subagent_type: \"demo:auditor\"`, `description: \"Go\"`.\n",
            ),
            ("references/g.md", "root ${CLAUDE_PLUGIN_ROOT}\n"),
            ("scripts/x.sh", "#!/bin/sh\necho ${CLAUDE_PLUGIN_ROOT}\n"),
            ("README.md", "readme"),
            (
                ".mcp.json",
                r#"{"mcpServers":{"srv":{"command":"${CLAUDE_PLUGIN_ROOT}/bin/s"}}}"#,
            ),
        ])
    }

    #[test]
    fn projects_skills_commands_agents() {
        let out = project(&sample(), &ProjectOptions::default()).unwrap();
        let text = |p: &str| {
            out.text(p)
                .unwrap_or_else(|| panic!("missing {p}"))
                .to_owned()
        };
        // Skill copied with references rewritten.
        let review = text("skills/review/SKILL.md");
        assert!(
            review.contains("See $demo:ship and ./scripts/x.sh. Use the terminal."),
            "{review}"
        );
        assert!(!out.contains_key("skills/review/agents/openai.yaml"));
        assert_eq!(
            text("skills/manual/agents/openai.yaml"),
            "policy:\n  allow_implicit_invocation: false\n"
        );
        // Command -> explicit-only skill.
        let ship = text("skills/ship/SKILL.md");
        assert!(
            ship.starts_with(
                "---\nname: ship\ndescription: '$demo:ship only. Ship it'\n---\n# Ship Command\n"
            ),
            "{ship}"
        );
        assert!(ship.contains("This skill is generated from `commands/ship.md`."));
        assert!(
            ship.contains("Run $demo:review first. [guide](../../references/g.md)"),
            "{ship}"
        );
        assert_eq!(
            text("skills/ship/agents/openai.yaml"),
            "interface:\n  display_name: Ship\n  short_description: Ship it\npolicy:\n  allow_implicit_invocation: false\n"
        );
        // Agent -> explicit-only skill with reference rewriting.
        let auditor = text("skills/auditor/SKILL.md");
        assert!(
            auditor.contains("Invoke the **$demo:auditor** skill"),
            "{auditor}"
        );
        assert!(
            auditor.contains("Invoke explicit skill `$demo:auditor` with description `Go`"),
            "{auditor}"
        );
        // Plain files.
        assert_eq!(text("references/g.md"), "root .\n");
        assert_eq!(text("scripts/x.sh"), "#!/bin/sh\necho .\n");
        assert_eq!(text("SOURCE_README.md"), "readme");
        assert!(!out.contains_key("commands/ship.md") && !out.contains_key("agents/auditor.md"));
        assert!(!out.contains_key(".claude-plugin/plugin.json"));
    }

    #[test]
    fn manifest_and_readme() {
        let out = project(&sample(), &ProjectOptions::default()).unwrap();
        let manifest: Value = serde_json::from_slice(&out[".codex-plugin/plugin.json"]).unwrap();
        assert_eq!(manifest["name"], "demo");
        assert_eq!(manifest["skills"], "./skills/");
        assert_eq!(manifest["mcpServers"], "./.mcp.json");
        assert_eq!(
            manifest["author"],
            json!({"name": "Acme", "email": "a@x.io"})
        );
        assert_eq!(
            manifest["interface"],
            json!({"displayName": "Demo", "shortDescription": "Demo", "category": "Development", "developerName": "Acme"})
        );
        let readme = out.text("README.md").unwrap();
        assert!(
            readme.contains("- `manual`\n- `review`\n- `ship`\n- `auditor`\n"),
            "{readme}"
        );
        assert!(readme.contains("Skill \"manual\" sets user-invocable=false"));
        assert!(readme.contains("Agent \"auditor\" is emitted as explicit skill \"auditor\""));
    }

    #[test]
    fn mcp_policy() {
        let kept = project(&sample(), &ProjectOptions::default()).unwrap();
        let mcp: Value = serde_json::from_slice(&kept[".mcp.json"]).unwrap();
        assert_eq!(mcp["mcpServers"]["srv"]["command"], "./bin/s");
        let opts = ProjectOptions {
            mcp: McpPolicy::Strip,
            ..ProjectOptions::default()
        };
        let stripped = project(&sample(), &opts).unwrap();
        assert!(!stripped.contains_key(".mcp.json"));
        let manifest: Value =
            serde_json::from_slice(&stripped[".codex-plugin/plugin.json"]).unwrap();
        assert!(manifest.get("mcpServers").is_none());
    }

    #[test]
    fn plugin_root_substitution_and_missing_manifest_version() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            ("references/r.md", "${CLAUDE_PLUGIN_ROOT}/x"),
        ]);
        let opts = ProjectOptions {
            plugin_root: "/abs/root".into(),
            ..ProjectOptions::default()
        };
        let out = project(&map, &opts).unwrap();
        assert_eq!(out.text("references/r.md"), Some("/abs/root/x"));
        let manifest: Value = serde_json::from_slice(&out[".codex-plugin/plugin.json"]).unwrap();
        assert_eq!(manifest["version"], "0.0.0-compat");
        assert!(
            manifest.get("skills").is_none(),
            "no skills -> no skills pointer"
        );
        assert!(
            out.text("README.md")
                .unwrap()
                .contains("No skills were projected for this plugin.")
        );
    }

    #[test]
    fn generated_names_avoid_collisions() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            ("skills/review/SKILL.md", "---\nname: review\n---\n"),
            ("commands/review.md", "---\ndescription: c\n---\nx"),
            ("agents/review.md", "---\ndescription: a\n---\nx"),
        ]);
        let out = project(&map, &ProjectOptions::default()).unwrap();
        assert!(out.contains_key("skills/review/SKILL.md"));
        assert!(out.contains_key("skills/review-2/SKILL.md"));
        assert!(out.contains_key("skills/review-3/SKILL.md"));
    }

    #[test]
    fn generated_names_avoid_windows_reserved_names() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            (
                "commands/helper.md",
                "---\nname: aux\ndescription: Auxiliary helper\n---\nUse /p:aux now.",
            ),
            ("references/r.md", "Invoke /p:aux when ready."),
        ]);
        let out = project(&map, &ProjectOptions::default()).unwrap();
        assert!(!out.contains_key("skills/aux/SKILL.md"));
        assert!(out.contains_key("skills/aux-2/SKILL.md"));
        assert!(out.contains_key("skills/aux-2/agents/openai.yaml"));
        let skill = out.text("skills/aux-2/SKILL.md").unwrap();
        assert!(skill.contains("name: aux-2\n"), "{skill}");
        assert!(skill.contains("$p:aux-2"), "{skill}");
        assert!(!skill.contains("$p:aux "), "{skill}");
        assert_eq!(
            out.text("references/r.md"),
            Some("Invoke $p:aux-2 when ready.")
        );
    }

    #[test]
    fn extra_references_cover_other_plugins() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            ("references/r.md", "run /other:thing now"),
        ]);
        let opts = ProjectOptions {
            extra_references: vec![("other:thing".into(), "$other:thing-2".into())],
            ..ProjectOptions::default()
        };
        assert_eq!(
            project(&map, &opts).unwrap().text("references/r.md"),
            Some("run $other:thing-2 now")
        );
    }

    #[test]
    fn generated_agent_does_not_overwrite_authored_skill_dir_with_different_frontmatter_name() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            (
                "skills/aux-2/SKILL.md",
                "---\nname: custom-helper\ndescription: Authored\n---\nAuthored skill body.\n",
            ),
            (
                "agents/aux.md",
                "---\ndescription: Aux agent\n---\nAgent body.\n",
            ),
        ]);
        for discover_commands in [false, true] {
            let opts = ProjectOptions {
                discover_commands,
                ..ProjectOptions::default()
            };
            let out = project(&map, &opts).unwrap();
            let authored = out.text("skills/aux-2/SKILL.md").unwrap();
            assert!(authored.contains("name: custom-helper"), "{authored}");
            assert!(authored.contains("Authored skill body."), "{authored}");
            let generated = out.text("skills/aux-2-2/SKILL.md").unwrap();
            assert!(generated.contains("name: aux-2\n"), "{generated}");
            assert!(generated.contains("Agent body."), "{generated}");
            assert!(out.contains_key("skills/aux-2-2/agents/openai.yaml"));
        }
    }

    #[test]
    fn reserved_command_does_not_displace_explicit_sibling_and_matches_dollar_menu() {
        use fleet_core::commands::{CommandReport, CommandSyntax};
        use fleet_core::plugins::{
            PluginEntry, PluginInventory, PluginMember, PluginSelection, PluginSource,
        };
        use fleet_core::time::Timestamp;

        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            (
                "commands/aux.md",
                "---\ndescription: Auxiliary\n---\nCall /p:aux and $p:aux and $p:aux-2 and $$p:aux.\n",
            ),
            (
                "commands/aux-2.md",
                "---\ndescription: Explicit two\n---\nBody two.\n",
            ),
            (
                "references/r.md",
                "See [aux](commands/aux.md) and $p:aux and $p:aux-2 and $$p:aux.",
            ),
        ]);
        let opts = ProjectOptions {
            discover_commands: true,
            ..ProjectOptions::default()
        };
        let out = project(&map, &opts).unwrap();
        assert!(!out.contains_key("skills/aux/SKILL.md"));
        let explicit = out.text("skills/aux-2/SKILL.md").unwrap();
        assert!(explicit.contains("name: aux-2\n"), "{explicit}");
        assert!(explicit.contains("Body two."), "{explicit}");
        let fallback = out.text("skills/aux-3/SKILL.md").unwrap();
        assert!(fallback.contains("name: aux-3\n"), "{fallback}");
        assert!(
            fallback.contains("Call $p:aux-3 and $p:aux-3 and $p:aux-2 and $$p:aux."),
            "{fallback}"
        );
        assert_eq!(
            out.text("references/r.md"),
            Some("See [aux](skills/aux-3/SKILL.md) and $p:aux-3 and $p:aux-2 and $$p:aux.")
        );

        let entry = PluginEntry {
            builtin: false,
            name: "p".into(),
            description: None,
            version: None,
            source: PluginSource::Path {
                path: std::path::PathBuf::from("/p"),
                root: None,
            },
            root: String::new(),
            layouts: Vec::new(),
            agy_layout: false,
            warnings: Vec::new(),
            added_at: Timestamp(0),
            inventory: PluginInventory {
                commands: vec![
                    PluginMember {
                        name: "aux".into(),
                        description: "Auxiliary".into(),
                    },
                    PluginMember {
                        name: "aux-2".into(),
                        description: "Explicit two".into(),
                    },
                ],
                ..PluginInventory::default()
            },
        };
        let menu = CommandReport::new(CommandSyntax::Dollar, [])
            .through_plugins(&PluginSelection::of(["p"]), &[entry]);
        let menu_names: Vec<&str> = menu.commands.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(menu_names, vec!["p:aux-2", "p:aux-3"]);
    }

    #[test]
    fn invocation_rewrites_are_single_pass_across_chained_renames_and_openai_yaml() {
        let map = files(&[
            (".claude-plugin/plugin.json", r#"{"name":"p"}"#),
            ("commands/aux.md", "---\ndescription: Aux\n---\nAux body.\n"),
            (
                "agents/aux-2.md",
                "---\ndescription: Aux two agent\n---\nAgent body.\n",
            ),
            (
                "commands/a--b.md",
                "---\ndescription: Double dash\n---\nDash body.\n",
            ),
            (
                "agents/a-b.md",
                "---\ndescription: Single dash agent\n---\nSingle body.\n",
            ),
            (
                "skills/helper/SKILL.md",
                "---\nname: helper\ndescription: Helper\n---\nCall /p:aux, $p:aux, $p:aux-2, $$p:aux, $p:a--b, and $p:a-b.\n",
            ),
            (
                "skills/helper/agents/openai.yaml",
                "interface:\n  default_prompt: \"Use $p:aux, $p:aux-2, $p:a--b, $p:a-b from ${CLAUDE_PLUGIN_ROOT}\"\n",
            ),
        ]);
        let opts = ProjectOptions {
            plugin_root: "/root".into(),
            ..ProjectOptions::default()
        };
        let out = project(&map, &opts).unwrap();
        let helper = out.text("skills/helper/SKILL.md").unwrap();
        assert!(
            helper.contains("Call $p:aux-2, $p:aux-2, $p:aux-2-2, $$p:aux, $p:a-b, and $p:a-b-2."),
            "{helper}"
        );
        let yaml = out.text("skills/helper/agents/openai.yaml").unwrap();
        assert!(
            yaml.contains("Use $p:aux-2, $p:aux-2-2, $p:a-b, $p:a-b-2 from /root"),
            "{yaml}"
        );
    }
}
