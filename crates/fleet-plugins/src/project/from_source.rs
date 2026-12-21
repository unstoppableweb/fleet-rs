//! Source layout (`plugins/<name>/` in agent-plugins) -> Claude and Codex.
//!
//! A port of `packages/plugin-helper/src/emitters/{claude,codex}.ts`.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use super::common::{
    CodexInterface, CodexManifest, is_excluded, is_markdown, is_openai_yaml, json_pretty,
    policy_yaml,
};
use super::{McpPolicy, ProjectOptions};
use crate::error::ProjectionError;
use crate::filemap::{FileMap, FileMapExt, below};
use crate::frontmatter;
use crate::layout::Layout;
use crate::markdown::{
    AgentRef, Dialect, Target, allocate_skill_names, normalize_generated, render_conditionals,
    rewrite_agent_refs, rewrite_codex_invocations, rewrite_command_links, rewrite_qualified,
    rewrite_relative_links, set_ref, sort_refs, title_case_kebab,
};
use crate::path::RelPath;
use crate::plugin::{Member, Plugin};
use crate::source::{ResolvedSource, SourceConfig};
use crate::yaml::EmitStyle;

fn load(
    files: &FileMap,
    opts: &ProjectOptions,
) -> Result<(Plugin, ResolvedSource), ProjectionError> {
    let plugin = Plugin::parse(files, Layout::Source)?;
    let text = files
        .text("plugin.yaml")
        .ok_or_else(|| ProjectionError::SourceConfig("plugin.yaml is not UTF-8".into()))?;
    let config = SourceConfig::parse(text).map_err(ProjectionError::SourceConfig)?;
    Ok((plugin, config.resolve(&opts.source_defaults)))
}

fn template_err(path: &RelPath, reason: &'static str) -> ProjectionError {
    ProjectionError::Template {
        path: path.to_string(),
        reason,
    }
}

// ───────────────────────────── Source -> Claude ─────────────────────────────

#[derive(serde::Serialize)]
struct ClaudeManifest<'a> {
    name: &'a str,
    version: &'a str,
    description: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    author: Option<&'a crate::source::Author>,
    #[serde(skip_serializing_if = "Option::is_none")]
    homepage: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    repository: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    license: Option<&'a str>,
    keywords: &'a [String],
}

pub(super) fn to_claude(
    files: &FileMap,
    opts: &ProjectOptions,
) -> Result<FileMap, ProjectionError> {
    let (_plugin, config) = load(files, opts)?;
    let mut out = FileMap::new();
    for (path, bytes) in files {
        if path.as_str() == "plugin.yaml"
            || path.has_component(".claude-plugin")
            || is_excluded(path)
        {
            continue;
        }
        if opts.mcp == McpPolicy::Strip && matches!(path.as_str(), ".mcp.json" | "mcp/.mcp.json") {
            continue;
        }
        let bytes = match std::str::from_utf8(bytes) {
            Ok(text) if is_markdown(path) => Bytes::from(
                render_conditionals(text, Target::Claude).map_err(|r| template_err(path, r))?,
            ),
            _ => bytes.clone(),
        };
        out.insert(path.clone(), bytes);
    }
    let manifest = ClaudeManifest {
        name: &config.name,
        version: &config.version,
        description: config
            .claude_description
            .as_deref()
            .unwrap_or(&config.description),
        author: config.author.as_ref(),
        homepage: config.homepage.as_deref(),
        repository: config.repository.as_deref(),
        license: config.license.as_deref(),
        keywords: &config.keywords,
    };
    let mut json = json_pretty(&manifest)?;
    json.push('\n');
    out.insert_text(".claude-plugin/plugin.json", json)?;
    Ok(out)
}

// ───────────────────────────── Source -> Codex ─────────────────────────────

/// The Codex contract bullets agent-plugins embeds in generated READMEs
/// (`docs/adr/codex-plugin-contract.md`, bullet lines only).
const CONTRACT_SUMMARY: &str = "\
- Per-plugin Codex manifests live at `.codex-plugin/plugin.json`.
- Codex plugins can bundle `skills/`, `.mcp.json`, `.app.json`, and `assets/` at the plugin root.
- Repository-local Codex marketplaces live at `.agents/plugins/marketplace.json`.
- Marketplace plugin entries use `source: { source: \"local\", path: \"./codex-plugins/<plugin>\" }` plus `policy.installation`, `policy.authentication`, and `category`.
- Skills are directories with `SKILL.md`; optional skill metadata goes in `agents/openai.yaml`.
- `agents/openai.yaml` currently supports appearance metadata, `policy.allow_implicit_invocation`, and dependency declarations.
- Explicit invocation uses `$<plugin-name>:<skill-name>` (e.g., `$ud-git:open-pr`). Setting `policy.allow_implicit_invocation: false` disables automatic invocation while preserving explicit `$skill` usage.
- Current Codex docs describe hooks as Codex configuration behavior, not as a native plugin-packaged contract. This repo therefore bundles hooks as a compatibility artifact with an explicit note instead of claiming native plugin install support.
- Current Codex docs describe custom subagents as `.codex/agents/*.toml` configuration, not as plugin-distributed assets. Source `agents/*.md` are therefore projected into explicit Codex skills during generation.
- https://developers.openai.com/codex/plugins/build
- https://developers.openai.com/codex/skills
- https://developers.openai.com/codex/mcp
- https://developers.openai.com/codex/subagents";

const DIALECT: Dialect = Dialect::AgentPlugins;

struct Plan {
    plugin_name: String,
    command_names: BTreeMap<String, String>,
    command_dirs: BTreeMap<String, String>,
    agent_names: BTreeMap<String, String>,
    agent_dirs: BTreeMap<String, String>,
    refs: Vec<(String, String)>,
    renamed: Vec<(String, String)>,
}

impl Plan {
    fn build(plugin: &Plugin, extra: &[(String, String)]) -> Self {
        let mut used: BTreeSet<String> = plugin
            .skills
            .iter()
            .map(|s| s.name.to_ascii_lowercase())
            .collect();
        let name = &plugin.manifest.name;
        let mut refs = Vec::new();
        let mut renamed = Vec::new();
        for skill in &plugin.skills {
            set_ref(
                &mut refs,
                format!("{name}:{}", skill.name),
                format!("${}", skill.name),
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
            .map(|skill| skill.dir_name().to_ascii_lowercase())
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
        // Own entries win over same-key extras (the reference map is keyed).
        let own: BTreeSet<String> = refs.iter().map(|(k, _)| k.clone()).collect();
        refs.extend(extra.iter().filter(|(k, _)| !own.contains(k)).cloned());
        sort_refs(&mut refs);
        Self {
            plugin_name: name.clone(),
            command_names,
            command_dirs,
            agent_names,
            agent_dirs,
            refs,
            renamed,
        }
    }

    /// The `plugin:member -> invocation` entries this plugin contributes.
    fn own_references(&self, plugin: &Plugin) -> Vec<(String, String)> {
        let own: BTreeSet<&str> = plugin.skills.iter().map(|s| s.name.as_str()).collect();
        self.refs
            .iter()
            .filter(|(key, _)| {
                key.strip_prefix(&format!("{}:", plugin.manifest.name))
                    .is_some_and(|member| {
                        own.contains(member)
                            || self.command_names.contains_key(member)
                            || self.agent_names.contains_key(member)
                    })
            })
            .cloned()
            .collect()
    }

    /// `transformCodexMarkdown`.
    fn transform(
        &self,
        content: &str,
        path: &RelPath,
        relink: Option<(&str, &str)>,
    ) -> Result<String, ProjectionError> {
        let mut text =
            render_conditionals(content, Target::Codex).map_err(|r| template_err(path, r))?;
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
        text = rewrite_agent_refs(&text, &self.plugin_name, &agents, DIALECT);
        text = rewrite_qualified(&text, &self.refs);
        Ok(normalize_generated(&text, DIALECT))
    }

    /// Copies `dir` (a source directory) to `dest_dir`, transforming markdown.
    fn copy_dir(
        &self,
        files: &FileMap,
        dir: &str,
        dest_dir: &str,
        transform_markdown: bool,
        out: &mut FileMap,
    ) -> Result<(), ProjectionError> {
        for (path, rest, bytes) in below(files, dir) {
            if is_excluded(path) {
                continue;
            }
            let dest = format!("{dest_dir}/{rest}");
            let data = match std::str::from_utf8(bytes) {
                Ok(text) if transform_markdown && is_markdown(path) => {
                    Bytes::from(self.transform(text, path, None)?)
                }
                Ok(text) if transform_markdown && is_openai_yaml(path) => {
                    Bytes::from(rewrite_codex_invocations(text, &self.renamed))
                }
                _ => bytes.clone(),
            };
            out.insert(RelPath::new(dest)?, data);
        }
        Ok(())
    }
}

fn generated_skill(
    name: &str,
    title: &str,
    description: &str,
    intro: &[String],
    original: &str,
) -> String {
    let mut body = format!("# {title}\n\n");
    for line in intro {
        body.push_str(line);
        body.push('\n');
    }
    body.push('\n');
    body.push_str(original.trim());
    body.push('\n');
    frontmatter::render(
        &[("name", name), ("description", description)],
        &body,
        Some(80),
    )
}

/// The cross-plugin reference entries `plugin` contributes to a repository-wide
/// map (see [`super::codex_references`]).
pub(super) fn references(plugin: &Plugin) -> Vec<(String, String)> {
    let plan = Plan::build(plugin, &[]);
    plan.own_references(plugin)
}

pub(super) fn to_codex(files: &FileMap, opts: &ProjectOptions) -> Result<FileMap, ProjectionError> {
    let (mut plugin, config) = load(files, opts)?;
    if opts.discover_commands {
        super::common::order_commands(&mut plugin.commands);
    }
    let plan = Plan::build(&plugin, &opts.extra_references);
    let name = plugin.manifest.name.as_str();
    let mut out = FileMap::new();
    let mut notes: Vec<String> = Vec::new();
    let mut projected: Vec<(String, &'static str, String)> = Vec::new();

    plan.copy_dir(files, "references", "references", true, &mut out)?;
    plan.copy_dir(files, "assets", "assets", false, &mut out)?;
    plan.copy_dir(files, "hooks", "hooks", false, &mut out)?;
    let has_hooks = files.keys().any(|p| p.as_str().starts_with("hooks/"));

    if let Some((path, bytes)) = files.get_key_value("index.md") {
        let data = match std::str::from_utf8(bytes) {
            Ok(text) => Bytes::from(plan.transform(text, path, Some(("index.md", "index.md")))?),
            Err(_) => bytes.clone(),
        };
        out.insert(path.clone(), data);
    }

    // MCP / app configs are copied verbatim (agent-plugins) unless stripped.
    let mcp_source = [".mcp.json", "mcp/.mcp.json"]
        .into_iter()
        .find(|p| files.contains_key(*p));
    let has_mcp = mcp_source.is_some() && opts.mcp == McpPolicy::Keep;
    if let (true, Some(src)) = (has_mcp, mcp_source) {
        out.insert(RelPath::new(".mcp.json")?, files[src].clone());
    }
    let app_source = [".app.json", "apps/.app.json"]
        .into_iter()
        .find(|p| files.contains_key(*p));
    if let Some(src) = app_source {
        out.insert(RelPath::new(".app.json")?, files[src].clone());
    }

    // Skills: copied as-is (markdown rewritten), policy file when model invocation is disabled.
    for skill in &plugin.skills {
        let dest = format!("skills/{}", skill.dir_name());
        plan.copy_dir(files, &skill.dir, &dest, true, &mut out)?;
        projected.push((skill.name.clone(), "skill", skill.name.clone()));
        if skill.user_invocable == Some(false) {
            notes.push(format!(
                "Skill `{}` uses `user-invocable: false` in source. Codex plugin skills do not expose an equivalent visibility control, so the skill remains explicitly selectable.",
                skill.name
            ));
        }
        let allow_implicit = skill.disable_model_invocation != Some(true);
        if let Some(yaml) = policy_yaml(allow_implicit, None, None, EmitStyle::YamlLib) {
            out.insert_text(&format!("{dest}/agents/openai.yaml"), yaml)?;
        }
    }

    for command in &plugin.commands {
        let generated = &plan.command_names[&command.name];
        let dir = format!("skills/{}", plan.command_dirs[&command.name]);
        projected.push((generated.clone(), "command", command.name.clone()));
        let dest = format!("{dir}/SKILL.md");
        let (meta, body, path) = member_body(files, command, Target::Codex)?;
        let rewritten = plan.transform(&body, &path, Some((&command.path, &dest)))?;
        if opts.discover_commands {
            super::common::write_command_skill(
                &mut out, &dir, generated, command, &meta, &rewritten,
            )?;
            continue;
        }
        let invocation = format!("${name}:{generated}");
        let description = format!(
            "{invocation} only. {}",
            non_empty(&command.description).unwrap_or_else(|| format!(
                "Generated Codex wrapper for the {} command.",
                command.name
            ))
        );
        let intro = [format!(
            "Use it only through explicit `{invocation}` invocation. Codex will not invoke it implicitly."
        )];
        out.insert_text(
            &dest,
            generated_skill(
                generated,
                &format!("{} Command", title_case_kebab(&command.name, DIALECT)),
                &description,
                &intro,
                &rewritten,
            ),
        )?;
        if let Some(yaml) = policy_yaml(
            false,
            Some(&title_case_kebab(&command.name, DIALECT)),
            Some(&command.description),
            EmitStyle::YamlLib,
        ) {
            out.insert_text(&format!("{dir}/agents/openai.yaml"), yaml)?;
        }
    }

    // Agents -> explicit-only skills.
    for agent in &plugin.agents {
        let generated = &plan.agent_names[&agent.name];
        let dir = format!("skills/{}", plan.agent_dirs[&agent.name]);
        let invocation = format!("${name}:{generated}");
        let (_, body, path) = member_body(files, agent, Target::Codex)?;
        let rewritten = plan.transform(&body, &path, None)?;
        let description = format!(
            "{invocation} only. {}",
            non_empty(&agent.description).unwrap_or_else(|| format!(
                "Generated Codex skill wrapper for source agent {}.",
                agent.name
            ))
        );
        let intro = [
            "Current Codex plugin packaging does not distribute custom subagents, so this source agent is projected as an explicit-invocation skill.".to_owned(),
            format!("Invoke it with `{invocation}`. Codex will not auto-invoke it."),
        ];
        out.insert_text(
            &format!("{dir}/SKILL.md"),
            generated_skill(
                generated,
                &format!("{} Agent", title_case_kebab(&agent.name, DIALECT)),
                &description,
                &intro,
                &rewritten,
            ),
        )?;
        if let Some(yaml) = policy_yaml(
            false,
            Some(&title_case_kebab(&agent.name, DIALECT)),
            Some(&agent.description),
            EmitStyle::YamlLib,
        ) {
            out.insert_text(&format!("{dir}/agents/openai.yaml"), yaml)?;
        }
        notes.push(format!(
            "Source agent `{}` is emitted as explicit skill `{generated}` because current Codex plugin packaging supports skills, not packaged custom subagents.",
            agent.name
        ));
        projected.push((generated.clone(), "agent", agent.name.clone()));
    }

    let manifest = CodexManifest {
        name: config.name.clone(),
        version: Some(config.version.clone()),
        description: Some(
            config
                .codex_description
                .clone()
                .unwrap_or_else(|| config.description.clone()),
        ),
        author: config.author.clone(),
        homepage: config.homepage.clone(),
        repository: config.repository.clone(),
        license: config.license.clone(),
        keywords: Some(config.keywords.clone()),
        skills: (!plugin.skills.is_empty()
            || !plugin.commands.is_empty()
            || !plugin.agents.is_empty())
        .then_some("./skills/"),
        mcp_servers: has_mcp.then_some("./.mcp.json"),
        apps: app_source.map(|_| "./.app.json"),
        interface: CodexInterface {
            display_name: title_case_kebab(&config.name, DIALECT),
            short_description: None,
            category: None,
            developer_name: None,
        },
    };
    let mut json = json_pretty(&manifest)?;
    json.push('\n');
    out.insert_text(".codex-plugin/plugin.json", json)?;
    out.insert_text(
        "README.md",
        readme(
            &config,
            opts,
            &projected,
            notes,
            has_hooks,
            !plugin.agents.is_empty(),
        ),
    )?;
    Ok(out)
}

fn non_empty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_owned())
}

/// `matter(renderTargetConditionals(file)).content` for a command/agent file.
fn member_body(
    files: &FileMap,
    member: &Member,
    target: Target,
) -> Result<(frontmatter::Frontmatter, String, RelPath), ProjectionError> {
    let path = RelPath::new(member.path.clone())?;
    let raw = files.text(&member.path).unwrap_or_default();
    let rendered = render_conditionals(raw, target).map_err(|r| template_err(&path, r))?;
    let (meta, body) = frontmatter::parse(&rendered);
    Ok((meta, body.to_owned(), path))
}

fn readme(
    config: &ResolvedSource,
    opts: &ProjectOptions,
    projected: &[(String, &'static str, String)],
    compatibility_notes: Vec<String>,
    has_hooks: bool,
    has_agents: bool,
) -> String {
    let contract = opts.contract_summary.as_deref().unwrap_or(CONTRACT_SUMMARY);
    let mut lines: Vec<String> = vec![
        "# Generated Codex Plugin".into(),
        String::new(),
        "This directory is generated from the canonical source plugin under `plugins/`.".into(),
        "Do not edit files in this tree by hand; update source content and rerun `npm run plugins:generate` instead.".into(),
        "Hooks and standalone custom agents are not formally supported by Codex plugin manifests as of March 30, 2026. This bundle includes compatibility projections for those source assets instead of claiming native install support.".into(),
        String::new(),
        "## Contract".into(),
        String::new(),
        contract.trim().to_owned(),
        String::new(),
        "## Projected Skills".into(),
        String::new(),
    ];
    if projected.is_empty() {
        lines.push("This plugin does not currently emit Codex skills.".into());
    } else {
        for (skill, kind, source) in projected {
            lines.push(format!("- `{skill}` from {kind} `{source}`"));
        }
    }
    lines.push(String::new());
    lines.push("## Compatibility Notes".into());
    lines.push(String::new());
    let mut all_notes: Vec<String> = config.codex_notes.clone();
    all_notes.extend(compatibility_notes);
    if has_hooks {
        all_notes.push("Hooks are bundled under `hooks/` for compatibility only. Codex plugin manifests do not formally support packaged hooks as of March 30, 2026, so these files are included for manual installation and future compatibility.".into());
    }
    if has_agents {
        all_notes.push("Standalone custom agents are not formally supported by Codex plugin manifests as of March 30, 2026. Source agents are emitted as explicit-invocation skills with `agents/openai.yaml` metadata.".into());
    }
    if all_notes.is_empty() {
        lines.push("No compatibility notes for this plugin.".into());
    } else {
        for note in all_notes {
            lines.push(format!("- {note}"));
        }
    }
    lines.push(String::new());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_to_codex_separates_generated_agent_dir_from_authored_skill_dir() {
        let mut map = FileMap::new();
        map.insert_text("plugin.yaml", "name: p\ndescription: Demo\n")
            .unwrap();
        map.insert_text(
            "skills/aux-2/SKILL.md",
            "---\nname: custom-helper\ndescription: Authored\n---\nAuthored $p:aux body.\n",
        )
        .unwrap();
        map.insert_text(
            "skills/aux-2/agents/openai.yaml",
            "interface:\n  default_prompt: \"Run $p:aux\"\n",
        )
        .unwrap();
        map.insert_text(
            "agents/aux.md",
            "---\ndescription: Aux agent\n---\nAgent body.\n",
        )
        .unwrap();

        let out = to_codex(&map, &ProjectOptions::default()).unwrap();
        let authored = out.text("skills/aux-2/SKILL.md").unwrap();
        assert!(authored.contains("name: custom-helper"), "{authored}");
        assert!(authored.contains("Authored $p:aux-2 body."), "{authored}");
        let authored_yaml = out.text("skills/aux-2/agents/openai.yaml").unwrap();
        assert!(authored_yaml.contains("Run $p:aux-2"), "{authored_yaml}");
        let agent = out.text("skills/aux-2-2/SKILL.md").unwrap();
        assert!(agent.contains("name: aux-2\n"), "{agent}");
        assert!(agent.contains("Agent body."), "{agent}");
        assert!(out.contains_key("skills/aux-2-2/agents/openai.yaml"));
    }
}
