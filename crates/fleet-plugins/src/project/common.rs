//! Pieces shared by the projections.

use std::collections::BTreeSet;

use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;

use crate::error::ProjectionError;
use crate::filemap::{FileMap, FileMapExt, below};
use crate::frontmatter::{self, Frontmatter};
use crate::layout::Layout;
use crate::markdown::{
    Dialect, allocate_skill_names, rewrite_codex_invocations, rewrite_relative_links,
    title_case_kebab,
};
use crate::path::RelPath;
use crate::plugin::{Member, SkillIndex, manifest_paths, parse_manifest_layout};
use crate::source::Author;
use crate::yaml::{self, EmitStyle, Yaml};

pub(super) fn order_commands(commands: &mut Vec<Member>) {
    commands.sort_by(|left, right| left.name.cmp(&right.name));
    commands.dedup_by(|left, right| left.name == right.name);
}

pub(super) fn occupied_dirs(files: &FileMap, root: &str) -> BTreeSet<String> {
    below(files, root)
        .map(|(_, rest, _)| {
            rest.split_once('/')
                .map_or(rest, |(dir, _)| dir)
                .to_ascii_lowercase()
        })
        .collect()
}

pub(super) fn write_command_skill(
    out: &mut FileMap,
    dir: &str,
    generated: &str,
    command: &Member,
    meta: &Frontmatter,
    body: &str,
) -> Result<(), ProjectionError> {
    let description = if command.description.is_empty() {
        format!("Run the {} command.", command.name)
    } else {
        command.description.clone()
    };
    let skill = frontmatter::render(
        &[("name", generated), ("description", &description)],
        body,
        None,
    );
    out.insert_text(&format!("{dir}/SKILL.md"), skill)?;
    let implicit = meta.bool("disable-model-invocation") != Some(true);
    let title = title_case_kebab(&command.name, Dialect::AgentPlugins);
    if let Some(policy) = policy_yaml(
        implicit,
        Some(&title),
        Some(&description),
        EmitStyle::YamlLib,
    ) {
        out.insert_text(&format!("{dir}/agents/openai.yaml"), policy)?;
    }
    Ok(())
}

pub(super) fn native_command_skills(files: &FileMap) -> Result<FileMap, ProjectionError> {
    let index = SkillIndex::new(files);
    let mut plugin = parse_manifest_layout(files, Layout::Codex, &index)?;
    let mut out = files.clone();
    if plugin.commands.is_empty() {
        return Ok(out);
    }
    let marker = Layout::Codex.marker_path();
    let mut manifest: Value = serde_json::from_slice(&files[marker])?;
    let paths = manifest_paths(manifest.get("skills"), None);
    let container = paths
        .iter()
        .find(|path| !path.is_empty() && index.count(path) == 0);
    let root = container.map_or("skills", String::as_str);
    let mut used = plugin
        .skills
        .iter()
        .map(|skill| skill.name.to_ascii_lowercase())
        .collect();
    let mut dirs = occupied_dirs(files, root);
    let mut listed = (container.is_none() && manifest.get("skills").is_some()).then(|| {
        paths
            .iter()
            .map(|path| Value::String(format!("./{path}")))
            .collect::<Vec<_>>()
    });
    order_commands(&mut plugin.commands);
    let generated_names = allocate_skill_names(
        plugin.commands.iter().map(|command| command.name.as_str()),
        &mut used,
    );
    let dir_names = allocate_skill_names(generated_names.iter().map(String::as_str), &mut dirs);
    let renamed: Vec<(String, String)> = plugin
        .commands
        .iter()
        .zip(&generated_names)
        .filter(|(command, generated)| command.name != **generated)
        .map(|(command, generated)| {
            (
                format!("{}:{}", plugin.manifest.name, command.name),
                format!("{}:{generated}", plugin.manifest.name),
            )
        })
        .collect();
    if !renamed.is_empty() {
        let updates: Vec<(RelPath, String)> = out
            .iter()
            .filter_map(|(path, bytes)| {
                if !(is_markdown(path) || is_openai_yaml(path)) {
                    return None;
                }
                let text = std::str::from_utf8(bytes).ok()?;
                let rewritten = rewrite_codex_invocations(text, &renamed);
                (rewritten != text).then(|| (path.clone(), rewritten))
            })
            .collect();
        for (path, rewritten) in updates {
            out.insert(path, Bytes::from(rewritten));
        }
    }
    for (command, (generated, dir_name)) in plugin
        .commands
        .iter()
        .zip(generated_names.iter().zip(&dir_names))
    {
        let dir = format!("{root}/{dir_name}");
        let (meta, raw) = frontmatter::parse(files.text(&command.path).unwrap_or_default());
        let body = rewrite_relative_links(raw, &command.path, &format!("{dir}/SKILL.md"));
        let body = rewrite_codex_invocations(&body, &renamed);
        write_command_skill(&mut out, &dir, generated, command, &meta, &body)?;
        if let Some(listed) = &mut listed {
            listed.push(Value::String(format!("./{dir}")));
        }
    }
    if container.is_some() {
        return Ok(out);
    }
    manifest["skills"] = listed.map_or_else(|| Value::String("./skills/".into()), Value::Array);
    out.insert_text(marker, json_pretty(&manifest)?)?;
    Ok(out)
}

/// Build artifacts that never reach a generated tree (agent-plugins'
/// `ALWAYS_EXCLUDED_NAMES`, matched on any path component).
pub(crate) fn is_excluded(path: &RelPath) -> bool {
    path.has_component("__pycache__") || path.has_component(".DS_Store")
}

pub(crate) fn is_markdown(path: &RelPath) -> bool {
    path.extension().as_deref() == Some(".md")
}

pub(super) fn is_openai_yaml(path: &RelPath) -> bool {
    path.as_str() == "agents/openai.yaml" || path.as_str().ends_with("/agents/openai.yaml")
}

/// Text extensions Canopy rewrites `${CLAUDE_PLUGIN_ROOT}` in.
pub(crate) fn is_canopy_text(path: &RelPath) -> bool {
    matches!(
        path.extension().as_deref(),
        Some(
            ".cjs"
                | ".css"
                | ".html"
                | ".js"
                | ".json"
                | ".jsx"
                | ".mjs"
                | ".md"
                | ".py"
                | ".sh"
                | ".ts"
                | ".tsx"
                | ".txt"
                | ".yaml"
                | ".yml"
        )
    )
}

/// The `.codex-plugin/plugin.json` document, in the reference key order.
#[derive(Debug, Serialize)]
pub(crate) struct CodexManifest {
    pub(crate) name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) author: Option<Author>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) homepage: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) license: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) keywords: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) skills: Option<&'static str>,
    #[serde(rename = "mcpServers", skip_serializing_if = "Option::is_none")]
    pub(crate) mcp_servers: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) apps: Option<&'static str>,
    pub(crate) interface: CodexInterface,
}

#[derive(Debug, Serialize)]
pub(crate) struct CodexInterface {
    #[serde(rename = "displayName")]
    pub(crate) display_name: String,
    #[serde(rename = "shortDescription", skip_serializing_if = "Option::is_none")]
    pub(crate) short_description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) category: Option<String>,
    #[serde(rename = "developerName", skip_serializing_if = "Option::is_none")]
    pub(crate) developer_name: Option<String>,
}

/// `JSON.stringify(value, null, 2)` (no trailing newline).
pub(crate) fn json_pretty<T: Serialize>(value: &T) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(value)
}

/// Contents of a skill's `agents/openai.yaml`, or `None` when the defaults
/// (implicit invocation, no display metadata) apply.
pub(crate) fn policy_yaml(
    allow_implicit: bool,
    display_name: Option<&str>,
    short_description: Option<&str>,
    style: EmitStyle,
) -> Option<String> {
    let has_interface = display_name.is_some_and(|d| !d.is_empty())
        || short_description.is_some_and(|d| !d.is_empty());
    if allow_implicit && !has_interface {
        return None;
    }
    let mut entries: Vec<(String, Yaml)> = Vec::new();
    if has_interface {
        let mut interface = Vec::new();
        if let Some(d) = display_name {
            interface.push(("display_name".to_owned(), Yaml::Str(d.to_owned())));
        }
        if let Some(d) = short_description {
            interface.push(("short_description".to_owned(), Yaml::Str(d.to_owned())));
        }
        entries.push(("interface".to_owned(), Yaml::Map(interface)));
    }
    entries.push((
        "policy".to_owned(),
        Yaml::Map(vec![(
            "allow_implicit_invocation".to_owned(),
            Yaml::Bool(allow_implicit),
        )]),
    ));
    Some(yaml::emit(&Yaml::Map(entries), style))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_codex_command_renames_rewrite_invocations_and_keep_sibling_and_escaped() {
        let mut map = FileMap::new();
        map.insert_text(
            ".codex-plugin/plugin.json",
            r#"{"name":"p","skills":"./skills/"}"#,
        )
        .unwrap();
        map.insert_text(
            "skills/guide/SKILL.md",
            "---\nname: guide\ndescription: Guide\n---\nUse $p:aux, $p:aux-2, and $$p:aux.\n",
        )
        .unwrap();
        map.insert_text(
            "skills/guide/agents/openai.yaml",
            "interface:\n  default_prompt: \"Run $p:aux then $p:aux-2\"\n",
        )
        .unwrap();
        map.insert_text(
            "commands/aux.md",
            "---\ndescription: Auxiliary\n---\nSelf $p:aux and sibling $p:aux-2 and $$p:aux.\n",
        )
        .unwrap();
        map.insert_text(
            "commands/aux-2.md",
            "---\ndescription: Explicit two\n---\nSibling body.\n",
        )
        .unwrap();

        let out = native_command_skills(&map).unwrap();
        assert!(!out.contains_key("skills/aux/SKILL.md"));
        let sibling = out.text("skills/aux-2/SKILL.md").unwrap();
        assert!(sibling.contains("name: aux-2\n"), "{sibling}");
        assert!(sibling.contains("Sibling body."), "{sibling}");
        let fallback = out.text("skills/aux-3/SKILL.md").unwrap();
        assert!(fallback.contains("name: aux-3\n"), "{fallback}");
        assert!(
            fallback.contains("Self $p:aux-3 and sibling $p:aux-2 and $$p:aux."),
            "{fallback}"
        );
        let guide = out.text("skills/guide/SKILL.md").unwrap();
        assert!(
            guide.contains("Use $p:aux-3, $p:aux-2, and $$p:aux."),
            "{guide}"
        );
        let yaml = out.text("skills/guide/agents/openai.yaml").unwrap();
        assert!(yaml.contains("Run $p:aux-3 then $p:aux-2"), "{yaml}");
    }
}
