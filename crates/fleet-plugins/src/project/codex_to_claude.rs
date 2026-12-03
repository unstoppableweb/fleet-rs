//! Codex layout -> Claude layout (best effort).
//!
//! The inverse of what is lossless: skills move over unchanged, a skill's
//! `agents/openai.yaml` policy `allow_implicit_invocation: false` becomes
//! `disable-model-invocation: true` in its frontmatter, and the manifest is
//! rewritten as `.claude-plugin/plugin.json` without Codex-only keys
//! (`apps`, `interface`, `mcpServers`: Claude discovers `.mcp.json` by
//! convention). The `skills` list is kept: it is the allowlist of the
//! plugin's skills (switched-off ones already removed from it), and Claude
//! reads the same key. Text is not rewritten, so `$plugin:skill`
//! invocations stay as written.

use serde_json::Value;

use crate::error::{PluginError, ProjectionError};
use crate::filemap::{FileMap, FileMapExt};
use crate::layout::Layout;
use crate::yaml::{self, Yaml};

const CODEX_ONLY_KEYS: [&str; 3] = ["apps", "interface", "mcpServers"];

pub(super) fn project(files: &FileMap) -> Result<FileMap, ProjectionError> {
    let manifest_bytes = files
        .get(Layout::Codex.marker_path())
        .ok_or(PluginError::MissingManifest(Layout::Codex))?;
    let mut manifest: Value = serde_json::from_slice(manifest_bytes)?;
    if let Some(obj) = manifest.as_object_mut() {
        for key in CODEX_ONLY_KEYS {
            obj.remove(key);
        }
    }
    let mut out = FileMap::new();
    for (path, bytes) in files {
        let p = path.as_str();
        if p.starts_with(".codex-plugin/") || is_skill_policy(p) {
            continue;
        }
        out.insert(path.clone(), bytes.clone());
    }
    for (path, bytes) in files {
        let p = path.as_str();
        let Some(skill_dir) = p
            .strip_suffix("/agents/openai.yaml")
            .filter(|d| d.starts_with("skills/"))
        else {
            continue;
        };
        let allow = std::str::from_utf8(bytes)
            .ok()
            .and_then(|t| yaml::parse(t).ok())
            .and_then(|doc| {
                doc.get("policy")
                    .and_then(|p| p.get("allow_implicit_invocation"))
                    .and_then(Yaml::as_bool)
            });
        if allow == Some(false) {
            let skill_md = format!("{skill_dir}/SKILL.md");
            if let Some(text) = files.text(&skill_md) {
                out.insert_text(&skill_md, set_disable_model_invocation(text))?;
            }
        }
    }
    let mut json = serde_json::to_string_pretty(&manifest)?;
    json.push('\n');
    out.insert_text(Layout::Claude.marker_path(), json)?;
    Ok(out)
}

fn is_skill_policy(path: &str) -> bool {
    path.starts_with("skills/")
        && path.ends_with("/agents/openai.yaml")
        && path.matches('/').count() == 3
}

/// Adds `disable-model-invocation: true` to a SKILL.md, creating a frontmatter
/// block when there is none.
fn set_disable_model_invocation(text: &str) -> String {
    let Some((yaml_src, _)) = crate::frontmatter::split(text) else {
        return format!("---\ndisable-model-invocation: true\n---\n{text}");
    };
    if yaml_src
        .lines()
        .any(|l| l.starts_with("disable-model-invocation:"))
    {
        return text.to_owned();
    }
    let bom_len = if text.starts_with('\u{feff}') {
        '\u{feff}'.len_utf8()
    } else {
        0
    };
    let newline = if text[bom_len..].starts_with("---\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    // The YAML starts right after the opening fence line; insert after its last line.
    let insert_at = bom_len + 3 + newline.len() + yaml_src.len();
    format!(
        "{}{newline}disable-model-invocation: true{}",
        &text[..insert_at],
        &text[insert_at..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files(entries: &[(&str, &str)]) -> FileMap {
        let mut m = FileMap::new();
        for (p, c) in entries {
            m.insert_text(p, *c).unwrap();
        }
        m
    }

    #[test]
    fn rewrites_manifest_and_policy() {
        let map = files(&[
            (
                ".codex-plugin/plugin.json",
                r#"{"name":"p","version":"1.0.0","skills":"./skills/","mcpServers":"./.mcp.json","interface":{"displayName":"P"}}"#,
            ),
            (
                "skills/a/SKILL.md",
                "---\nname: a\ndescription: d\n---\nbody\n",
            ),
            (
                "skills/a/agents/openai.yaml",
                "policy:\n  allow_implicit_invocation: false\n",
            ),
            ("skills/b/SKILL.md", "no frontmatter\n"),
            (
                "skills/b/agents/openai.yaml",
                "policy:\n  allow_implicit_invocation: false\n",
            ),
            ("skills/c/SKILL.md", "---\nname: c\n---\n"),
            (
                "skills/c/agents/openai.yaml",
                "policy:\n  allow_implicit_invocation: true\n",
            ),
            (".mcp.json", "{}"),
        ]);
        let out = project(&map).unwrap();
        assert!(!out.keys().any(|k| k.as_str().starts_with(".codex-plugin/")));
        let manifest: Value = serde_json::from_slice(&out[".claude-plugin/plugin.json"]).unwrap();
        assert_eq!(
            manifest,
            serde_json::json!({"name": "p", "version": "1.0.0", "skills": "./skills/"}),
            "the skills allowlist is kept"
        );
        assert_eq!(
            out.text("skills/a/SKILL.md"),
            Some("---\nname: a\ndescription: d\ndisable-model-invocation: true\n---\nbody\n")
        );
        assert_eq!(
            out.text("skills/b/SKILL.md"),
            Some("---\ndisable-model-invocation: true\n---\nno frontmatter\n")
        );
        assert_eq!(out.text("skills/c/SKILL.md"), Some("---\nname: c\n---\n"));
        assert!(!out.contains_key("skills/a/agents/openai.yaml"));
        assert!(out.contains_key(".mcp.json"));
    }

    #[test]
    fn missing_manifest_is_an_error() {
        assert!(project(&FileMap::new()).is_err());
    }
}
