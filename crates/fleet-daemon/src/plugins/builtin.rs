//! Build-owned skills, embedded from the canonical repository files.

use bytes::Bytes;
use fleet_plugins::FileMapExt as _;

use super::{Inspected, PluginEntry, PluginSource, ServiceError, ServiceResult, entry_of};
use fleet_plugins::{FileMap, Layout, Plugin, PluginStore};

pub(super) use fleet_plugins::BUILTIN_PLUGIN_NAME as NAME;

// The retained shipping contract compares whole directories: adding a reference
// without embedding it here fails the contract, rather than shipping an omission.
const SKILLS: &[(&str, &[u8])] = &[
    (
        "skills/fleet-cli/SKILL.md",
        include_bytes!("../../../../skills/fleet-cli/SKILL.md"),
    ),
    (
        "skills/fleet-cli/references/plugins-endpoints-import.md",
        include_bytes!("../../../../skills/fleet-cli/references/plugins-endpoints-import.md"),
    ),
    (
        "skills/fleet-mcp/SKILL.md",
        include_bytes!("../../../../skills/fleet-mcp/SKILL.md"),
    ),
    (
        "skills/fleet-mcp/references/tools.md",
        include_bytes!("../../../../skills/fleet-mcp/references/tools.md"),
    ),
    (
        "skills/fleet-mcp/references/delegation.md",
        include_bytes!("../../../../skills/fleet-mcp/references/delegation.md"),
    ),
];

pub(super) fn ingest(store: &PluginStore, build_id: &str) -> ServiceResult<PluginEntry> {
    let mut files = FileMap::new();
    let manifest = serde_json::json!({
        "name": NAME,
        "version": format!("{}+{}", env!("CARGO_PKG_VERSION"), build_id),
        "description": "Built-in fleet CLI and MCP skills for coordinating agents, sessions and worktrees. Opt in per session or project.",
        "skills": "./skills/"
    });
    // Native manifests keep the skill bytes untouched for both providers.
    // Codex lists them as $fleet-tools:<skill>, without markdown projection.
    for marker in [".claude-plugin/plugin.json", ".codex-plugin/plugin.json"] {
        files
            .insert_text(marker, manifest.to_string())
            .map_err(|e| ServiceError::internal(format!("built-in manifest path: {e}")))?;
    }
    for &(path, bytes) in SKILLS {
        files
            .insert_bytes(path, Bytes::from_static(bytes))
            .map_err(|e| ServiceError::internal(format!("built-in skill path: {e}")))?;
    }
    let parsed = Plugin::parse(&files, Layout::Claude)
        .map_err(|e| ServiceError::internal(format!("built-in fleet skills: {e}")))?;
    let plugin = store
        .ingest_map(&files)
        .map_err(|e| ServiceError::internal(format!("publishing built-in fleet skills: {e}")))?;
    let mut entry = entry_of(
        &Inspected {
            files,
            parsed,
            mcp: Vec::new(),
            extension: false,
            warnings: Vec::new(),
        },
        PluginSource::Path {
            path: store.root_path(&plugin),
            root: None,
        },
        &plugin,
    );
    entry.builtin = true;
    Ok(entry)
}
