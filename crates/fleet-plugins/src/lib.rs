//! Plugin ingestion, projection and injection for fleet.
//!
//! A *plugin* is a directory of skills, commands, agents, hooks and MCP
//! configuration in one of the supported [`Layout`]s. This crate
//!
//! 1. reads it into an in-memory [`FileMap`] (validated paths, size caps),
//! 2. parses it into a [`Plugin`] inventory,
//! 3. projects it between layouts with pure functions ([`project`],
//!    [`strip_mcp`]),
//! 4. publishes it once as a content-addressed immutable root in a
//!    [`PluginStore`] so thousands of sessions share one copy, and
//! 5. builds per-harness [`InjectionPlan`]s that point a harness at the roots.
//!
//! The usual pipeline for a source plugin is
//! `read_dir -> project(Source -> Claude | Codex) -> strip_mcp -> ingest_map ->
//! pin -> InjectionPlan::for_*`.
//!
//! Per-session selections (6.3) build on it: [`build_effective`] derives, for
//! one plugin, one harness layout and a set of switched-off members, the root
//! that harness should load (members removed, MCP stripped, projected,
//! published), and [`LinkFarm`] gives a harness that re-reads plugin
//! directories while it runs (Claude `reload_plugins`) stable paths that can be
//! re-pointed at those immutable roots.
//!
//! # Projection rules
//!
//! **Source -> Claude** (agent-plugins `emitters/claude.ts`): copy everything
//! except `plugin.yaml`, any `.claude-plugin/` and build junk; evaluate
//! `{% if claude %}` blocks in `.md` files; write `.claude-plugin/plugin.json`
//! from `plugin.yaml` plus repository defaults.
//!
//! **Source -> Codex** (agent-plugins `emitters/codex.ts`): skills copied with
//! markdown rewritten for Codex (`{% if codex %}`, `/plugin:skill` -> `$skill`,
//! tool vocabulary normalized); each command and each agent becomes an
//! explicit-only skill (`$plugin:name`, `agents/openai.yaml` with
//! `allow_implicit_invocation: false`); `disable-model-invocation: true`
//! skills get the same policy file; `references/`, `assets/`, `hooks/`,
//! `.mcp.json`, `.app.json`, `index.md` are carried; a manifest and a
//! compatibility `README.md` are generated.
//!
//! **Claude -> Codex** (Canopy `projectClaudePluginForCodex`): the same
//! skill/command/agent mapping driven by the Claude manifest and
//! `${CLAUDE_PLUGIN_ROOT}` substitution, MCP servers converted to Codex
//! tables (bearer headers lifted into env-var references).
//!
//! **Codex -> Claude**: best effort. Skills move over unchanged, a skill's
//! `allow_implicit_invocation: false` policy becomes `disable-model-invocation:
//! true`, and the manifest loses its Codex-only keys. Text is not rewritten.
//!
//! Hooks are never translated: Codex has no plugin-packaged hooks, so a hook
//! script is carried as an inert file.
//!
//! # Intentional differences from the references
//!
//! * Only one plugin at a time: cross-plugin invocation rewrites need
//!   [`ProjectOptions::extra_references`], which the reference generators
//!   build from the whole repository.
//! * Names are ordered by byte value, not `localeCompare`; identical for
//!   lower-case kebab-case names.
//! * `plugin.yaml` and frontmatter are parsed by a small YAML subset parser
//!   (no anchors/tags); invalid frontmatter degrades to empty metadata.
//! * Frontmatter fences follow Canopy's regex, not gray-matter's (an unclosed
//!   block is body text, not metadata).
//! * Empty directories are not representable in a [`FileMap`] and are dropped.
//! * Marketplace indexes (`marketplace.json`) are repository-level and not
//!   produced.
//! * Without [`SourceDefaults`] the generated manifests simply omit
//!   author/homepage/repository/license instead of emitting `author: {name: ""}`.
//! * Claude -> Codex additionally carries files outside `skills/`,
//!   `references/`, `assets/`, `hooks/` (for example `scripts/`) so
//!   `${CLAUDE_PLUGIN_ROOT}`-relative paths keep resolving; Canopy relies on an
//!   absolute `pluginRoot` instead.
//! * Claude -> Codex MCP conversion names bearer-token env vars
//!   `FLEET_PLUGIN_…_TOKEN_n` (Canopy: `CANOPY_…`) and never writes the token
//!   into a file.
//!
//! # Posture
//!
//! The crate never writes outside the store directory it is given and never
//! reads or writes `~/.claude` or `~/.codex`.

mod agents_dir;
mod effective;
mod error;
mod extension;
mod filemap;
mod frontmatter;
mod inject;
mod layout;
mod linkfarm;
mod markdown;
mod mcp;
mod path;
mod plugin;
mod project;
mod root;
mod source;
mod store;
mod yaml;

pub use agents_dir::{AgentsDir, agents_dir};
pub use effective::{
    EffectiveError, EffectivePlugin, build_effective, build_effective_for_agents_dir,
    declared_mcp_servers, stub_root,
};
pub use error::{FileMapError, PathError, PlanError, PluginError, ProjectionError, StoreError};
pub use extension::{ExtensionError, ExtensionTool, strip_extension_files, validate_extension};
pub use filemap::{
    FileMap, FileMapExt, FileMapLimits, MAX_WALK_DEPTH, MAX_WALK_ENTRIES, ReadDirOptions,
    read_catalog_dir, read_dir,
};
pub use frontmatter::{Frontmatter, parse as parse_frontmatter, split as split_frontmatter};
pub use inject::{AcpFlavor, CapabilityRoot, CodexPathStyle, Harness, InjectionPlan};
pub use layout::{Layout, LayoutSet, detect_layouts};
pub use linkfarm::LinkFarm;
pub use mcp::{
    CodexMcp, McpServer, McpTransport, StrippedMcp, codex_mcp_config, parse_servers, strip_mcp,
};
pub use path::{MAX_PATH_BYTES, RelPath};
pub use plugin::{HookEntry, Manifest, Member, Plugin, Skill};
pub use project::{
    McpPolicy, PROJECTION_VERSION, ProjectOptions, codex_references, project, projection_key,
};
pub use root::{HASH_FORMAT_VERSION, PluginRef, RootId, root_id, selection_fingerprint};
pub use source::{Author, SourceConfig, SourceDefaults};
pub use store::{GcReport, IngestOptions, PluginStore};

/// The catalog and selection folder name reserved for fleet's bundled skills.
pub const BUILTIN_PLUGIN_NAME: &str = "fleet-tools";

#[cfg(test)]
use fleet_test_tempdir as test_tempdir;
