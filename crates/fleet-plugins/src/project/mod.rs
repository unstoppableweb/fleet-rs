//! Pure projections between plugin layouts.
//!
//! Every function maps a [`FileMap`] to a new [`FileMap`]; nothing touches the
//! disk. See the crate docs for the rule tables and the list of intentional
//! differences from the reference generators.

mod claude_to_codex;
mod codex_to_claude;
mod common;
mod from_source;

use std::collections::BTreeSet;

use crate::error::ProjectionError;
use crate::extension::{MANIFEST, strip_reserved_extension_paths};
use crate::filemap::FileMap;
use crate::layout::Layout;
use crate::mcp::strip_mcp;
use crate::source::SourceDefaults;

/// Bump when any projection rule changes output; part of [`projection_key`].
pub const PROJECTION_VERSION: u32 = 7;

/// What to do with MCP declarations while projecting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum McpPolicy {
    /// Carry them over as the reference generators do (default; faithful).
    #[default]
    Keep,
    /// Drop them (same result as [`strip_mcp`] on the output) so the host can
    /// re-host the servers itself.
    Strip,
}

/// Knobs for [`project`].
#[derive(Debug, Clone)]
pub struct ProjectOptions {
    /// Repo-level metadata agent-plugins merges into every `plugin.yaml`.
    pub source_defaults: SourceDefaults,
    /// `plugin:member -> invocation` rewrites for members of *other* plugins
    /// that this plugin's text refers to (the reference generators build one
    /// map over the whole repository). A plugin's own members are always
    /// included.
    pub extra_references: Vec<(String, String)>,
    /// Replacement for `${CLAUDE_PLUGIN_ROOT}` in Claude -> Codex output
    /// (Canopy passes the absolute root; `.` keeps it relocatable).
    pub plugin_root: String,
    /// Marketplace category shown in Codex `interface.category`
    /// (Claude -> Codex only).
    pub category: String,
    /// MCP handling.
    pub mcp: McpPolicy,
    /// Expose commands to Codex sessions as discoverable skills. Off for
    /// reference-compatible exports, which require explicit invocation.
    pub discover_commands: bool,
    /// Replacement for the Codex-contract bullet list in generated Source ->
    /// Codex READMEs (`None` = the text agent-plugins ships).
    pub contract_summary: Option<String>,
}

impl Default for ProjectOptions {
    fn default() -> Self {
        Self {
            source_defaults: SourceDefaults::default(),
            extra_references: Vec::new(),
            plugin_root: ".".into(),
            category: "development".into(),
            mcp: McpPolicy::Keep,
            discover_commands: false,
            contract_summary: None,
        }
    }
}

/// Projects the plugin in `plugin` from layout `from` to layout `to`.
///
/// Supported: Source -> Claude, Source -> Codex (agent-plugins' generator),
/// Claude -> Codex (Canopy's projector), Codex -> Claude (best effort, see
/// the crate docs), and `from == to` (identity, subject to
/// [`ProjectOptions::mcp`] and [`ProjectOptions::discover_commands`]). Anything else is
/// [`ProjectionError::Unsupported`].
pub fn project(
    plugin: &FileMap,
    from: Layout,
    to: Layout,
    opts: &ProjectOptions,
) -> Result<FileMap, ProjectionError> {
    project_with_reserved(plugin, from, to, opts, &BTreeSet::new())
}

pub(crate) fn project_with_reserved(
    plugin: &FileMap,
    from: Layout,
    to: Layout,
    opts: &ProjectOptions,
    reserved_skill_names: &BTreeSet<String>,
) -> Result<FileMap, ProjectionError> {
    let mut out = match (from, to) {
        (Layout::Codex, Layout::Codex) if opts.discover_commands => {
            common::native_command_skills(plugin, reserved_skill_names)?
        }
        (a, b) if a == b => plugin.clone(),
        (Layout::Source, Layout::Claude) => from_source::to_claude(plugin, opts)?,
        (Layout::Source, Layout::Codex) => {
            from_source::to_codex(plugin, opts, reserved_skill_names)?
        }
        (Layout::Claude, Layout::Codex) => {
            claude_to_codex::project(plugin, opts, reserved_skill_names)?
        }
        (Layout::Codex, Layout::Claude) => codex_to_claude::project(plugin)?,
        (_, Layout::Source) => {
            return Err(ProjectionError::Unsupported {
                from,
                to,
                reason: "the source layout holds authoring conditionals that generated layouts have lost",
            });
        }
        _ => {
            return Err(ProjectionError::Unsupported {
                from,
                to,
                reason: "no such projection",
            });
        }
    };
    if to != Layout::Source && plugin.contains_key(MANIFEST) {
        strip_reserved_extension_paths(&mut out);
    }
    // The generators already omit MCP when asked; this also covers identity
    // and Codex -> Claude, and is a no-op otherwise.
    if opts.mcp == McpPolicy::Strip && (from == to || to == Layout::Claude && from == Layout::Codex)
    {
        return Ok(strip_mcp(&out, to)?.files);
    }
    Ok(out)
}

/// The `plugin:member -> $invocation` rewrite entries that `plugins` (Source
/// layout) contribute to Source -> Codex projections. Pass the union over every
/// plugin of a repository as [`ProjectOptions::extra_references`] so text in
/// one plugin that mentions another plugin's skills is rewritten, as the
/// reference generator does with its repository-wide map.
#[must_use]
pub fn codex_references(plugins: &[&crate::Plugin]) -> Vec<(String, String)> {
    plugins
        .iter()
        .flat_map(|p| from_source::references(p))
        .collect()
}

/// Cache key for a projection result: changes whenever the input content, the
/// direction, the options that affect output, or [`PROJECTION_VERSION`] does.
#[must_use]
pub fn projection_key(
    input: crate::RootId,
    from: Layout,
    to: Layout,
    opts: &ProjectOptions,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"fleet-plugin-projection\0");
    hasher.update(PROJECTION_VERSION.to_be_bytes());
    hasher.update(input.as_bytes());
    hasher.update([
        from as u8,
        to as u8,
        opts.mcp as u8,
        u8::from(opts.discover_commands),
    ]);
    for s in [&opts.plugin_root, &opts.category] {
        hasher.update(s.as_bytes());
        hasher.update([0]);
    }
    for (a, b) in &opts.extra_references {
        hasher.update(a.as_bytes());
        hasher.update([0]);
        hasher.update(b.as_bytes());
        hasher.update([0]);
    }
    let d = &opts.source_defaults;
    for s in [
        &d.homepage,
        &d.repository,
        &d.license,
        &opts.contract_summary,
    ] {
        hasher.update(s.as_deref().unwrap_or("\u{1}").as_bytes());
        hasher.update([0]);
    }
    if let Some(a) = &d.author {
        for s in [Some(&a.name), a.email.as_ref(), a.url.as_ref()] {
            hasher.update(s.map_or("\u{1}", String::as_str).as_bytes());
            hasher.update([0]);
        }
    }
    data_encoding::HEXLOWER.encode(&hasher.finalize())
}
