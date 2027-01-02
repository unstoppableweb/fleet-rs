//! The import tools: `fleet_import_scan` and `fleet_import_apply`.
//!
//! Two calls are enough for an agent: scan (which lists the installs found
//! when no `root` is given, and reads one into a plan when it is) and apply
//! (named item ids, optionally a dry run). Secrets are never in either answer:
//! the daemon withholds them before it plans, and the notes name the
//! unfilled managed-server slots and sign-in steps instead.

use std::path::PathBuf;

use fleet_core::import::{
    ImportItem, ImportItemKind, ImportOptions, ImportPlan, ImportSourceKind, ImportState,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::args::absolute_path;
use crate::error::ToolError;
use crate::format::to_text;
use crate::server::FleetMcp;

/// Most items one scan answer lists; narrow with `kinds` / `only_new`.
const SCAN_ITEM_LIMIT: usize = 300;
/// Most items one apply call names.
const APPLY_ITEM_LIMIT: usize = 100;

/// Arguments of `fleet_import_scan`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImportScanArgs {
    /// The tool to import from (default and only value: `canopy`).
    pub source: Option<String>,
    /// Absolute path of a data directory listed by a previous call without
    /// `root`. Omit it to list the data directories found on this machine.
    pub root: Option<String>,
    /// Only items of these kinds: `project`, `marketplace`, `plugin`, `skill`,
    /// `mcp_server`, `mcp_migration`. Default: all.
    #[serde(default)]
    pub kinds: Vec<String>,
    /// Only items that can be imported now (not already in fleet, no conflict,
    /// not unavailable). Default false.
    pub only_new: Option<bool>,
}

/// Arguments of `fleet_import_apply`.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImportApplyArgs {
    /// The tool to import from (default and only value: `canopy`).
    pub source: Option<String>,
    /// Absolute path of the data directory that was scanned.
    pub root: String,
    /// Item ids from `fleet_import_scan` (at most 100). Each item succeeds or
    /// fails on its own.
    pub items: Vec<String>,
    /// After importing a project, attach its existing worktrees. Default false.
    pub attach_worktrees: Option<bool>,
    /// Report what would be imported and change nothing. Default false.
    pub dry_run: Option<bool>,
}

fn source(text: Option<&str>) -> Result<ImportSourceKind, ToolError> {
    text.map_or(Ok(ImportSourceKind::Canopy), |text| {
        text.parse()
            .map_err(|e: fleet_core::import::ImportSourceParseError| {
                ToolError::invalid(e.to_string())
            })
    })
}

fn kind(text: &str) -> Result<ImportItemKind, ToolError> {
    match text.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "project" => Ok(ImportItemKind::Project),
        "marketplace" => Ok(ImportItemKind::Marketplace),
        "plugin" => Ok(ImportItemKind::Plugin),
        "skill" => Ok(ImportItemKind::Skill),
        "mcp_server" | "mcp" => Ok(ImportItemKind::McpServer),
        "mcp_migration" => Ok(ImportItemKind::McpMigration),
        other => Err(ToolError::invalid(format!(
            "unknown kind `{}` (expected project, marketplace, plugin, skill, mcp_server or mcp_migration)",
            crate::format::clip(other, 40)
        ))),
    }
}

/// The plan, narrowed to what the caller asked for.
#[derive(Debug, Serialize)]
struct ScanView<'a> {
    #[serde(flatten)]
    plan: &'a ImportPlan,
    /// Items left out of `plan.items` by the filters or the size limit.
    #[serde(skip_serializing_if = "is_zero")]
    omitted: usize,
}

#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
const fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl FleetMcp {
    pub(crate) async fn import_scan(&self, args: ImportScanArgs) -> Result<String, ToolError> {
        let source = source(args.source.as_deref())?;
        let client = self.client().await?;
        let Some(root) = args.root.as_deref() else {
            let installs = client.detect_imports(Some(source), Vec::new()).await?;
            return to_text(&installs);
        };
        let kinds = args
            .kinds
            .iter()
            .map(|k| kind(k))
            .collect::<Result<Vec<_>, _>>()?;
        let root: PathBuf = absolute_path("root", root)?;
        let mut plan = client.scan_import(source, root).await?;
        let total = plan.items.len();
        let only_new = args.only_new.unwrap_or(false);
        plan.items.retain(|item: &ImportItem| {
            (kinds.is_empty() || kinds.contains(&item.kind))
                && (!only_new || item.state == ImportState::New)
        });
        plan.items.truncate(SCAN_ITEM_LIMIT);
        let omitted = total - plan.items.len();
        to_text(&ScanView {
            plan: &plan,
            omitted,
        })
    }

    pub(crate) async fn import_apply(&self, args: ImportApplyArgs) -> Result<String, ToolError> {
        let source = source(args.source.as_deref())?;
        if args.items.is_empty() {
            return Err(ToolError::invalid(
                "`items` lists the ids to import (from fleet_import_scan)",
            ));
        }
        if args.items.len() > APPLY_ITEM_LIMIT {
            return Err(ToolError::invalid(format!(
                "`items` lists at most {APPLY_ITEM_LIMIT} ids per call"
            )));
        }
        let root = absolute_path("root", &args.root)?;
        let options = ImportOptions {
            attach_worktrees: args.attach_worktrees.unwrap_or(false),
            dry_run: args.dry_run.unwrap_or(false),
        };
        let report = self
            .client()
            .await?
            .apply_import(
                source,
                root,
                args.items.iter().map(|id| id.as_str().into()).collect(),
                options,
            )
            .await?;
        let mut answer = serde_json::json!(report);
        answer["notice"] = fleet_core::plugins::ADD_NOTICE.into();
        to_text(&answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_kind_filter_accepts_wire_and_dash_names() {
        for name in ["mcp_migration", "mcp-migration"] {
            assert_eq!(kind(name).unwrap(), ImportItemKind::McpMigration);
        }
        assert!(kind("unknown_kind").is_err());
    }
}
