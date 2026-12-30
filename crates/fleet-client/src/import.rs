//! Import from other tools (Canopy): detect, scan, apply.
//!
//! The three requests are thin; [`Client::apply_import_stepwise`] is the one
//! every interface wants for a progress display: it applies a plan's
//! selected items one request at a time (skills together, since they share a
//! wrapper plugin) and reports each step as it settles, so a clone that takes
//! a minute shows its row while the rest wait, and a failure never hides the
//! items that succeeded.

use std::path::{Path, PathBuf};

use fleet_core::import::{
    ImportInstall, ImportItem, ImportItemId, ImportItemKind, ImportItemResult, ImportOptions,
    ImportPlan, ImportReport, ImportSourceKind,
};
use fleet_protocol::{RequestBody, ResponseBody};

use crate::client::Client;
use crate::error::{ClientError, Result};

/// `path` made absolute against this process's working directory.
fn absolute(path: PathBuf) -> PathBuf {
    std::path::absolute(&path).unwrap_or(path)
}

impl Client {
    /// The data roots of other tools on the daemon's machine (standard
    /// locations, plus `extra_roots`). Reads index files only.
    pub async fn detect_imports(
        &self,
        source: Option<ImportSourceKind>,
        extra_roots: Vec<PathBuf>,
    ) -> Result<Vec<ImportInstall>> {
        #[cfg(windows)]
        for p in &extra_roots {
            crate::methods::check_client_path(p)?;
        }
        let extra_roots = extra_roots.into_iter().map(absolute).collect();
        let body = RequestBody::DetectImports {
            source,
            extra_roots,
        };
        let method = body.method();
        match self.request(body).await? {
            ResponseBody::ImportInstalls(installs) => Ok(installs),
            other => Err(ClientError::unexpected(method, &other)),
        }
    }

    /// Reads one data root into a plan: every item with what fleet already
    /// has for it. Changes nothing.
    pub async fn scan_import(&self, source: ImportSourceKind, root: PathBuf) -> Result<ImportPlan> {
        #[cfg(windows)]
        crate::methods::check_client_path(&root)?;
        let body = RequestBody::ScanImport {
            source,
            root: absolute(root),
        };
        let method = body.method();
        match self.request(body).await? {
            ResponseBody::ImportPlan(plan) => Ok(plan),
            other => Err(ClientError::unexpected(method, &other)),
        }
    }

    /// Imports the named items (at most
    /// [`MAX_IMPORT_ITEMS`](fleet_core::import::MAX_IMPORT_ITEMS)) and answers
    /// one result each. Each item succeeds or fails on its own; applying the
    /// same ids again changes nothing.
    pub async fn apply_import(
        &self,
        source: ImportSourceKind,
        root: PathBuf,
        items: Vec<ImportItemId>,
        options: ImportOptions,
    ) -> Result<ImportReport> {
        #[cfg(windows)]
        crate::methods::check_client_path(&root)?;
        let body = RequestBody::ApplyImport {
            source,
            root: absolute(root),
            items,
            options,
        };
        let method = body.method();
        match self.request(body).await? {
            ResponseBody::ImportReport(report) => Ok(report),
            other => Err(ClientError::unexpected(method, &other)),
        }
    }

    /// Applies `items` in steps and calls `on_step` with the results of each
    /// as soon as it settles. Every item other than a skill is a step of its
    /// own; skills go together (at most 512 to a request) as the last steps.
    /// A request that fails as a whole (the connection dropped) fails the
    /// step's items with the error text and the walk goes on, so the report
    /// always has a result for every item.
    pub async fn apply_import_stepwise(
        &self,
        source: ImportSourceKind,
        root: &Path,
        items: &[ImportItem],
        options: ImportOptions,
        mut on_step: impl FnMut(&[ImportItemResult]),
    ) -> ImportReport {
        let (skills, others): (Vec<&ImportItem>, Vec<&ImportItem>) = items
            .iter()
            .partition(|item| item.kind == ImportItemKind::Skill);
        // Skills share a wrapper plugin, so they go together, in requests of
        // at most what the daemon accepts.
        let steps = others.into_iter().map(|item| vec![item]).chain(
            skills
                .chunks(fleet_core::import::MAX_IMPORT_ITEMS)
                .map(<[&ImportItem]>::to_vec),
        );
        let mut results = Vec::with_capacity(items.len());
        for step in steps {
            let ids = step.iter().map(|item| item.id.clone()).collect();
            let settled = match self
                .apply_import(source, root.to_path_buf(), ids, options)
                .await
            {
                Ok(report) => report.results,
                Err(error) => step
                    .iter()
                    .map(|item| {
                        let mut result =
                            ImportItemResult::new(item, fleet_core::import::ImportOutcome::Failed);
                        result.message = Some(error.to_string());
                        result
                    })
                    .collect(),
            };
            on_step(&settled);
            results.extend(settled);
        }
        ImportReport {
            source,
            dry_run: options.dry_run,
            results,
        }
    }
}
