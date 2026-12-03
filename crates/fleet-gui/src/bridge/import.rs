//! "Import from Canopy" against a live daemon: look for installs, read one
//! into a plan, apply the chosen items step by step. Each runs as its own
//! tokio task with a clone of the `Client`, like the rest of `session.rs`;
//! every answer carries the generation of the request so the UI can drop one
//! it has moved on from.

use std::sync::Arc;

use fleet_client::Client;
use fleet_core::import::{
    ImportInstall, ImportItemResult, ImportOutcome, ImportReport, ImportSourceKind,
};

use super::error::explain;
use super::{Command, Mailbox, Update};
use crate::model::{ImportApply, ImportUpdate};

fn push(mailbox: &Mailbox, generation: u64, update: ImportUpdate) {
    mailbox.push(Update::Import { generation, update });
}

/// Looks for installs (the standard places, and `extra_roots`).
pub(super) async fn detect(
    client: Client,
    mailbox: Arc<Mailbox>,
    generation: u64,
    extra_roots: Vec<std::path::PathBuf>,
) {
    let result = client
        .detect_imports(Some(ImportSourceKind::Canopy), extra_roots)
        .await
        .map_err(|error| explain(&error, &mailbox));
    push(&mailbox, generation, ImportUpdate::Detected(result));
}

/// Reads one install into a plan.
pub(super) async fn scan(
    client: Client,
    mailbox: Arc<Mailbox>,
    generation: u64,
    install: ImportInstall,
) {
    let result = client
        .scan_import(install.source, install.root.clone())
        .await
        .map_err(|error| explain(&error, &mailbox));
    push(&mailbox, generation, ImportUpdate::Scanned(result));
}

/// Imports the chosen items. Each settled step is pushed as it arrives, so a
/// clone that takes a minute shows its row while the rest wait.
pub(super) async fn apply(
    client: Client,
    mailbox: Arc<Mailbox>,
    generation: u64,
    request: ImportApply,
) {
    let ImportApply {
        source,
        root,
        items,
        options,
    } = request;
    let report = client
        .apply_import_stepwise(source, &root, &items, options, |settled| {
            push(&mailbox, generation, ImportUpdate::Step(settled.to_vec()));
        })
        .await;
    push(&mailbox, generation, ImportUpdate::Applied(report));
}

/// The answer to an import command that could not be sent (the queue was
/// full, or there is no connection): the screen that waits for it must not
/// wait forever. `None` for any other command.
pub(super) fn refused(command: Command, why: &str) -> Option<Update> {
    let (generation, update) = match command {
        Command::DetectImports { generation, .. } => {
            (generation, ImportUpdate::Detected(Err(why.to_owned())))
        }
        Command::ScanImport { generation, .. } => {
            (generation, ImportUpdate::Scanned(Err(why.to_owned())))
        }
        Command::ApplyImport {
            generation,
            request,
        } => {
            let results = request
                .items
                .iter()
                .map(|item| {
                    let mut result = ImportItemResult::new(item, ImportOutcome::Failed);
                    result.message = Some(why.to_owned());
                    result
                })
                .collect();
            let report = ImportReport {
                source: request.source,
                dry_run: request.options.dry_run,
                results,
            };
            (generation, ImportUpdate::Applied(report))
        }
        _ => return None,
    };
    Some(Update::Import { generation, update })
}

#[cfg(test)]
mod tests {
    use fleet_core::import::{ImportItem, ImportItemKind, ImportOptions};

    use super::*;

    #[test]
    fn a_refused_import_command_answers_instead_of_hanging() {
        let detect = Command::DetectImports {
            generation: 4,
            extra_roots: Vec::new(),
        };
        assert!(matches!(
            refused(detect, "busy"),
            Some(Update::Import {
                generation: 4,
                update: ImportUpdate::Detected(Err(m))
            }) if m == "busy"
        ));
        assert!(refused(Command::ListPlugins, "busy").is_none());

        let item = ImportItem {
            id: "project:a".into(),
            kind: ImportItemKind::Project,
            name: "a".to_owned(),
            group: None,
            state: fleet_core::import::ImportState::New,
            reason: None,
            fleet_ref: None,
            selected: true,
            facts: Vec::new(),
            notes: Vec::new(),
            worktrees: 0,
        };
        let apply = Command::ApplyImport {
            generation: 7,
            request: Box::new(ImportApply {
                source: ImportSourceKind::Canopy,
                root: "/x".into(),
                items: vec![item],
                options: ImportOptions::default(),
            }),
        };
        let Some(Update::Import {
            generation: 7,
            update: ImportUpdate::Applied(report),
        }) = refused(apply, "offline")
        else {
            panic!("an apply is answered with a report");
        };
        assert_eq!(report.count(ImportOutcome::Failed), 1);
        assert_eq!(report.results[0].message.as_deref(), Some("offline"));
    }
}
