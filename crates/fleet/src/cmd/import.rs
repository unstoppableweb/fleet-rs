//! `fleet import canopy ...`: show what Canopy holds and bring selected parts
//! over (projects, skills, plugins, MCP servers).

use std::fmt::Write as _;
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context as _, Result, bail};
use fleet_core::import::{
    ImportInstall, ImportItem, ImportItemKind, ImportItemResult, ImportNote, ImportOptions,
    ImportOutcome, ImportPlan, ImportReport, ImportSourceKind, ImportState, NoteLevel,
};

use crate::cli::{ImportCanopyArgs, ImportCommand};
use crate::ctx::Ctx;
use crate::out::{Table, clip, json, line};

const SOURCE: ImportSourceKind = ImportSourceKind::Canopy;

pub(crate) async fn run(ctx: &Ctx, command: ImportCommand) -> Result<ExitCode> {
    match command {
        ImportCommand::Canopy(args) => canopy(ctx, args).await,
    }
}

async fn canopy(ctx: &Ctx, args: ImportCanopyArgs) -> Result<ExitCode> {
    let selection = Selection::from_args(&args);
    let client = ctx.client().await?;
    let extra = args.from.iter().cloned().collect();
    let installs = client
        .detect_imports(Some(SOURCE), extra)
        .await
        .context("look for Canopy")?;
    let list_only = args.list || selection.is_empty();
    let install = match choose_install(&installs, args.from.as_deref()) {
        Chosen::One(install) => install,
        Chosen::Several if list_only => {
            if ctx.json {
                json(&installs)?;
            } else {
                print_installs(&installs)?;
            }
            return Ok(ExitCode::SUCCESS);
        }
        Chosen::Several => bail!(
            "found {} Canopy data directories; choose one with --from <DIR> \
             (`fleet import canopy --list` shows them)",
            installs.len()
        ),
        Chosen::None => match &args.from {
            Some(dir) => bail!("{} does not look like Canopy data", dir.display()),
            None => bail!(
                "no Canopy data found in the standard places (~/.canopy and its variants); \
                 point to one with --from <DIR>"
            ),
        },
    };
    let plan = client
        .scan_import(SOURCE, install.root.clone())
        .await
        .context("read Canopy")?;
    if list_only {
        if ctx.json {
            json(&plan)?;
        } else {
            print_plan(&plan)?;
        }
        return Ok(ExitCode::SUCCESS);
    }
    let picked: Vec<ImportItem> = selection.pick(&plan)?.into_iter().cloned().collect();
    if picked.is_empty() {
        if ctx.json {
            json(&ImportReport {
                source: SOURCE,
                dry_run: args.dry_run,
                results: Vec::new(),
            })?;
        } else {
            line("nothing new to import (see `fleet import canopy --list`)")?;
        }
        return Ok(ExitCode::SUCCESS);
    }
    let options = ImportOptions {
        attach_worktrees: args.attach_worktrees,
        dry_run: args.dry_run,
    };
    let json_mode = ctx.json;
    let report = client
        .apply_import_stepwise(SOURCE, &install.root, &picked, options, |step| {
            if !json_mode {
                for result in step {
                    // A closed pipe only stops the printing.
                    let _ = print_result(result);
                }
            }
        })
        .await;
    if json_mode {
        json(&report)?;
    } else {
        line(&summary(&report))?;
    }
    Ok(if report.has_failures() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

// ---- choosing the install ------------------------------------------------------

enum Chosen<'a> {
    One(&'a ImportInstall),
    Several,
    None,
}

/// The install to read: the one `--from` names, else the only one found.
fn choose_install<'a>(installs: &'a [ImportInstall], from: Option<&Path>) -> Chosen<'a> {
    if let Some(from) = from {
        let wanted = std::fs::canonicalize(from).unwrap_or_else(|_| from.to_path_buf());
        return installs
            .iter()
            .find(|i| std::fs::canonicalize(&i.root).unwrap_or_else(|_| i.root.clone()) == wanted)
            .map_or(Chosen::None, Chosen::One);
    }
    match installs {
        [] => Chosen::None,
        [one] => Chosen::One(one),
        _ => Chosen::Several,
    }
}

// ---- selection --------------------------------------------------------------------

/// What the flags ask for.
#[derive(Debug, Default)]
struct Selection {
    /// Per kind: `None` = not asked for, `Some([])` = every new item,
    /// `Some(names)` = those.
    kinds: Vec<(ImportItemKind, Vec<String>)>,
    all: bool,
}

impl Selection {
    fn from_args(args: &ImportCanopyArgs) -> Self {
        let mut kinds = Vec::new();
        for (kind, names) in [
            (ImportItemKind::Project, &args.projects),
            (ImportItemKind::Plugin, &args.plugins),
            (ImportItemKind::Marketplace, &args.marketplaces),
            (ImportItemKind::Skill, &args.skills),
            (ImportItemKind::McpServer, &args.mcp),
        ] {
            if let Some(names) = names {
                kinds.push((kind, names.clone()));
            }
        }
        Self {
            kinds,
            all: args.all,
        }
    }

    fn is_empty(&self) -> bool {
        self.kinds.is_empty() && !self.all
    }

    /// The plan's items this selection asks for, in plan order. An item
    /// named on purpose is included whatever its state (the daemon reports
    /// why it is skipped); "all of a kind" and `--all` take only new ones.
    fn pick<'a>(&self, plan: &'a ImportPlan) -> Result<Vec<&'a ImportItem>> {
        let mut wanted = vec![false; plan.items.len()];
        if self.all {
            for (flag, item) in wanted.iter_mut().zip(&plan.items) {
                *flag |= item.selected && item.state == ImportState::New;
            }
        }
        for (kind, names) in &self.kinds {
            if names.is_empty() {
                for (flag, item) in wanted.iter_mut().zip(&plan.items) {
                    *flag |= matches_kind(item.kind, *kind) && item.state == ImportState::New;
                }
                continue;
            }
            for name in names {
                let mut found = false;
                for (flag, item) in wanted.iter_mut().zip(&plan.items) {
                    if matches_kind(item.kind, *kind) && matches_name(item, name) {
                        *flag = true;
                        found = true;
                    }
                }
                if !found {
                    bail!(
                        "no {} named `{name}` in Canopy (see `fleet import canopy --list`)",
                        kind.label().to_lowercase()
                    );
                }
            }
        }
        Ok(plan
            .items
            .iter()
            .zip(wanted)
            .filter_map(|(item, wanted)| wanted.then_some(item))
            .collect())
    }
}

fn matches_kind(actual: ImportItemKind, requested: ImportItemKind) -> bool {
    actual == requested
        || (requested == ImportItemKind::McpServer && actual == ImportItemKind::McpMigration)
}

fn matches_name(item: &ImportItem, name: &str) -> bool {
    item.id.as_str() == name || item.name.eq_ignore_ascii_case(name)
}

// ---- output ---------------------------------------------------------------------------

fn print_installs(installs: &[ImportInstall]) -> Result<()> {
    line(&format!(
        "found {} Canopy data directories; choose one with --from <DIR>:",
        installs.len()
    ))?;
    let mut table = Table::new(&["NAME", "DIRECTORY", "HOLDS"]);
    for install in installs {
        table.row(vec![
            install.label.clone(),
            install.root.display().to_string(),
            counts(install),
        ]);
    }
    table.print("")?;
    Ok(())
}

fn counts(install: &ImportInstall) -> String {
    let c = &install.counts;
    let parts: Vec<String> = [
        (c.projects, "project"),
        (c.marketplaces, "marketplace"),
        (c.plugins, "plugin"),
        (c.skills, "skill"),
        (c.mcp_servers, "MCP server"),
    ]
    .into_iter()
    .filter(|(n, _)| *n > 0)
    .map(|(n, what)| format!("{n} {what}{}", if n == 1 { "" } else { "s" }))
    .collect();
    if parts.is_empty() {
        "nothing importable".to_owned()
    } else {
        parts.join(", ")
    }
}

fn print_plan(plan: &ImportPlan) -> Result<()> {
    line(&format!(
        "{} at {}: {}",
        plan.install.label,
        plan.install.root.display(),
        counts(&plan.install)
    ))?;
    for note in plan.notes.iter().filter(|n| !n.text.is_empty()) {
        line(&format!("  {}", note_line(note)))?;
    }
    for (title, kinds) in [
        ("Projects", &[ImportItemKind::Project][..]),
        (
            "Plugins",
            &[ImportItemKind::Marketplace, ImportItemKind::Plugin][..],
        ),
        ("Skills", &[ImportItemKind::Skill][..]),
        ("MCP servers", &[ImportItemKind::McpServer][..]),
        ("MCP migrations", &[ImportItemKind::McpMigration][..]),
    ] {
        let items: Vec<&ImportItem> = plan
            .items
            .iter()
            .filter(|i| kinds.contains(&i.kind))
            .collect();
        if items.is_empty() {
            continue;
        }
        line("")?;
        line(&format!("{title} ({})", items.len()))?;
        let mut table = Table::new(&["STATE", "NAME", "DETAILS"]);
        for item in &items {
            table.row(vec![
                state_label(item).to_owned(),
                item_name(item),
                details(item),
            ]);
        }
        table.print("")?;
    }
    let annotated: Vec<&ImportItem> = plan.items.iter().filter(|i| !i.notes.is_empty()).collect();
    if !annotated.is_empty() {
        line("")?;
        line("Import notes")?;
        for item in annotated {
            for note in &item.notes {
                line(&format!("  {}: {}", item.name, note.text))?;
            }
        }
    }
    line("")?;
    line(
        "Select with --projects, --plugins, --marketplaces, --skills, --mcp (optionally naming \
         items; --mcp also selects wrapper migrations) or --all; add --dry-run to preview.",
    )?;
    Ok(())
}

fn state_label(item: &ImportItem) -> &'static str {
    match item.state {
        ImportState::New => "new",
        ImportState::AlreadyImported => "in fleet",
        ImportState::Conflict => "conflict",
        ImportState::Unavailable => "unavailable",
        ImportState::Unknown => "?",
    }
}

fn item_name(item: &ImportItem) -> String {
    match (&item.group, item.kind) {
        (Some(group), ImportItemKind::Project) => format!("{group} / {}", item.name),
        _ => item.name.clone(),
    }
}

/// The one line of detail a table row carries.
fn details(item: &ImportItem) -> String {
    if item.state != ImportState::New {
        let why = item.reason.as_deref().unwrap_or_default();
        return clip(why, 90);
    }
    let key = match item.kind {
        ImportItemKind::Project => "Imported as",
        ImportItemKind::Marketplace | ImportItemKind::Plugin => "Repository",
        ImportItemKind::Skill => "Source",
        ImportItemKind::McpServer | ImportItemKind::McpMigration => "Target",
        ImportItemKind::Other => "",
    };
    let mut text = item.fact(key).unwrap_or_default().to_owned();
    if item.kind == ImportItemKind::Marketplace
        && let Some(plugins) = item.fact("Plugins")
    {
        text = format!("{plugins} plugins, {text}");
    }
    if item.worktrees > 0 {
        let _ = write!(text, " ({} worktrees)", item.worktrees);
    }
    if item.has_warning() {
        text.push_str(" [!]");
    }
    clip(&text, 110)
}

fn note_line(note: &ImportNote) -> String {
    match note.level {
        NoteLevel::Warning => format!("! {}", note.text),
        NoteLevel::Info | NoteLevel::Unknown => note.text.clone(),
    }
}

fn print_result(result: &ImportItemResult) -> std::io::Result<()> {
    let label = match result.outcome {
        ImportOutcome::Imported => "imported",
        ImportOutcome::WouldImport => "would import",
        ImportOutcome::AlreadyImported => "in fleet",
        ImportOutcome::Skipped => "skipped",
        ImportOutcome::Failed | ImportOutcome::Unknown => "FAILED",
    };
    let mut text = format!("{label:<12} {:<11} {}", result.kind.label(), result.name);
    if let Some(target) = &result.fleet_ref
        && result.outcome != ImportOutcome::Skipped
    {
        let _ = write!(text, " -> {target}");
    }
    line(&text)?;
    if let Some(message) = &result.message {
        line(&format!("    {message}"))?;
    }
    if let Some(w) = &result.worktrees {
        line(&format!(
            "    worktrees: {} attached, {} already, {} failed (of {})",
            w.attached, w.already, w.failed, w.found
        ))?;
    }
    for note in &result.notes {
        line(&format!("    {}", note_line(note)))?;
    }
    Ok(())
}

fn summary(report: &ImportReport) -> String {
    let n = |outcome| report.count(outcome);
    let verb = if report.dry_run {
        format!("{} would be imported", n(ImportOutcome::WouldImport))
    } else {
        format!("{} imported", n(ImportOutcome::Imported))
    };
    format!(
        "{verb}, {} already in fleet, {} skipped, {} failed",
        n(ImportOutcome::AlreadyImported),
        n(ImportOutcome::Skipped),
        n(ImportOutcome::Failed) + n(ImportOutcome::Unknown),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::import::{ImportCounts, ImportFact};

    fn item(id: &str, kind: ImportItemKind, state: ImportState, selected: bool) -> ImportItem {
        ImportItem {
            id: id.into(),
            kind,
            name: id.rsplit(['/', ':']).next().unwrap().to_owned(),
            group: None,
            state,
            reason: None,
            fleet_ref: None,
            selected,
            facts: vec![ImportFact::new("Imported as", "Mirror of /x")],
            notes: vec![],
            worktrees: 0,
        }
    }

    fn plan() -> ImportPlan {
        use ImportItemKind::{Marketplace, McpServer, Plugin, Project, Skill};
        use ImportState::{AlreadyImported, New, Unavailable};
        ImportPlan {
            source: SOURCE,
            install: ImportInstall {
                source: SOURCE,
                root: "/c".into(),
                label: "Canopy".into(),
                counts: ImportCounts::default(),
                notes: vec![],
            },
            items: vec![
                item("project:a", Project, New, true),
                item("project:b", Project, AlreadyImported, false),
                item("project:c", Project, Unavailable, false),
                item("marketplace:m", Marketplace, New, false),
                item("plugin:m/p", Plugin, New, true),
                item("skill:s/one", Skill, New, true),
                item("skill:s/two", Skill, New, false),
                item("mcp:x/y", McpServer, New, false),
            ],
            notes: vec![],
            truncated: 0,
        }
    }

    fn ids(items: &[&ImportItem]) -> Vec<String> {
        items.iter().map(|i| i.id.to_string()).collect()
    }

    #[test]
    fn mcp_flag_selects_migrations_and_all_leaves_them_unselected() {
        let mut plan = plan();
        plan.items.push(item(
            "mcp_migration:canopy-mcp-old",
            ImportItemKind::McpMigration,
            ImportState::New,
            false,
        ));
        let explicit = Selection {
            kinds: vec![(
                ImportItemKind::McpServer,
                vec!["mcp_migration:canopy-mcp-old".into()],
            )],
            all: false,
        };
        assert_eq!(
            ids(&explicit.pick(&plan).unwrap()),
            ["mcp_migration:canopy-mcp-old"]
        );
        let all = Selection {
            kinds: vec![],
            all: true,
        };
        assert!(
            !ids(&all.pick(&plan).unwrap())
                .iter()
                .any(|id| id.starts_with("mcp_migration:"))
        );
        let mcp = Selection {
            kinds: vec![(ImportItemKind::McpServer, vec![])],
            all: false,
        };
        assert_eq!(
            ids(&mcp.pick(&plan).unwrap()),
            ["mcp:x/y", "mcp_migration:canopy-mcp-old"]
        );
    }

    #[test]
    fn a_kind_without_names_takes_every_new_item_of_it() {
        let selection = Selection {
            kinds: vec![(ImportItemKind::Skill, vec![])],
            all: false,
        };
        assert_eq!(
            ids(&selection.pick(&plan()).unwrap()),
            ["skill:s/one", "skill:s/two"]
        );
    }

    #[test]
    fn all_takes_what_the_app_would_preselect() {
        let selection = Selection {
            kinds: vec![],
            all: true,
        };
        assert_eq!(
            ids(&selection.pick(&plan()).unwrap()),
            ["project:a", "plugin:m/p", "skill:s/one"]
        );
    }

    #[test]
    fn names_match_by_name_or_id_even_for_items_that_cannot_be_imported() {
        let selection = Selection {
            kinds: vec![
                (
                    ImportItemKind::Project,
                    vec!["B".into(), "project:c".into()],
                ),
                (ImportItemKind::Marketplace, vec![]),
            ],
            all: true,
        };
        let plan = plan();
        let picked = selection.pick(&plan).unwrap();
        assert_eq!(
            ids(&picked),
            [
                "project:a",
                "project:b",
                "project:c",
                "marketplace:m",
                "plugin:m/p",
                "skill:s/one"
            ],
            "plan order, no duplicates"
        );
    }

    #[test]
    fn an_unknown_name_is_an_error_naming_it() {
        let selection = Selection {
            kinds: vec![(ImportItemKind::McpServer, vec!["nope".into()])],
            all: false,
        };
        let error = selection.pick(&plan()).unwrap_err().to_string();
        assert!(error.contains("no mcp server named `nope`"), "{error}");
    }

    #[test]
    fn choosing_the_install() {
        let make = |root: &str| ImportInstall {
            source: SOURCE,
            root: root.into(),
            label: "Canopy".into(),
            counts: ImportCounts::default(),
            notes: vec![],
        };
        let one = [make("/a")];
        let two = [make("/a"), make("/b")];
        assert!(matches!(choose_install(&[], None), Chosen::None));
        assert!(matches!(choose_install(&one, None), Chosen::One(_)));
        assert!(matches!(choose_install(&two, None), Chosen::Several));
        assert!(matches!(
            choose_install(&two, Some(Path::new("/b"))),
            Chosen::One(i) if i.root == Path::new("/b")
        ));
        assert!(matches!(
            choose_install(&two, Some(Path::new("/c"))),
            Chosen::None
        ));
    }

    #[test]
    fn rows_show_the_reason_when_an_item_cannot_be_imported() {
        let mut gone = item(
            "project:c",
            ImportItemKind::Project,
            ImportState::Unavailable,
            false,
        );
        gone.reason = Some("The checkout no longer exists on disk".into());
        assert_eq!(details(&gone), "The checkout no longer exists on disk");
        let mut fresh = item("project:a", ImportItemKind::Project, ImportState::New, true);
        fresh.worktrees = 2;
        assert_eq!(details(&fresh), "Mirror of /x (2 worktrees)");
    }
}
