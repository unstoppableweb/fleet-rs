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
    #[cfg(windows)]
    args.from.as_deref().map_or(Ok(()), super::check_cli_path)?;
    #[cfg(windows)]
    if let Some(dir) = args.from.as_deref()
        && open_verified_local_dir(dir).is_err()
    {
        bail!("{} does not look like Canopy data", dir.display());
    }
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
        .with_timeout(Some(Ctx::LONG_REQUEST))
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
        line(fleet_core::plugins::ADD_NOTICE)?;
    }
    Ok(if report.has_failures() {
        let timeout = fleet_client::ClientError::Timeout {
            method: "apply_import",
            after: Ctx::LONG_REQUEST,
        };
        let message = Some(timeout.to_string());
        if report.results.iter().any(|row| row.message == message) {
            crate::out::note(crate::UNKNOWN_RESULT);
        }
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

#[cfg(windows)]
#[derive(Debug)]
struct VerifiedLocalDir {
    id: fleet_core::win_fs::StableFileId,
    final_path: std::path::PathBuf,
}

#[cfg(windows)]
fn extract_drive_letter(path: &Path) -> std::io::Result<u8> {
    use std::path::{Component, Prefix};
    let invalid = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be an absolute local drive path",
        )
    };
    if !path.is_absolute() {
        return Err(invalid());
    }
    match path.components().next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Ok(drive),
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

#[cfg(windows)]
fn local_drive_abs(path: &Path) -> std::io::Result<std::path::PathBuf> {
    let drive = extract_drive_letter(path)?;
    fleet_core::win_fs::ensure_local_drive_letter(drive)?;
    let abs = std::path::absolute(path)?;
    let abs_drive = extract_drive_letter(&abs)?;
    if !abs_drive.eq_ignore_ascii_case(&drive) {
        fleet_core::win_fs::ensure_local_drive_letter(abs_drive)?;
    }
    Ok(abs)
}

#[cfg(windows)]
fn open_verified_local_dir(path: &Path) -> std::io::Result<VerifiedLocalDir> {
    let abs = local_drive_abs(path)?;
    let dir = fleet_core::win_fs::open_dir_walk_no_follow(&abs)?;
    fleet_core::win_fs::ensure_handle_on_local_disk(&dir)?;
    let id = fleet_core::win_fs::file_identity(&dir)?.stable_id()?;
    let final_path = fleet_core::win_fs::handle_final_path(&dir)?;
    Ok(VerifiedLocalDir { id, final_path })
}

#[cfg(windows)]
fn same_verified_local_dir(wanted: &VerifiedLocalDir, candidate: &Path) -> bool {
    let Ok(other) = open_verified_local_dir(candidate) else {
        return false;
    };
    other.id == wanted.id && fleet_core::win_fs::path_eq_ci(&other.final_path, &wanted.final_path)
}

/// The install to read: the one `--from` names, else the only one found.
fn choose_install<'a>(installs: &'a [ImportInstall], from: Option<&Path>) -> Chosen<'a> {
    if let Some(from) = from {
        #[cfg(windows)]
        {
            let Ok(wanted) = open_verified_local_dir(from) else {
                return Chosen::None;
            };
            return installs
                .iter()
                .find(|i| same_verified_local_dir(&wanted, &i.root))
                .map_or(Chosen::None, Chosen::One);
        }
        #[cfg(not(windows))]
        {
            let wanted = std::fs::canonicalize(from).unwrap_or_else(|_| from.to_path_buf());
            return installs
                .iter()
                .find(|i| {
                    std::fs::canonicalize(&i.root).unwrap_or_else(|_| i.root.clone()) == wanted
                })
                .map_or(Chosen::None, Chosen::One);
        }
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
        #[cfg(not(windows))]
        {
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
        #[cfg(windows)]
        {
            let tmp = fleet_test_tempdir::tempdir().unwrap();
            let dir_a = tmp.path().join("CanopyA");
            let dir_b = tmp.path().join("CanopyB");
            let dir_c = tmp.path().join("CanopyC");
            std::fs::create_dir(&dir_a).unwrap();
            std::fs::create_dir(&dir_b).unwrap();
            std::fs::create_dir(&dir_c).unwrap();
            let make = |root: &Path| ImportInstall {
                source: SOURCE,
                root: root.to_path_buf(),
                label: "Canopy".into(),
                counts: ImportCounts::default(),
                notes: vec![],
            };
            let one = [make(&dir_a)];
            let two = [make(&dir_a), make(&dir_b)];
            assert!(matches!(choose_install(&[], None), Chosen::None));
            assert!(matches!(choose_install(&one, None), Chosen::One(_)));
            assert!(matches!(choose_install(&two, None), Chosen::Several));
            assert!(matches!(
                choose_install(&two, Some(&dir_b)),
                Chosen::One(i) if i.root == dir_b
            ));
            assert!(matches!(choose_install(&two, Some(&dir_c)), Chosen::None));
        }
    }

    #[cfg(windows)]
    #[test]
    fn choose_install_matches_local_aliases_and_refuses_unc_device_and_junctions() {
        use std::os::windows::process::CommandExt as _;
        use std::path::PathBuf;
        use std::process::{Command, Stdio};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let create_junction = |link: &Path, target: &Path| {
            let status = Command::new("powershell.exe")
                .args([
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "New-Item -ItemType Junction -Path $env:FLEET_TEST_LINK -Target $env:FLEET_TEST_TARGET | Out-Null",
                ])
                .env("FLEET_TEST_LINK", link)
                .env("FLEET_TEST_TARGET", target)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .creation_flags(CREATE_NO_WINDOW)
                .status()
                .unwrap();
            assert!(status.success(), "junction creation failed: {status}");
        };

        let tmp = fleet_test_tempdir::tempdir().unwrap();
        let parent = tmp.path().join("Parent");
        let dir_a = parent.join("CanopyA");
        let dir_b = parent.join("CanopyB");
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();

        let make = |root: &Path| ImportInstall {
            source: SOURCE,
            root: root.to_path_buf(),
            label: "Canopy".into(),
            counts: ImportCounts::default(),
            notes: vec![],
        };
        let two = [make(&dir_a), make(&dir_b)];

        // Case, slash, trailing separator, dot-segment, and verbatim forms match the local install.
        let tmp_plain = fleet_core::win_fs::strip_verbatim(&tmp.path().to_string_lossy());
        let lower_slash = PathBuf::from(format!("{}/parent/canopyb", tmp_plain.replace('\\', "/")));
        let upper_trail = PathBuf::from(format!(
            "{}\\",
            tmp.path().join("PARENT").join("CANOPYB").to_string_lossy()
        ));
        let dot_trail = dir_b.join(".");
        let verbatim = PathBuf::from(format!(
            r"\\?\{}",
            fleet_core::win_fs::strip_verbatim(&dir_b.to_string_lossy())
        ));
        assert!(open_verified_local_dir(&dot_trail).is_ok());
        for alias in [&lower_slash, &upper_trail, &dot_trail, &verbatim] {
            assert!(
                matches!(choose_install(&two, Some(alias)), Chosen::One(i) if i.root == dir_b),
                "expected local path form to match: {}",
                alias.display()
            );
        }

        // Direct and ancestor junctions are refused without following.
        let junc_b = tmp.path().join("JuncB");
        let junc_parent = tmp.path().join("JuncParent");
        create_junction(&junc_b, &dir_b);
        create_junction(&junc_parent, &parent);
        assert_eq!(
            open_verified_local_dir(&junc_b).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            open_verified_local_dir(&junc_b.join("."))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert!(matches!(choose_install(&two, Some(&junc_b)), Chosen::None));
        assert!(matches!(
            choose_install(&two, Some(&junc_b.join("."))),
            Chosen::None
        ));
        assert!(matches!(
            choose_install(&two, Some(&junc_parent.join("CanopyB"))),
            Chosen::None
        ));
        let junc_installs = [make(&junc_b)];
        assert!(matches!(
            choose_install(&junc_installs, Some(&dir_b)),
            Chosen::None
        ));

        // UNC, device, and relative paths are refused before touching the filesystem.
        for rejected in [
            Path::new(r"\\server\share\canopy"),
            Path::new("//server/share/canopy"),
            Path::new(r"\\?\UNC\server\share\canopy"),
            Path::new(r"\\.\C:\canopy"),
            Path::new(r"relative\canopy"),
            Path::new("/nonexistent-canopy"),
        ] {
            assert_eq!(
                open_verified_local_dir(rejected).unwrap_err().kind(),
                std::io::ErrorKind::InvalidInput,
                "{}",
                rejected.display()
            );
            assert!(matches!(choose_install(&two, Some(rejected)), Chosen::None));
        }

        if let Some(unused_drive) = (b'A'..=b'Z')
            .rev()
            .find(|&d| fleet_core::win_fs::ensure_local_drive_letter(d).is_err())
        {
            let non_local = PathBuf::from(format!("{}:\\canopy", char::from(unused_drive)));
            assert_eq!(
                open_verified_local_dir(&non_local).unwrap_err().kind(),
                std::io::ErrorKind::PermissionDenied
            );
            assert!(matches!(
                choose_install(&two, Some(&non_local)),
                Chosen::None
            ));
        }
        let a = ["f", "import", "canopy", "--from", r"\\192.0.2.1\s\sec"];
        let cli = <crate::cli::Cli as clap::Parser>::try_parse_from(a).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let e = rt.block_on(super::super::run(cli)).unwrap_err().to_string();
        assert!(e.contains("UNC") && !e.contains("sec"), "{e}");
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
