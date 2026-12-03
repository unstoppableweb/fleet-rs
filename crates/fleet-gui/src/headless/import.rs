//! Screenshots and a frame-time check for the "Import from Canopy" dialog.
//!
//! No daemon runs here: the answers the bridge would send are pushed through
//! the mailbox exactly as the live app receives them, using the demo data of
//! `bridge::demo_import`. Nothing opens a window.

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};
use fleet_core::import::{
    ImportCounts, ImportFact, ImportInstall, ImportItem, ImportItemKind, ImportNote, ImportOptions,
    ImportPlan, ImportReport, ImportSourceKind, ImportState,
};

use super::HeadlessApp;
use crate::bridge::{Update, demo_import_installs, demo_import_plan, demo_import_results};
use crate::model::{ImportPhase, ImportUpdate};
use crate::perf::Percentiles;
use crate::state::{AppState, OverlayRequest};
use crate::theme::ThemeMode;

/// Pushes an answer for the request in flight.
fn answer(app: &mut HeadlessApp, update: ImportUpdate) {
    let generation = app.with_state(|s, _| s.import.generation());
    app.push(&mut vec![Update::Import { generation, update }]);
    app.settle();
}

fn phase(app: &mut HeadlessApp) -> ImportPhase {
    app.with_state(|s, _| s.import.phase().clone())
}

fn expect(app: &mut HeadlessApp, want: &ImportPhase, what: &str) -> Result<()> {
    let got = phase(app);
    if &got == want {
        Ok(())
    } else {
        Err(anyhow!("{what}: the flow is in {got:?}, not {want:?}"))
    }
}

/// Opens the dialog and answers the lookup.
fn open_with_installs(app: &mut HeadlessApp, installs: Vec<ImportInstall>) -> Result<()> {
    app.open_overlay(OverlayRequest::ImportFromCanopy);
    expect(app, &ImportPhase::Detecting, "opening looks for installs")?;
    answer(app, ImportUpdate::Detected(Ok(installs)));
    expect(app, &ImportPhase::Installs, "the lookup answered")
}

/// Picks the install and answers the scan.
fn scan(app: &mut HeadlessApp, install: &ImportInstall, plan: ImportPlan) -> Result<()> {
    let install = install.clone();
    app.with_state(|s, cx| s.import_scan(install, cx));
    expect(app, &ImportPhase::Scanning, "picking an install scans it")?;
    answer(app, ImportUpdate::Scanned(Ok(plan)));
    expect(app, &ImportPhase::Choose, "the scan answered")
}

fn shot(app: &mut HeadlessApp, dir: &Path, name: &str, out: &mut Vec<PathBuf>) -> Result<()> {
    let path = dir.join(name);
    app.screenshot(&path)?;
    out.push(path);
    Ok(())
}

/// The items the demo pre-selects, which is what the dialog applies first.
fn preselected(plan: &ImportPlan) -> Vec<ImportItem> {
    plan.items
        .iter()
        .filter(|i| i.selected && i.state.is_importable())
        .cloned()
        .collect()
}

/// The import dialog in every state: installs, looking, reading, empty, the
/// checklist (dark and light, plus warnings with sections closed), importing,
/// the results (dark and light) and a failed scan. Also walks the click path
/// of Try again. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`]; also fails when
/// the flow is not in the phase a step expects.
pub fn render_import_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let mut out = Vec::new();
    let installs = demo_import_installs(&[]);
    let plan = demo_import_plan(&installs[0]);

    // Looking.
    app.open_overlay(OverlayRequest::ImportFromCanopy);
    shot(&mut app, dir, "import-1-detecting-dark.png", &mut out)?;
    answer(&mut app, ImportUpdate::Detected(Ok(installs.clone())));
    shot(&mut app, dir, "import-2-installs-dark.png", &mut out)?;
    check_lookup_in_another_folder(&mut app, installs.len())?;
    shot(&mut app, dir, "import-2b-lookup-error-dark.png", &mut out)?;

    // Reading the first.
    let first = installs[0].clone();
    app.with_state(|s, cx| s.import_scan(first, cx));
    shot(&mut app, dir, "import-3-scanning-dark.png", &mut out)?;
    answer(&mut app, ImportUpdate::Scanned(Ok(plan.clone())));
    expect(&mut app, &ImportPhase::Choose, "the scan answered")?;
    shot(&mut app, dir, "import-5-choose-dark.png", &mut out)?;

    // Sections closed so the MCP servers and their warnings are in view, some
    // ticked and some not.
    app.with_state(|s, cx| {
        for section in [
            crate::model::ImportSection::Projects,
            crate::model::ImportSection::Plugins,
            crate::model::ImportSection::Skills,
        ] {
            s.import.toggle_collapsed(section);
        }
        s.import.toggle(&"mcp:postgres".into());
        s.import.toggle(&"mcp:filesystem".into());
        cx.notify();
    });
    shot(&mut app, dir, "import-6-choose-warnings-dark.png", &mut out)?;
    app.dismiss_overlay();

    // The empty state: nothing found.
    open_with_installs(&mut app, Vec::new())?;
    shot(&mut app, dir, "import-4-empty-dark.png", &mut out)?;
    app.dismiss_overlay();

    // A failed scan.
    open_with_installs(&mut app, installs.clone())?;
    let again = installs[0].clone();
    app.with_state(|s, cx| s.import_scan(again, cx));
    answer(
        &mut app,
        ImportUpdate::Scanned(Err(
            "fleetd could not read /Users/demo/.canopy: permission denied".to_owned(),
        )),
    );
    shot(&mut app, dir, "import-9-error-dark.png", &mut out)?;
    app.dismiss_overlay();

    // Importing, then the results with the failure; ticking the worktrees
    // option so the project rows say what was attached.
    open_with_installs(&mut app, installs.clone())?;
    scan(&mut app, &installs[0], plan.clone())?;
    app.with_state(|s, _| s.import.set_attach_worktrees(true));
    app.with_state(AppState::import_apply);
    expect(
        &mut app,
        &ImportPhase::Importing,
        "Import applies the selection",
    )?;
    let chosen = preselected(&plan);
    let options = ImportOptions {
        attach_worktrees: true,
        dry_run: false,
    };
    let steps = demo_import_results(&chosen, options, true);
    for step in steps.iter().take(4) {
        answer(&mut app, ImportUpdate::Step(step.clone()));
    }
    shot(&mut app, dir, "import-7-importing-dark.png", &mut out)?;
    for step in steps.iter().skip(4) {
        answer(&mut app, ImportUpdate::Step(step.clone()));
    }
    let report = ImportReport {
        source: ImportSourceKind::Canopy,
        dry_run: false,
        results: steps.into_iter().flatten().collect(),
    };
    answer(&mut app, ImportUpdate::Applied(report));
    expect(
        &mut app,
        &ImportPhase::Results,
        "the report ended the import",
    )?;
    shot(&mut app, dir, "import-8-results-dark.png", &mut out)?;
    app.toggle_theme();
    shot(&mut app, dir, "import-8-results-light.png", &mut out)?;

    check_try_again(&mut app, &chosen, options)?;
    check_results_survive_closing(&mut app)?;

    // Done clears them: the next opening looks again.
    app.with_state(|s, _| s.import.close());
    app.dismiss_overlay();

    // The checklist in light.
    open_with_installs(&mut app, installs.clone())?;
    scan(&mut app, &installs[0], plan)?;
    shot(&mut app, dir, "import-5-choose-light.png", &mut out)?;
    app.dismiss_overlay();
    Ok(out)
}

/// "Look in another folder": a relative path is refused under the field and
/// nothing is sent; `~/` is expanded; a lookup the daemon refuses leaves the
/// list of what was found, with the reason beside the field, and does not
/// repeat the folder.
fn check_lookup_in_another_folder(app: &mut HeadlessApp, found: usize) -> Result<()> {
    app.import_look_in("canopy-data");
    expect(app, &ImportPhase::Installs, "a relative folder is not sent")?;
    let refused = app.import_path_error();
    if !refused
        .as_deref()
        .is_some_and(|m| m.contains("not a full path"))
    {
        return Err(anyhow!(
            "a relative folder is refused in words, got {refused:?}"
        ));
    }

    app.import_look_in("~/canopy-elsewhere");
    expect(app, &ImportPhase::Detecting, "a `~/` folder is looked in")?;
    if app.import_path_error().is_some() {
        return Err(anyhow!("the earlier refusal outlived the next try"));
    }
    let root = app.with_state(|s, _| s.import.extra_roots().first().cloned());
    if !root.as_ref().is_some_and(|r| r.is_absolute()) {
        return Err(anyhow!("the folder sent must be absolute, got {root:?}"));
    }

    answer(
        app,
        ImportUpdate::Detected(Err(
            "invalid request: import root must be absolute".to_owned()
        )),
    );
    expect(
        app,
        &ImportPhase::Installs,
        "a failed lookup keeps the list",
    )?;
    let (shown, reason, roots) = app.with_state(|s, _| {
        (
            s.import.installs().len(),
            s.import.lookup_error().map(str::to_owned),
            s.import.extra_roots().len(),
        )
    });
    if shown != found {
        return Err(anyhow!("the found folders were replaced by the error"));
    }
    if reason.is_none() || roots != 0 {
        return Err(anyhow!(
            "the reason shows inline and the bad folder is forgotten ({reason:?}, {roots} roots)"
        ));
    }
    Ok(())
}

/// Closing the dialog once the import has finished does not lose its results:
/// reopening shows them, failures and notes included, until Done.
fn check_results_survive_closing(app: &mut HeadlessApp) -> Result<()> {
    let before = app.with_state(|s, _| s.import.results().to_vec());
    app.dismiss_overlay();
    app.open_overlay(OverlayRequest::ImportFromCanopy);
    expect(app, &ImportPhase::Results, "reopening shows the results")?;
    let after = app.with_state(|s, _| s.import.results().to_vec());
    if before != after || before.is_empty() {
        return Err(anyhow!("reopening lost the results"));
    }
    Ok(())
}

/// The click path of Try again: it re-runs only the failed project, and when
/// that works the summary has nothing failed left.
fn check_try_again(
    app: &mut HeadlessApp,
    chosen: &[ImportItem],
    options: ImportOptions,
) -> Result<()> {
    let failed = app.with_state(|s, _| s.import.failed_count());
    if failed != 1 {
        return Err(anyhow!("expected one failed item, found {failed}"));
    }
    app.with_state(AppState::import_retry_failed);
    expect(app, &ImportPhase::Importing, "Try again imports again")?;
    let (done, total) = app.with_state(|s, _| s.import.progress());
    if (done, total) != (0, 1) {
        return Err(anyhow!(
            "Try again must re-run one item, not {done} of {total}"
        ));
    }
    let retried: Vec<ImportItem> = chosen
        .iter()
        .filter(|i| i.id.as_str() == "project:billing-service")
        .cloned()
        .collect();
    let results: Vec<_> = demo_import_results(&retried, options, false)
        .into_iter()
        .flatten()
        .collect();
    answer(
        app,
        ImportUpdate::Applied(ImportReport {
            source: ImportSourceKind::Canopy,
            dry_run: false,
            results,
        }),
    );
    expect(app, &ImportPhase::Results, "the retry ended")?;
    let left = app.with_state(|s, _| s.import.failed_count());
    if left != 0 {
        return Err(anyhow!("{left} still failed after the retry succeeded"));
    }
    Ok(())
}

/// A plan of `n` items spread over the five kinds, with facts, groups and some
/// notes, for the frame-time check.
fn synthetic_plan(n: usize) -> (ImportInstall, ImportPlan) {
    let install = ImportInstall {
        source: ImportSourceKind::Canopy,
        root: PathBuf::from("/Users/demo/.canopy"),
        label: "Canopy".to_owned(),
        counts: ImportCounts::default(),
        notes: Vec::new(),
    };
    let kinds = [
        ImportItemKind::Skill,
        ImportItemKind::Skill,
        ImportItemKind::Skill,
        ImportItemKind::Project,
        ImportItemKind::McpServer,
    ];
    let mut items: Vec<ImportItem> = (0..n)
        .map(|i| {
            let kind = kinds[i % kinds.len()];
            ImportItem {
                id: format!("{kind}:{i}").as_str().into(),
                kind,
                name: format!("{kind}-{i:05}"),
                group: Some(format!("group {}", i % 40)),
                state: if i % 11 == 0 {
                    ImportState::AlreadyImported
                } else {
                    ImportState::New
                },
                reason: None,
                fleet_ref: None,
                selected: i % 3 == 0,
                facts: vec![
                    ImportFact::new("Source", format!("source {}", i % 40)),
                    ImportFact::new("Repository", format!("/Users/demo/dev/repo-{i}")),
                ],
                notes: if i % 7 == 0 {
                    vec![ImportNote::warning(
                        "Set FLEET_MCP_EXAMPLE_KEY in the environment",
                    )]
                } else {
                    Vec::new()
                },
                worktrees: 0,
            }
        })
        .collect();
    items.sort_by_key(|i| i.kind);
    let plan = ImportPlan {
        source: ImportSourceKind::Canopy,
        install: install.clone(),
        items,
        notes: Vec::new(),
        truncated: 0,
    };
    (install, plan)
}

/// Frame times of the checklist with a full plan.
#[derive(Debug, Clone, Copy)]
pub struct ImportBench {
    /// Items in the plan.
    pub items: usize,
    /// Rows in the flattened list.
    pub rows: usize,
    /// Milliseconds to take the scan answer: select, count, group and flatten.
    pub scan_apply_ms: f32,
    /// Frame cost (render to paint) while ticking an item every frame.
    pub frame: Percentiles,
}

/// Renders the checklist for a plan of `items` items and times `frames`
/// frames in which one item is ticked or unticked each frame.
///
/// # Errors
///
/// See [`HeadlessApp::new`].
pub fn run_import_bench(items: usize, frames: usize) -> Result<ImportBench> {
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let (install, plan) = synthetic_plan(items);
    open_with_installs(&mut app, vec![install.clone()])?;
    app.with_state(|s, cx| s.import_scan(install, cx));
    let started = Instant::now();
    answer(&mut app, ImportUpdate::Scanned(Ok(plan.clone())));
    let scan_apply_ms = started.elapsed().as_secs_f32() * 1000.0;
    expect(&mut app, &ImportPhase::Choose, "the scan answered")?;
    let rows = app.with_state(|s, _| s.import.rows().len());
    let ids: Vec<_> = plan
        .items
        .iter()
        .filter(|i| i.state.is_importable())
        .map(|i| i.id.clone())
        .collect();
    for _ in 0..30 {
        app.step();
    }
    app.reset_stats();
    for frame in 0..frames {
        let id = ids[frame % ids.len()].clone();
        app.with_state(|s, cx| {
            s.import.toggle(&id);
            cx.notify();
        });
    }
    let frame = app.summary().frame;
    Ok(ImportBench {
        items: plan.items.len(),
        rows,
        scan_apply_ms,
        frame,
    })
}
