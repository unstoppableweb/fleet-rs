//! Markdown in the transcript, headlessly: the shots (a GFM table as the owner
//! reported it, a table wide enough to scroll, the audit document of every
//! construct, and a table streaming in) in dark and light.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::TurnId;
use fleet_core::model::SessionState;

use super::HeadlessApp;
use crate::theme::ThemeMode;
use crate::transcript::sample;

/// Opens `items` in the selected session.
fn open(app: &mut HeadlessApp, items: Vec<fleet_core::event::Item>) -> Result<()> {
    app.open_transcript(items, None)?;
    app.type_in_composer("");
    Ok(())
}

/// The shots, in dark and light unless named otherwise. Returns the files
/// written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_markdown_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(40, ThemeMode::Dark)?;
    let mut written = Vec::new();
    let id = app
        .select_session_with_children()
        .ok_or_else(|| anyhow!("demo fleet has no session with subagents"))?;
    app.set_session_state(
        id,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );

    let mut shoot = |app: &mut HeadlessApp, name: &str, themes: &[&str]| -> Result<()> {
        for theme in themes {
            if (*theme == "light") != app.is_light() {
                app.toggle_theme();
            }
            let path = dir.join(format!("{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
        Ok(())
    };
    let both = ["dark", "light"];

    open(
        &mut app,
        vec![
            sample::user("How would you split the work?"),
            sample::assistant(sample::OWNER_TABLE),
        ],
    )?;
    shoot(&mut app, "markdown-table", &both)?;

    open(&mut app, vec![sample::assistant(sample::WIDE_TABLE)])?;
    shoot(&mut app, "markdown-table-wide", &both)?;

    for (name, doc) in [
        ("markdown-audit-text", sample::GFM_AUDIT_TEXT),
        ("markdown-audit-lists", sample::GFM_AUDIT_LISTS),
        ("markdown-audit-blocks", sample::GFM_AUDIT_BLOCKS),
        ("markdown-audit-tables", sample::GFM_AUDIT_TABLES),
    ] {
        open(&mut app, vec![sample::assistant(doc)])?;
        shoot(&mut app, name, &both)?;
    }

    // A table arriving: the header alone, the header with the delimiter row
    // half there, then a half-typed row. Each state is the real streaming path:
    // an item, then deltas appended to it.
    open(&mut app, vec![sample::user("Lay it out as a table.")])?;
    let streaming = sample::assistant("");
    app.deliver(id, vec![sample::upsert(id, 10, streaming.clone())]);
    for (name, chunk) in [
        (
            "markdown-stream-header",
            "Here is the matrix:\n\n| Group | Steps | Plan |",
        ),
        ("markdown-stream-delimiter", "\n|---|--"),
        (
            "markdown-stream-row",
            "-|---|\n| A | 1, 2 | Add the `Table` block |\n| B | 3 | Enable the pa",
        ),
    ] {
        app.deliver(id, vec![sample::delta(id, streaming.id, chunk)]);
        app.settle();
        shoot(&mut app, name, &["dark"])?;
    }
    Ok(written)
}
