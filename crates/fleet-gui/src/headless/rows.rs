//! Screenshots of how state shows: the session-state dots in the sidebar, the
//! tabs and the page header, and the tool rows, thinking rows and notice of a
//! transcript.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow};
use fleet_core::TurnId;
use fleet_core::event::{EventKind, Notice, Severity};
use fleet_core::model::SessionState;

use super::HeadlessApp;
use crate::model::StateKind;
use crate::theme::ThemeMode;
use crate::transcript::sample;

/// A running session selected in a fleet of mixed states (`running-dot-*`:
/// sidebar rows, tabs and the page header), then its transcript with MCP and
/// not-yet-streamed tool rows (`tool-rows-*`), a rate-limit notice over it
/// (`rate-limit-*`), and thinking rows with and without text
/// (`thinking-rows-*`, `thinking-streaming-*`, `thinking-open-*`), each in dark
/// and light. Returns the files written.
///
/// # Errors
///
/// See [`HeadlessApp::new`] and [`HeadlessApp::screenshot`].
pub fn render_state_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut app = HeadlessApp::demo(80, ThemeMode::Dark)?;
    let mut written = Vec::new();
    if !app.select_session(StateKind::Running) {
        return Err(anyhow!("demo fleet has no session"));
    }
    let id = app
        .selected_session()
        .ok_or_else(|| anyhow!("no session selected"))?;
    app.set_session_state(
        id,
        SessionState::Running {
            turn: TurnId::new(),
        },
    );
    let mut shoot = |app: &mut HeadlessApp, name: &str| -> Result<()> {
        for theme in ["dark", "light"] {
            if (theme == "light") != app.is_light() {
                app.toggle_theme();
            }
            let path = dir.join(format!("{name}-{theme}.png"));
            app.screenshot(&path)?;
            written.push(path);
        }
        Ok(())
    };
    shoot(&mut app, "running-dot")?;
    // Fifteen sessions of the demo fleet are running and in view: with motion
    // allowed (the real app's setting), none of them may ask for a frame.
    app.cx.update(|cx| cx.set_reduce_motion(false));
    app.settle();
    let waiting = app.pending_frames();
    app.cx.update(|cx| cx.set_reduce_motion(true));
    if waiting != 0 {
        return Err(anyhow!(
            "a screen of running sessions scheduled {waiting} frame callbacks"
        ));
    }

    app.open_transcript(sample::tool_names(), None)?;
    shoot(&mut app, "tool-rows")?;

    // The rate-limit notice, with the copy the Claude harness makes.
    app.deliver(
        id,
        vec![sample::event(
            id,
            3,
            EventKind::Notice {
                notice: Notice {
                    severity: Severity::Warning,
                    code: "rate_limited".into(),
                    message: "Approaching your weekly usage limit (91% used). Resets in 3 days"
                        .into(),
                    limit: None,
                    compaction: None,
                },
            },
        )],
    );
    app.settle();
    shoot(&mut app, "rate-limit")?;

    // Thinking rows: previews, reasoning the provider did not share, and the
    // newest row before and after its first streamed text, then the first
    // row opened to its full text.
    let items = sample::thinking();
    let first = items[1].id;
    let newest = items[items.len() - 1].id;
    app.open_transcript(items, None)?;
    shoot(&mut app, "thinking-rows")?;
    app.deliver(
        id,
        vec![sample::delta(
            id,
            newest,
            "**Scaling the count**\n\nThe pattern repeats every 15 numbers.",
        )],
    );
    app.settle();
    shoot(&mut app, "thinking-streaming")?;
    app.toggle_transcript_item(first);
    shoot(&mut app, "thinking-open")?;
    Ok(written)
}

impl HeadlessApp {
    /// How many next-frame callbacks the window has waiting (what animation
    /// or a timer would leave behind); `0` means the window is idle. Runs
    /// them, as the platform's next frame would.
    pub(crate) fn pending_frames(&mut self) -> usize {
        let window = self.window;
        self.cx
            .update_window(window.into(), |_, window, cx| {
                window.simulate_next_frame(cx)
            })
            .unwrap_or(0)
    }
}
