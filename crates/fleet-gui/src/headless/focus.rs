//! Headless checks of composer focus. A session the user chooses (a click on
//! its sidebar row, Enter on the selected row) gives the keyboard to its
//! composer, typed keys land there, and each session's draft and caret come
//! back where the user left them. Nothing takes the keyboard from an open
//! overlay, from a title being renamed, or from a composer that cannot take
//! text. Clicks and keys go through GPUI's own dispatch.

use super::{HeadlessApp, expect};
use crate::model::{NodeKey, StateKind};
use crate::state::OverlayRequest;
use crate::theme::ThemeMode;
use crate::ui::ROW_HEIGHT;
use anyhow::{Result, anyhow};
use fleet_core::SessionId;
use fleet_core::model::SessionState;

/// Sessions in the demo fleet; enough idle ones to pick three.
const SESSIONS: usize = 12;
/// Over a row's title, past the chevron and the state and harness marks.
const POINTER_X: f32 = 160.0;

impl HeadlessApp {
    /// The first `count` sessions that are sidebar rows and take a message
    /// (ready for input, or parked and resumable by sending).
    fn ready_session_rows(&mut self, count: usize) -> Vec<SessionId> {
        self.with_state(|state, _| {
            state
                .model
                .rows()
                .iter()
                .filter_map(|row| match row.key {
                    NodeKey::Session(id)
                        if state.model.session(id).is_some_and(|s| {
                            matches!(s.kind(), StateKind::Idle | StateKind::Parked)
                        }) =>
                    {
                        Some(id)
                    }
                    _ => None,
                })
                .take(count)
                .collect()
        })
    }

    /// Clicks the sidebar row of `id` on its title, as a pointer does.
    fn click_session_row(&mut self, id: SessionId) -> Result<()> {
        let ix = self
            .with_state(|state, _| {
                state
                    .model
                    .rows()
                    .iter()
                    .position(|row| row.key == NodeKey::Session(id))
            })
            .ok_or_else(|| anyhow!("session {id:?} has no sidebar row"))?;
        #[expect(
            clippy::cast_precision_loss,
            reason = "the demo fleet has far fewer rows than f32 cannot count"
        )]
        let y = (ix as f32 + 0.5) * ROW_HEIGHT + crate::views::SIDEBAR_LIST_TOP;
        self.click_at(POINTER_X, y);
        Ok(())
    }

    /// Whether the rename field of the open session has the keyboard.
    fn rename_focused(&mut self) -> bool {
        let window = self.window;
        window
            .update(&mut self.cx, |ws, window, cx| {
                ws.session_view(cx).read(cx).rename_focused(window, cx)
            })
            .unwrap_or(false)
    }

    /// The composer's selection as `(anchor, caret)` byte offsets, or `None`
    /// when no composer is on screen.
    fn composer_caret(&mut self) -> Option<(usize, usize)> {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| {
                ws.composer_input(cx).read(cx).anchor_and_cursor()
            })
            .ok()
    }
}

/// Runs the composer-focus checks against the demo fleet.
///
/// # Errors
///
/// Fails with the first check that does not hold.
pub fn run_focus_check() -> Result<()> {
    let mut app = HeadlessApp::demo(SESSIONS, ThemeMode::Dark)?;
    let ready = app.ready_session_rows(3);
    expect(
        ready.len() == 3,
        "the demo fleet shows three sessions that take a message",
    )?;
    let (first, second, third) = (ready[0], ready[1], ready[2]);

    // A click on a row gives the keyboard to its composer, and typed keys land
    // there.
    app.click_session_row(first)?;
    expect(
        app.composer_focused(),
        "a click on a session's row focuses its composer",
    )?;
    app.press("h->h i->i")?;
    expect(
        app.composer_text() == "hi",
        "typed keys land in the composer",
    )?;

    // Choosing another session focuses its composer. Back to the first, the
    // draft is intact and the caret is where it was left.
    app.press("left")?;
    expect(app.composer_caret() == Some((1, 1)), "the caret moved left")?;
    app.click_session_row(second)?;
    expect(
        app.composer_focused() && app.composer_text().is_empty(),
        "choosing another session focuses its own, empty, composer",
    )?;
    app.click_session_row(first)?;
    expect(
        app.composer_focused(),
        "switching back focuses the earlier session's composer",
    )?;
    expect(
        app.composer_text() == "hi",
        "the earlier session's draft is intact",
    )?;
    expect(
        app.composer_caret() == Some((1, 1)),
        "the earlier session's caret is where the user left it",
    )?;

    // Enter on the selected row of a focused sidebar does the same. Arrow
    // keys only move the selection and keep the keyboard in the tree.
    app.press(crate::primary_key!("1"))?;
    app.with_state(|state, cx| {
        state.model.select_key(NodeKey::Session(third));
        cx.notify();
    });
    expect(
        !app.composer_focused(),
        "moving the selection keeps the keyboard in the sidebar",
    )?;
    app.press("enter")?;
    expect(
        app.composer_focused(),
        "Enter on a session row focuses its composer",
    )?;

    // A dialog holds the keyboard: a session chosen behind it does not take it,
    // and the request does not wait around for the dialog to close.
    app.open_overlay(OverlayRequest::AddProject);
    app.with_state(|state, cx| {
        state.select_session(second);
        cx.notify();
    });
    expect(app.has_overlay(), "the dialog is still open")?;
    expect(
        !app.composer_focused(),
        "a dialog keeps the keyboard when a session is chosen behind it",
    )?;
    expect(
        app.with_state(|state, _| state.focus_composer.is_none()),
        "the dropped request does not outlive the dialog",
    )?;
    app.dismiss_overlay();

    // A choice of the session whose title is being edited, made without a click
    // (so the sidebar does not take the keyboard first), leaves the keyboard in
    // the title field: the request is dropped instead of taking focus.
    app.click_session_row(first)?;
    app.with_state(|state, cx| {
        state.renaming = Some(first);
        cx.notify();
    });
    expect(app.rename_focused(), "the rename field has the keyboard")?;
    app.with_state(|state, cx| {
        state.select_session(first);
        cx.notify();
    });
    expect(
        app.rename_focused() && !app.composer_focused(),
        "choosing the session being renamed leaves the keyboard in its title",
    )?;
    // A click on its row moves the keyboard to the sidebar as it always did; the
    // composer still does not take it.
    app.click_session_row(first)?;
    expect(
        !app.composer_focused(),
        "a click on a row being renamed keeps the keyboard out of the composer",
    )?;
    app.with_state(|state, cx| {
        state.renaming = None;
        cx.notify();
    });

    // A session whose composer cannot take text takes no focus: the input is
    // disabled and says why.
    app.set_session_state(
        third,
        SessionState::Failed {
            reason: "the agent crashed".into(),
        },
    );
    app.click_session_row(third)?;
    expect(
        app.composer_disabled() && !app.composer_focused(),
        "a failed session's composer is not focused",
    )?;
    Ok(())
}
