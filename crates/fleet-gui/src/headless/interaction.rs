//! What the interaction checks of the headless examples read and drive: which
//! floating surfaces are open, the clock, who has the keyboard. The checks
//! themselves live next to the shots they belong to
//! ([`crate::headless_controls`], `typeahead`).

use std::time::Duration;

use anyhow::{Result, bail};

use super::HeadlessApp;
use crate::views::Workspace;

impl HeadlessApp {
    /// Whether the `which` ("model" or "effort") menu of the composer footer
    /// is open.
    pub fn composer_menu_open(&mut self, which: &str) -> bool {
        let window = self.window;
        window
            .read_with(&self.cx, |ws, cx| ws.composer_menu_open(which, cx))
            .unwrap_or(false)
    }

    /// Whether a typeahead list is open over the composer.
    pub fn typeahead_open(&mut self) -> bool {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::typeahead_open)
            .unwrap_or(false)
    }

    /// The reason the open add-project dialog shows under its field.
    pub fn add_project_error(&mut self) -> Option<String> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::add_project_error)
            .ok()
            .flatten()
    }

    /// Types `text` into the import dialog's "Look in another folder" field
    /// and looks there.
    pub fn import_look_in(&mut self, text: &str) {
        let window = self.window;
        let text = text.to_owned();
        window
            .update(&mut self.cx, |ws, _, cx| {
                ws.drive_import_lookup(Some(&text), cx);
            })
            .ok();
        // The field announces its change after the update; Look here is a
        // separate press, as for the user.
        self.settle();
        window
            .update(&mut self.cx, |ws, _, cx| ws.drive_import_lookup(None, cx))
            .ok();
        self.settle();
    }

    /// The reason the import dialog shows under its folder field for a folder
    /// it refused to send.
    pub fn import_path_error(&mut self) -> Option<String> {
        let window = self.window;
        window
            .read_with(&self.cx, Workspace::import_path_error)
            .ok()
            .flatten()
    }

    /// Lets `by` of simulated time pass (timers fire), then draws.
    pub fn advance(&mut self, by: Duration) {
        self.cx.advance_clock(by);
        self.settle();
    }

    /// Lets `by` of simulated time pass and runs what became ready, without
    /// drawing a frame: what only a timer can do, as in an app that is idle.
    pub fn advance_unpainted(&mut self, by: Duration) {
        self.cx.advance_clock(by);
        self.cx.run_until_parked();
    }
}

/// Fails the example with `what` unless `ok`.
///
/// # Errors
///
/// When `ok` is false.
pub fn expect(ok: bool, what: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        bail!("interaction check failed: {what}")
    }
}
