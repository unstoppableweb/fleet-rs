//! `AppState`'s side of Settings > Canopy: reading the account and the
//! sign-in, cancel and sign-out actions. The data is
//! [`CanopyModel`](crate::model::CanopyModel); the page is
//! `views/settings_canopy.rs`.
//!
//! Opening the page and **Refresh** ask Canopy (`refresh_canopy_account`, a
//! network request); a `catalog_changed{canopy}` and the re-read after a
//! re-list read fleetd's memory (`get_canopy_account`) only, whatever page is
//! open, so a committed account change toasts (`state/toasts.rs`).

use fleet_core::canopy::CanopyWebLink;
use gpui::{ClipboardItem, Context};

use super::{AppState, OverlayRequest};
use crate::bridge::{Command, ConnState};
use crate::model::{CanopyCard, CanopyFailure, CanopySignInUpdate};

impl AppState {
    /// Refreshes the account from Canopy (the page opening, or **Refresh**).
    /// Nothing while another action is out.
    pub fn refresh_canopy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(seq) = self.settings.canopy.begin_refresh() {
            self.send_command(Command::RefreshCanopy { seq }, cx);
            cx.notify();
        }
    }

    /// Reads the account from fleetd's memory (a catalog change, a re-list).
    pub(super) fn read_canopy(&mut self, cx: &mut Context<'_, Self>) {
        let seq = self.settings.canopy.begin_read();
        self.send_command(Command::ReadCanopy { seq }, cx);
    }

    /// Reads the cached account after an answer that does not carry one the
    /// page may show (a failed refresh, the end of any action); only while
    /// the page shows.
    pub(super) fn reread_canopy(&mut self, cx: &mut Context<'_, Self>) {
        if self.catalogs_showing().canopy {
            self.read_canopy(cx);
        }
    }

    /// Starts a sign-in; the browser opens on the consent page when fleetd
    /// answers ([`Self::apply_canopy_sign_in`]).
    pub fn sign_in_canopy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.canopy.begin_sign_in() {
            self.send_command(Command::CanopySignIn { id }, cx);
            cx.notify();
        }
    }

    /// Copies the waiting sign-in's page, for a browser the app did not open.
    pub fn copy_canopy_link(&self, cx: &mut Context<'_, Self>) {
        if let Some(url) = self.settings.canopy.authorize_url() {
            cx.write_to_clipboard(ClipboardItem::new_string(url.to_owned()));
        }
    }

    /// Cancels the sign-in waiting for the browser.
    pub fn cancel_canopy_sign_in(&mut self, cx: &mut Context<'_, Self>) {
        if let Some((id, attempt)) = self.settings.canopy.begin_cancel() {
            self.send_command(Command::CancelCanopySignIn { id, attempt }, cx);
            cx.notify();
        }
    }

    /// Stores the turn-signal choice. Nothing while another action is out or
    /// something blocks the signal (the page shows it as text then).
    pub fn set_canopy_turn_signal(&mut self, on: bool, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.canopy.begin_turn_signal(on) {
            self.send_command(Command::SetCanopyTurnSignal { id, on }, cx);
            cx.notify();
        }
    }

    /// Stores the telemetry-ingest choice, as [`Self::set_canopy_turn_signal`].
    pub fn set_canopy_ingest(&mut self, on: bool, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.canopy.begin_ingest(on) {
            self.send_command(Command::SetCanopyIngest { id, on }, cx);
            cx.notify();
        }
    }

    /// Whether **Open Canopy web** shows: signed in and accepted, on a
    /// fleetd that serves `open_canopy_web`.
    #[must_use]
    pub fn canopy_web_available(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(daemon) if daemon.canopy_web)
            && matches!(self.settings.canopy.card(), CanopyCard::SignedIn { .. })
    }

    /// Asks fleetd for a signed-in Canopy web link; the browser opens it when
    /// it arrives ([`Self::apply_canopy_web`]). One request at a time.
    pub fn open_canopy_web(&mut self, cx: &mut Context<'_, Self>) {
        if !self.canopy_web_available() {
            return;
        }
        if let Some(id) = self.settings.canopy.begin_open_web() {
            self.send_command(Command::OpenCanopyWeb { id }, cx);
            cx.notify();
        }
    }

    /// Hands the link to the browser at once and keeps nothing of it, through
    /// [`crate::opener::open_secret_url`] (macOS spawns no process; Linux runs
    /// `xdg-open` with every stream closed). The headless harness records
    /// instead, and the demo's link is made up, so the demo opens nothing.
    pub(super) fn apply_canopy_web(
        &mut self,
        id: u64,
        result: Result<CanopyWebLink, CanopyFailure>,
        cx: &Context<'_, Self>,
    ) {
        if let Some(url) = self.settings.canopy.web_opened(id, result)
            && !self.demo
            && !crate::opener::open_secret_url(&url, cx)
        {
            self.settings.canopy.web_not_opened();
        }
    }

    /// Asks to sign out: opens the confirmation.
    pub fn request_canopy_sign_out(&mut self, cx: &mut Context<'_, Self>) {
        self.overlay = Some(OverlayRequest::CanopySignOut);
        cx.notify();
    }

    /// Signs out (after the confirmation): fleetd revokes the key and
    /// forgets the sign-in.
    pub fn sign_out_canopy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.canopy.begin_sign_out() {
            self.send_command(Command::CanopySignOut { id }, cx);
            cx.notify();
        }
    }

    /// Takes a sign-in answer; opens the consent page once the attempt
    /// started. The opener is the app's (`opener.rs`): the headless harness
    /// and tests install one that only records, and the demo's page is made
    /// up, so it opens nothing.
    pub(super) fn apply_canopy_sign_in(
        &mut self,
        id: u64,
        update: CanopySignInUpdate,
        cx: &mut Context<'_, Self>,
    ) {
        let was_signing_in = self.settings.canopy.signing_in();
        if let Some(url) = self.settings.canopy.sign_in_update(id, update)
            && !self.demo
            && !crate::opener::open_url(&url, cx)
        {
            tracing::debug!("no opener for the Canopy sign-in page");
        }
        // The sign-in ended: its reply was a note; the account is read.
        if was_signing_in && !self.settings.canopy.signing_in() {
            self.reread_canopy(cx);
        }
    }
}
