//! `AppState`'s side of Settings > MCP servers and of the panel's managed
//! server toggles: every daemon request they make, and the answers. The data
//! is [`McpServersModel`](crate::model::McpServersModel); the page is
//! `views/settings_mcp.rs`.

use fleet_core::mcp_servers::McpServerName;
use gpui::Context;

use super::{AppState, OverlayRequest};
use crate::bridge::{Command, ConnState};
use crate::model::{
    McpDone, McpFeatures, McpForm, McpOpKind, McpSave, McpServersModel, SettingsSection,
    SignInUpdate,
};

impl AppState {
    /// What the connected daemon serves of managed MCP servers (nothing
    /// while not connected).
    #[must_use]
    pub fn mcp_features(&self) -> McpFeatures {
        match &self.conn {
            ConnState::Connected(summary) => summary.mcp,
            _ => McpFeatures::default(),
        }
    }

    /// Whether Settings > MCP servers is the page showing.
    #[must_use]
    pub fn mcp_page_open(&self) -> bool {
        self.settings_page_open()
            && self.settings.section == SettingsSection::McpServers
            && self.mcp_features().catalog
    }

    /// Whether the open plugins panel lists managed servers (and so they are
    /// read for it).
    #[must_use]
    pub fn mcp_panel_open(&self) -> bool {
        self.plugins.showing().is_some() && self.mcp_features().toggles()
    }

    /// A daemon that stops serving the catalog takes the section away.
    pub(super) fn sync_mcp_section(&mut self) {
        if self.settings.section == SettingsSection::McpServers && !self.mcp_features().catalog {
            self.settings.section = SettingsSection::General;
        }
    }

    /// Lists the managed servers.
    pub fn list_mcp_servers(&mut self, cx: &mut Context<'_, Self>) {
        self.send_command(Command::ListMcpServers, cx);
    }

    /// Opens or closes a server's details on the page.
    pub fn toggle_mcp_details(&mut self, server: &McpServerName, cx: &mut Context<'_, Self>) {
        self.mcp.toggle_open(server);
        cx.notify();
    }

    /// Opens the form for a new server.
    pub fn add_mcp_server(&mut self, cx: &mut Context<'_, Self>) {
        let taken = self.mcp.names_except(None);
        self.mcp.stage_form(McpForm::new(taken));
        self.overlay = Some(OverlayRequest::McpServerForm);
        cx.notify();
    }

    /// Opens the form for a stored server.
    pub fn edit_mcp_server(&mut self, server: &McpServerName, cx: &mut Context<'_, Self>) {
        let Some(entry) = self.mcp.get(server) else {
            return;
        };
        let form = McpForm::edit(entry, self.mcp.names_except(Some(server)));
        self.mcp.stage_form(form);
        self.overlay = Some(OverlayRequest::McpServerForm);
        cx.notify();
    }

    /// Sends a submitted form (its values leave with the command). Returns
    /// the operation's number for the dialog that waits for it, or `None`
    /// while another operation is in flight.
    pub fn save_mcp_server(&mut self, save: McpSave, cx: &mut Context<'_, Self>) -> Option<u64> {
        let kind = McpServersModel::save_kind(&save);
        let id = self.mcp.begin_op(kind, save.config.name.clone())?;
        self.send_command(
            Command::SaveMcpServer {
                id,
                save: Box::new(save),
            },
            cx,
        );
        cx.notify();
        Some(id)
    }

    /// Asks to remove a server: stages it, asks where it is used and opens
    /// the confirmation (which shows the usage once it arrives).
    pub fn request_remove_mcp_server(&mut self, server: McpServerName, cx: &mut Context<'_, Self>) {
        self.mcp.stage_removal(server.clone());
        self.send_command(Command::LoadMcpUsage(server), cx);
        self.overlay = Some(OverlayRequest::RemoveMcpServer);
        cx.notify();
    }

    /// Removes the staged server (the confirmation's **Remove**).
    pub fn remove_mcp_server(&mut self, cx: &mut Context<'_, Self>) {
        let Some(server) = self.mcp.removal().map(|r| r.server.clone()) else {
            return;
        };
        if let Some(id) = self.mcp.begin_op(McpOpKind::Remove, server.clone()) {
            self.send_command(Command::RemoveMcpServer { id, server }, cx);
        }
        cx.notify();
    }

    /// The removal confirmation closed without removing.
    pub fn cancel_mcp_removal(&mut self, cx: &mut Context<'_, Self>) {
        self.mcp.cancel_removal();
        cx.notify();
    }

    /// Signs out of a server.
    pub fn sign_out_mcp(&mut self, server: McpServerName, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.mcp.begin_op(McpOpKind::SignOut, server.clone()) {
            self.send_command(Command::McpSignOut { id, server }, cx);
        }
        cx.notify();
    }

    /// Starts a sign-in: the daemon makes the attempt, the app opens its page
    /// in the browser when it answers ([`Self::apply_mcp_sign_in`]).
    pub fn sign_in_mcp(&mut self, server: McpServerName, cx: &mut Context<'_, Self>) {
        if !self.mcp_features().oauth {
            return;
        }
        if let Some(id) = self.mcp.begin_sign_in(server.clone()) {
            self.send_command(Command::StartMcpSignIn { id, server }, cx);
        }
        cx.notify();
    }

    /// Cancels the sign-in waiting for the browser (its wait then ends).
    pub fn cancel_mcp_sign_in(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(attempt) = self.mcp.attempt() {
            self.send_command(Command::CancelMcpSignIn(attempt), cx);
        }
    }

    /// Hands the waiting sign-in's page to the browser again (the person
    /// closed the tab, or the first open went nowhere).
    pub fn reopen_mcp_sign_in_page(&self, cx: &Context<'_, Self>) {
        if let Some(url) = self.mcp.authorize_url().filter(|_| !self.demo) {
            crate::opener::open_url(url, cx);
        }
    }

    /// Dismisses the last operation's outcome.
    pub fn dismiss_mcp_outcome(&mut self, cx: &mut Context<'_, Self>) {
        self.mcp.dismiss();
        cx.notify();
    }

    /// Dismisses why the last sign-in failed.
    pub fn dismiss_mcp_sign_in_error(&mut self, cx: &mut Context<'_, Self>) {
        self.mcp.dismiss_sign_in_error();
        cx.notify();
    }

    /// Flips a managed server in the panel's selection: applied to the
    /// screen at once, sent as a one-entry patch (applied at the next turn).
    pub fn toggle_mcp(&mut self, server: &str, cx: &mut Context<'_, Self>) {
        if !self.mcp_features().toggles() {
            return;
        }
        if let Some(patch) = self.plugins.mcp_patch(server) {
            self.send_plugin_patch(patch, cx);
        }
    }

    // -- answers ------------------------------------------------------------------

    /// Takes an operation's answer.
    pub(super) fn apply_mcp_done(&mut self, id: u64, result: Result<McpDone, String>) -> bool {
        self.mcp.finish_op(id, result)
    }

    /// Takes a sign-in answer; opens the authorize page once the attempt
    /// started. The opener is the app's (`opener.rs`): the headless harness
    /// and tests install one that only records, so no browser ever opens
    /// there. The demo daemon's page is made up, so the demo opens nothing.
    pub(super) fn apply_mcp_sign_in(
        &mut self,
        id: u64,
        update: SignInUpdate,
        cx: &Context<'_, Self>,
    ) {
        if let Some(url) = self.mcp.sign_in_update(id, update)
            && !self.demo
            && !crate::opener::open_url(&url, cx)
        {
            tracing::debug!("no opener for the sign-in page");
        }
    }
}
