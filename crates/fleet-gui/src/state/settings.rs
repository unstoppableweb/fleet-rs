//! `AppState`'s side of the Settings page: opening it, the app's own
//! preferences, and every daemon request the endpoints section makes. The
//! page itself is `views/settings.rs`; the data it shows is
//! [`SettingsModel`](crate::model::SettingsModel).

use fleet_core::EndpointId;
use fleet_core::endpoint::EndpointProfile;
use fleet_core::limits::LimitKey;
use fleet_core::setting_sources::SettingSource;
use futures::FutureExt as _;
use gpui::Context;

use super::{AppState, OverlayRequest};
use crate::bridge::{Bridge, Command};
use crate::model::{EndpointForm, EndpointOpKind, SettingsSection, TestState, usage_of};
use crate::theme::{Theme, ThemeMode};

impl AppState {
    /// Sends a command to the bridge. With no bridge (the headless harness)
    /// it is only recorded, and the record never holds a typed secret.
    #[allow(
        clippy::unused_self,
        reason = "the headless build records the command on `self`"
    )]
    pub(super) fn send_command(&mut self, command: Command, cx: &Context<'_, Self>) {
        #[cfg(feature = "headless")]
        self.commands.push(command.recorded());
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(command);
        }
    }

    /// Whether the Settings page is showing in the detail pane.
    #[must_use]
    pub fn settings_page_open(&self) -> bool {
        self.settings_page == Some(self.model.selection_epoch())
    }

    /// Shows the Settings page over the detail pane (on `section`, or where
    /// it was), and asks the daemon for what that section shows.
    pub fn open_settings_page(
        &mut self,
        section: Option<SettingsSection>,
        cx: &mut Context<'_, Self>,
    ) {
        self.settings_page = Some(self.model.selection_epoch());
        self.plugins_page = None;
        self.interrupted_page = None;
        self.scheduled_page = None;
        self.action_error = None;
        if let Some(section) = section {
            self.settings.section = section;
        }
        self.load_settings_section(cx);
        cx.notify();
    }

    /// Moves to the next (`1`) or previous (`-1`) section when the page is
    /// showing; otherwise nothing (the keys are the page's).
    pub fn step_settings_section(&mut self, delta: isize, cx: &mut Context<'_, Self>) {
        if self.settings_page_open() {
            let next = self
                .settings
                .section
                .step(delta, self.mcp_features().catalog);
            self.show_settings_section(next, cx);
        }
    }

    /// Switches the page to `section`.
    pub fn show_settings_section(&mut self, section: SettingsSection, cx: &mut Context<'_, Self>) {
        if section == SettingsSection::McpServers && !self.mcp_features().catalog {
            return;
        }
        self.settings.section = section;
        self.load_settings_section(cx);
        cx.notify();
    }

    /// Asks for what the showing section needs, afresh: the page holds
    /// nothing while closed. While it shows, a `catalog_changed` event reads
    /// its list again (`AppState::refetch_catalogs`).
    pub(super) fn load_settings_section(&mut self, cx: &mut Context<'_, Self>) {
        match self.settings.section {
            SettingsSection::General | SettingsSection::Plugins => {}
            SettingsSection::Daemon => self.check_config_file(cx),
            SettingsSection::Endpoints => {
                self.list_endpoints(cx);
                self.recount_endpoint_use();
                self.load_routes(cx);
            }
            SettingsSection::Harnesses => {
                self.refresh_harnesses(cx);
                self.send_command(Command::LoadSettingSources, cx);
            }
            // A visit asks Canopy afresh; catalog changes read fleetd's memory.
            SettingsSection::Canopy => self.refresh_canopy(cx),
            SettingsSection::Limits => {
                // A fresh visit starts with no editor open.
                self.settings.limits.cancel();
                self.send_command(Command::LoadLimits, cx);
            }
            SettingsSection::McpServers => {
                self.list_mcp_servers(cx);
                // "From plugins" lists the plugins' own servers.
                self.send_command(Command::ListPlugins, cx);
            }
        }
        if self.settings.section == SettingsSection::Plugins {
            self.list_catalog(cx);
        }
    }

    // -- the app's own preferences ------------------------------------------

    /// The user chose a palette in General.
    pub fn choose_theme(&mut self, mode: ThemeMode, cx: &mut Context<'_, Self>) {
        if self.settings.prefs.set_theme(mode) {
            let theme = self.settings.prefs.effective().theme;
            let appearance = cx.window_appearance();
            cx.set_global(Theme::resolve(theme, appearance));
            cx.refresh_windows();
        }
        self.persist_prefs(cx);
        cx.notify();
    }

    /// The user switched reduced motion in General.
    pub fn choose_reduce_motion(&mut self, on: bool, cx: &mut Context<'_, Self>) {
        if self.settings.prefs.set_reduce_motion(on) {
            cx.set_reduce_motion(self.settings.prefs.effective().reduce_motion);
        }
        self.persist_prefs(cx);
        cx.notify();
    }

    /// The user chose how side worktrees are listed.
    pub fn choose_side_worktrees(
        &mut self,
        mode: crate::prefs::SideWorktrees,
        cx: &mut Context<'_, Self>,
    ) {
        if self.settings.prefs.set_side_worktrees(mode) {
            self.model
                .set_side_worktrees(self.settings.prefs.effective().side_worktrees);
        }
        self.persist_prefs(cx);
        cx.notify();
    }

    /// The user switched the scripted harness in General.
    pub fn choose_dev_harnesses(&mut self, on: bool, cx: &mut Context<'_, Self>) {
        if self.settings.prefs.set_dev_harnesses(on) {
            self.dev_harnesses = self.settings.prefs.effective().dev_harnesses;
            self.harnesses_rev += 1;
        }
        self.persist_prefs(cx);
        cx.notify();
    }

    /// Writes the preferences on a background thread. Writes are one at a
    /// time; a choice made while one runs is written right after it.
    pub(super) fn persist_prefs(&mut self, cx: &mut Context<'_, Self>) {
        if self.prefs_quitting {
            return;
        }
        let Some(path) = self.settings.prefs.path().map(std::path::Path::to_owned) else {
            return;
        };
        if self.prefs_saving {
            self.prefs_resave = true;
            return;
        }
        self.prefs_saving = true;
        let prefs = self.settings.prefs.prefs().clone();
        let write = cx
            .background_executor()
            .spawn(async move { prefs.save(&path).map_err(|e| e.to_string()) })
            .shared();
        self.prefs_write = Some(write.clone());
        cx.spawn(async move |this, cx| {
            let result = write.await;
            this.update(cx, |state, cx| {
                state.prefs_saving = false;
                let changed =
                    state.settings.prefs.save_error() != result.as_ref().err().map(String::as_str);
                state.settings.prefs.saved(result);
                if std::mem::take(&mut state.prefs_resave) {
                    state.persist_prefs(cx);
                }
                if changed {
                    cx.notify();
                }
            })
            .ok();
        })
        .detach();
    }

    // -- Claude's setting sources ---------------------------------------------

    /// The user switched one of Claude's setting sources in Harnesses. The
    /// daemon stores the whole set as its choice; sessions started or resumed
    /// afterwards get it.
    pub fn set_setting_source(
        &mut self,
        source: SettingSource,
        on: bool,
        cx: &mut Context<'_, Self>,
    ) {
        if let Some((id, sources)) = self.settings.setting_sources.set(source, on) {
            self.send_command(
                Command::SetSettingSources {
                    id,
                    sources: Some(sources),
                },
                cx,
            );
            cx.notify();
        }
    }

    /// Forgets the stored choice: `config.toml`'s sources apply again.
    pub fn reset_setting_sources(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.setting_sources.reset() {
            self.send_command(Command::SetSettingSources { id, sources: None }, cx);
            cx.notify();
        }
    }

    // -- the agent limits ------------------------------------------------------

    /// Opens the editor of one limit in Settings > Limits (the page's view
    /// makes the field). Nothing happens while a change is out.
    pub fn edit_limit(&mut self, key: LimitKey, cx: &mut Context<'_, Self>) {
        if self.settings.limits.edit(key).is_some() {
            cx.notify();
        }
    }

    /// Closes the limit editor without a change.
    pub fn cancel_limit_edit(&mut self, cx: &mut Context<'_, Self>) {
        self.settings.limits.cancel();
        cx.notify();
    }

    /// The limit editor's text changed: checks it, so the field says what is
    /// wrong before anything is sent.
    pub fn limit_draft_changed(&mut self, text: &str, cx: &mut Context<'_, Self>) {
        if self.settings.limits.draft_changed(text) {
            cx.notify();
        }
    }

    /// Saves the limit editor's text: a value that passes is stored in the
    /// daemon, which applies it (at once, or for the session caps at its next
    /// start); one that does not keeps the field open with the reason.
    pub fn submit_limit(&mut self, text: &str, cx: &mut Context<'_, Self>) {
        if let Some((id, setting)) = self.settings.limits.submit(text) {
            self.send_command(Command::SetLimit { id, setting }, cx);
        }
        cx.notify();
    }

    /// Forgets the stored value of one limit: `config.toml`'s, else the
    /// default, applies again.
    pub fn reset_limit(&mut self, key: LimitKey, cx: &mut Context<'_, Self>) {
        if let Some((id, setting)) = self.settings.limits.reset(key) {
            self.send_command(Command::SetLimit { id, setting }, cx);
            cx.notify();
        }
    }

    // -- the daemon's files ---------------------------------------------------

    /// Looks, off the UI thread, for the daemon's `config.toml`.
    fn check_config_file(&mut self, cx: &mut Context<'_, Self>) {
        let Some(path) = self.settings.paths.as_ref().map(|p| p.config.clone()) else {
            return;
        };
        cx.spawn(async move |this, cx| {
            let exists = cx
                .background_executor()
                .spawn(async move { path.is_file() })
                .await;
            this.update(cx, |state, cx| {
                state.settings.config_exists = Some(exists);
                cx.notify();
            })
            .ok();
        })
        .detach();
    }

    /// Opens `config.toml` in the OS's editor, or, when it does not exist,
    /// shows the data root where it would go.
    pub fn open_config_file(&mut self, cx: &mut Context<'_, Self>) {
        let Some(paths) = self.settings.paths.clone() else {
            return;
        };
        if self.settings.config_exists == Some(true) {
            cx.open_with_system(&paths.config);
        } else {
            cx.reveal_path(&paths.home);
        }
    }

    // -- endpoint profiles ----------------------------------------------------

    /// Lists the profiles.
    pub fn list_endpoints(&mut self, cx: &mut Context<'_, Self>) {
        self.send_command(Command::ListEndpoints, cx);
    }

    /// Tallies which sessions use which profile (a scan of the sessions, on
    /// the page's request only).
    pub(super) fn recount_endpoint_use(&mut self) {
        let usage = usage_of(self.model.sessions());
        self.settings.endpoints.set_usage(usage);
    }

    /// Asks for the routes of the live sessions that use a profile.
    pub fn load_routes(&mut self, cx: &mut Context<'_, Self>) {
        self.recount_endpoint_use();
        let sessions = self.settings.endpoints.route_sample();
        let generation = self
            .settings
            .endpoints
            .begin_routes(u32::try_from(sessions.len()).unwrap_or(u32::MAX));
        if sessions.is_empty() {
            self.settings.endpoints.finish_routes(generation, &[]);
        } else {
            self.send_command(
                Command::LoadRoutes {
                    generation,
                    sessions,
                },
                cx,
            );
        }
        cx.notify();
    }

    /// Opens the form for a new profile.
    pub fn add_endpoint(&mut self, cx: &mut Context<'_, Self>) {
        let taken = self.settings.endpoints.names_except(None);
        self.settings.endpoints.stage_form(EndpointForm::new(taken));
        self.overlay = Some(OverlayRequest::EndpointForm);
        cx.notify();
    }

    /// Opens the form for a stored profile.
    pub fn edit_endpoint(&mut self, id: EndpointId, cx: &mut Context<'_, Self>) {
        let Some(info) = self.settings.endpoints.get(id).cloned() else {
            return;
        };
        let taken = self.settings.endpoints.names_except(Some(id));
        self.settings
            .endpoints
            .stage_form(EndpointForm::edit(&info, taken));
        self.overlay = Some(OverlayRequest::EndpointForm);
        cx.notify();
    }

    /// Sends `profile` to be stored; with `then_test`, the saved profile is
    /// tested as soon as it lands. Returns the operation's number for the
    /// dialog that waits for it, or `None` while another save or removal is
    /// in flight.
    pub fn save_endpoint(
        &mut self,
        profile: EndpointProfile,
        then_test: bool,
        cx: &mut Context<'_, Self>,
    ) -> Option<u64> {
        let id = self
            .settings
            .endpoints
            .begin_op(EndpointOpKind::Save { then_test }, profile.name.clone())?;
        self.send_command(
            Command::SaveEndpoint {
                id,
                profile: Box::new(profile),
            },
            cx,
        );
        cx.notify();
        Some(id)
    }

    /// Asks to remove a stored profile: stages it and opens the confirmation.
    /// A staged account proxy disconnect gives way, so the two never mix.
    pub fn request_remove_endpoint(&mut self, id: EndpointId, cx: &mut Context<'_, Self>) {
        self.settings.endpoints.proxy_mut().unstage_disconnect();
        self.settings.endpoints.stage_removal(id);
        self.overlay = Some(OverlayRequest::RemoveEndpoint);
        cx.notify();
    }

    /// Removes a stored profile (after the confirmation).
    pub fn remove_endpoint(&mut self, endpoint: EndpointId, cx: &mut Context<'_, Self>) {
        let Some(name) = self
            .settings
            .endpoints
            .get(endpoint)
            .map(|e| e.profile.name.clone())
        else {
            return;
        };
        let Some(id) = self
            .settings
            .endpoints
            .begin_op(EndpointOpKind::Remove, name)
        else {
            return;
        };
        self.send_command(Command::RemoveEndpoint { id, endpoint }, cx);
        cx.notify();
    }

    // -- the account proxy card --

    /// Takes what the card holds: the address and the key reference. Returns
    /// whether the key text looked like the key itself and was dropped, so
    /// the view clears its input.
    pub fn account_proxy_form_changed(&mut self, url: &str, key: &str) -> bool {
        let form = self.settings.endpoints.proxy_mut().form_mut();
        form.set_url(url);
        form.set_key(key);
        form.drop_pasted_key()
    }

    /// Checks the typed proxy and saves it when it works. Nothing is sent
    /// when the form is not valid (its errors show) or an operation is out.
    pub fn connect_account_proxy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some((id, url, key)) = self.settings.endpoints.proxy_mut().begin_connect() {
            self.send_command(Command::SetAccountProxy { id, url, key }, cx);
        }
        cx.notify();
    }

    /// Checks the saved proxy again and refreshes its models.
    pub fn refresh_account_proxy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.endpoints.proxy_mut().begin_refresh() {
            self.send_command(Command::TestAccountProxy { id }, cx);
            cx.notify();
        }
    }

    /// Asks to disconnect the proxy: stages it and opens the confirmation
    /// (which the removal dialog serves).
    pub fn request_disconnect_account_proxy(&mut self, cx: &mut Context<'_, Self>) {
        self.settings.endpoints.unstage_removal();
        self.settings.endpoints.proxy_mut().stage_disconnect();
        self.overlay = Some(OverlayRequest::RemoveEndpoint);
        cx.notify();
    }

    /// Disconnects the proxy (after the confirmation).
    pub fn disconnect_account_proxy(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(id) = self.settings.endpoints.proxy_mut().begin_disconnect() {
            self.send_command(Command::RemoveAccountProxy { id }, cx);
        }
        cx.notify();
    }

    /// Tests a profile.
    pub fn test_endpoint(&mut self, endpoint: EndpointId, cx: &mut Context<'_, Self>) {
        if self.settings.endpoints.begin_test(endpoint) {
            self.send_command(Command::TestEndpoint(endpoint), cx);
            cx.notify();
        }
    }

    /// Whether the last test of `endpoint` is still out.
    #[must_use]
    pub fn endpoint_test_running(&self, endpoint: EndpointId) -> bool {
        matches!(
            self.settings.endpoints.test(endpoint),
            Some(TestState::Running)
        )
    }
}
