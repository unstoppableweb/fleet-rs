//! The Settings page's own state: which section shows, the app's preferences
//! and what overrides them, and where the daemon's files are. The endpoints
//! section's data is [`EndpointsModel`]. Pure Rust: no GPUI.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use fleet_core::model::OnRestart;
use fleet_core::setting_sources::{SettingSource, SettingSources};
use fleet_protocol::{ClaudeSettingSources, OnRestartInfo, SettingSourcesOrigin, UsageResumeInfo};

use super::canopy::CanopyModel;
use super::endpoints::EndpointsModel;
use super::limits::LimitsModel;
use crate::prefs::{Effective, Locks, Prefs, SideWorktrees, ThemePref};
use crate::theme::ThemeMode;

/// The sections of the Settings page, in tab order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Section {
    /// The app's own preferences.
    #[default]
    General,
    /// The running fleetd and its files.
    Daemon,
    /// Endpoint profiles and the account proxy.
    Endpoints,
    /// The Canopy cloud account fleetd signs in to.
    Canopy,
    /// What the daemon can run.
    Harnesses,
    /// The daemon's agent limits.
    Limits,
    /// The daemon's managed MCP servers (only with `mcp_servers.catalog`).
    McpServers,
    /// A way into the plugin catalog.
    Plugins,
}

impl Section {
    /// Every section, in tab order.
    pub const ALL: [Self; 8] = [
        Self::General,
        Self::Daemon,
        Self::Endpoints,
        Self::Canopy,
        Self::Harnesses,
        Self::Limits,
        Self::McpServers,
        Self::Plugins,
    ];

    /// The sections a daemon shows: MCP servers only when it serves the
    /// catalog (`mcp`).
    pub fn shown(mcp: bool) -> impl Iterator<Item = Self> {
        Self::ALL
            .into_iter()
            .filter(move |s| mcp || *s != Self::McpServers)
    }

    /// The tab's label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Daemon => "Daemon",
            Self::Endpoints => "Account proxy",
            Self::Canopy => "Canopy",
            Self::Harnesses => "Harnesses",
            Self::Limits => "Limits",
            Self::McpServers => "MCP servers",
            Self::Plugins => "Plugins",
        }
    }

    /// The shown section after (`1`) or before (`-1`) this one, wrapping
    /// (`mcp` as for [`shown`](Self::shown)).
    #[must_use]
    pub fn step(self, delta: isize, mcp: bool) -> Self {
        let shown: Vec<Self> = Self::shown(mcp).collect();
        let at = shown.iter().position(|s| *s == self).unwrap_or(0);
        let len = shown.len().cast_signed();
        let next = (at.cast_signed() + delta).rem_euclid(len);
        shown[next.cast_unsigned()]
    }
}

/// Where the daemon's files are on this machine (the app's own view of the
/// data root; the daemon does not report them).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonPaths {
    /// The data root.
    pub home: PathBuf,
    /// The socket fleetd listens on.
    pub socket: PathBuf,
    /// The daemon's configuration file (it may not exist: every key has a
    /// default).
    pub config: PathBuf,
}

impl DaemonPaths {
    /// The layout under data root `home`.
    #[must_use]
    pub fn under(home: &Path) -> Self {
        Self {
            home: home.to_owned(),
            socket: home.join("run").join("fleetd.sock"),
            config: home.join("config.toml"),
        }
    }
}

/// The preferences, what overrides them, and where they are kept.
#[derive(Debug, Clone)]
pub struct PrefsState {
    prefs: Prefs,
    locks: Locks,
    flag_theme: ThemeMode,
    path: Option<PathBuf>,
    save_error: Option<String>,
}

impl PrefsState {
    /// Preferences read from `path` (`None`: kept in memory only, as in the
    /// demo and the headless harness) under `locks`.
    #[must_use]
    pub fn new(prefs: Prefs, locks: Locks, flag_theme: ThemeMode, path: Option<PathBuf>) -> Self {
        Self {
            prefs,
            locks,
            flag_theme,
            path,
            save_error: None,
        }
    }

    /// What is in force: the preferences under every lock.
    #[must_use]
    pub fn effective(&self) -> Effective {
        Effective::resolve(&self.prefs, self.locks, self.flag_theme)
    }

    /// What overrides the preferences.
    #[must_use]
    pub const fn locks(&self) -> Locks {
        self.locks
    }

    /// Where they are kept.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Why the last save failed.
    #[must_use]
    pub fn save_error(&self) -> Option<&str> {
        self.save_error.as_deref()
    }

    /// Records how a save ended.
    pub fn saved(&mut self, result: Result<(), String>) {
        self.save_error = result.err();
    }

    /// The preferences to write.
    #[must_use]
    pub const fn prefs(&self) -> &Prefs {
        &self.prefs
    }

    /// Records a successful Open in choice without changing other preferences.
    pub(crate) fn set_open_app(&mut self, id: String) {
        self.prefs.last_open_app = Some(id);
    }

    /// Records the collapsed worktree groups. Whether they changed.
    pub(crate) fn set_collapsed_groups(
        &mut self,
        groups: Vec<fleet_core::WorktreeGroupId>,
    ) -> bool {
        if self.prefs.collapsed_groups == groups {
            return false;
        }
        self.prefs.collapsed_groups = groups;
        true
    }

    /// Records geometry without changing any Settings choices.
    pub(crate) fn set_window(&mut self, window: crate::window_state::SavedWindow) -> bool {
        if self.prefs.window.as_ref() == Some(&window) {
            return false;
        }
        self.prefs.window = Some(window);
        true
    }

    /// Chooses the palette. Returns whether it changed what is in force.
    pub fn set_theme(&mut self, mode: ThemeMode) -> bool {
        let before = self.effective();
        self.prefs.theme = Some(ThemePref::from(mode));
        before != self.effective()
    }

    /// Chooses reduced motion.
    pub fn set_reduce_motion(&mut self, on: bool) -> bool {
        let before = self.effective();
        self.prefs.reduce_motion = Some(on);
        before != self.effective()
    }

    /// Chooses whether the scripted harness is offered.
    pub fn set_dev_harnesses(&mut self, on: bool) -> bool {
        let before = self.effective();
        self.prefs.dev_harnesses = Some(on);
        before != self.effective()
    }

    /// Chooses how side worktrees are listed. Returns whether it changed
    /// what is in force.
    pub fn set_side_worktrees(&mut self, mode: SideWorktrees) -> bool {
        let before = self.effective();
        self.prefs.side_worktrees = Some(mode);
        self.prefs.group_side_worktrees = None;
        before != self.effective()
    }
}

/// What the app knows of Claude's setting sources (Settings > Harnesses).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SourcesState {
    /// Not answered yet.
    #[default]
    Loading,
    /// The daemon predates the choice (no `claude.setting_sources`
    /// feature): its sources are `config.toml`'s, fixed while it runs.
    Unsupported,
    /// What the daemon said.
    Known(ClaudeSettingSources),
    /// Reading them failed, in the failure's words.
    Failed(String),
}

/// Claude's setting sources as the Harnesses section shows and changes them.
/// One change at a time: a toggle while one is out is ignored, so what is
/// sent is always built on what the daemon last answered.
#[derive(Debug, Default)]
pub struct SettingSourcesModel {
    state: SourcesState,
    /// The number of the change in flight.
    saving: Option<u64>,
    last_op: u64,
    /// Why the last change failed.
    error: Option<String>,
}

impl SettingSourcesModel {
    /// What is known.
    #[must_use]
    pub const fn state(&self) -> &SourcesState {
        &self.state
    }

    /// Records the daemon's answer to a read: `Ok(None)` when it cannot
    /// store a choice.
    pub fn loaded(&mut self, result: Result<Option<ClaudeSettingSources>, String>) {
        self.state = match result {
            Ok(Some(info)) => SourcesState::Known(info),
            Ok(None) => SourcesState::Unsupported,
            Err(reason) => SourcesState::Failed(reason),
        };
    }

    /// What is in force, once known.
    #[must_use]
    pub const fn known(&self) -> Option<&ClaudeSettingSources> {
        match &self.state {
            SourcesState::Known(info) => Some(info),
            _ => None,
        }
    }

    /// Whether `source` is loaded by Claude sessions started now.
    #[must_use]
    pub fn is_on(&self, source: SettingSource) -> bool {
        self.known()
            .is_some_and(|info| info.sources.contains(source))
    }

    /// Whether a change is out.
    #[must_use]
    pub const fn is_saving(&self) -> bool {
        self.saving.is_some()
    }

    /// Why the last change failed.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Whether there is a stored choice to forget.
    #[must_use]
    pub fn can_reset(&self) -> bool {
        self.known()
            .is_some_and(|info| info.origin == SettingSourcesOrigin::Stored)
    }

    /// Starts switching `source` `on` or off, on top of what is in force.
    /// Returns the change's number and what to store, or `None` when there
    /// is nothing to send (not known yet, a change is out, no change).
    pub fn set(&mut self, source: SettingSource, on: bool) -> Option<(u64, SettingSources)> {
        let current = self.known()?.sources;
        if self.saving.is_some() || current.contains(source) == on {
            return None;
        }
        let op = self.begin();
        Some((op, current.with(source, on)))
    }

    /// Starts forgetting the stored choice. `None` when there is none, or a
    /// change is out.
    pub fn reset(&mut self) -> Option<u64> {
        if self.saving.is_some() || !self.can_reset() {
            return None;
        }
        Some(self.begin())
    }

    fn begin(&mut self) -> u64 {
        self.last_op += 1;
        self.saving = Some(self.last_op);
        self.error = None;
        self.last_op
    }

    /// Records how change `op` ended; an answer to any other is stale.
    pub fn finish(&mut self, op: u64, result: Result<ClaudeSettingSources, String>) {
        if self.saving != Some(op) {
            return;
        }
        self.saving = None;
        match result {
            Ok(info) => self.state = SourcesState::Known(info),
            Err(reason) => self.error = Some(reason),
        }
    }
}

/// What the daemon does at its next start with the sessions a shutdown
/// interrupted (`get_on_restart`). Unknown until the daemon answers, and
/// stays unknown for a daemon without the `sessions.interrupted` feature:
/// then neither the Settings choice nor the sidebar's row shows. One change
/// at a time.
#[derive(Debug, Default)]
pub struct OnRestartModel {
    info: Option<OnRestartInfo>,
    saving: bool,
    error: Option<String>,
}

impl OnRestartModel {
    /// Records the daemon's answer to a read: `Ok(None)` when it has no such
    /// setting. A failed read keeps what was known.
    pub fn loaded(&mut self, result: Result<Option<OnRestartInfo>, String>) {
        match result {
            Ok(info) => self.info = info,
            Err(reason) => self.error = Some(reason),
        }
    }

    /// The choice in force, once known.
    #[must_use]
    pub fn current(&self) -> Option<OnRestart> {
        self.info.map(|info| info.on_restart)
    }

    /// Whether interrupted sessions wait for the person (the sidebar's row
    /// shows).
    #[must_use]
    pub fn is_manual(&self) -> bool {
        self.current() == Some(OnRestart::Manual)
    }

    /// Whether a change is out.
    #[must_use]
    pub const fn is_saving(&self) -> bool {
        self.saving
    }

    /// Why the last read or change failed.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Starts choosing `choice`. False when there is nothing to send (not
    /// known, a change is out, already in force).
    pub fn begin(&mut self, choice: OnRestart) -> bool {
        if self.saving || self.current().is_none_or(|now| now == choice) {
            return false;
        }
        self.saving = true;
        self.error = None;
        true
    }

    /// Records how the change ended.
    pub fn finish(&mut self, result: Result<OnRestartInfo, String>) {
        self.saving = false;
        match result {
            Ok(info) => self.info = Some(info),
            Err(reason) => self.error = Some(reason),
        }
    }
}

/// Whether a turn that fails on a usage limit gets a resume scheduled, as
/// the daemon last said (`None` from one without the setting: the choice
/// does not show). One change at a time.
#[derive(Debug, Default)]
pub struct UsageResumeModel {
    info: Option<UsageResumeInfo>,
    saving: bool,
    error: Option<String>,
}

impl UsageResumeModel {
    /// Records the daemon's answer to a read. A failed read keeps what was
    /// known.
    pub fn loaded(&mut self, result: Result<Option<UsageResumeInfo>, String>) {
        match result {
            Ok(info) => self.info = info,
            Err(reason) => self.error = Some(reason),
        }
    }

    /// Whether it is on, once known.
    #[must_use]
    pub fn current(&self) -> Option<bool> {
        self.info.map(|info| info.enabled)
    }

    /// Whether a change is out.
    #[must_use]
    pub const fn is_saving(&self) -> bool {
        self.saving
    }

    /// Why the last read or change failed.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Starts turning it `enabled`. False when there is nothing to send.
    pub fn begin(&mut self, enabled: bool) -> bool {
        if self.saving || self.current().is_none_or(|now| now == enabled) {
            return false;
        }
        self.saving = true;
        self.error = None;
        true
    }

    /// Records how the change ended.
    pub fn finish(&mut self, result: Result<UsageResumeInfo, String>) {
        self.saving = false;
        match result {
            Ok(info) => self.info = Some(info),
            Err(reason) => self.error = Some(reason),
        }
    }
}

/// Everything the Settings page holds.
#[derive(Debug)]
pub struct SettingsModel {
    /// The section showing.
    pub section: Section,
    /// The app's preferences.
    pub prefs: PrefsState,
    /// Where the daemon's files are, when the app knows (a live daemon).
    pub paths: Option<DaemonPaths>,
    /// Whether the daemon's `config.toml` exists, once looked for.
    pub config_exists: Option<bool>,
    /// The endpoints section.
    pub endpoints: EndpointsModel,
    /// Harnesses whose details are open, by label.
    open_harnesses: HashSet<String>,
    /// Claude's setting sources.
    pub setting_sources: SettingSourcesModel,
    /// The agent limits.
    pub limits: LimitsModel,
    /// The Canopy account.
    pub canopy: CanopyModel,
    /// What the daemon does with interrupted sessions at its next start.
    pub on_restart: OnRestartModel,
    /// Whether a usage-limit failure schedules a resume.
    pub usage_resume: UsageResumeModel,
}

impl SettingsModel {
    /// A model over `prefs`, for a daemon whose files are at `paths`.
    #[must_use]
    pub fn new(prefs: PrefsState, paths: Option<DaemonPaths>) -> Self {
        Self {
            section: Section::default(),
            prefs,
            paths,
            config_exists: None,
            endpoints: EndpointsModel::default(),
            open_harnesses: HashSet::new(),
            setting_sources: SettingSourcesModel::default(),
            limits: LimitsModel::default(),
            canopy: CanopyModel::default(),
            on_restart: OnRestartModel::default(),
            usage_resume: UsageResumeModel::default(),
        }
    }

    /// Whether the harness called `label` shows its details.
    #[must_use]
    pub fn is_harness_open(&self, label: &str) -> bool {
        self.open_harnesses.contains(label)
    }

    /// Opens or closes a harness's details.
    pub fn toggle_harness(&mut self, label: &str) {
        if !self.open_harnesses.remove(label) {
            self.open_harnesses.insert(label.to_owned());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sections_step_through_the_tabs_and_wrap() {
        assert_eq!(Section::General.step(1, false), Section::Daemon);
        assert_eq!(Section::Plugins.step(1, false), Section::General);
        assert_eq!(Section::General.step(-1, false), Section::Plugins);
        assert_eq!(Section::Endpoints.step(-1, false), Section::Daemon);
        assert_eq!(Section::Harnesses.step(1, false), Section::Limits);
        assert_eq!(
            Section::Limits.step(1, false),
            Section::Plugins,
            "hidden: skipped"
        );
        assert_eq!(Section::Limits.step(1, true), Section::McpServers);
        assert!(!Section::shown(false).any(|s| s == Section::McpServers));
        let labels: Vec<&str> = Section::shown(true).map(Section::label).collect();
        assert_eq!(
            labels,
            [
                "General",
                "Daemon",
                "Account proxy",
                "Canopy",
                "Harnesses",
                "Limits",
                "MCP servers",
                "Plugins"
            ]
        );
    }

    #[test]
    fn a_choice_is_remembered_and_a_lock_says_what_is_really_in_force() {
        let free = Locks::default();
        let mut state = PrefsState::new(Prefs::default(), free, ThemeMode::Dark, None);
        assert_eq!(state.effective().theme, ThemeMode::Dark);
        assert!(state.set_theme(ThemeMode::Light), "it changed what shows");
        assert_eq!(state.effective().theme, ThemeMode::Light);
        assert_eq!(state.prefs().theme, Some(ThemePref::Light));
        assert!(state.set_reduce_motion(true) && state.effective().reduce_motion);

        // `--theme` wins: the choice is kept for next time but changes nothing now.
        let locked = Locks {
            theme: true,
            reduce_motion: Some(false),
            dev_harnesses: true,
        };
        let mut state = PrefsState::new(Prefs::default(), locked, ThemeMode::System, None);
        assert!(!state.set_theme(ThemeMode::Light));
        assert_eq!(state.effective().theme, ThemeMode::System);
        assert_eq!(state.prefs().theme, Some(ThemePref::Light), "still saved");
        assert!(!state.set_reduce_motion(true));
        assert!(!state.effective().reduce_motion);
        assert!(!state.set_dev_harnesses(false));
        assert!(
            state.effective().dev_harnesses,
            "a flag cannot be switched off here"
        );
    }

    #[test]
    fn the_daemons_files_are_under_the_data_root() {
        let paths = DaemonPaths::under(Path::new("/data/fleet"));
        assert_eq!(paths.socket, Path::new("/data/fleet/run/fleetd.sock"));
        assert_eq!(paths.config, Path::new("/data/fleet/config.toml"));
    }

    #[test]
    fn the_interrupted_row_shows_only_in_manual_mode_and_one_change_is_out_at_a_time() {
        let info = |on_restart| OnRestartInfo {
            on_restart,
            stored: true,
        };
        let mut model = OnRestartModel::default();
        assert!(!model.is_manual(), "unknown: no row");
        assert!(!model.begin(OnRestart::Manual), "nothing to build on");
        model.loaded(Ok(None));
        assert_eq!(model.current(), None, "an older daemon has no choice");
        model.loaded(Ok(Some(info(OnRestart::AutoResume))));
        assert!(!model.is_manual(), "auto resume: no row");
        assert!(!model.begin(OnRestart::AutoResume), "already in force");
        assert!(model.begin(OnRestart::Manual));
        assert!(model.is_saving());
        assert!(!model.begin(OnRestart::Manual), "one change at a time");
        model.finish(Err("refused".to_owned()));
        assert_eq!(model.error(), Some("refused"));
        assert!(!model.is_manual());
        assert!(model.begin(OnRestart::Manual));
        assert_eq!(model.error(), None);
        model.finish(Ok(info(OnRestart::Manual)));
        assert!(model.is_manual());
        // A failed read keeps what was known.
        model.loaded(Err("gone".to_owned()));
        assert!(model.is_manual());
    }

    fn info(sources: &str, origin: SettingSourcesOrigin) -> ClaudeSettingSources {
        ClaudeSettingSources {
            sources: sources.parse().unwrap(),
            origin,
            config: Some(SettingSources::NONE.with(SettingSource::User, true)),
        }
    }

    #[test]
    fn a_source_toggle_builds_on_what_is_in_force_one_change_at_a_time() {
        let mut model = SettingSourcesModel::default();
        assert_eq!(
            model.set(SettingSource::Project, true),
            None,
            "not known yet"
        );
        model.loaded(Ok(Some(info("user", SettingSourcesOrigin::Config))));
        assert!(model.is_on(SettingSource::User) && !model.is_on(SettingSource::Project));
        assert!(!model.can_reset(), "nothing stored to forget");
        assert_eq!(model.set(SettingSource::User, true), None, "already on");

        let (op, sent) = model.set(SettingSource::Project, true).unwrap();
        assert_eq!(sent, "user,project".parse().unwrap());
        assert!(model.is_saving());
        assert_eq!(model.set(SettingSource::Local, true), None, "one at a time");
        assert_eq!(model.reset(), None);
        // A stale answer changes nothing; the real one lands.
        model.finish(op + 7, Ok(info("local", SettingSourcesOrigin::Stored)));
        assert!(model.is_saving());
        model.finish(op, Ok(info("user,project", SettingSourcesOrigin::Stored)));
        assert!(!model.is_saving() && model.is_on(SettingSource::Project));
        assert!(model.can_reset());

        // A refused change keeps what was in force and says why.
        let (op, _) = model.set(SettingSource::User, false).unwrap();
        model.finish(op, Err("the store is read-only".into()));
        assert_eq!(model.error(), Some("the store is read-only"));
        assert!(model.is_on(SettingSource::User));

        // Reset goes back to what the daemon says config.toml has.
        let op = model.reset().unwrap();
        assert_eq!(model.error(), None, "a new change clears the old failure");
        model.finish(op, Ok(info("user", SettingSourcesOrigin::Config)));
        assert!(!model.can_reset() && !model.is_on(SettingSource::Project));
    }

    #[test]
    fn an_older_daemon_or_a_failed_read_offers_no_toggle() {
        let mut model = SettingSourcesModel::default();
        model.loaded(Ok(None));
        assert_eq!(model.state(), &SourcesState::Unsupported);
        assert_eq!(model.set(SettingSource::Project, true), None);
        model.loaded(Err("not connected".into()));
        assert_eq!(model.state(), &SourcesState::Failed("not connected".into()));
        assert_eq!(model.set(SettingSource::Project, true), None);
        assert_eq!(model.reset(), None);
    }

    #[test]
    fn a_failed_save_is_remembered_until_the_next_one_works() {
        let mut state = PrefsState::new(Prefs::default(), Locks::default(), ThemeMode::Dark, None);
        state.saved(Err("read-only file system".into()));
        assert_eq!(state.save_error(), Some("read-only file system"));
        state.saved(Ok(()));
        assert_eq!(state.save_error(), None);
    }
}
