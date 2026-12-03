//! Settings > MCP servers: the daemon's managed MCP servers, their status,
//! the one operation in flight, the one sign-in waiting for a browser, and the
//! removal being confirmed. Also what the plugins & skills panel needs to
//! toggle them. Pure Rust: no GPUI.
//!
//! Secrets never live here: an entry carries slots (`unset`, a reference, or
//! `stored`), never values, and a value typed in the form leaves it with the
//! save request ([`McpForm::submit`](super::McpForm::submit)).
//!
//! Every answer carries the number of the request it answers; an answer for
//! any other number is stale and changes nothing. An entry older than the one
//! already shown (a lower revision) is stale too.

use std::collections::HashSet;

use fleet_core::Timestamp;
use fleet_core::mcp_servers::{
    McpAuth, McpAuthState, McpServerEntry, McpServerName, McpServerStatus, McpServerUsage,
    McpSignInResult, McpSignInStarted, McpSignOutResult,
};
use fleet_core::plugins::{PluginEntry, PluginSelection};

use super::McpSave;

/// What the connected daemon serves of managed MCP servers (manifest
/// features `mcp_servers.catalog`, `.selection`, `.oauth`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct McpFeatures {
    /// The catalog: list, add, edit, remove, secrets. Without it the
    /// Settings section is hidden.
    pub catalog: bool,
    /// Selections carry managed servers. Without it (or the catalog) the
    /// panel's "MCP servers" section is hidden.
    pub selection: bool,
    /// Fleet-owned OAuth sign-in. Without it there is no **Sign in**.
    pub oauth: bool,
}

impl McpFeatures {
    /// Whether the plugins & skills panel can toggle managed servers.
    #[must_use]
    pub const fn toggles(self) -> bool {
        self.catalog && self.selection
    }
}

/// The status badge of one managed server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpBadge {
    /// Every value is set (and, for OAuth, signed in).
    Ready,
    /// A slot has no value yet.
    NeedsValue,
    /// OAuth without a usable grant.
    NeedsSignIn,
    /// A sign-in is waiting for the browser.
    SigningIn,
    /// Signed in, but refreshing the token keeps failing (still served).
    RefreshFailing,
    /// A sign-in state this app does not know (a newer fleetd): shown as
    /// is, neutral, since nothing says what it needs.
    Unknown,
}

impl McpBadge {
    /// The badge's words.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ready => "Ready",
            Self::NeedsValue => "Needs value",
            Self::NeedsSignIn => "Needs sign-in",
            Self::SigningIn => "Signing in",
            Self::RefreshFailing => "Refresh failing",
            Self::Unknown => "Unknown state",
        }
    }

    /// Whether the person has something to do (a warning tone).
    #[must_use]
    pub const fn needs_you(self) -> bool {
        matches!(
            self,
            Self::NeedsValue | Self::NeedsSignIn | Self::RefreshFailing
        )
    }
}

/// The badge of `entry`. `signing_in` is this app's own sign-in waiting for
/// it (the daemon's `signing_in` state may arrive later).
#[must_use]
pub fn badge(entry: &McpServerEntry, signing_in: bool) -> McpBadge {
    if signing_in {
        return McpBadge::SigningIn;
    }
    match (&entry.auth_state, &entry.status) {
        (McpAuthState::SigningIn, _) => McpBadge::SigningIn,
        (McpAuthState::RefreshFailing { .. }, _) => McpBadge::RefreshFailing,
        (McpAuthState::Unknown, _) => McpBadge::Unknown,
        (_, McpServerStatus::NeedsSignIn) => McpBadge::NeedsSignIn,
        (_, McpServerStatus::NeedsValue { .. }) => McpBadge::NeedsValue,
        (_, McpServerStatus::Ready) => McpBadge::Ready,
    }
}

/// Whether `entry` authenticates with fleet-owned OAuth.
#[must_use]
pub const fn is_oauth(entry: &McpServerEntry) -> bool {
    matches!(entry.config.auth, McpAuth::OAuth { .. })
}

/// One MCP server a plugin declares (listed read-only, "From plugins").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PluginServer<'a> {
    /// The plugin that declares it.
    pub plugin: &'a str,
    /// The server's name inside the plugin.
    pub name: &'a str,
    /// `stdio`, `http` or `sse`, as the plugin says.
    pub transport: &'a str,
}

/// Every MCP server the plugin catalog declares, by plugin then server.
#[must_use]
pub fn plugin_servers(catalog: &[PluginEntry]) -> Vec<PluginServer<'_>> {
    catalog
        .iter()
        .flat_map(|plugin| {
            plugin
                .inventory
                .mcp_servers
                .iter()
                .map(move |server| PluginServer {
                    plugin: &plugin.name,
                    name: &server.name,
                    transport: &server.transport,
                })
        })
        .collect()
}

/// One managed server as the panel's "MCP servers" section shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpToggle<'a> {
    /// The catalog entry.
    pub entry: &'a McpServerEntry,
    /// Whether the selection enables it.
    pub on: bool,
    /// Its status.
    pub badge: McpBadge,
}

/// The catalog's servers with their state in `selection`, in catalog order.
#[must_use]
pub fn toggles<'a>(
    catalog: &'a [McpServerEntry],
    selection: &PluginSelection,
) -> Vec<McpToggle<'a>> {
    catalog
        .iter()
        .map(|entry| McpToggle {
            entry,
            on: selection
                .mcp_servers
                .iter()
                .any(|n| n.as_str() == entry.config.name.as_str()),
            badge: badge(entry, false),
        })
        .collect()
}

/// What an operation does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpOpKind {
    /// Add a server.
    Add,
    /// Save an edited server (and the values typed with it).
    Save,
    /// Remove a server.
    Remove,
    /// Sign out of a server.
    SignOut,
}

impl McpOpKind {
    /// The progress words, before the server name.
    #[must_use]
    pub const fn progress(self) -> &'static str {
        match self {
            Self::Add => "Adding",
            Self::Save => "Saving",
            Self::Remove => "Removing",
            Self::SignOut => "Signing out of",
        }
    }

    /// The failure's lead, before the server name.
    #[must_use]
    pub const fn failure(self) -> &'static str {
        match self {
            Self::Add => "Could not add",
            Self::Save => "Could not save",
            Self::Remove => "Could not remove",
            Self::SignOut => "Could not sign out of",
        }
    }
}

/// The operation in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpOp {
    /// Its number.
    pub id: u64,
    /// What it does.
    pub kind: McpOpKind,
    /// The server it concerns.
    pub server: McpServerName,
}

/// What the daemon did for an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpDone {
    /// The server as now stored (an add or a save, with its values).
    Saved(Box<McpServerEntry>),
    /// The config was stored but a value after it was not: the server as
    /// stored, and why (naming the value to enter again).
    PartlySaved(Box<McpServerEntry>, String),
    /// The server is gone.
    Removed(McpServerName),
    /// Signed out; whether the provider accepted the revocation.
    SignedOut(Box<McpSignOutResult>),
}

/// How the last operation ended (shown until dismissed or the next one).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpFinished {
    /// The operation.
    pub op: McpOp,
    /// `Ok` with a short outcome sentence, or the daemon's reason.
    pub outcome: Result<String, String>,
    /// A save that failed after its config was stored: the server as stored,
    /// for the open form to save onto.
    pub stored: Option<Box<McpServerEntry>>,
}

/// Where this app's sign-in stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInPhase {
    /// `start_mcp_sign_in` is out.
    Starting,
    /// The authorize page was handed to the browser; waiting for its answer.
    Waiting(Box<McpSignInStarted>),
}

/// The one sign-in this app runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignIn {
    /// Its number.
    pub id: u64,
    /// The server.
    pub server: McpServerName,
    /// Where it stands.
    pub phase: SignInPhase,
}

/// An answer about a sign-in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInUpdate {
    /// The daemon made an attempt: open its page and wait.
    Started(Box<McpSignInStarted>),
    /// The attempt ended.
    Finished(McpSignInResult),
    /// Starting or waiting failed, in the failure's words.
    Failed(String),
}

/// The words for a sign-in that ended other than signed in, `None` for a
/// sign-in (shown by the badge) or a cancel the user made.
#[must_use]
pub fn sign_in_failure(result: &McpSignInResult) -> Option<String> {
    Some(match result {
        McpSignInResult::SignedIn { .. } | McpSignInResult::Cancelled => return None,
        McpSignInResult::Denied => "Access was denied in the browser.".to_owned(),
        McpSignInResult::StateMismatch => {
            "The browser's answer did not match this sign-in. Sign in again.".to_owned()
        }
        McpSignInResult::Expired => {
            "The sign-in took longer than 10 minutes. Sign in again.".to_owned()
        }
        McpSignInResult::Replaced => "Another sign-in to this server replaced this one.".to_owned(),
        McpSignInResult::ServerChanged => {
            "The server's settings changed during the sign-in. Sign in again.".to_owned()
        }
        McpSignInResult::DiscoveryFailed { reason } => {
            format!("The server's sign-in details could not be read: {reason}.")
        }
        McpSignInResult::RegistrationFailed { reason } => {
            format!("fleet could not register with the server: {reason}.")
        }
        McpSignInResult::ExchangeFailed {
            status: Some(status),
        } => {
            format!("The server refused the sign-in code (HTTP {status}). Sign in again.")
        }
        McpSignInResult::ExchangeFailed { status: None } => {
            "The server could not be reached to finish the sign-in. Sign in again.".to_owned()
        }
        McpSignInResult::Storage => {
            "fleetd could not store the sign-in. Check the disk and sign in again.".to_owned()
        }
    })
}

/// The removal being confirmed: the server, then where it is used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Removal {
    /// The server.
    pub server: McpServerName,
    /// Where it is enabled: `None` until the daemon answers.
    pub usage: Option<Result<McpServerUsage, String>>,
}

/// The managed servers and the page's work on them. Lives in `AppState`.
#[derive(Debug, Default)]
pub struct McpServersModel {
    /// The catalog as last listed (`None` until the first answer), or why
    /// listing failed.
    list: Option<Result<Vec<McpServerEntry>, String>>,
    /// Servers whose details are open.
    open: HashSet<McpServerName>,
    op: Option<McpOp>,
    finished: Option<McpFinished>,
    sign_in: Option<SignIn>,
    /// Why the last sign-in did not end signed in (dismissable).
    sign_in_error: Option<(McpServerName, String)>,
    removal: Option<Removal>,
    /// The add or edit form waiting for the overlay to open it.
    staged_form: Option<super::McpForm>,
    last_id: u64,
}

impl McpServersModel {
    fn next_id(&mut self) -> u64 {
        self.last_id += 1;
        self.last_id
    }

    /// The catalog, once listed.
    #[must_use]
    pub fn list(&self) -> Option<&[McpServerEntry]> {
        self.list.as_ref()?.as_ref().ok().map(Vec::as_slice)
    }

    /// Why listing failed.
    #[must_use]
    pub fn list_error(&self) -> Option<&str> {
        self.list.as_ref()?.as_ref().err().map(String::as_str)
    }

    /// Takes a listing. A failure keeps what was shown (the error shows
    /// beside it); entries are kept in name order.
    pub fn set_list(&mut self, result: Result<Vec<McpServerEntry>, String>) {
        match result {
            Ok(mut list) => {
                list.sort_by(|a, b| a.config.name.cmp(&b.config.name));
                self.open
                    .retain(|name| list.iter().any(|e| &e.config.name == name));
                self.list = Some(Ok(list));
            }
            Err(error) if self.list().is_some() => {
                tracing::debug!(%error, "relisting MCP servers failed; keeping the last list");
            }
            Err(error) => self.list = Some(Err(error)),
        }
    }

    /// One server by name.
    #[must_use]
    pub fn get(&self, name: &McpServerName) -> Option<&McpServerEntry> {
        self.list()?.iter().find(|e| &e.config.name == name)
    }

    /// Takes an entry the daemon answered with, in name order. An entry older
    /// than the one shown (a lower revision) is stale and ignored; returns
    /// whether it was taken.
    pub fn upsert(&mut self, entry: McpServerEntry) -> bool {
        let Some(Ok(list)) = &mut self.list else {
            return false;
        };
        match list.binary_search_by(|e| e.config.name.cmp(&entry.config.name)) {
            Ok(ix) if list[ix].revision > entry.revision => false,
            Ok(ix) => {
                list[ix] = entry;
                true
            }
            Err(ix) => {
                list.insert(ix, entry);
                true
            }
        }
    }

    /// Drops a server the daemon removed.
    pub fn remove(&mut self, name: &McpServerName) {
        if let Some(Ok(list)) = &mut self.list {
            list.retain(|e| &e.config.name != name);
        }
        self.open.remove(name);
    }

    /// The catalog's names except `except` (taken names for the form).
    #[must_use]
    pub fn names_except(&self, except: Option<&McpServerName>) -> Vec<McpServerName> {
        self.list()
            .unwrap_or_default()
            .iter()
            .map(|e| &e.config.name)
            .filter(|n| Some(*n) != except)
            .cloned()
            .collect()
    }

    /// Whether a server's details are open.
    #[must_use]
    pub fn is_open(&self, name: &McpServerName) -> bool {
        self.open.contains(name)
    }

    /// Opens or closes a server's details.
    pub fn toggle_open(&mut self, name: &McpServerName) {
        if !self.open.remove(name) {
            self.open.insert(name.clone());
        }
    }

    // -- operations -------------------------------------------------------------

    /// The operation in flight.
    #[must_use]
    pub const fn op(&self) -> Option<&McpOp> {
        self.op.as_ref()
    }

    /// Whether an operation is in flight (the page's actions are disabled).
    #[must_use]
    pub const fn is_busy(&self) -> bool {
        self.op.is_some()
    }

    /// How the last operation ended.
    #[must_use]
    pub const fn finished(&self) -> Option<&McpFinished> {
        self.finished.as_ref()
    }

    /// Starts an operation; `None` while another is in flight.
    pub fn begin_op(&mut self, kind: McpOpKind, server: McpServerName) -> Option<u64> {
        if self.op.is_some() {
            return None;
        }
        let id = self.next_id();
        self.op = Some(McpOp { id, kind, server });
        self.finished = None;
        Some(id)
    }

    /// Takes the answer to operation `id`, applying what it says to the
    /// catalog. An answer for any other number is stale: returns whether it
    /// was taken.
    pub fn finish_op(&mut self, id: u64, result: Result<McpDone, String>) -> bool {
        let Some(op) = self.op.take_if(|op| op.id == id) else {
            return false;
        };
        let mut stored = None;
        let outcome = match result {
            Ok(McpDone::PartlySaved(entry, reason)) => {
                // The list and the open form each keep the stored server.
                self.upsert((*entry).clone());
                stored = Some(entry);
                Err(reason)
            }
            Ok(McpDone::Saved(entry)) => {
                let words = match op.kind {
                    McpOpKind::Add => format!("Added {}", entry.config.name),
                    _ => format!("Saved {}", entry.config.name),
                };
                self.upsert(*entry);
                Ok(words)
            }
            Ok(McpDone::Removed(name)) => {
                self.remove(&name);
                self.removal = None;
                Ok(format!("Removed {name}"))
            }
            Ok(McpDone::SignedOut(result)) => {
                let name = result.entry.config.name.clone();
                self.upsert(result.entry);
                Ok(if result.revoked {
                    format!("Signed out of {name}")
                } else {
                    format!(
                        "Signed out of {name}. The provider did not confirm it revoked the grant."
                    )
                })
            }
            Err(message) => Err(message),
        };
        self.finished = Some(McpFinished {
            op,
            outcome,
            stored,
        });
        true
    }

    /// Dismisses the last outcome.
    pub fn dismiss(&mut self) {
        self.finished = None;
    }

    // -- the form ---------------------------------------------------------------

    /// Stages the add or edit form for the overlay to open.
    pub fn stage_form(&mut self, form: super::McpForm) {
        self.staged_form = Some(form);
    }

    /// The staged form (the overlay takes it once).
    pub fn take_form(&mut self) -> Option<super::McpForm> {
        self.staged_form.take()
    }

    /// The operation a submitted form is (`Add` or `Save`).
    #[must_use]
    pub const fn save_kind(save: &McpSave) -> McpOpKind {
        if save.expected_revision.is_some() {
            McpOpKind::Save
        } else {
            McpOpKind::Add
        }
    }

    // -- sign-in ----------------------------------------------------------------

    /// This app's sign-in.
    #[must_use]
    pub const fn sign_in(&self) -> Option<&SignIn> {
        self.sign_in.as_ref()
    }

    /// Whether this app is signing in to `server`.
    #[must_use]
    pub fn signing_in(&self, server: &McpServerName) -> bool {
        self.sign_in.as_ref().is_some_and(|s| &s.server == server)
    }

    /// Why the last sign-in did not end signed in.
    #[must_use]
    pub fn sign_in_error(&self) -> Option<(&McpServerName, &str)> {
        self.sign_in_error.as_ref().map(|(n, e)| (n, e.as_str()))
    }

    /// Dismisses the sign-in error.
    pub fn dismiss_sign_in_error(&mut self) {
        self.sign_in_error = None;
    }

    /// Starts a sign-in to `server`; `None` while one is running (one at a
    /// time: the daemon cancels an attempt a new one replaces).
    pub fn begin_sign_in(&mut self, server: McpServerName) -> Option<u64> {
        if self.sign_in.is_some() {
            return None;
        }
        let id = self.next_id();
        self.sign_in = Some(SignIn {
            id,
            server,
            phase: SignInPhase::Starting,
        });
        self.sign_in_error = None;
        Some(id)
    }

    /// The attempt to cancel, while waiting for the browser.
    #[must_use]
    pub fn attempt(&self) -> Option<fleet_core::McpSignInId> {
        match &self.sign_in.as_ref()?.phase {
            SignInPhase::Waiting(started) => Some(started.attempt),
            SignInPhase::Starting => None,
        }
    }

    /// Takes an answer about sign-in `id`. Returns the authorize page to open
    /// when the attempt just started, and nothing for a stale answer (another
    /// number, or after the sign-in ended).
    pub fn sign_in_update(&mut self, id: u64, update: SignInUpdate) -> Option<String> {
        let current = self.sign_in.as_mut().filter(|s| s.id == id)?;
        match update {
            SignInUpdate::Started(started) => {
                if !matches!(current.phase, SignInPhase::Starting) {
                    return None;
                }
                let url = started.authorize_url.clone();
                current.phase = SignInPhase::Waiting(started);
                Some(url)
            }
            SignInUpdate::Finished(result) => {
                let server = self.sign_in.take().map(|s| s.server)?;
                if let McpSignInResult::SignedIn { entry } = result {
                    self.upsert(*entry);
                } else if let Some(why) = sign_in_failure(&result) {
                    self.sign_in_error = Some((server, why));
                }
                None
            }
            SignInUpdate::Failed(message) => {
                let server = self.sign_in.take().map(|s| s.server)?;
                self.sign_in_error = Some((server, message));
                None
            }
        }
    }

    /// The waiting attempt's authorize page.
    #[must_use]
    pub fn authorize_url(&self) -> Option<&str> {
        match &self.sign_in.as_ref()?.phase {
            SignInPhase::Waiting(started) => Some(&started.authorize_url),
            SignInPhase::Starting => None,
        }
    }

    /// How operation `id` ended, once it has (the form waits for its own).
    #[must_use]
    pub fn outcome_of(&self, id: u64) -> Option<&McpFinished> {
        self.finished.as_ref().filter(|f| f.op.id == id)
    }

    /// When the waiting attempt expires.
    #[must_use]
    pub fn sign_in_expires(&self) -> Option<Timestamp> {
        match &self.sign_in.as_ref()?.phase {
            SignInPhase::Waiting(started) => Some(started.expires_at),
            SignInPhase::Starting => None,
        }
    }

    // -- removal ----------------------------------------------------------------

    /// Stages the removal of `server`; its usage is asked for next.
    pub fn stage_removal(&mut self, server: McpServerName) {
        self.removal = Some(Removal {
            server,
            usage: None,
        });
    }

    /// The removal being confirmed.
    #[must_use]
    pub const fn removal(&self) -> Option<&Removal> {
        self.removal.as_ref()
    }

    /// Takes where `server` is used. Ignored unless its removal is staged.
    pub fn set_usage(&mut self, server: &McpServerName, usage: Result<McpServerUsage, String>) {
        if let Some(removal) = self.removal.as_mut().filter(|r| &r.server == server) {
            removal.usage = Some(usage);
        }
    }

    /// The confirmation closed without removing.
    pub fn cancel_removal(&mut self) {
        self.removal = None;
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::McpSignInId;
    use fleet_core::mcp_servers::{
        McpServerConfig, McpServerSource, McpServerTransport, SecretSlot,
    };
    use fleet_core::plugins::{PluginInventory, PluginLayoutKind, PluginMcpServer, PluginSource};

    use super::*;

    pub(crate) fn name(s: &str) -> McpServerName {
        McpServerName::new(s).unwrap()
    }

    pub(crate) fn entry(
        n: &str,
        auth: McpAuth,
        auth_state: McpAuthState,
        revision: u64,
    ) -> McpServerEntry {
        let mut entry = McpServerEntry {
            config: McpServerConfig {
                name: name(n),
                description: None,
                transport: McpServerTransport::Http {
                    url: "https://mcp.example.com/mcp".into(),
                    headers: vec![("X-Team".into(), SecretSlot::Unset)],
                },
                auth,
                source: McpServerSource::User,
            },
            revision,
            created_at: Timestamp(0),
            updated_at: Timestamp(0),
            auth_state,
            status: McpServerStatus::Ready,
        };
        entry.derive_status();
        entry
    }

    fn oauth() -> McpAuth {
        McpAuth::OAuth {
            scopes: vec![],
            client_id: None,
            client_secret: SecretSlot::Unset,
            callback: None,
        }
    }

    #[expect(
        clippy::unnecessary_box_returns,
        reason = "`SignInUpdate::Started` takes it boxed"
    )]
    fn started(url: &str) -> Box<McpSignInStarted> {
        Box::new(McpSignInStarted {
            attempt: McpSignInId::new(),
            authorize_url: url.into(),
            redirect_uri: "http://127.0.0.1:1/cb".into(),
            expires_at: Timestamp(600_000),
        })
    }

    #[test]
    fn every_status_has_its_badge() {
        let mut ready = entry("a", McpAuth::None, McpAuthState::None, 1);
        if let McpServerTransport::Http { headers, .. } = &mut ready.config.transport {
            headers.clear();
        }
        ready.derive_status();
        assert_eq!(badge(&ready, false), McpBadge::Ready);
        let needs_value = entry("a", McpAuth::None, McpAuthState::None, 1);
        assert_eq!(badge(&needs_value, false), McpBadge::NeedsValue);
        let signed_out = entry("a", oauth(), McpAuthState::SignedOut { reason: None }, 1);
        assert_eq!(badge(&signed_out, false), McpBadge::NeedsSignIn);
        let daemon_signing = entry("a", oauth(), McpAuthState::SigningIn, 1);
        assert_eq!(badge(&daemon_signing, false), McpBadge::SigningIn);
        assert_eq!(
            badge(&signed_out, true),
            McpBadge::SigningIn,
            "this app's own sign-in"
        );
        let failing = entry(
            "a",
            oauth(),
            McpAuthState::RefreshFailing {
                since: Timestamp(0),
                retry_at: Timestamp(1),
            },
            1,
        );
        assert_eq!(badge(&failing, false), McpBadge::RefreshFailing);
        let unknown = entry("a", oauth(), McpAuthState::Unknown, 1);
        assert_eq!(badge(&unknown, false), McpBadge::Unknown);
        assert!(
            !McpBadge::Unknown.needs_you(),
            "neutral: nothing says what it needs"
        );
        assert!(McpBadge::NeedsSignIn.needs_you() && !McpBadge::Ready.needs_you());
        let labels: HashSet<_> = [
            McpBadge::Ready,
            McpBadge::NeedsValue,
            McpBadge::NeedsSignIn,
            McpBadge::SigningIn,
            McpBadge::RefreshFailing,
            McpBadge::Unknown,
        ]
        .map(McpBadge::label)
        .into();
        assert_eq!(labels.len(), 6);
    }

    #[test]
    fn a_stale_operation_answer_is_ignored() {
        let mut model = McpServersModel::default();
        model.set_list(Ok(vec![entry(
            "docs",
            McpAuth::None,
            McpAuthState::None,
            2,
        )]));
        let first = model.begin_op(McpOpKind::Remove, name("docs")).unwrap();
        assert!(
            model.begin_op(McpOpKind::Save, name("docs")).is_none(),
            "one at a time"
        );
        assert!(!model.finish_op(first + 7, Ok(McpDone::Removed(name("docs")))));
        assert!(model.get(&name("docs")).is_some() && model.is_busy());
        assert!(model.finish_op(first, Ok(McpDone::Removed(name("docs")))));
        assert!(model.get(&name("docs")).is_none() && !model.is_busy());
        assert!(
            !model.finish_op(first, Err("late".into())),
            "answered twice"
        );
        assert_eq!(model.finished().unwrap().outcome, Ok("Removed docs".into()));
    }

    #[test]
    fn an_older_entry_never_replaces_a_newer_one() {
        let mut model = McpServersModel::default();
        model.set_list(Ok(vec![entry(
            "docs",
            McpAuth::None,
            McpAuthState::None,
            5,
        )]));
        assert!(!model.upsert(entry("docs", oauth(), McpAuthState::None, 4)));
        assert_eq!(model.get(&name("docs")).unwrap().revision, 5);
        assert!(model.upsert(entry("docs", oauth(), McpAuthState::None, 6)));
        assert!(model.upsert(entry("api", McpAuth::None, McpAuthState::None, 1)));
        let names: Vec<_> = model
            .list()
            .unwrap()
            .iter()
            .map(|e| e.config.name.as_str())
            .collect();
        assert_eq!(names, ["api", "docs"], "name order");
    }

    #[test]
    fn a_failed_relist_keeps_the_list() {
        let mut model = McpServersModel::default();
        model.set_list(Err("down".into()));
        assert_eq!(model.list_error(), Some("down"));
        model.set_list(Ok(vec![entry(
            "docs",
            McpAuth::None,
            McpAuthState::None,
            1,
        )]));
        model.set_list(Err("down".into()));
        assert_eq!(model.list().map(<[_]>::len), Some(1));
    }

    #[test]
    fn sign_in_opens_the_page_once_and_ignores_stale_answers() {
        let mut model = McpServersModel::default();
        model.set_list(Ok(vec![entry(
            "docs",
            oauth(),
            McpAuthState::SignedOut { reason: None },
            1,
        )]));
        let id = model.begin_sign_in(name("docs")).unwrap();
        assert!(model.begin_sign_in(name("docs")).is_none());
        assert!(model.signing_in(&name("docs")) && model.attempt().is_none());
        assert_eq!(
            model.sign_in_update(id + 1, SignInUpdate::Started(started("https://a"))),
            None
        );
        assert_eq!(
            model.sign_in_update(id, SignInUpdate::Started(started("https://auth.example/x"))),
            Some("https://auth.example/x".into())
        );
        assert!(model.attempt().is_some());
        assert_eq!(
            model.sign_in_update(id, SignInUpdate::Started(started("https://b"))),
            None
        );
        let mut signed = entry(
            "docs",
            oauth(),
            McpAuthState::SignedIn {
                expires_at: None,
                scopes: vec![],
            },
            2,
        );
        // Its X-Team header has a value too, so signing in is all it lacked.
        if let McpServerTransport::Http { headers, .. } = &mut signed.config.transport {
            headers[0].1 = SecretSlot::Stored;
        }
        signed.derive_status();
        model.sign_in_update(
            id,
            SignInUpdate::Finished(McpSignInResult::SignedIn {
                entry: Box::new(signed),
            }),
        );
        assert!(model.sign_in().is_none() && model.sign_in_error().is_none());
        assert_eq!(
            badge(model.get(&name("docs")).unwrap(), false),
            McpBadge::Ready
        );
        assert_eq!(
            model.sign_in_update(id, SignInUpdate::Failed("late".into())),
            None,
            "after the end"
        );
        assert!(model.sign_in_error().is_none());
    }

    #[test]
    fn a_failed_sign_in_says_why_and_a_cancel_says_nothing() {
        let mut model = McpServersModel::default();
        let id = model.begin_sign_in(name("docs")).unwrap();
        model.sign_in_update(id, SignInUpdate::Finished(McpSignInResult::Denied));
        assert_eq!(model.sign_in_error().unwrap().0, &name("docs"));
        let id = model.begin_sign_in(name("docs")).unwrap();
        assert!(model.sign_in_error().is_none(), "a new attempt clears it");
        model.sign_in_update(id, SignInUpdate::Finished(McpSignInResult::Cancelled));
        assert!(model.sign_in_error().is_none() && model.sign_in().is_none());
    }

    #[test]
    fn removal_shows_usage_only_for_the_staged_server() {
        let mut model = McpServersModel::default();
        model.stage_removal(name("docs"));
        let usage = McpServerUsage {
            project_defaults: vec![],
            sessions: vec![],
            session_total: 3,
            live_sessions: 1,
        };
        model.set_usage(&name("other"), Ok(usage.clone()));
        assert_eq!(model.removal().unwrap().usage, None);
        model.set_usage(&name("docs"), Ok(usage));
        assert!(model.removal().unwrap().usage.is_some());
        model.cancel_removal();
        assert!(model.removal().is_none());
    }

    #[test]
    fn plugin_servers_and_toggles() {
        let plugin = PluginEntry {
            builtin: false,
            name: "ud-perf".into(),
            version: None,
            description: None,
            source: PluginSource::Path {
                path: "/plugins/ud-perf".into(),
                root: None,
            },
            root: "ab".repeat(32),
            layouts: vec![PluginLayoutKind::Claude],
            agy_layout: false,
            inventory: PluginInventory {
                mcp_servers: vec![PluginMcpServer {
                    name: "grafana".into(),
                    transport: "http".into(),
                }],
                ..PluginInventory::default()
            },
            warnings: Vec::new(),
            added_at: Timestamp(0),
        };
        let servers = plugin_servers(std::slice::from_ref(&plugin));
        assert_eq!(
            servers,
            [PluginServer {
                plugin: "ud-perf",
                name: "grafana",
                transport: "http"
            }]
        );
        let catalog = vec![
            entry("api", McpAuth::None, McpAuthState::None, 1),
            entry("docs", McpAuth::None, McpAuthState::None, 1),
        ];
        let mut selection = PluginSelection::none();
        selection.mcp_servers.push("docs".into());
        let rows = toggles(&catalog, &selection);
        assert_eq!(rows.iter().map(|r| r.on).collect::<Vec<_>>(), [false, true]);
    }

    #[test]
    fn features_gate_the_toggles() {
        assert!(!McpFeatures::default().toggles());
        assert!(
            !McpFeatures {
                catalog: true,
                ..McpFeatures::default()
            }
            .toggles()
        );
        assert!(
            McpFeatures {
                catalog: true,
                selection: true,
                oauth: false
            }
            .toggles()
        );
    }
}
