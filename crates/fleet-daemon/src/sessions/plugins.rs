//! Per-session plugin selections: opening a harness with them, changing them
//! at runtime, and settling a change at the next turn boundary.
//!
//! # Model
//!
//! A session's selection ([`PluginSelection`]) is stored with a *generation*
//! that increases on every change. A live session remembers the generation
//! its harness runs (`applied`) next to the highest one it has heard of
//! (`desired`); the difference is the "applies at the next turn" indicator.
//!
//! # Settling at the turn boundary
//!
//! A change never touches a running turn (Canopy's settle-at-boundary: the
//! selection is persisted at once, the harness is switched right before the
//! next turn starts). The actor checks two atomics in `start_turn`; when they
//! differ it materializes the stored selection for its harness and:
//!
//! * asks the live harness to switch ([`HarnessSession::apply_plugins`]) —
//!   Claude re-points the session's link farm and issues `reload_plugins`;
//! * or, when the harness cannot do that in place, answers the turn request
//!   with `Reopen`: the session is parked and resumed with the new set in its
//!   spec (Codex rebuilds the conversation under the new capability roots at
//!   that point; ACP loads the session again with the new plugin metadata).
//!
//! # Claude restarts and refusals
//!
//! A Claude session restarts before a send when a pending change needs a
//! restart and the restart is safe. The new MCP configuration applies at that
//! restart. If the restart is blocked, the change is deferred, the running
//! configuration stays, and Fleet reports one deferral notice per generation.
//! If the restart is blocked, Fleet refuses the send if the change removes a
//! plugin MCP server that the running process still keeps or alters the HTTP
//! launch configuration of one that it keeps. Fleet refuses the send if it
//! cannot read the managed MCP selection or lacks required exit proof.
//! When Fleet keeps the session running, it requires exit proof for removed or
//! changed managed stdio servers with configured environment values. When Fleet
//! restarts the session for a selection change, it requires exit proof for
//! every managed stdio server it stops. Fleet saves process records for servers
//! with configured environment values. After a daemon restart, it checks those
//! records before opening the session. It refuses the send until it can confirm
//! the required exits. A repeated save of an identical selection changes
//! nothing. If Fleet cannot publish the plugin selection, it reports the
//! `plugins_failed` notice, and a send that is otherwise safe continues.
//!
//! Nothing here can fail a session. A refused send leaves the session running,
//! and a selection that cannot be materialized stays pending with a warning
//! notice.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use data_encoding::HEXLOWER;
use fleet_core::event::{Notice, Severity};
use fleet_core::mcp_servers::McpAuthState;
use fleet_core::model::{HarnessKind, Session};
use fleet_core::plugins::{PluginSelection, SelectionRecord, SessionPluginsInfo};
use fleet_core::{Capabilities, McpSignInId, SessionId};
use fleet_harness::PluginSet;
use fleet_protocol::event::EventBody;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use super::env::Env;
use crate::error::ServiceResult;
use crate::plugins::{
    ClaudeMcpIdentity, Materialized, PluginLease, SelectionChange, Target, claude_mcp_identity,
};

/// `applied` value meaning "the harness runs nothing that matches any stored
/// generation" (a failed materialization).
const NEVER: u64 = u64::MAX;
/// Warnings from one materialization shown as notices.
const MAX_WARNING_NOTICES: usize = 5;

/// The plugin state of a live session.
pub(super) struct PluginState {
    /// Highest selection generation heard of.
    pub(super) desired: AtomicU64,
    /// Generation the harness runs ([`NEVER`] if none).
    pub(super) applied: AtomicU64,
    /// Running plugin fingerprint, including managed MCP outside Claude.
    pub(super) fingerprint: Mutex<Option<String>>,
    claude_mcp: ClaudeMcpIdentity,
    claude_mcp_sources: std::collections::BTreeMap<
        compact_str::CompactString,
        (compact_str::CompactString, compact_str::CompactString),
    >,
    managed_fingerprint: ClaudeMcpIdentity,
    managed_env_names: Vec<String>,
    /// Active managed OAuth identities admitted by the harness. No allocation
    /// is kept when the selection has no signed-in OAuth servers.
    pub(super) auth_sign_in_ids: Mutex<Option<Vec<(compact_str::CompactString, McpSignInId)>>>,
    /// Whether the harness runs plugin roots: the commands cache key. Not the
    /// fingerprint, which managed MCP servers alone also set.
    pub(super) loads_plugins: AtomicBool,
    /// The selection at Antigravity open; changing it requires a new harness.
    pub(super) command_selection: Option<[u8; 32]>,
    /// Pins and links of the harness's roots.
    pub(super) lease: Arc<PluginLease>,
}

impl PluginState {
    /// A state with nothing selected (tests).
    #[cfg(test)]
    pub(super) fn inert(lease: Arc<PluginLease>) -> Self {
        Self {
            desired: AtomicU64::new(0),
            applied: AtomicU64::new(0),
            fingerprint: Mutex::new(None),
            claude_mcp: ClaudeMcpIdentity::new(),
            claude_mcp_sources: std::collections::BTreeMap::default(),
            managed_fingerprint: ClaudeMcpIdentity::new(),
            managed_env_names: Vec::new(),
            auth_sign_in_ids: Mutex::new(None),
            loads_plugins: AtomicBool::new(false),
            command_selection: None,
            lease,
        }
    }

    /// Whether the harness runs something other than generation `generation`.
    pub(super) fn is_pending(&self, generation: u64) -> bool {
        self.applied.load(Ordering::Acquire) != generation
    }
}

impl std::fmt::Debug for PluginState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginState")
            .field("desired", &self.desired.load(Ordering::Relaxed))
            .field("applied", &self.applied.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// What opening a harness needs from the session's selection.
pub(super) struct OpenPlugins {
    pub(super) roots: Vec<std::path::PathBuf>,
    pub(super) mcp_servers: Vec<fleet_harness::McpServerSpec>,
    pub(super) route_guards: Vec<crate::mcp_servers::McpSessionRoute>,
    pub(super) managed_env_names: Option<Vec<String>>,
    pub(super) managed_stdio: Vec<fleet_harness::McpServerSpec>,
    pub(super) fingerprint: Option<String>,
    pub(super) state: PluginState,
    pub(super) notices: Vec<Notice>,
}

/// Avoids even constructing a managed-catalog read for a session with no
/// enabled managed servers. The generic loader also gives the no-read
/// invariant a small unit-test seam.
async fn load_if_selected<T, F, Fut>(names: &[compact_str::CompactString], load: F) -> Option<T>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    if names.is_empty() {
        None
    } else {
        Some(load().await)
    }
}

fn materialized_fingerprint(set: &mut PluginSet, claude: bool, has_roots: bool) -> Option<String> {
    if claude {
        let mut names = HashSet::new();
        set.mcp_servers.retain(|server| {
            server.name.as_str() != fleet_harness::tools::FLEET_MCP_SERVER_NAME
                && names.insert(server.name.clone())
        });
        set.mcp_servers
            .sort_unstable_by(|left, right| left.name.cmp(&right.name));
    }
    (has_roots || !set.mcp_servers.is_empty()).then(|| std::mem::take(&mut set.fingerprint))
}

/// Combines the plugin snapshot with managed server identity and revisions.
/// Managed secret values never contribute to the fingerprint.
fn combined_fingerprint(
    plugin: Option<String>,
    names: &[compact_str::CompactString],
    revisions: &[(compact_str::CompactString, u64)],
    auth_states: &[(compact_str::CompactString, McpAuthState)],
    auth_sign_in_ids: Option<&[(compact_str::CompactString, McpSignInId)]>,
) -> Option<String> {
    if names.is_empty() {
        return plugin;
    }

    let mut revisions = revisions.to_vec();
    revisions.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let mut auth_states: Vec<_> = auth_states
        .iter()
        .map(|(name, state)| (name.clone(), auth_state_fingerprint(state)))
        .collect();
    auth_states.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let mut auth_sign_in_ids = auth_sign_in_ids.unwrap_or_default().to_vec();
    auth_sign_in_ids.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let mut hasher = Sha256::new();
    hasher.update(b"fleet-plugin-managed-mcp-snapshot\0");
    if let Some(plugin) = plugin {
        hasher.update(plugin.as_bytes());
    }
    hasher.update([0]);
    for name in names {
        hasher.update(name.as_bytes());
        hasher.update([0]);
        if let Ok(index) = revisions.binary_search_by(|(candidate, _)| candidate.cmp(name)) {
            hasher.update(revisions[index].1.to_le_bytes());
        } else {
            // Missing rows are transiently possible while an older daemon or
            // an in-flight removal is being reconciled; keep that state
            // distinct so it cannot compare equal to a later re-add.
            hasher.update(b"missing");
        }
        hasher.update([0]);
        if let Ok(index) = auth_states.binary_search_by(|(candidate, _)| candidate.cmp(name)) {
            hasher.update([auth_states[index].1]);
        } else {
            hasher.update(b"auth-missing");
        }
        hasher.update([0]);
        if let Ok(index) = auth_sign_in_ids.binary_search_by(|(candidate, _)| candidate.cmp(name)) {
            hasher.update(auth_sign_in_ids[index].1.as_bytes());
        } else {
            hasher.update(b"auth-identity-missing");
        }
        hasher.update([0]);
    }
    Some(HEXLOWER.encode(&hasher.finalize()))
}

/// Fingerprint only whether a usable sign-in exists. Token rotation, scopes,
/// expiry updates, and transient refresh failures keep the same harness spec.
fn auth_state_fingerprint(state: &McpAuthState) -> u8 {
    match state {
        McpAuthState::Unknown | McpAuthState::None | McpAuthState::SignedOut { .. } => 0,
        McpAuthState::SigningIn => 1,
        McpAuthState::SignedIn { .. } | McpAuthState::RefreshFailing { .. } => 2,
    }
}

pub(super) fn notice(severity: Severity, code: &str, message: impl Into<String>) -> Notice {
    Notice {
        severity,
        code: code.into(),
        // Notices reach session events: no private absolute path.
        message: fleet_core::private_paths::hide(&message.into()),
        limit: None,
        compaction: None,
    }
}

fn warning_notices(warnings: &[String]) -> impl Iterator<Item = Notice> + '_ {
    let shown = warnings.len().min(MAX_WARNING_NOTICES);
    warnings[..shown]
        .iter()
        .map(|w| notice(Severity::Warning, "plugin_warning", w.clone()))
        .chain((warnings.len() > shown).then(|| {
            notice(
                Severity::Warning,
                "plugin_warning",
                format!("{} more plugin warnings", warnings.len() - shown),
            )
        }))
}

impl Env {
    /// Reads and materializes the stored selection of `session` for opening
    /// its harness.
    pub(super) async fn plugins_for_open(
        self: &Arc<Self>,
        session: &Session,
        caps: &Capabilities,
    ) -> OpenPlugins {
        let service = &self.deps.plugins;
        let claude = session.harness.kind == HarnessKind::Claude;
        let selection = service.session_selection(session.id).await;
        let managed_env_names = (!claude || selection.is_ok()).then(Vec::new);
        let record = match selection {
            Ok(record) => record.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(session = %session.id, error = %e.message, "reading the plugin selection failed");
                SelectionRecord::default()
            }
        };
        let lease = PluginLease::new(service, session.id);
        let generation = record.generation;
        let mut out = OpenPlugins {
            roots: Vec::new(),
            mcp_servers: Vec::new(),
            route_guards: Vec::new(),
            managed_env_names,
            managed_stdio: Vec::new(),
            fingerprint: None,
            state: PluginState {
                desired: AtomicU64::new(generation),
                applied: AtomicU64::new(generation),
                fingerprint: Mutex::new(None),
                claude_mcp: ClaudeMcpIdentity::new(),
                claude_mcp_sources: std::collections::BTreeMap::default(),
                managed_fingerprint: ClaudeMcpIdentity::new(),
                managed_env_names: Vec::new(),
                auth_sign_in_ids: Mutex::new(None),
                loads_plugins: AtomicBool::new(false),
                command_selection: None,
                lease: Arc::clone(&lease),
            },
            notices: Vec::new(),
        };
        if record.selection.enabled.is_empty() && record.selection.mcp_servers.is_empty() {
            return out;
        }
        let mut plugin_mcp = Vec::new();
        let mut plugin_fingerprint = None;
        let mut failed = false;
        if !record.selection.enabled.is_empty() && !caps.plugins {
            out.notices.push(notice(
                Severity::Warning,
                "plugins_unsupported",
                "this agent cannot load plugins; the selection is kept but has no effect",
            ));
        } else if !record.selection.enabled.is_empty() {
            let target = Target::for_harness(&session.harness);
            match service.materialize(&lease, target, &record.selection).await {
                Ok(Materialized {
                    mut set,
                    warnings,
                    roots,
                    command_selection,
                    mcp_sources,
                }) => {
                    out.notices.extend(warning_notices(&warnings));
                    plugin_fingerprint =
                        materialized_fingerprint(&mut set, claude, !roots.is_empty());
                    out.state.command_selection = command_selection;
                    if claude {
                        out.state.claude_mcp_sources = mcp_sources;
                    }
                    out.state
                        .loads_plugins
                        .store(!set.roots.is_empty(), Ordering::Release);
                    out.roots = set.roots;
                    plugin_mcp = set.mcp_servers;
                }
                Err(e) => {
                    tracing::warn!(session = %session.id, error = %e.message, "materializing plugins failed");
                    out.notices.push(notice(
                        Severity::Warning,
                        "plugins_failed",
                        format!(
                            "plugins could not be prepared; the session starts without them: {}",
                            e.message
                        ),
                    ));
                    failed = true;
                }
            }
        }

        let managed = load_if_selected(&record.selection.mcp_servers, || {
            self.deps.mcp_servers.specs_for_session(
                &record.selection.mcp_servers,
                session.id,
                &self.deps.endpoints,
                &[],
                session.harness.kind,
            )
        })
        .await;
        let managed = match managed {
            Some(Ok(managed)) => managed,
            Some(Err(e)) => {
                tracing::warn!(session = %session.id, error = %e.message, "resolving managed MCP servers failed");
                out.notices.push(notice(
                    Severity::Warning,
                    "mcp_servers_failed",
                    format!("managed MCP servers could not be prepared: {}", e.message),
                ));
                failed = true;
                if claude {
                    out.managed_env_names = None;
                }
                crate::mcp_servers::ManagedMcpSpecs::default()
            }
            None => crate::mcp_servers::ManagedMcpSpecs::default(),
        };
        let mcp_fingerprint = combined_fingerprint(
            plugin_fingerprint,
            if claude {
                &[]
            } else {
                &record.selection.mcp_servers
            },
            &managed.revisions,
            &managed.auth_states,
            managed.auth_sign_in_ids.as_deref(),
        );
        if claude {
            out.state.claude_mcp = claude_mcp_identity(&plugin_mcp);
            out.state.managed_fingerprint = claude_mcp_identity(&managed.stdio);
            if out.managed_env_names.is_some() {
                out.state.managed_env_names.clone_from(&managed.env_names);
                out.managed_env_names = Some(managed.env_names);
            }
        }
        out.fingerprint.clone_from(&mcp_fingerprint);
        *out.state.fingerprint.lock() = mcp_fingerprint;
        out.state
            .auth_sign_in_ids
            .lock()
            .clone_from(&managed.auth_sign_in_ids);
        // Adapters drop transports the agent cannot take, with a notice, using
        // the capabilities they negotiated (an ACP agent's are known only then).
        out.notices.extend(managed.notices);
        out.managed_stdio = managed.stdio;
        plugin_mcp.extend(managed.specs);
        out.mcp_servers = plugin_mcp;
        out.route_guards = managed.route_guards;
        if failed {
            out.state.applied.store(NEVER, Ordering::Release);
        }
        out
    }

    /// The selection a new session starts with: project defaults with plugin
    /// and MCP overrides applied independently.
    pub(super) async fn initial_plugin_selection(
        &self,
        project: Option<fleet_core::ProjectId>,
        plugins: Option<Vec<compact_str::CompactString>>,
        mcp_servers: Option<Vec<compact_str::CompactString>>,
        disabled: Vec<fleet_core::plugins::SkillRef>,
    ) -> ServiceResult<PluginSelection> {
        let service = &self.deps.plugins;
        let mut selection = match project {
            Some(project) => service.project_selection(project).await?.selection,
            None => PluginSelection::none(),
        };
        if let Some(enabled) = plugins {
            selection.enabled = enabled;
            selection.disabled_skills.clear();
        }
        if let Some(mcp_servers) = mcp_servers {
            selection.mcp_servers = mcp_servers;
        }
        selection.disabled_skills.extend(disabled);
        selection.normalize();
        if !selection.mcp_servers.is_empty()
            || !selection.enabled.is_empty()
            || !selection.disabled_skills.is_empty()
        {
            // A default that names a plugin removed since is scrubbed at
            // removal; anything else invalid is the caller's mistake.
            service.validate(&selection).await?;
        }
        Ok(selection)
    }

    /// The selection of a session and whether its harness has caught up.
    pub(super) async fn plugins_info(&self, id: SessionId) -> ServiceResult<SessionPluginsInfo> {
        let session = self.get_session(id).await?;
        let record = self
            .deps
            .plugins
            .session_selection(id)
            .await?
            .unwrap_or_default();
        Ok(self.plugins_info_of(&session, record))
    }

    /// Builds the info of `session` for a stored `record`.
    pub(super) fn plugins_info_of(
        &self,
        session: &Session,
        record: SelectionRecord,
    ) -> SessionPluginsInfo {
        let pending = self
            .index
            .live(session.id)
            .is_some_and(|live| live.plugins.is_pending(record.generation));
        let supported = self
            .drivers
            .get(session.harness.kind)
            .is_some_and(|d| d.capabilities(session.harness.agent.as_deref()).plugins);
        SessionPluginsInfo {
            session: session.id,
            project: session.project_id,
            selection: record.selection,
            generation: record.generation,
            pending,
            supported,
        }
    }

    /// Changes a session's selection; applied at its next turn boundary.
    pub(super) async fn change_plugins(
        self: &Arc<Self>,
        id: SessionId,
        change: SelectionChange,
        origin: crate::ctx::OpenOrigin,
    ) -> ServiceResult<SessionPluginsInfo> {
        self.check_open()?;
        let session = self.get_session(id).await?;
        if self.index.live(id).is_some() {
            self.check_harness_launch(&session.harness, origin)?;
        }
        let (record, changed) = self
            .deps
            .plugins
            .change_session_selection(id, change)
            .await?;
        if changed {
            self.note_plugins_changed(&session, &record);
        }
        Ok(self.plugins_info_of(&session, record))
    }

    /// Tells a live session its selection moved on and announces the new
    /// state.
    pub(super) fn note_plugins_changed(
        self: &Arc<Self>,
        session: &Session,
        record: &SelectionRecord,
    ) {
        if let Some(live) = self.index.live(session.id) {
            live.plugins
                .desired
                .fetch_max(record.generation, Ordering::AcqRel);
        }
        self.bus().publish(EventBody::SessionPlugins(
            self.plugins_info_of(session, record.clone()),
        ));
        // What the composer's menu lists follows the selection at once.
        self.commands_changed(session.id);
    }

    /// Re-announces the selections of `sessions` after a catalog change that
    /// bumped their generation.
    pub(super) async fn plugins_catalog_changed(self: &Arc<Self>, sessions: Vec<SessionId>) {
        for id in sessions {
            let Ok(session) = self.get_session(id).await else {
                continue;
            };
            match self.deps.plugins.session_selection(id).await {
                Ok(Some(record)) => self.note_plugins_changed(&session, &record),
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(session = %id, error = %e.message, "reading a plugin selection failed");
                }
            }
        }
    }

    /// After a harness is up: a change that landed while it was opening is
    /// not lost (the opener read the selection before the actor existed).
    pub(super) async fn sync_plugin_generation(&self, id: SessionId) {
        let Some(live) = self.index.live(id) else {
            return;
        };
        if let Ok(Some(record)) = self.deps.plugins.session_selection(id).await {
            live.plugins
                .desired
                .fetch_max(record.generation, Ordering::AcqRel);
        }
    }
}

#[derive(Default)]
pub(super) struct ClaudeChanges {
    pub(super) managed: bool,
    pub(super) removed_stdio: Vec<compact_str::CompactString>,
    pub(super) candidate_unusable: bool,
    pub(super) publication: Option<crate::plugins::PluginRoots>,
    pub(super) plugin_mcp: bool,
    pub(super) exclusions: bool,
    pub(super) refuse_busy: bool,
}

impl ClaudeChanges {
    pub(super) fn needs_restart(&self) -> bool {
        self.managed || self.plugin_mcp || self.exclusions
    }
}

/// How the actor's attempt to bring the harness up to date went.
pub(super) enum Prepared {
    /// The harness already runs what is stored.
    Current { generation: u64 },
    /// Switch the harness to this set.
    Switch {
        generation: u64,
        set: Option<PluginSet>,
        notices: Vec<Notice>,
        route_guards: Vec<crate::mcp_servers::McpSessionRoute>,
        auth_changed: bool,
        claude: ClaudeChanges,
    },
    Unreadable {
        generation: u64,
        notices: Vec<Notice>,
    },
    /// Nothing to do but report.
    Skip {
        generation: u64,
        mark_applied: bool,
        notices: Vec<Notice>,
    },
}

/// Materializes the stored selection of the live session `session` for its
/// harness, deciding what the actor must do before the next turn.
pub(super) async fn prepare(
    env: &Arc<Env>,
    live: &super::index::Live,
    caps: &Capabilities,
    admitted: Option<&super::env::Admitted>,
) -> Prepared {
    let service = &env.deps.plugins;
    let (id, target, harness) = {
        let row = live.row.lock();
        (row.id, Target::for_harness(&row.harness), row.harness.kind)
    };
    let is_claude = harness == HarnessKind::Claude;
    let record = match service.session_selection(id).await {
        Ok(record) => record.unwrap_or_default(),
        Err(e) => {
            let notices = vec![notice(
                Severity::Warning,
                "plugins_failed",
                format!("could not read the plugin selection: {}", e.message),
            )];
            let generation = live.plugins.desired.load(Ordering::Acquire);
            return if is_claude {
                Prepared::Unreadable {
                    generation,
                    notices,
                }
            } else {
                Prepared::Skip {
                    generation,
                    mark_applied: false,
                    notices,
                }
            };
        }
    };
    let generation = record.generation;
    let mut notices = Vec::new();
    let mut roots = Vec::new();
    let mut mcp = Vec::new();
    let mut plugin_fingerprint = None;
    let mut plugin_failed = false;
    let mut publication = None;
    if caps.plugins {
        let prepared = if is_claude {
            service.prepare_plugins(target, &record.selection).await
        } else {
            service
                .materialize(&live.plugins.lease, target, &record.selection)
                .await
        };
        match prepared {
            Ok(Materialized {
                mut set,
                warnings,
                roots: prepared_roots,
                ..
            }) => {
                notices.extend(warning_notices(&warnings));
                plugin_fingerprint =
                    materialized_fingerprint(&mut set, is_claude, !prepared_roots.is_empty());
                roots = set.roots;
                mcp = set.mcp_servers;
                if is_claude {
                    publication = Some(prepared_roots);
                }
            }
            Err(e) => {
                notices.push(notice(
                    Severity::Warning,
                    "plugins_failed",
                    format!("plugins could not be prepared: {}", e.message),
                ));
                if !is_claude {
                    return Prepared::Skip {
                        generation,
                        mark_applied: false,
                        notices,
                    };
                }
                plugin_failed = true;
            }
        }
    } else if !record.selection.enabled.is_empty() {
        notices.push(notice(
            Severity::Warning,
            "plugins_unsupported",
            "this agent cannot load plugins; the selection is kept but has no effect",
        ));
    }

    let managed = load_if_selected(&record.selection.mcp_servers, || {
        env.deps.mcp_servers.specs_for_session(
            &record.selection.mcp_servers,
            id,
            &env.deps.endpoints,
            admitted.map_or(&[][..], super::env::Admitted::mcp_routes),
            harness,
        )
    })
    .await;
    let managed = match managed {
        Some(Ok(managed)) => managed,
        Some(Err(e)) => {
            notices.push(notice(
                Severity::Warning,
                "mcp_servers_failed",
                format!("managed MCP servers could not be prepared: {}", e.message),
            ));
            return if is_claude {
                Prepared::Unreadable {
                    generation,
                    notices,
                }
            } else {
                Prepared::Skip {
                    generation,
                    mark_applied: false,
                    notices,
                }
            };
        }
        None => crate::mcp_servers::ManagedMcpSpecs::default(),
    };
    let mut claude = ClaudeChanges::default();
    if is_claude {
        claude.publication = publication;
        let running = &live.plugins.managed_fingerprint;
        let mut wanted = claude_mcp_identity(&managed.stdio);
        for name in &managed.unresolved_stdio {
            if let Some(identity) = running.get(name) {
                wanted.insert(name.clone(), *identity);
            }
        }
        claude.removed_stdio = running
            .iter()
            .filter(|(name, identity)| wanted.get(*name) != Some(*identity))
            .map(|(name, _)| name.clone())
            .collect();
        claude.candidate_unusable = plugin_failed
            || !managed.unresolved_stdio.is_empty()
            || (!managed.env_names.is_empty()
                && !live
                    .handle
                    .accepts_managed_mcp_exclusions(&managed.env_names, &mcp));
        claude.managed = wanted != *running
            || admitted
                .and_then(|admitted| admitted.managed_stdio.as_ref())
                .is_some_and(crate::mcp_servers::stdio::StdioAdmission::revoked);
        claude.exclusions = managed
            .env_names
            .iter()
            .any(|name| !live.plugins.managed_env_names.contains(name));
        if plugin_failed {
            for (plugin, declaration) in live.plugins.claude_mcp_sources.values() {
                let removed = !record.selection.is_enabled(plugin)
                    || match service.get(plugin).await {
                        Ok(entry) => !entry
                            .inventory
                            .mcp_servers
                            .iter()
                            .any(|server| server.name == *declaration),
                        Err(error) => error.code == fleet_protocol::error::ErrorCode::NotFound,
                    };
                if removed {
                    claude.plugin_mcp = true;
                    claude.refuse_busy = true;
                    break;
                }
            }
        } else {
            let running = &live.plugins.claude_mcp;
            let wanted = claude_mcp_identity(&mcp);
            claude.plugin_mcp = *running != wanted;
            claude.refuse_busy = running.iter().any(|(name, old)| {
                wanted
                    .get(name)
                    .is_none_or(|new| (old.0 || new.0) && old != new)
            });
        }
    }
    notices.extend(managed.notices);
    if plugin_failed && !claude.needs_restart() {
        return Prepared::Skip {
            generation,
            mark_applied: false,
            notices,
        };
    }
    let auth_changed =
        !is_claude && *live.plugins.auth_sign_in_ids.lock() != managed.auth_sign_in_ids;
    mcp.extend(managed.specs);
    let fingerprint = combined_fingerprint(
        plugin_fingerprint,
        if is_claude {
            &[]
        } else {
            &record.selection.mcp_servers
        },
        &managed.revisions,
        &managed.auth_states,
        managed.auth_sign_in_ids.as_deref(),
    )
    .unwrap_or_default();
    let set = PluginSet {
        fingerprint,
        roots,
        mcp_servers: mcp,
    };
    let current = live.plugins.fingerprint.lock().clone();
    let same = match &current {
        Some(fp) => *fp == set.fingerprint,
        None => {
            set.roots.is_empty()
                && claude.publication.as_ref().is_none_or(Vec::is_empty)
                && set.mcp_servers.is_empty()
                && (is_claude || record.selection.mcp_servers.is_empty())
        }
    };
    if same && !auth_changed && !claude.needs_restart() {
        return if notices.is_empty() {
            Prepared::Current { generation }
        } else {
            Prepared::Skip {
                generation,
                mark_applied: !claude.candidate_unusable,
                notices,
            }
        };
    }
    Prepared::Switch {
        generation,
        set: (!plugin_failed && !claude.plugin_mcp && (!same || auth_changed)).then_some(set),
        notices,
        route_guards: managed.route_guards,
        auth_changed,
        claude,
    }
}

/// Marks generation `generation` as running and records its fingerprint.
pub(super) fn mark_applied(
    live: &super::index::Live,
    generation: u64,
    fingerprint: Option<String>,
) {
    *live.plugins.fingerprint.lock() = fingerprint;
    live.plugins.applied.store(generation, Ordering::Release);
}

/// The `plugins_applied` notice: the switch happened before this turn.
pub(super) fn applied_notice(active: usize) -> Notice {
    notice(
        Severity::Info,
        "plugins_applied",
        format!("{active} plugin(s) are active from this turn on"),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use compact_str::CompactString;
    use fleet_core::mcp_servers::{McpAuthState, SignOutReason};
    use fleet_core::{McpSignInId, Timestamp};

    use super::{auth_state_fingerprint, combined_fingerprint, load_if_selected};

    #[test]
    fn auth_fingerprint_tracks_sign_in_availability_not_refresh_state() {
        let signed_in = McpAuthState::SignedIn {
            expires_at: Some(Timestamp(10_000)),
            scopes: vec!["read".to_owned()],
        };
        let renewed = McpAuthState::SignedIn {
            expires_at: Some(Timestamp(20_000)),
            scopes: vec!["read".to_owned(), "write".to_owned()],
        };
        let refresh_failing = McpAuthState::RefreshFailing {
            since: Timestamp(10_000),
            retry_at: Timestamp(40_000),
        };
        let signed_out = McpAuthState::SignedOut {
            reason: Some(SignOutReason::RefreshRefused),
        };

        assert_eq!(
            auth_state_fingerprint(&signed_in),
            auth_state_fingerprint(&renewed)
        );
        assert_eq!(
            auth_state_fingerprint(&signed_in),
            auth_state_fingerprint(&refresh_failing)
        );
        assert_ne!(
            auth_state_fingerprint(&signed_in),
            auth_state_fingerprint(&signed_out)
        );
    }

    #[test]
    fn combined_fingerprint_changes_when_oauth_sign_in_changes() {
        let names = vec![CompactString::from("docs")];
        let revisions = vec![(CompactString::from("docs"), 1)];
        let signed_out = vec![(
            CompactString::from("docs"),
            McpAuthState::SignedOut { reason: None },
        )];
        let signed_in = vec![(
            CompactString::from("docs"),
            McpAuthState::SignedIn {
                expires_at: None,
                scopes: Vec::new(),
            },
        )];

        assert_ne!(
            combined_fingerprint(None, &names, &revisions, &signed_out, None),
            combined_fingerprint(None, &names, &revisions, &signed_in, None)
        );
    }

    #[test]
    fn combined_fingerprint_changes_when_signed_in_identity_changes() {
        let names = vec![CompactString::from("docs")];
        let revisions = vec![(CompactString::from("docs"), 1)];
        let signed_in = vec![(
            CompactString::from("docs"),
            McpAuthState::SignedIn {
                expires_at: None,
                scopes: Vec::new(),
            },
        )];
        let first_id = vec![(CompactString::from("docs"), McpSignInId::new())];
        let second_id = vec![(CompactString::from("docs"), McpSignInId::new())];

        assert_ne!(
            combined_fingerprint(None, &names, &revisions, &signed_in, Some(&first_id)),
            combined_fingerprint(None, &names, &revisions, &signed_in, Some(&second_id))
        );
    }

    #[tokio::test]
    async fn empty_managed_selection_does_not_construct_a_catalog_read() {
        let reads = AtomicUsize::new(0);
        let names: Vec<CompactString> = Vec::new();
        let result = load_if_selected(&names, || async {
            reads.fetch_add(1, Ordering::Relaxed);
        })
        .await;

        assert!(result.is_none());
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn selected_managed_names_run_the_catalog_read_once() {
        let reads = AtomicUsize::new(0);
        let names = vec![CompactString::from("docs")];
        let result = load_if_selected(&names, || async {
            reads.fetch_add(1, Ordering::Relaxed);
        })
        .await;

        assert!(result.is_some());
        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }

    /// Gate re-check item 6: `plugins_failed` and other plugin notices carry
    /// no private absolute path.
    #[test]
    fn plugin_notices_hide_private_paths() {
        let Some(home) = std::env::var("HOME").ok().filter(|h| h.len() > 1) else {
            return;
        };
        let n = super::notice(
            fleet_core::event::Severity::Warning,
            "plugins_failed",
            format!("at {home}/x"),
        );
        assert_eq!(n.message, "at ~/x");
    }
}
