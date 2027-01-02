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
//!   Claude can add immutable roots but must restart to replace a loaded one;
//! * or, when the harness cannot do that in place, answers the turn request
//!   with `Reopen`: the session is parked and resumed with the new set in its
//!   spec (Codex rebuilds the conversation under the new capability roots at
//!   that point; ACP loads the session again with the new plugin metadata).
//!
//! A selection that cannot be materialized stays pending. A reload timeout or
//! partial live publication requires a fresh harness before the next turn.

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
use crate::credentials::{ToolBusy, ToolRetry};
use crate::ctx::ProcessIdentity;
use crate::error::ServiceResult;
use crate::plugins::{Materialized, PluginLease, SelectionChange, Target};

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
    pub(super) evaluated: AtomicU64,
    managed_at_open: Vec<(compact_str::CompactString, u64)>,
    claude_launch_links: Vec<std::path::PathBuf>,
    list_epoch: Mutex<u64>,
    managed_pending: AtomicBool,
    /// Fingerprint of the set the harness runs (plugins and managed MCP).
    pub(super) fingerprint: Mutex<Option<String>>,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(super) extensions_at_open: Option<[u8; 32]>,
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

impl super::SessionManager {
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) fn extension_binding(
        &self,
        id: SessionId,
    ) -> Result<Option<(ProcessIdentity, u64, SessionId, u64)>, ToolBusy> {
        self.env.index.try_with_live(id, |live| {
            let Some(process) = live.try_dedicated_root()? else {
                return Ok(None);
            };
            let selection = *live.plugins.list_epoch.try_lock().ok_or(ToolBusy)?;
            live.try_with_shown_row(|row| {
                Ok(live
                    .credential_generation
                    .map(|generation| (process, generation, row.root, selection)))
            })
        })
    }

    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) fn extension_scope(
        &self,
        id: SessionId,
        generation: u64,
        approval: &fleet_core::plugins::ExtensionConsent,
        activation: Option<u64>,
    ) -> Option<Arc<crate::ext_scope::Scope>> {
        let live = self.env.index.live(id)?;
        let _claim = live.job_claim();
        if live.credential_generation != Some(generation)
            || live.phase() == super::index::Phase::Closing
        {
            return None;
        }
        live.scopes.bind(approval, activation)
    }

    #[cfg(test)]
    pub(crate) fn close_started_gate(&self) -> &crate::test_gate::Gate {
        &self.env.close_started_gate
    }

    #[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
    pub(crate) fn change_list_kind(&self, id: SessionId) {
        let Some(live) = self.env.index.live(id) else {
            return;
        };
        live.row.lock().harness.kind = HarnessKind::Fake;
    }

    #[cfg(all(
        test,
        feature = "ext-host",
        any(target_os = "macos", target_os = "linux")
    ))]
    pub(crate) fn set_extension_test_root(&self, id: SessionId, root: SessionId) {
        if let Some(live) = self.env.index.live(id) {
            live.row.lock().root = root;
        }
    }

    pub(crate) fn invalidate_mcp_list(&self, id: SessionId) {
        if let Some(live) = self.env.index.live(id) {
            *live.plugins.list_epoch.lock() += 1;
        }
    }

    pub(crate) fn selection_changing(&self, id: SessionId, selection: &PluginSelection) {
        self.invalidate_mcp_list(id);
        #[cfg(not(all(feature = "ext-host", any(target_os = "linux", target_os = "macos"))))]
        let _ = selection;
        #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
        if let Some(live) = self.env.index.live(id) {
            live.scopes.retain(selection);
        }
    }

    pub(crate) fn with_mcp_caller<T>(
        &self,
        retry: &mut ToolRetry,
        caller: &crate::ctx::Caller,
        generation: Option<u64>,
        epoch: u64,
        use_caller: impl FnOnce(u64, &[(compact_str::CompactString, u64)]) -> T,
    ) -> Result<Option<T>, ToolBusy> {
        self.with_full_access_caller(
            retry,
            caller,
            generation,
            epoch,
            true,
            |current, opened, _| use_caller(current, opened),
        )
    }

    pub(crate) fn with_full_access_caller<T>(
        &self,
        retry: &mut ToolRetry,
        caller: &crate::ctx::Caller,
        generation: Option<u64>,
        epoch: u64,
        managed_mcp: bool,
        use_caller: impl FnOnce(u64, &[(compact_str::CompactString, u64)], bool) -> T,
    ) -> Result<Option<T>, ToolBusy> {
        use crate::ctx::{Caller, Evidence, SessionCaller};
        let Caller::Session(SessionCaller {
            session: Some(id),
            harness: Some(root),
            evidence: Evidence::Both,
        }) = caller
        else {
            return Ok(None);
        };
        let Some(generation) = generation else {
            return Ok(None);
        };
        self.with_full_access_target(
            retry,
            (id, root, generation),
            managed_mcp,
            managed_mcp,
            |current, opened, grant, _| {
                self.env
                    .deps
                    .credentials
                    .authority_settled(epoch)
                    .then(|| use_caller(current, opened, grant))
            },
        )
        .map(Option::flatten)
    }

    /// Proves the target only. The caller must be verified first.
    /// Each caller must check the authority number.
    pub(crate) fn with_full_access_target<T>(
        &self,
        retry: &mut ToolRetry,
        (id, root, generation): (&SessionId, &ProcessIdentity, u64),
        managed_mcp: bool,
        check_selection: bool,
        use_caller: impl FnOnce(u64, &[(compact_str::CompactString, u64)], bool, &Session) -> T,
    ) -> Result<Option<T>, ToolBusy> {
        use fleet_core::model::PermissionMode::FullAccess;

        let credentials = &self.env.deps.credentials;
        credentials.with_bound_probe(retry, id, root, generation, |probed| {
            self.env.index.try_with_live(*id, |live| {
                if !cfg!(any(target_os = "macos", target_os = "linux"))
                    || (managed_mcp && (!live.tool_grant || !live.fleet_tools))
                    || live.credential_generation != Some(generation)
                    || live.mode_edits_pending()
                    || live.try_autonomy()?.floor != FullAccess
                    || live.try_dedicated_root()? != Some(*root)
                {
                    return Ok(None);
                }
                let selection = if check_selection {
                    Some(live.plugins.list_epoch.try_lock().ok_or(ToolBusy)?)
                } else {
                    None
                };
                live.try_with_shown_row(|session| {
                    if !session.state.is_live()
                        || (managed_mcp && session.harness.kind != HarnessKind::Claude)
                        || session.permission_mode != FullAccess
                        || live.mode_edits_pending()
                    {
                        return Ok(None);
                    }
                    probed.try_with_authority(true, || {
                        if live.phase() == super::index::Phase::Closing {
                            return None;
                        }
                        let opened = &live.plugins.managed_at_open;
                        Some(match selection {
                            Some(epoch) => use_caller(*epoch, opened, live.tool_grant, session),
                            None => use_caller(0, &[], live.tool_grant, session),
                        })
                    })
                })
            })
        })
    }
}

impl PluginState {
    /// A state with nothing selected (tests).
    #[cfg(test)]
    pub(super) fn inert(lease: Arc<PluginLease>) -> Self {
        Self {
            desired: AtomicU64::new(0),
            applied: AtomicU64::new(0),
            evaluated: AtomicU64::new(0),
            managed_at_open: Vec::new(),
            claude_launch_links: Vec::new(),
            list_epoch: Mutex::new(0),
            managed_pending: AtomicBool::new(false),
            fingerprint: Mutex::new(None),
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            extensions_at_open: None,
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
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(super) ext_enabled: bool,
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

#[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
pub(super) fn with_extensions(plugin: &str, extensions: [u8; 32]) -> String {
    let hash = Sha256::new()
        .chain_update(b"fleet-probe\0")
        .chain_update(extensions)
        .chain_update(plugin);
    HEXLOWER.encode(&hash.finalize())
}

fn materialized_fingerprint(set: &mut PluginSet) -> Option<String> {
    (!set.roots.is_empty() || !set.mcp_servers.is_empty())
        .then(|| std::mem::take(&mut set.fingerprint))
}

/// Combines the plugin snapshot with managed server identity and revisions.
/// Secret values never contribute to a session fingerprint.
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
    /// its harness. A failed publication discards the unopened lease and
    /// leaves the selection pending rather than failing the open.
    pub(super) async fn plugins_for_open(
        self: &Arc<Self>,
        session: &Session,
        caps: &Capabilities,
    ) -> OpenPlugins {
        let service = &self.deps.plugins;
        let claude = session.harness.kind == HarnessKind::Claude;
        let selection = service.selection_for_open(session.id).await;
        let loaded = selection.is_ok();
        let managed_env_names = (!claude || loaded).then(Vec::new);
        let record = match selection {
            Ok(record) => record.unwrap_or_default(),
            Err(e) => {
                tracing::warn!(session = %session.id, error = %e.message, "reading the plugin selection failed");
                SelectionRecord::default()
            }
        };
        let generation = record.generation;
        let observed = if loaded { generation } else { NEVER };
        let mut out = OpenPlugins {
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            ext_enabled: claude
                && caps.in_band_tools
                && (record.selection.is_enabled("probe")
                    || record.selection.is_enabled("checklist")),
            roots: Vec::new(),
            mcp_servers: Vec::new(),
            route_guards: Vec::new(),
            managed_env_names,
            managed_stdio: Vec::new(),
            fingerprint: None,
            state: PluginState {
                desired: AtomicU64::new(generation),
                applied: AtomicU64::new(observed),
                evaluated: AtomicU64::new(observed),
                managed_at_open: Vec::new(),
                claude_launch_links: Vec::new(),
                list_epoch: Mutex::new(0),
                managed_pending: AtomicBool::new(false),
                fingerprint: Mutex::new(None),
                #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
                extensions_at_open: None,
                auth_sign_in_ids: Mutex::new(None),
                loads_plugins: AtomicBool::new(false),
                command_selection: None,
                lease: PluginLease::new(service, session.id),
            },
            notices: Vec::new(),
        };
        if !loaded {
            let text = "unreadable plugin selection; this session runs WITHOUT its plugins";
            out.state.lease.unreadable.lock().push(text.into());
            out.notices = vec![notice(Severity::Warning, "plugins_failed", text)];
        }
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
            let prepared: ServiceResult<_> = async {
                let built = service
                    .materialize(&out.state.lease, target, &record.selection)
                    .await?;
                built.change.commit().await?;
                Ok((built.set, built.warnings, built.command_selection))
            }
            .await;
            match prepared {
                Ok((mut set, warnings, command_selection)) => {
                    if claude {
                        out.state.claude_launch_links.clone_from(&set.roots);
                    }
                    out.notices.extend(warning_notices(&warnings));
                    plugin_fingerprint = materialized_fingerprint(&mut set);
                    out.state.command_selection = command_selection;
                    out.state
                        .loads_plugins
                        .store(!set.roots.is_empty(), Ordering::Release);
                    out.roots = set.roots;
                    plugin_mcp = set.mcp_servers;
                }
                Err(e) => {
                    let lease = std::mem::replace(
                        &mut out.state.lease,
                        PluginLease::new(service, session.id),
                    );
                    let _ = tokio::task::spawn_blocking(move || drop(lease)).await;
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
                true,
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
        if claude && out.managed_env_names.is_some() {
            out.managed_env_names = Some(managed.env_names);
            out.state.managed_at_open = managed.revisions;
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
            out.state.evaluated.store(NEVER, Ordering::Release);
        }
        out
    }

    /// The selection a new session starts with: project defaults with plugin
    /// and MCP overrides applied independently.
    pub(super) async fn initial_plugin_selection(
        &self,
        harness: &fleet_core::model::HarnessRef,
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
        selection.extensions.clear();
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
            service
                .validate_for_target(&selection, Target::for_harness(harness))
                .await?;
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
            .change_session_selection(id, Target::for_harness(&session.harness), change)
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
    pub(super) async fn sync_plugin_generation(&self, id: SessionId) -> bool {
        let Some(live) = self.index.live(id) else {
            return false;
        };
        let Ok(selection) = self.deps.plugins.session_selection(id).await else {
            return true;
        };
        selection.is_some_and(|record| {
            live.plugins
                .desired
                .fetch_max(record.generation, Ordering::AcqRel);
            let copies = record.selection.extensions;
            copies.iter().any(|copy| copy.stamp.pending_from.is_some())
        })
    }
}

/// How the actor's attempt to bring the harness up to date went.
pub(super) enum Prepared {
    /// The harness already runs what is stored.
    Current {
        generation: u64,
    },
    /// Switch the harness to this set.
    Switch {
        generation: u64,
        change: Option<crate::plugins::LeaseChange>,
        set: PluginSet,
        notices: Vec<Notice>,
        route_guards: Vec<crate::mcp_servers::McpSessionRoute>,
        restart: Option<&'static str>,
    },
    ManagedRestart {
        known: bool,
        notices: Vec<Notice>,
    },
    /// Replacing retired plugin links requires a fresh harness and link farm.
    RestartRequired {
        notices: Vec<Notice>,
        reason: &'static str,
    },
    /// Nothing to do but report.
    Skip {
        generation: u64,
        mark_applied: bool,
        notices: Vec<Notice>,
    },
}

pub(super) async fn discard_change(change: Option<crate::plugins::LeaseChange>) {
    if let Some(change) = change {
        let _ = tokio::task::spawn_blocking(move || drop(change)).await;
    }
}

/// Materializes the stored selection of the live session `session` for its
/// harness, deciding what the actor must do before the next turn.
pub(super) async fn prepare(
    env: &Arc<Env>,
    live: &super::index::Live,
    caps: &Capabilities,
    admitted: Option<&super::env::Admitted>,
    recovering: bool,
) -> Prepared {
    #[cfg(not(all(feature = "ext-host", any(target_os = "linux", target_os = "macos"))))]
    let _ = recovering;
    let service = &env.deps.plugins;
    let (id, target, harness) = {
        let row = live.row.lock();
        (row.id, Target::for_harness(&row.harness), row.harness.kind)
    };
    let record = match service.selection_for_open(id).await {
        Ok(record) => record.unwrap_or_default(),
        Err(e) => {
            let notices = vec![notice(
                Severity::Warning,
                "plugins_failed",
                format!("could not read the plugin selection: {}", e.message),
            )];
            if harness == HarnessKind::Claude {
                return Prepared::ManagedRestart {
                    known: false,
                    notices,
                };
            }
            return Prepared::Skip {
                generation: live.plugins.desired.load(Ordering::Acquire),
                mark_applied: false,
                notices,
            };
        }
    };
    let generation = record.generation;
    let mut notices = Vec::new();
    let mut roots = Vec::new();
    let mut mcp = Vec::new();
    let mut plugin_fingerprint = None;
    let mut plugin_failed = false;
    let mut plugin_restart_required = false;
    let mut change = None;
    if caps.plugins {
        match service
            .materialize(&live.plugins.lease, target, &record.selection)
            .await
        {
            Ok(Materialized {
                change: staged,
                mut set,
                warnings,
                restart_required,
                ..
            }) => {
                change = Some(staged);
                notices.extend(warning_notices(&warnings));
                if restart_required {
                    plugin_restart_required = true;
                } else {
                    plugin_fingerprint = materialized_fingerprint(&mut set);
                    roots = set.roots;
                    mcp = set.mcp_servers;
                }
            }
            Err(e) => {
                notices.push(notice(
                    Severity::Warning,
                    "plugins_failed",
                    format!("plugins could not be prepared: {}", e.message),
                ));
                if harness != HarnessKind::Claude {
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
            false,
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
            discard_change(change).await;
            return if harness == HarnessKind::Claude {
                Prepared::ManagedRestart {
                    known: false,
                    notices,
                }
            } else if plugin_restart_required {
                Prepared::RestartRequired {
                    notices,
                    reason: "Restart the session to replace retired plugin links.",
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
    let managed_revoked = admitted
        .and_then(|admitted| admitted.managed_stdio.as_ref())
        .is_some_and(|stdio| stdio.cancel.is_cancelled());
    notices.extend(managed.notices);
    if harness == HarnessKind::Claude && managed_revoked {
        discard_change(change).await;
        return Prepared::ManagedRestart {
            known: true,
            notices,
        };
    }
    if plugin_restart_required {
        discard_change(change).await;
        return Prepared::RestartRequired {
            notices,
            reason: "Restart the session to replace retired plugin links.",
        };
    }
    if plugin_failed {
        return Prepared::Skip {
            generation,
            mark_applied: false,
            notices,
        };
    }
    // Claude loads managed MCP at open. Its live switch compares ordinary plugins.
    let claude = harness == HarnessKind::Claude;
    live.plugins.managed_pending.store(
        claude && managed.revisions != live.plugins.managed_at_open,
        Ordering::Relaxed,
    );
    let managed_names: &[_] = if claude {
        &[]
    } else {
        &record.selection.mcp_servers
    };
    let auth_changed = !claude && *live.plugins.auth_sign_in_ids.lock() != managed.auth_sign_in_ids;
    mcp.extend(managed.specs);
    let fingerprint = combined_fingerprint(
        plugin_fingerprint,
        managed_names,
        &managed.revisions,
        &managed.auth_states,
        managed.auth_sign_in_ids.as_deref(),
    )
    .unwrap_or_default();
    let mut set = PluginSet {
        fingerprint,
        roots,
        mcp_servers: mcp,
    };
    let current = live.plugins.fingerprint.lock().clone();
    let mut restart = auth_changed.then_some("MCP OAuth sign-in identity changed");
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    if claude && caps.in_band_tools && live.tool_grant {
        let listed = live.plugins.extensions_at_open;
        let extensions = record
            .selection
            .extensions
            .iter()
            .filter_map(crate::Deps::tool_fingerprint)
            .reduce(crate::Deps::combine_tools);
        if listed != extensions {
            let (mode, root) = {
                let row = live.row.lock();
                (row.reopen_mode(), row.root)
            };
            let remote = env.deps.canopy.remote_control();
            if listed.is_some()
                || (mode == fleet_core::model::PermissionMode::FullAccess
                    && matches!(remote.is_external_root(root).await, Ok(false)))
            {
                if recovering && managed.revisions == live.plugins.managed_at_open {
                    let prior = listed.map(|key| with_extensions(&set.fingerprint, key));
                    if current.as_deref().unwrap_or_default()
                        == prior.as_ref().unwrap_or(&set.fingerprint)
                    {
                        discard_change(change).await;
                        notices.push(notice(
                            Severity::Warning,
                            "plugins_deferred",
                            "Fleet will continue the interrupted turn with the current tool list. The list changes when Claude next restarts.",
                        ));
                        return Prepared::Skip {
                            generation,
                            mark_applied: false,
                            notices,
                        };
                    }
                }
                restart = Some("Claude must restart to change extension tools");
            }
        } else if let Some(extensions) = extensions {
            set.fingerprint = with_extensions(&set.fingerprint, extensions);
        }
    }
    let same = match &current {
        Some(fp) => *fp == set.fingerprint,
        None => set.roots.is_empty() && set.mcp_servers.is_empty() && managed_names.is_empty(),
    };
    if same && restart.is_none() {
        discard_change(change).await;
        return if notices.is_empty() {
            Prepared::Current { generation }
        } else {
            Prepared::Skip {
                generation,
                mark_applied: true,
                notices,
            }
        };
    }
    if claude && let Some(staged) = &change {
        match staged.claude_roots(&live.plugins.claude_launch_links) {
            Some(roots) if roots.len() == set.roots.len() => set.roots = roots,
            _ => restart = Some("Claude must restart to replace loaded plugin directories"),
        }
    }
    Prepared::Switch {
        generation,
        change,
        set,
        notices,
        route_guards: managed.route_guards,
        restart,
    }
}

/// Marks generation `generation` as running and records its fingerprint.
pub(super) fn mark_applied(
    live: &super::index::Live,
    generation: u64,
    fingerprint: Option<String>,
) {
    *live.plugins.fingerprint.lock() = fingerprint;
    if !live.plugins.managed_pending.load(Ordering::Relaxed) {
        live.plugins.applied.store(generation, Ordering::Release);
    }
    live.plugins.evaluated.store(generation, Ordering::Release);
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

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_direct_claude_roots_add_live_and_restart_on_remove_or_change() {
        use crate::{DaemonConfig, test_support::open, test_tempdir::tempdir};
        use fleet_core::{Capabilities, model::HarnessKind, plugins::PluginSource};
        use fleet_harness::{self as fh, HarnessDriver, fake::FakeDriver};
        use serde_json::{from_value, json};
        use std::sync::Arc;
        struct ClaudeFake(FakeDriver);
        #[async_trait::async_trait]
        impl HarnessDriver for ClaudeFake {
            fn kind(&self) -> HarnessKind {
                HarnessKind::Claude
            }
            fn capabilities(&self, a: Option<&str>) -> Capabilities {
                self.0.capabilities(a)
            }
            async fn open(
                &self,
                s: fh::SessionSpec,
                k: fh::EventSink,
            ) -> Result<Arc<dyn fh::HarnessSession>, fh::HarnessError> {
                self.0.open(s, k).await
            }
        }
        let (base, cwd) = (tempdir().unwrap(), tempdir().unwrap());
        let drv = crate::DriverRegistry::new().with(Arc::new(ClaudeFake(FakeDriver::default())));
        let home = crate::config::Paths::new(base.path().join("h"));
        let sup = fleet_proc::Supervisor::new();
        let kd = open(home, DaemonConfig::default(), drv, sup).await.unwrap();
        let pl = &kd.deps.plugins;
        let fx = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        for rel in ["codeword/claude", "agent-plugins/claude-plugins/ud-perf"] {
            let path = fx.join("../fleet-plugins/tests/fixtures").join(rel);
            let src = PluginSource::Path { path, root: None };
            pl.add(src).await.unwrap();
        }
        let tg = crate::plugins::Target::for_kind(HarnessKind::Claude);
        assert!(!tg.links);
        let req = from_value(json!({"harness":{"kind":"claude"},"cwd":cwd.path(),"no_endpoint":true,"plugins":["fleet-codeword"]})).unwrap();
        let ctx = crate::ctx::RequestCtx::internal();
        let sess = kd.sessions.create(&ctx, req).await.unwrap();
        let live = kd.sessions.env.index.live(sess.id).unwrap();
        let roots_dir = kd.deps.paths.plugins.join("roots");
        let is_store_root = |p: &std::path::Path| {
            p.parent() == Some(roots_dir.as_path())
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        };
        let ln = &live.plugins.claude_launch_links;
        assert!(
            ln.len() == 1
                && is_store_root(&ln[0])
                && ln[0].join(".claude-plugin/plugin.json").is_file()
        );
        let caps: Capabilities = from_value(json!({"plugins": true})).unwrap();
        let want = Some("Claude must restart to replace loaded plugin directories");
        let sk = json!({"enable":["ud-perf"],"disable_skills":[{"plugin":"fleet-codeword","skill":"codeword-alpha"}]});
        let mut added_root = None;
        for (raw, er, en) in [
            (json!({"disable":["fleet-codeword"]}), want, 0),
            (json!({"enable":["fleet-codeword","ud-perf"]}), None, 2),
            (json!({"disable":["ud-perf"]}), want, 1),
            (sk, want, 2),
        ] {
            let ch = crate::plugins::SelectionChange::Patch(from_value(raw).unwrap());
            pl.change_session_selection(sess.id, tg, ch).await.unwrap();
            let super::Prepared::Switch {
                generation,
                change,
                set,
                restart,
                ..
            } = super::prepare(&kd.sessions.env, &live, &caps, None, false).await
            else {
                panic!("expected switch")
            };
            assert_eq!((restart, set.roots.len()), (er, en));
            if er.is_none() {
                added_root = set.roots.iter().find(|r| *r != &ln[0]).cloned();
                change.unwrap().commit().await.unwrap();
                super::mark_applied(&live, generation, Some(set.fingerprint));
            }
        }
        let added = added_root.expect("live-added root");
        assert!(is_store_root(&added) && added.join(".claude-plugin/plugin.json").is_file());
        pl.remove("ud-perf").await.unwrap();
        drop(super::prepare(&kd.sessions.env, &live, &caps, None, false).await);
        let gc = pl.gc_older_than(std::time::Duration::ZERO).await.unwrap();
        assert!(
            added.is_dir()
                && added.join(".claude-plugin/plugin.json").is_file()
                && !gc.removed.iter().any(|id| added.ends_with(id.to_hex()))
        );
        kd.sessions.shutdown().await;
        kd.deps.shutdown.cancel();
    }
}
