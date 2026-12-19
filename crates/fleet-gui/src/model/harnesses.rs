//! What the session pickers offer: the daemon's harnesses with their models and
//! reasoning efforts (`list_harnesses`), flattened to one entry per thing a
//! session can run. Pure Rust: no GPUI.
//!
//! The catalog is advisory. A harness also accepts model ids it does not list
//! (a newer model, an alias), so the pickers keep a free-text id next to the
//! list; and until the daemon has answered (or when it is too old to know
//! models at all) the pickers fall back to what the model knows without it.

use compact_str::CompactString;
use fleet_core::capabilities::{ModelInfo, SelectOptionInfo};
use fleet_core::endpoint::AntigravityPreset;
use fleet_core::event::TurnOutcome;
use fleet_core::model::{HarnessKind, HarnessRef, SessionState};
use fleet_core::{Capabilities, EndpointId, Timestamp};
use fleet_protocol::HarnessInfo;

use super::SessionRow;

/// The ACP agent id of the Antigravity preset (`fleet-harness-acp`'s
/// `ANTIGRAVITY_ID`; the GUI does not depend on harness crates).
pub const ANTIGRAVITY: &str = "antigravity";

/// The start of fleet's own text for an ACP `HarnessError::Auth` failure
/// (`fleet-harness-acp`'s `session.rs`): a refused turn's failure message
/// begins with it. Failure text only sets the sign-in state; none of it is
/// ever shown as a command.
pub(super) const AUTH_FAILURE: &str = "the agent requires authentication";

/// The start of a session's reason when its open was refused for want of a
/// sign-in: the daemon's `failed to start: ` (`sessions/open.rs`) and then
/// [`AUTH_FAILURE`].
const START_REFUSED: &str = "failed to start: the agent requires authentication";

/// What the sessions show of the Antigravity agent's sign-in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AgentSignIn {
    /// No session has shown it.
    #[default]
    Unknown,
    /// The newest evidence is a refusal: a start or a turn refused because
    /// the agent wants a sign-in.
    Needed,
    /// The newest evidence is a turn that completed.
    Accepted,
}

/// What a turn's outcome shows of the sign-in: a completed turn shows the
/// agent accepted it, a turn refused with fleet's auth text shows it did
/// not. An interrupted turn, a limit or another failure shows nothing.
#[must_use]
pub(super) fn turn_sign_in(outcome: &TurnOutcome) -> Option<AgentSignIn> {
    match outcome {
        TurnOutcome::Completed => Some(AgentSignIn::Accepted),
        TurnOutcome::Failed { message, .. } if message.starts_with(AUTH_FAILURE) => {
            Some(AgentSignIn::Needed)
        }
        _ => None,
    }
}

pub(crate) fn is_antigravity(harness: &HarnessRef) -> bool {
    harness.kind == HarnessKind::Acp && harness.agent.as_deref() == Some(ANTIGRAVITY)
}

/// Native Antigravity's newest sign-in evidence, kept as rows arrive so
/// the Settings page reads it without a scan. Evidence is history: a later
/// row that no longer carries it (a cancelled retry replaced the refused
/// turn, the session was removed) does not take it back, and a re-list keeps
/// it ([`Self::carry`]); only newer evidence replaces it, for as long as the
/// app runs. One time base: a turn counts at its end time
/// (`LastTurn.ended_at`), which a listing and the row the daemon publishes
/// after each turn both carry; the `TurnEnded` event's own time is later
/// and is not used. O(1) per change, so a full listing builds it in one
/// pass.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct SignInWatch {
    newest: Option<(Timestamp, AgentSignIn)>,
}

impl SignInWatch {
    /// Takes in a session row as it now is: a refused start (at the failure)
    /// and its last turn's evidence (when the turn ended).
    pub(super) fn observe(&mut self, row: &SessionRow) {
        if row.endpoint.is_some() || !is_antigravity(&row.harness) {
            return;
        }
        if matches!(&row.state, SessionState::Failed { reason } if reason.starts_with(START_REFUSED))
        {
            self.take(row.last_active_at, AgentSignIn::Needed);
        }
        if let Some((at, seen)) = row.last_turn_sign_in {
            self.take(at, seen);
        }
    }

    /// Keeps `old`'s evidence through a re-list: a listing only holds each
    /// session's current row (a cancelled retry has replaced a refused
    /// turn), so it may add newer evidence but never drop the kept one.
    pub(super) fn carry(&mut self, old: Self) {
        if let Some((at, seen)) = old.newest {
            self.take(at, seen);
        }
    }

    /// The sign-in state.
    pub(super) fn state(&self) -> AgentSignIn {
        self.newest.map_or(AgentSignIn::Unknown, |(_, seen)| seen)
    }

    /// Keeps the newer evidence; a refusal wins a tie.
    fn take(&mut self, at: Timestamp, seen: AgentSignIn) {
        let rank = |(at, seen): (Timestamp, AgentSignIn)| (at, seen == AgentSignIn::Needed);
        if self.newest.is_none_or(|old| rank(old) < rank((at, seen))) {
            self.newest = Some((at, seen));
        }
    }
}

/// One thing a session can run: a harness family, or one agent of one.
#[derive(Debug, Clone, PartialEq)]
pub struct HarnessEntry {
    /// What a new session is created with.
    pub harness: HarnessRef,
    /// Name for pickers.
    pub label: String,
    /// A known reason this agent cannot run.
    pub unavailable_reason: Option<String>,
    pub antigravity_preset: Option<AntigravityPreset>,
    /// What the daemon says it can do.
    pub caps: Capabilities,
    /// The models on offer, default first when the harness names one.
    pub models: Vec<ModelInfo>,
    pub select_options: Vec<SelectOptionInfo>,
    /// The reasoning efforts the harness accepts whatever the model, when it
    /// has a fixed set (empty from a daemon that does not say).
    pub effort_levels: Vec<CompactString>,
}

impl HarnessEntry {
    /// The model a session without a choice runs, if the harness says.
    #[must_use]
    pub fn default_model(&self) -> Option<&ModelInfo> {
        self.models.iter().find(|m| m.is_default)
    }

    /// The listed model `id`, if there is one.
    #[must_use]
    pub fn model(&self, id: &str) -> Option<&ModelInfo> {
        self.models.iter().find(|m| m.id == id)
    }

    /// The reasoning efforts available with `model` (`None`: the default
    /// model), weakest first.
    ///
    /// "Default" means the harness's own default model: the levels that model
    /// lists. When the catalog names none as the default (or the daemon lists
    /// no models, as Codex does while its list is unavailable) the levels the
    /// harness accepts whatever the model apply, else those of the first
    /// listed model. A model the list does not know (typed in) may be a newer
    /// sibling of a listed one: it is offered every level the listed models
    /// have, else the harness's own.
    #[must_use]
    pub fn efforts(&self, model: Option<&str>) -> Vec<CompactString> {
        if !self.caps.reasoning_effort {
            return Vec::new();
        }
        match model {
            Some(id) => self.model(id).map_or_else(
                || {
                    let mut all: Vec<CompactString> = Vec::new();
                    for level in self.models.iter().flat_map(|m| &m.efforts) {
                        if !all.contains(level) {
                            all.push(level.clone());
                        }
                    }
                    if all.is_empty() {
                        self.effort_levels.clone()
                    } else {
                        all
                    }
                },
                |m| m.efforts.clone(),
            ),
            None => match self.default_model() {
                Some(m) => m.efforts.clone(),
                None if !self.effort_levels.is_empty() => self.effort_levels.clone(),
                None => self
                    .models
                    .first()
                    .map(|m| m.efforts.clone())
                    .unwrap_or_default(),
            },
        }
    }
}

/// The harnesses the daemon listed, as the pickers use them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HarnessCatalog {
    entries: Vec<HarnessEntry>,
    routed: Vec<RoutedEntries>,
    loaded: bool,
    /// The daemon can change an existing session's model and effort
    /// (`update_session_settings` is in its manifest).
    can_update_sessions: bool,
    /// The daemon can change an existing session's permission mode (it
    /// advertises `update_session_settings.permission_mode`).
    can_switch_modes: bool,
    /// The daemon honours per-session speed selection.
    can_set_speed: bool,
    can_handoff: bool,
    pub(crate) select_source: Option<crate::bridge::SelectSource>,
    pub(crate) awaiting_refresh: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct RoutedEntries {
    default_endpoint: Option<EndpointId>,
    unknown: HarnessEntry,
    entries: Vec<(EndpointId, HarnessEntry)>,
}

impl HarnessCatalog {
    /// The catalog of a daemon's `list_harnesses` answer. A family with
    /// agents contributes one entry per agent (ACP), any other one entry.
    #[must_use]
    pub fn from_list(list: Vec<HarnessInfo>, can_update_sessions: bool) -> Self {
        let mut entries = Vec::new();
        let mut routed = Vec::new();
        for info in list {
            if info.agents.is_empty() {
                // An ACP family with no configured agent cannot run anything.
                if info.kind == HarnessKind::Acp {
                    continue;
                }
                entries.push(HarnessEntry {
                    harness: HarnessRef::new(info.kind),
                    label: family_label(info.kind).to_owned(),
                    unavailable_reason: None,
                    antigravity_preset: None,
                    caps: info.capabilities,
                    models: info.models,
                    select_options: Vec::new(),
                    effort_levels: info.effort_levels,
                });
                continue;
            }
            for agent in info.agents {
                let entry = HarnessEntry {
                    harness: HarnessRef {
                        kind: info.kind,
                        agent: Some(agent.id.as_str().into()),
                    },
                    label: agent.display_name,
                    unavailable_reason: agent.unavailable_reason,
                    antigravity_preset: agent.antigravity_preset,
                    caps: agent.capabilities,
                    models: agent.models,
                    select_options: agent.select_options,
                    effort_levels: agent.effort_levels,
                };
                if let Some(catalogs) = agent.routed_catalogs {
                    let mut unknown = entry.clone();
                    unknown.select_options.clear();
                    if !catalogs.shared_models {
                        unknown.models.clear();
                        unknown.effort_levels.clear();
                        unknown.caps.reasoning_effort = false;
                    }
                    routed.push(RoutedEntries {
                        default_endpoint: catalogs.default_endpoint,
                        entries: catalogs
                            .routes
                            .into_iter()
                            .map(|route| {
                                let mut entry = unknown.clone();
                                entry.models = route.models;
                                entry.select_options = route.select_options;
                                entry.caps.reasoning_effort = route.reasoning_effort;
                                (route.endpoint, entry)
                            })
                            .collect(),
                        unknown,
                    });
                }
                entries.push(entry);
            }
        }
        Self {
            entries,
            routed,
            loaded: true,
            can_update_sessions,
            can_switch_modes: false,
            can_set_speed: false,
            can_handoff: false,
            select_source: None,
            awaiting_refresh: false,
        }
    }

    #[must_use]
    pub(crate) fn with_routed_select(
        mut self,
        source: crate::bridge::SelectSource,
        manifest: &fleet_protocol::Manifest,
    ) -> Self {
        self.select_source = Self::supports_select(manifest).then_some(source);
        self
    }

    pub(crate) fn supports_select(manifest: &fleet_protocol::Manifest) -> bool {
        use fleet_protocol::handshake::feature;
        manifest.has_feature(feature::SESSION_SELECT)
            && manifest.has_feature(feature::SESSION_ROUTED_SELECT)
    }

    /// Says whether the daemon can change a session's permission mode.
    #[must_use]
    pub const fn with_mode_switching(mut self, can: bool) -> Self {
        self.can_switch_modes = can;
        self
    }

    /// Whether the daemon can change a session's permission mode.
    #[must_use]
    pub const fn can_switch_modes(&self) -> bool {
        self.can_switch_modes
    }

    /// Says whether the daemon supports per-session speed settings.
    #[must_use]
    pub const fn with_speed_selection(mut self, can: bool) -> Self {
        self.can_set_speed = can;
        self
    }

    /// Whether the daemon honours speed settings.
    #[must_use]
    pub const fn can_set_speed(&self) -> bool {
        self.can_set_speed
    }

    /// Records whether the daemon negotiated `session.handoff`.
    #[must_use]
    pub const fn with_handoff(mut self, can: bool) -> Self {
        self.can_handoff = can;
        self
    }

    /// Whether the daemon can queue a session's harness change.
    #[must_use]
    pub const fn can_handoff(&self) -> bool {
        self.can_handoff
    }

    /// Whether the daemon has answered.
    #[must_use]
    pub const fn is_loaded(&self) -> bool {
        self.loaded
    }

    /// Whether the daemon can change a session's model and effort.
    #[must_use]
    pub const fn can_update_sessions(&self) -> bool {
        self.can_update_sessions
    }

    /// What a picker lists: every entry, except the scripted test harness
    /// unless `dev` (a launch option) asks for it.
    pub fn choices(&self, dev: bool) -> impl Iterator<Item = &HarnessEntry> {
        self.entries
            .iter()
            .filter(move |e| dev || e.harness.kind != HarnessKind::Fake)
    }

    /// The entry for `harness`, if the daemon listed it.
    #[must_use]
    pub fn entry(&self, harness: &HarnessRef) -> Option<&HarnessEntry> {
        self.entries.iter().find(|e| e.harness == *harness)
    }

    /// The catalog label, or the agent ID or family name if it is no longer listed.
    pub(crate) fn label<'a>(&'a self, harness: &'a HarnessRef) -> &'a str {
        self.entry(harness).map_or_else(
            || {
                harness
                    .agent
                    .as_deref()
                    .unwrap_or_else(|| family_label(harness.kind))
            },
            |entry| entry.label.as_str(),
        )
    }

    /// The endpoint a new session will get from the daemon's default route.
    #[must_use]
    pub fn default_endpoint(&self, harness: &HarnessRef) -> Option<EndpointId> {
        self.routed
            .iter()
            .find(|route| route.unknown.harness == *harness)
            .and_then(|route| route.default_endpoint)
    }

    /// Whether `endpoint` is one of the routes the daemon lists for
    /// `harness` (a handoff keeps a session's endpoint only then).
    #[must_use]
    pub fn serves(&self, harness: &HarnessRef, endpoint: EndpointId) -> bool {
        self.routed
            .iter()
            .find(|route| route.unknown.harness == *harness)
            .is_some_and(|route| route.entries.iter().any(|(id, _)| *id == endpoint))
    }

    /// The session's own route catalog, not the current default route.
    #[must_use]
    pub fn entry_for_session(
        &self,
        harness: &HarnessRef,
        endpoint: Option<EndpointId>,
    ) -> Option<&HarnessEntry> {
        if let Some(endpoint) = endpoint
            && let Some(route) = self
                .routed
                .iter()
                .find(|route| route.unknown.harness == *harness)
        {
            return Some(
                route
                    .entries
                    .iter()
                    .find(|(id, _)| *id == endpoint)
                    .map_or(&route.unknown, |(_, entry)| entry),
            );
        }
        self.entry(harness)
    }
}

/// The picker name of a harness family.
#[must_use]
pub const fn family_label(kind: HarnessKind) -> &'static str {
    match kind {
        HarnessKind::Claude => "Claude",
        HarnessKind::Codex => "Codex",
        HarnessKind::Acp => "ACP",
        HarnessKind::Fake => "Fake",
    }
}

/// How an effort level reads in a menu: `xhigh` is "Extra high".
#[must_use]
pub fn effort_label(level: &str) -> String {
    match level {
        "xhigh" => "Extra high".to_owned(),
        other => {
            let mut chars = other.chars();
            chars
                .next()
                .map(|c| c.to_uppercase().chain(chars).collect())
                .unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_protocol::HarnessAgentInfo;

    use super::*;

    #[test]
    fn cold_select_route_keeps_shared_models_and_effort() {
        let mut harnesses = list();
        let agent = &mut harnesses[1].agents[0];
        agent.capabilities.reasoning_effort = true;
        agent.routed_catalogs = serde_json::from_value(serde_json::json!({
            "shared_models": true,
            "routes": [{"endpoint": EndpointId::new(), "reasoning_effort": true, "select_options": [
                {"id": "extra", "name": "Extra", "values": [{"id": "small", "name": "Small"}]}
            ]}]
        }))
        .expect("valid routed catalog");
        let harness = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("gemini".into()),
        };
        let catalog = HarnessCatalog::from_list(harnesses, true);
        let entry = catalog
            .entry_for_session(&harness, Some(EndpointId::new()))
            .expect("known harness");
        assert_eq!(entry.models[0].id, "flash");
        assert!(entry.caps.reasoning_effort);
    }

    fn caps(model: bool, effort: bool) -> Capabilities {
        Capabilities {
            model_select: model,
            reasoning_effort: effort,
            ..Capabilities::default()
        }
    }

    fn list() -> Vec<HarnessInfo> {
        let levels = ["low", "medium", "high"];
        vec![
            HarnessInfo {
                kind: HarnessKind::Claude,
                agents: Vec::new(),
                effort_levels: Vec::new(),
                default_agent: None,
                capabilities: caps(true, true),
                models: vec![
                    ModelInfo::new("opus", "Opus")
                        .with_efforts(levels)
                        .default_model(),
                    ModelInfo::new("haiku", "Haiku"),
                ],
            },
            HarnessInfo {
                kind: HarnessKind::Acp,
                agents: vec![
                    HarnessAgentInfo {
                        select_options: Vec::new(),
                        unavailable_reason: None,
                        antigravity_preset: None,
                        id: "gemini".into(),
                        display_name: "Gemini".into(),
                        effort_levels: Vec::new(),
                        capabilities: caps(true, false),
                        models: vec![ModelInfo::new("flash", "Flash")],
                        routed_catalogs: None,
                    },
                    HarnessAgentInfo {
                        select_options: Vec::new(),
                        unavailable_reason: None,
                        antigravity_preset: None,
                        id: "other".into(),
                        display_name: "Other".into(),
                        effort_levels: Vec::new(),
                        capabilities: caps(false, false),
                        models: Vec::new(),
                        routed_catalogs: None,
                    },
                ],
                effort_levels: Vec::new(),
                default_agent: None,
                capabilities: caps(false, false),
                models: Vec::new(),
            },
            // No agent configured: nothing to run.
            HarnessInfo {
                kind: HarnessKind::Acp,
                agents: Vec::new(),
                effort_levels: Vec::new(),
                default_agent: None,
                capabilities: caps(false, false),
                models: Vec::new(),
            },
            HarnessInfo {
                kind: HarnessKind::Fake,
                agents: Vec::new(),
                effort_levels: Vec::new(),
                default_agent: None,
                capabilities: caps(true, true),
                models: Vec::new(),
            },
        ]
    }

    #[test]
    fn families_and_agents_flatten_to_one_entry_each() {
        let catalog = HarnessCatalog::from_list(list(), true);
        assert!(catalog.is_loaded() && catalog.can_update_sessions());
        let labels: Vec<&str> = catalog.choices(true).map(|e| e.label.as_str()).collect();
        assert_eq!(labels, ["Claude", "Gemini", "Other", "Fake"]);
        let gemini = HarnessRef {
            kind: HarnessKind::Acp,
            agent: Some("gemini".into()),
        };
        assert_eq!(catalog.entry(&gemini).map(|e| e.models.len()), Some(1));
    }

    #[test]
    fn the_scripted_harness_is_listed_only_when_asked_for() {
        let catalog = HarnessCatalog::from_list(list(), true);
        let labels: Vec<&str> = catalog.choices(false).map(|e| e.label.as_str()).collect();
        assert_eq!(labels, ["Claude", "Gemini", "Other"]);
        assert_eq!(catalog.choices(true).count(), 4);
    }

    #[test]
    fn efforts_follow_the_chosen_model_and_the_harness_capability() {
        let catalog = HarnessCatalog::from_list(list(), true);
        let claude = catalog
            .entry(&HarnessRef::new(HarnessKind::Claude))
            .unwrap();
        assert_eq!(claude.efforts(Some("opus")), ["low", "medium", "high"]);
        assert!(
            claude.efforts(Some("haiku")).is_empty(),
            "no effort setting"
        );
        // "Default" resolves to the default model.
        assert_eq!(claude.efforts(None), ["low", "medium", "high"]);
        // A typed-in model is offered every level any listed model has.
        assert_eq!(claude.efforts(Some("opus-next")), ["low", "medium", "high"]);
        // A harness that cannot set an effort offers none, whatever the model.
        let gemini = catalog
            .entry(&HarnessRef {
                kind: HarnessKind::Acp,
                agent: Some("gemini".into()),
            })
            .unwrap();
        assert!(
            gemini.efforts(Some("flash")).is_empty(),
            "no effort capability"
        );
    }

    #[test]
    fn effort_levels_read_as_words() {
        assert_eq!(effort_label("low"), "Low");
        assert_eq!(effort_label("xhigh"), "Extra high");
        assert_eq!(effort_label("max"), "Max");
        assert_eq!(effort_label(""), "");
    }
}
