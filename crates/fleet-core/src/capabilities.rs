//! What a harness can do. Orchestration reads these; it never branches on the
//! harness name.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::model::PermissionMode;

/// Capability set reported by a harness driver for a given agent.
///
/// Every field defaults to "not supported" so older serialized values decode
/// and new capabilities are opt-in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Capabilities {
    /// New user input can be injected into a running turn.
    pub steer_mid_turn: bool,
    /// A running turn can be interrupted while keeping the session.
    pub interrupt: bool,
    /// A parked/restarted session can be resumed from its native ref.
    pub resume: bool,
    /// A session can be forked into a new one sharing history.
    pub fork: bool,
    /// The session's conversation can be compacted on request
    /// (`HarnessSession::compact`, `compact_session`).
    pub compact: bool,
    /// A requested compaction takes instructions for its summary.
    pub compact_instructions: bool,
    /// The agent has its own native subagent mechanism (fleet may disable it
    /// in favor of fleet delegation).
    pub native_subagents: bool,
    /// Fleet tools can be served in-band over the harness's own channel
    /// (Claude SDK MCP, Codex dynamic tools) with no extra process.
    pub in_band_tools: bool,
    /// The agent can connect to stdio MCP servers.
    pub mcp_stdio: bool,
    /// The agent can connect to HTTP MCP servers.
    pub mcp_http: bool,
    /// The agent publishes plan/todo updates.
    pub plan_updates: bool,
    /// The model can be chosen per session.
    pub model_select: bool,
    /// The reasoning effort can be chosen per session and changed between
    /// turns (`SessionSpec::reasoning_effort`, `update_session_settings`).
    pub reasoning_effort: bool,
    /// Inference speed can be selected per session, effective next turn.
    pub speed: bool,
    /// Plugins/skills can be injected.
    pub plugins: bool,
    /// The harness accepts endpoint (base URL) routing.
    pub endpoint_routing: bool,
    /// Files can be attached to a message (`TurnInput::attachments`): the
    /// agent gets each one at least as a path it can read.
    pub attachments: bool,
    /// Attached images reach the model as images (Claude image blocks, Codex
    /// local images, ACP image blocks) rather than as paths only.
    pub image_input: bool,
    /// `SessionSpec::system_prompt_append` reaches the agent's system prompt
    /// for a new session (Claude `--append-system-prompt`, an ACP agent's
    /// advertised `_meta` append), and a restored session keeps it.
    pub system_prompt: bool,
    /// How usage is reported.
    pub usage: UsageReporting,
    /// Permission modes the harness can enforce.
    pub permission_modes: Vec<PermissionMode>,
    /// How many sessions one harness process can host (1 = process per
    /// session). Used by the admission controller.
    pub sessions_per_process: u32,
    /// The account plan the agent reported for this session (`agy`'s
    /// `_meta.antigravity.tier`). Account data to show, not a feature: no
    /// decision reads it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account_plan: Option<Box<AccountPlan>>,
}

/// An account's plan as the agent names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountPlan {
    /// The plan's display name.
    pub name: CompactString,
    /// The agent's id for the plan; empty when it gave none.
    #[serde(default, skip_serializing_if = "CompactString::is_empty")]
    pub id: CompactString,
}

/// How a harness reports usage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageReporting {
    /// No usage information.
    #[default]
    None,
    /// Per-turn counters.
    PerTurn,
    /// Cumulative counters.
    Cumulative,
}

/// One harness-specific launch choice: ACP select or a native subagent override.
///
/// The session row flattens this slot, and flattening slows each encode and
/// decode. Add the next optional launch choice as a variant here; never add a
/// second flattened field to the row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum HarnessSelection {
    #[serde(rename = "select")]
    Acp(SelectChoice),
    #[serde(rename = "disable_native_subagents")]
    DisableNativeSubagents(bool),
}

impl HarnessSelection {
    pub fn from_parts(
        select: Option<SelectChoice>,
        disable: Option<bool>,
    ) -> Result<Option<Box<Self>>, &'static str> {
        match (select, disable) {
            (Some(_), Some(_)) => Err("select and disable_native_subagents are mutually exclusive"),
            (Some(choice), None) => Ok(Some(Box::new(Self::Acp(choice)))),
            (None, Some(value)) => Ok(Some(Box::new(Self::DisableNativeSubagents(value)))),
            (None, None) => Ok(None),
        }
    }

    pub fn deserialize_flat<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Box<Self>>, D::Error> {
        use serde::de::Error as _;
        #[derive(Deserialize)]
        struct Fields {
            #[serde(default, deserialize_with = "acp")]
            select: Option<SelectChoice>,
            #[serde(default, deserialize_with = "native")]
            disable_native_subagents: Option<bool>,
        }
        fn acp<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<SelectChoice>, D::Error> {
            SelectChoice::deserialize(de)
                .map(Some)
                .map_err(|err| D::Error::custom(format!("invalid select: {err}")))
        }
        fn native<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<bool>, D::Error> {
            bool::deserialize(de)
                .map(Some)
                .map_err(|err| D::Error::custom(format!("invalid disable_native_subagents: {err}")))
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::from_parts(fields.select, fields.disable_native_subagents).map_err(D::Error::custom)
    }

    #[must_use]
    pub fn acp(&self) -> Option<&SelectChoice> {
        match self {
            Self::Acp(choice) => Some(choice),
            Self::DisableNativeSubagents(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectChoice {
    pub id: String,
    pub value: String,
}

impl SelectChoice {
    #[must_use]
    pub fn offered_by(&self, options: &[SelectOptionInfo]) -> bool {
        options.iter().any(|option| {
            option.id == self.id && option.values.iter().any(|entry| entry.id == self.value)
        })
    }
}

/// A non-reserved select option advertised by an ACP agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectOptionInfo {
    /// ACP option ID.
    pub id: String,
    /// Label for pickers.
    pub name: String,
    /// Choices advertised for this route.
    pub values: Vec<SelectValueInfo>,
    /// The default from a fresh session, if it appears in `values`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_value: Option<String>,
}

/// One advertised choice, with its exact ACP value ID and display name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectValueInfo {
    pub id: String,
    pub name: String,
}

/// One model a harness can run, for pickers (`list_harnesses`).
///
/// The list is advisory: a harness also accepts model ids it does not list
/// (a newer model, a custom alias), so pickers offer a free-text id too.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    /// What a session passes as its `model`.
    pub id: CompactString,
    /// Name for pickers.
    pub name: String,
    /// One line about the model; empty when the harness gives none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Whether the harness uses this model when none is chosen.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_default: bool,
    /// Reasoning-effort levels the model accepts, weakest first. Empty when
    /// the model has no effort setting (or the harness does not say).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub efforts: Vec<CompactString>,
    /// The effort the model runs at when none is chosen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<CompactString>,
    /// Selectable speeds; ultrafast requires affirmative account metadata.
    /// Empty means the harness does not list speeds for this model.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speed_levels: Vec<crate::SessionSpeed>,
}

impl ModelInfo {
    /// A model with no description and no effort levels.
    #[must_use]
    pub fn new(id: impl Into<CompactString>, name: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            description: String::new(),
            is_default: false,
            efforts: Vec::new(),
            default_effort: None,
            speed_levels: Vec::new(),
        }
    }

    /// Sets the one-line description.
    #[must_use]
    pub fn describe(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the effort levels, weakest first.
    #[must_use]
    pub fn with_efforts<I, S>(mut self, levels: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<CompactString>,
    {
        self.efforts = levels.into_iter().map(Into::into).collect();
        self
    }

    /// Marks the harness's default model.
    #[must_use]
    pub const fn default_model(mut self) -> Self {
        self.is_default = true;
        self
    }
}
