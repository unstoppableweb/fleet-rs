//! Tier 0 is a strict subset of both Canopy controller profiles.

use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_relay::{
    DeviceKind,
    codec::Value,
    rpc::{RemoteError, codes},
};

use std::sync::Arc;

use crate::{mirror::Mirror, outbound::Prepared};

pub(crate) const STALE: &str = "desktop:session-snapshot-stale";

/// A served answer: a small value, or a shared snapshot answer.
pub(crate) enum Reply {
    Value(Value),
    AcceptedSlack(Value),
    Prepared(Arc<Prepared>),
}

pub(crate) async fn invoke(
    kind: DeviceKind,
    params: &Value,
    mirror: &Mirror,
) -> Result<Reply, RemoteError> {
    if !matches!(kind, DeviceKind::Browser | DeviceKind::Hosted) {
        return Err(unavailable());
    }
    match params.get("channel").and_then(Value::as_str) {
        Some("desktop:session-snapshot") => {
            let args = match params.get("args") {
                Some(Value::Array(args)) if args.len() <= 1 => args.first(),
                None => None,
                _ => return Err(unavailable()),
            };
            let scope = Scope::parse(args)?;
            mirror.snapshot(&scope).await.map(Reply::Prepared)
        }
        Some("desktop:session-snapshot-invalidate") => {
            mirror.invalidate();
            Ok(Reply::Value(Value::Undefined))
        }
        Some("chat:get-transcript-page") if kind == DeviceKind::Hosted => {
            let request = Transcript::parse(params.get("args"))?;
            mirror.transcript(request).await.map(Reply::Prepared)
        }
        _ => Err(unavailable()),
    }
}

pub(crate) const REVISION: u32 = 1;
pub(crate) const MAX_ORDINAL: u64 = (1 << 53) - 1;

pub(crate) struct Transcript {
    pub(crate) scope: Scope,
    pub(crate) chat: Option<SessionId>,
    pub(crate) before: Option<u64>,
}

impl Transcript {
    fn parse(args: Option<&Value>) -> Result<Self, RemoteError> {
        let Some(Value::Array(args)) = args else {
            return Err(unavailable());
        };
        let [Value::Object(fields)] = args.as_slice() else {
            return Err(unavailable());
        };
        let reload = || RemoteError {
            code: None,
            message: "Reload the chat.".into(),
        };
        let mut workspace = None;
        let mut tree = None;
        let mut chat = None;
        let mut before = None;
        let mut revision = None;
        for (key, value) in fields {
            match (key.as_str(), value) {
                ("projectId", Value::String(id)) if workspace.is_none() => {
                    workspace = Some(Filter::parse(id));
                }
                ("worktreeId", Value::String(id)) if tree.is_none() => {
                    tree = Some(worktree_id(id)?);
                }
                ("chatId", Value::String(id)) if chat.is_none() => chat = Some(id),
                ("before", Value::Number(_)) if before.is_none() => {
                    let order = value.to_json().as_u64().ok_or_else(reload)?;
                    if order > MAX_ORDINAL {
                        return Err(reload());
                    }
                    before = Some(order);
                }
                ("transcriptRevision", Value::Number(_)) if revision.is_none() => {
                    revision = Some(value.to_json().as_u64().ok_or_else(reload)?);
                    if revision != Some(u64::from(REVISION)) {
                        return Err(reload());
                    }
                }
                ("before" | "transcriptRevision", _) => return Err(reload()),
                _ => return Err(unavailable()),
            }
        }
        Ok(Self {
            scope: Scope {
                workspace: workspace.ok_or_else(unavailable)?,
                worktree: Filter::Only(tree.ok_or_else(unavailable)?),
                summaries: true,
            },
            chat: chat.ok_or_else(unavailable)?.parse().ok(),
            before,
        })
    }
}

/// One snapshot filter. Ids are parsed before the cache sees them, so a
/// cache key has a fixed size whatever a controller sends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) enum Filter<T> {
    /// No filter: every row.
    #[default]
    All,
    /// Only the rows of this id.
    Only(T),
    /// A string that is not a fleet id: no row matches it.
    Nothing,
}

impl<T: std::str::FromStr> Filter<T> {
    fn parse(id: &str) -> Self {
        id.parse().map_or(Self::Nothing, Self::Only)
    }
}

impl<T: PartialEq> Filter<T> {
    /// Whether a row with this id passes the filter.
    pub(crate) fn admits(&self, id: &T) -> bool {
        match self {
            Self::All => true,
            Self::Only(only) => only == id,
            Self::Nothing => false,
        }
    }
}

// Unknown and other-project IDs get the same empty result.
fn worktree_id(id: &str) -> Result<WorktreeId, RemoteError> {
    // The wt_ form is accepted as input only.
    if id.starts_with("wt_") {
        if id.as_bytes().iter().any(u8::is_ascii_uppercase) {
            return Err(unavailable());
        }
        return id.parse().map_err(|_| unavailable());
    }
    let tree = WorktreeId::from_uuid(id.parse().map_err(|_| unavailable())?);
    let uuid = tree.as_uuid();
    if uuid.hyphenated().encode_lower(&mut [0; 36]) != id
        || !matches!(uuid.get_version_num(), 1..=8)
        || !matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b')
    {
        return Err(unavailable());
    }
    Ok(tree)
}

/// A snapshot request's scope, also the key of its shared answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Scope {
    pub(crate) workspace: Filter<ProjectId>,
    pub(crate) worktree: Filter<WorktreeId>,
    /// `includeChatSummaries`: the answer carries the scope's chat summaries.
    pub(crate) summaries: bool,
}

impl Scope {
    /// No workspace or worktree filter: the whole host's rows.
    pub(crate) fn unscoped(&self) -> bool {
        self.workspace == Filter::All && self.worktree == Filter::All
    }

    pub(crate) fn parse(args: Option<&Value>) -> Result<Self, RemoteError> {
        let fields = match args {
            None | Some(Value::Undefined) => return Ok(Self::default()),
            Some(Value::Object(fields)) => fields,
            _ => return Err(unavailable()),
        };
        let mut scope = Self::default();
        let mut standalone = false;
        for (key, value) in fields {
            match (key.as_str(), value) {
                ("workspaceLocalId", Value::String(id)) => scope.workspace = Filter::parse(id),
                ("worktreeLocalId", Value::String(id)) => {
                    scope.worktree = Filter::Only(worktree_id(id)?);
                }
                ("includeChatSummaries", Value::Bool(summaries)) => scope.summaries = *summaries,
                ("standaloneChatLocalId", Value::String(_)) => standalone = true,
                (
                    "includeChatSummaries"
                    | "workspaceLocalId"
                    | "worktreeLocalId"
                    | "standaloneChatLocalId",
                    Value::Undefined,
                ) => {}
                _ => return Err(unavailable()),
            }
        }
        // Fleet has no standalone chats: a request for one gets no worktree
        // chat's summary.
        scope.summaries &= !standalone;
        Ok(scope)
    }
}

pub(crate) fn unavailable() -> RemoteError {
    RemoteError::new(
        codes::CHANNEL_UNAVAILABLE,
        "This remote channel is not available.",
    )
}
