//! Maps ended fleet turns to Canopy's private telemetry ingest payload.

use std::borrow::Cow;

use fleet_core::event::UsageScope;
use fleet_core::{Timestamp, TurnId};
use serde::Serialize;

use crate::sessions::{EndedTurn, IngestProvider, IngestStatus};

const MAX_TEXT_CHARS: usize = 256;
const MAX_DURATION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

/// Builds one compact request body for a batch of turns from one project and
/// worktree pair. Turns without a supported provider are omitted.
pub(super) fn body(turns: &[EndedTurn], project_name: &str) -> Result<String, serde_json::Error> {
    let first = turns.iter().find(|turn| turn.provider.is_some());
    let project = first.and_then(|turn| turn.project);
    let worktree = first.and_then(|turn| turn.worktree);

    let mut wire_turns = Vec::with_capacity(turns.len());
    for turn in turns {
        if let Some(mapped) = map_turn(turn)? {
            wire_turns.push(mapped);
        }
    }

    let payload = Payload {
        share_scope: "private",
        workspace: Workspace {
            client_local_id: project.map_or_else(
                || Cow::Borrowed("fleet-cwd"),
                |id| Cow::Owned(id.to_string()),
            ),
            name: if project.is_some() {
                clip(project_name)
            } else {
                Cow::Borrowed("")
            },
            kind: if project.is_some() {
                "single-repo"
            } else {
                "cowork"
            },
            worktrees: [Worktree {
                client_local_id: worktree
                    .map_or_else(|| Cow::Borrowed("cwd"), |id| Cow::Owned(id.to_string())),
                branch_name: "",
                turns: wire_turns,
            }],
        },
    };

    serde_json::to_string(&payload)
}

fn map_turn(turn: &EndedTurn) -> Result<Option<WireTurn<'_>>, serde_json::Error> {
    let Some(provider) = turn.provider else {
        return Ok(None);
    };

    let usage = turn
        .usage
        .as_ref()
        .filter(|usage| usage.scope == UsageScope::Turn);
    let duration_ms = turn
        .ended_at
        .as_millis()
        .checked_sub(turn.started_at.as_millis())
        .filter(|duration| (0..=MAX_DURATION_MS).contains(duration))
        .and_then(|duration| u64::try_from(duration).ok());

    Ok(Some(WireTurn {
        client_turn_id: &turn.turn,
        event_type: if turn.worktree.is_some() {
            "worktree_chat"
        } else {
            "standalone_chat"
        },
        status: status_name(turn.status),
        provider: provider_name(provider),
        label: if turn.worktree.is_some() {
            "Code Chat"
        } else {
            "Cowork Chat"
        },
        model: turn.model.as_deref().map(clip),
        started_at: rfc3339_millis(turn.started_at)?,
        completed_at: rfc3339_millis(turn.ended_at)?,
        duration_ms,
        tokens: usage.map(|usage| Tokens {
            input: usage.input_tokens,
            output: usage.output_tokens,
            cache_read_input: usage.cache_read_tokens,
            cache_creation_input: usage.cache_write_tokens,
        }),
        total_cost_usd: usage
            .and_then(|usage| usage.cost_usd)
            .filter(|cost| cost.is_finite() && *cost >= 0.0),
        sub_agent_count: (turn.delegations > 0).then_some(turn.delegations),
    }))
}

fn status_name(status: IngestStatus) -> &'static str {
    match status {
        IngestStatus::Success => "success",
        IngestStatus::Failure => "failure",
        IngestStatus::Interrupted => "interrupted",
        IngestStatus::Cancelled => "cancelled",
    }
}

const fn provider_name(provider: IngestProvider) -> &'static str {
    match provider {
        IngestProvider::Claude => "claude",
        IngestProvider::Codex => "codex",
    }
}

/// `timestamp` as RFC 3339 in UTC with milliseconds
/// (`2023-11-14T22:13:20.000Z`), for years 0 to 9999. The civil date and
/// time are counted from the Unix epoch, so the whole of year 9999 fits (a
/// `jiff::Timestamp` stops a day short of it).
fn rfc3339_millis(timestamp: Timestamp) -> Result<String, serde_json::Error> {
    let datetime = jiff::civil::date(1970, 1, 1)
        .at(0, 0, 0, 0)
        .checked_add(jiff::SignedDuration::from_millis(timestamp.as_millis()))
        .ok()
        .filter(|datetime| datetime.year() >= 0)
        .ok_or_else(|| {
            <serde_json::Error as serde::ser::Error>::custom(
                "timestamp is outside the RFC 3339 year range",
            )
        })?;
    Ok(datetime.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
}

fn clip(value: &str) -> Cow<'_, str> {
    value.char_indices().nth(MAX_TEXT_CHARS).map_or_else(
        || Cow::Borrowed(value),
        |(end, _)| Cow::Owned(value[..end].to_owned()),
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Payload<'a> {
    share_scope: &'static str,
    workspace: Workspace<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Workspace<'a> {
    client_local_id: Cow<'a, str>,
    name: Cow<'a, str>,
    #[serde(rename = "workspaceType")]
    kind: &'static str,
    worktrees: [Worktree<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Worktree<'a> {
    client_local_id: Cow<'a, str>,
    branch_name: &'static str,
    turns: Vec<WireTurn<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WireTurn<'a> {
    client_turn_id: &'a TurnId,
    event_type: &'static str,
    status: &'static str,
    provider: &'static str,
    label: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<Cow<'a, str>>,
    started_at: String,
    completed_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens: Option<Tokens>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sub_agent_count: Option<u32>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tokens {
    input: u64,
    output: u64,
    cache_read_input: u64,
    cache_creation_input: u64,
}
