//! Server → client notifications, decoded leniently.
//!
//! [`decode`] turns `(method, params)` into a typed [`Notification`]. Methods
//! in the pinned schema that the adapter deliberately ignores become
//! [`Notification::Ignored`]; methods that are not in the schema become
//! [`Notification::Unknown`] (captured with their params so the normalizer can
//! report them). A *known* method whose params fail to decode is a
//! [`DecodeError`], which the caller reports as a warning rather than dropping
//! silently.

use std::borrow::Cow;

use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use super::envelope::RequestId;
use super::items::{FileUpdateChange, ThreadItem};
use super::methods::{NotificationClass, classify_notification, notification as m};
use super::requests::{TurnError, TurnInfo};

#[expect(
    clippy::zero_sized_map_values,
    reason = "Serde flattens unknown object fields into a map; only their presence matters"
)]
#[derive(Debug, Clone, Deserialize)]
#[serde(transparent)]
struct UnrepresentedPlanFields(std::collections::BTreeMap<String, serde::de::IgnoredAny>);

/// Params of a text-delta notification. Borrows from the frame when possible.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Delta<'a> {
    #[serde(borrow, default)]
    pub(crate) turn_id: Option<Cow<'a, str>>,
    /// Item the delta belongs to.
    #[serde(borrow)]
    pub item_id: Cow<'a, str>,
    /// The increment.
    #[serde(borrow, default)]
    pub delta: Cow<'a, str>,
    /// Reasoning summary part index (summary deltas only).
    #[serde(default)]
    pub summary_index: Option<u32>,
}

/// One step of a `turn/plan/updated` plan.
#[derive(Debug, Clone, Deserialize)]
pub struct PlanStep {
    /// Step text.
    #[serde(default)]
    pub step: String,
    /// `pending`, `inProgress` or `completed`.
    #[serde(default)]
    pub status: String,
    #[serde(flatten)]
    extra: UnrepresentedPlanFields,
}

impl PlanStep {
    fn fully_represented(&self) -> bool {
        self.extra.0.is_empty()
            && matches!(self.status.as_str(), "pending" | "inProgress" | "completed")
    }
}

/// Token counters of one request or the whole thread.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenBreakdown {
    /// Input tokens (cached tokens included).
    #[serde(default)]
    pub input_tokens: Option<u64>,
    /// Cached input tokens.
    #[serde(default)]
    pub cached_input_tokens: Option<u64>,
    /// Tokens written to the cache.
    #[serde(default)]
    pub cache_write_input_tokens: Option<u64>,
    /// Output tokens (reasoning included).
    #[serde(default)]
    pub output_tokens: Option<u64>,
    /// Reasoning portion of output.
    #[serde(default)]
    pub reasoning_output_tokens: Option<u64>,
    /// Total tokens.
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

/// `tokenUsage` of `thread/tokenUsage/updated`.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadTokenUsage {
    /// Cumulative for the thread.
    #[serde(default)]
    pub total: TokenBreakdown,
    /// The latest model request.
    #[serde(default)]
    pub last: TokenBreakdown,
    /// Model context window, if known.
    #[serde(default)]
    pub model_context_window: Option<u64>,
}

/// A decoded server notification.
#[derive(Debug, Clone)]
pub enum Notification<'a> {
    /// `turn/started`.
    TurnStarted(TurnInfo),
    /// `turn/completed`.
    TurnCompleted(TurnInfo),
    /// `item/started`.
    ItemStarted(ItemEvent),
    /// `item/completed`.
    ItemCompleted(ItemEvent),
    /// A `contextCompaction` item and its native scope.
    CompactionItem {
        /// Thread owning the item.
        thread_id: String,
        /// Native turn owning the item.
        turn_id: String,
        /// Native item id.
        item_id: String,
        /// Whether this is the completed phase.
        completed: bool,
    },
    /// `item/agentMessage/delta`.
    AgentMessageDelta(Delta<'a>),
    /// `item/reasoning/summaryTextDelta`.
    ReasoningSummaryDelta(Delta<'a>),
    /// `item/reasoning/textDelta`.
    ReasoningTextDelta(Delta<'a>),
    /// `item/reasoning/summaryPartAdded`.
    ReasoningSummaryPartAdded {
        /// Native turn, when reported.
        turn_id: Option<String>,
        /// Reasoning item.
        item_id: String,
        /// Index of the new part.
        summary_index: u32,
    },
    /// `item/commandExecution/outputDelta`.
    CommandOutputDelta(Delta<'a>),
    /// `item/fileChange/outputDelta`.
    FileChangeOutputDelta(Delta<'a>),
    /// `item/fileChange/patchUpdated`.
    FileChangePatchUpdated {
        /// Native turn, when reported.
        turn_id: Option<String>,
        /// File-change item.
        item_id: String,
        /// Current changes.
        changes: Vec<FileUpdateChange>,
    },
    /// `item/mcpToolCall/progress`.
    McpToolProgress {
        /// Native turn, when reported.
        turn_id: Option<String>,
        /// MCP item.
        item_id: String,
        /// Progress message.
        message: String,
    },
    /// `turn/plan/updated`.
    TurnPlanUpdated {
        /// Turn the plan belongs to.
        turn_id: String,
        /// The whole plan.
        plan: Vec<PlanStep>,
        /// Why the plan changed.
        explanation: Option<String>,
        /// The Fleet representation omits a field or an unknown status.
        partial: bool,
    },
    /// `thread/tokenUsage/updated`.
    TokenUsageUpdated {
        /// Turn whose calls produced these counters. Older servers can omit it.
        turn_id: Option<String>,
        /// Thread and latest-request counters.
        usage: ThreadTokenUsage,
    },
    /// `serverRequest/resolved`.
    ServerRequestResolved(RequestId),
    /// `error`.
    Error {
        /// The error.
        error: TurnError,
        /// Whether the server will retry on its own.
        will_retry: bool,
    },
    /// `warning` / `guardianWarning` / `deprecationNotice`.
    Warning {
        /// Notification method.
        method: &'static str,
        /// Text.
        message: String,
    },
    /// `thread/closed`: the server unloaded the thread.
    ThreadClosed,
    /// `thread/compacted`.
    ThreadCompacted,
    /// `model/rerouted`.
    ModelRerouted {
        /// Original model.
        from: String,
        /// Model actually used.
        to: String,
        /// Why.
        reason: String,
    },
    /// A method in the pinned schema that the adapter does not surface.
    Ignored(&'a str),
    /// A method that is not in the pinned schema (or an item type we do not
    /// know inside a known method).
    Unknown {
        /// Method name.
        method: String,
        /// Raw params.
        params: Value,
    },
}

/// A known notification whose params did not decode.
#[derive(Debug, thiserror::Error)]
#[error("cannot decode `{method}` params: {source}")]
pub struct DecodeError {
    /// Method name.
    pub method: String,
    /// Serde failure.
    #[source]
    pub source: serde_json::Error,
}

fn parse<'a, T: Deserialize<'a>>(
    method: &str,
    params: Option<&'a RawValue>,
) -> Result<T, DecodeError> {
    let text = params.map_or("null", |p| p.get());
    serde_json::from_str(text).map_err(|source| DecodeError {
        method: method.to_owned(),
        source,
    })
}

#[derive(Deserialize)]
struct TurnEvent {
    turn: TurnInfo,
}

/// An item and its native turn scope.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemEvent {
    /// Payload of the notification.
    pub item: ThreadItem,
    thread_id: Option<String>,
    /// Native turn id when the provider supplies it.
    pub turn_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartAdded {
    turn_id: Option<String>,
    item_id: String,
    #[serde(default)]
    summary_index: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchUpdated {
    turn_id: Option<String>,
    item_id: String,
    #[serde(default)]
    changes: Vec<FileUpdateChange>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Progress {
    turn_id: Option<String>,
    item_id: String,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlanUpdated {
    #[serde(rename = "threadId")]
    _thread_id: Option<String>,
    #[serde(rename = "conversationId")]
    _conversation_id: Option<String>,
    #[serde(default)]
    turn_id: String,
    #[serde(default)]
    plan: Vec<PlanStep>,
    explanation: Option<String>,
    #[serde(flatten)]
    extra: UnrepresentedPlanFields,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UsageEvent {
    #[serde(default)]
    turn_id: Option<String>,
    token_usage: ThreadTokenUsage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resolved {
    request_id: RequestId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ErrorEvent {
    error: TurnError,
    #[serde(default)]
    will_retry: bool,
}

#[derive(Deserialize)]
struct MessageOnly {
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct DeprecationEvent {
    #[serde(default)]
    summary: String,
    #[serde(default)]
    details: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rerouted {
    #[serde(default)]
    from_model: String,
    #[serde(default)]
    to_model: String,
    #[serde(default)]
    reason: String,
}

/// Decodes one notification.
pub fn decode<'a>(
    method: &'a str,
    params: Option<&'a RawValue>,
) -> Result<Notification<'a>, DecodeError> {
    let note = match method {
        m::TURN_STARTED => Notification::TurnStarted(parse::<TurnEvent>(method, params)?.turn),
        m::TURN_COMPLETED => Notification::TurnCompleted(parse::<TurnEvent>(method, params)?.turn),
        m::ITEM_STARTED | m::ITEM_COMPLETED => {
            let event = parse::<ItemEvent>(method, params)?;
            if let ThreadItem::ContextCompaction { id } = event.item {
                return Ok(match (event.thread_id, event.turn_id) {
                    (Some(thread_id), Some(turn_id))
                        if !thread_id.is_empty() && !turn_id.is_empty() && !id.is_empty() =>
                    {
                        Notification::CompactionItem {
                            thread_id,
                            turn_id,
                            item_id: id,
                            completed: method == m::ITEM_COMPLETED,
                        }
                    }
                    _ => Notification::Ignored(method),
                });
            }
            if matches!(event.item, ThreadItem::Other) {
                return Ok(unknown(method, params));
            }
            if method == m::ITEM_STARTED {
                Notification::ItemStarted(event)
            } else {
                Notification::ItemCompleted(event)
            }
        }
        m::AGENT_MESSAGE_DELTA => Notification::AgentMessageDelta(parse(method, params)?),
        m::REASONING_SUMMARY_DELTA => Notification::ReasoningSummaryDelta(parse(method, params)?),
        m::REASONING_TEXT_DELTA => Notification::ReasoningTextDelta(parse(method, params)?),
        m::COMMAND_OUTPUT_DELTA => Notification::CommandOutputDelta(parse(method, params)?),
        m::FILE_CHANGE_OUTPUT_DELTA => Notification::FileChangeOutputDelta(parse(method, params)?),
        m::REASONING_SUMMARY_PART_ADDED => {
            let p: PartAdded = parse(method, params)?;
            Notification::ReasoningSummaryPartAdded {
                turn_id: p.turn_id,
                item_id: p.item_id,
                summary_index: p.summary_index,
            }
        }
        m::FILE_CHANGE_PATCH_UPDATED => {
            let p: PatchUpdated = parse(method, params)?;
            Notification::FileChangePatchUpdated {
                turn_id: p.turn_id,
                item_id: p.item_id,
                changes: p.changes,
            }
        }
        m::MCP_TOOL_PROGRESS => {
            let p: Progress = parse(method, params)?;
            Notification::McpToolProgress {
                turn_id: p.turn_id,
                item_id: p.item_id,
                message: p.message,
            }
        }
        m::TURN_PLAN_UPDATED => {
            let p: PlanUpdated = parse(method, params)?;
            Notification::TurnPlanUpdated {
                turn_id: p.turn_id,
                partial: !p.extra.0.is_empty()
                    || p.plan.iter().any(|step| !step.fully_represented()),
                plan: p.plan,
                explanation: p.explanation,
            }
        }
        m::TOKEN_USAGE_UPDATED => {
            let event = parse::<UsageEvent>(method, params)?;
            Notification::TokenUsageUpdated {
                turn_id: event.turn_id,
                usage: event.token_usage,
            }
        }
        m::SERVER_REQUEST_RESOLVED => {
            Notification::ServerRequestResolved(parse::<Resolved>(method, params)?.request_id)
        }
        m::ERROR => {
            let p: ErrorEvent = parse(method, params)?;
            Notification::Error {
                error: p.error,
                will_retry: p.will_retry,
            }
        }
        m::WARNING => Notification::Warning {
            method: m::WARNING,
            message: parse::<MessageOnly>(method, params)?.message,
        },
        m::GUARDIAN_WARNING => Notification::Warning {
            method: m::GUARDIAN_WARNING,
            message: parse::<MessageOnly>(method, params)?.message,
        },
        m::DEPRECATION_NOTICE => {
            let p: DeprecationEvent = parse(method, params)?;
            let message = match p.details {
                Some(d) if !d.is_empty() => format!("{}: {d}", p.summary),
                _ => p.summary,
            };
            Notification::Warning {
                method: m::DEPRECATION_NOTICE,
                message,
            }
        }
        m::THREAD_CLOSED => Notification::ThreadClosed,
        m::THREAD_COMPACTED => Notification::ThreadCompacted,
        m::MODEL_REROUTED => {
            let p: Rerouted = parse(method, params)?;
            Notification::ModelRerouted {
                from: p.from_model,
                to: p.to_model,
                reason: p.reason,
            }
        }
        other => match classify_notification(other) {
            NotificationClass::Unknown => unknown(method, params),
            NotificationClass::Handled | NotificationClass::Ignored => Notification::Ignored(other),
        },
    };
    Ok(note)
}

fn unknown<'a>(method: &str, params: Option<&'a RawValue>) -> Notification<'a> {
    let params = params
        .and_then(|p| serde_json::from_str(p.get()).ok())
        .unwrap_or(Value::Null);
    Notification::Unknown {
        method: method.to_owned(),
        params,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.to_owned()).unwrap()
    }

    #[test]
    fn delta_borrows_and_ignores_unknown_fields() {
        let p = raw(r#"{"threadId":"t","turnId":"u","itemId":"i1","delta":"hello","extra":1}"#);
        let n = decode(m::AGENT_MESSAGE_DELTA, Some(&p)).unwrap();
        match n {
            Notification::AgentMessageDelta(d) => {
                assert_eq!(d.item_id, "i1");
                assert_eq!(d.delta, "hello");
                assert!(matches!(d.delta, Cow::Borrowed(_)));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn unknown_method_is_captured() {
        let p = raw(r#"{"a":1}"#);
        match decode("brand/new", Some(&p)).unwrap() {
            Notification::Unknown { method, params } => {
                assert_eq!(method, "brand/new");
                assert_eq!(params["a"], 1);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn known_ignored_method_is_ignored() {
        let p = raw("{}");
        assert!(matches!(
            decode("thread/status/changed", Some(&p)).unwrap(),
            Notification::Ignored("thread/status/changed")
        ));
    }

    #[test]
    fn unknown_item_type_is_unknown_notification() {
        let p = raw(r#"{"item":{"type":"hologram","id":"x"},"threadId":"t","turnId":"u"}"#);
        assert!(matches!(
            decode(m::ITEM_STARTED, Some(&p)).unwrap(),
            Notification::Unknown { .. }
        ));
    }

    #[test]
    fn malformed_known_method_is_an_error() {
        let p = raw(r#"{"turn":"not an object"}"#);
        assert!(decode(m::TURN_COMPLETED, Some(&p)).is_err());
    }

    #[test]
    fn request_id_in_resolved_can_be_int_or_string() {
        let p = raw(r#"{"threadId":"t","requestId":0}"#);
        assert!(matches!(
            decode(m::SERVER_REQUEST_RESOLVED, Some(&p)).unwrap(),
            Notification::ServerRequestResolved(RequestId::Int(0))
        ));
        let p = raw(r#"{"threadId":"t","requestId":"r"}"#);
        assert!(matches!(
            decode(m::SERVER_REQUEST_RESOLVED, Some(&p)).unwrap(),
            Notification::ServerRequestResolved(RequestId::Str(_))
        ));
    }
}
