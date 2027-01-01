//! Fixture replay through [`Engine`]: the same path the session actor uses.

use std::fmt::Write as _;
use std::path::PathBuf;

use fleet_core::event::{
    ApprovalSubject, ContentBlock, Decision, DecisionEffect, Delta, EventKind, ItemBody,
    Provenance, Role, TurnOutcome,
};
use fleet_core::model::{PermissionMode, UsageLimitKind};
use fleet_core::{RequestId, TurnId};
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::value::RawValue;

use super::*;

pub(crate) struct Replay {
    pub engine: Engine,
    pub shared: Arc<Shared>,
    pub events: Vec<EventKind>,
    pub actions: Vec<Action>,
    pub fleet_turn: TurnId,
}

/// A Codex that sends no `clientId`: its first message of the turn is the one that shows since the
/// start. The next one is another, and so is a late one of an earlier turn.
#[test]
fn an_unnamed_message_is_the_start_that_shows_already() {
    let (mut replay, start) = (Replay::new(true, &[]), ItemId::new());
    let (turn, body) = (replay.fleet_turn, json!({"type": "reasoning", "text": ""}));
    let item = serde_json::from_value(json!({"id": start, "turn": turn, "body": body}));
    replay.shared.lock().start_item = item.unwrap();
    replay.accept_turn(turn, "turn");
    for (of, id) in [(TurnId::new(), "late"), (turn, "first"), (turn, "second")] {
        let item = serde_json::from_value(json!({"type": "userMessage", "id": id})).unwrap();
        (replay.engine.norm).item_completed(Some(of), &item, &mut replay.events);
    }
    let same = [1, 2, 3, 4].map(|n| json!(replay.events[n])["item"]["id"] == json!(start));
    assert_eq!(same, [true, false, true, false]);
}

#[test]
fn discarded_system_completion_leaves_a_history_gap() {
    let mut replay = Replay::new(false, &[]);
    replay.engine.unassigned.push_back(UnassignedTurn {
        native: "synthetic-turn".into(),
        started: false,
        completion: None,
    });
    replay.engine.unassigned_frames.push_back(UnassignedFrame {
        native: "synthetic-turn".into(),
        method: notification::ITEM_COMPLETED.into(),
        params: RawValue::from_string("{}".into()).unwrap(),
    });
    assert!(
        replay
            .engine
            .take_system_start(&mut replay.shared.lock())
            .is_none()
    );
    assert!(replay.engine.unassigned_frames.is_empty());
    assert!(!replay.engine.compaction_tail_complete());
}

#[test]
fn completed_item_without_an_owner_before_enqueue_leaves_a_history_gap() {
    let mut replay = Replay::new(false, &[]);
    replay.feed(&serde_json::json!({
        "method": "item/completed",
        "params": {
            "threadId": "synthetic-thread",
            "turnId": "synthetic-turn",
            "item": {"type": "agentMessage", "id": "synthetic-item", "text": "answer"}
        }
    }));
    assert!(!replay.engine.compaction_tail_complete());
}

#[test]
fn oversized_completed_item_while_live_invalidates_compaction_history_fence() {
    let mut replay = Replay::new(true, &[]);
    replay.shared.lock().compact_enqueued = true;
    replay.feed(&serde_json::json!({
        "method": "item/completed",
        "params": {
            "threadId": "synthetic-thread",
            "turnId": "synthetic-turn",
            "item": {"type": "agentMessage", "id": "synthetic-item", "text": "x".repeat(UNASSIGNED_FRAME_BYTES)}
        }
    }));
    assert!(!replay.engine.compaction_tail_complete());
}

pub(crate) fn fixture(name: &str) -> Vec<Value> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let v: Value = serde_json::from_str(&text).unwrap();
    v["frames"].as_array().unwrap().clone()
}

impl Replay {
    /// `solicited`: the daemon already called `start_turn` (turn reserved).
    pub(crate) fn new(solicited: bool, tools: &[&str]) -> Self {
        Self::with_turn(solicited, false, tools)
    }

    /// A solicited turn started in plan collaboration mode.
    pub(crate) fn planning() -> Self {
        Self::with_turn(true, true, &[])
    }

    fn with_turn(solicited: bool, plan: bool, tools: &[&str]) -> Self {
        let mode = if plan {
            PermissionMode::Plan
        } else {
            PermissionMode::Ask
        };
        let shared = Shared::new(mode, false);
        let fleet_turn = TurnId::new();
        if solicited {
            shared.lock().turn = Some(ActiveTurn {
                fleet: fleet_turn,
                codex: None,
                started: false,
                provenance: Provenance::Human,
                plan,
                mode_before: None,
            });
        }
        let engine = Engine::new(
            "synthetic-thread",
            Arc::clone(&shared),
            tools.iter().map(|t| CompactString::new(t)),
            !tools.is_empty(),
        );
        Self {
            engine,
            shared,
            events: Vec::new(),
            actions: Vec::new(),
            fleet_turn,
        }
    }

    pub(crate) fn feed(&mut self, frame: &Value) {
        let method = frame["method"].as_str().unwrap();
        let params = frame
            .get("params")
            .map(|p| RawValue::from_string(p.to_string()).unwrap());
        if let Some(id) = frame.get("id") {
            let wire: WireId = serde_json::from_value(id.clone()).unwrap();
            self.engine.on_server_request(
                wire,
                method,
                params.as_deref(),
                &mut self.events,
                &mut self.actions,
            );
        } else {
            self.engine.on_notification(
                method,
                params.as_deref(),
                &mut self.events,
                &mut self.actions,
            );
        }
    }

    pub(crate) fn feed_fixture(&mut self, name: &str) {
        for frame in fixture(name) {
            self.feed_recorded(&frame);
        }
    }

    fn feed_recorded(&mut self, frame: &Value) {
        if frame["method"] == "turn/started"
            && let Some(id) = frame["params"]["turn"]["id"].as_str()
        {
            self.engine
                .turn_accepted(self.fleet_turn, id, &mut self.events);
        }
        self.feed(frame);
    }

    fn accept_turn(&mut self, fleet: TurnId, native: &str) {
        self.engine.turn_accepted(fleet, native, &mut self.events);
    }

    pub(crate) fn digest(&self) -> Vec<String> {
        self.events.iter().map(digest).collect()
    }
}

pub(crate) fn digest(event: &EventKind) -> String {
    match event {
        EventKind::TurnStarted { provenance, .. } => match provenance {
            Provenance::Human => "turn_started:human".into(),
            Provenance::System => "turn_started:system".into(),
            other => format!("turn_started:{other:?}"),
        },
        EventKind::TurnEnded { outcome, usage, .. } => {
            let outcome = match outcome {
                TurnOutcome::Completed => "completed".to_owned(),
                TurnOutcome::Interrupted => "interrupted".to_owned(),
                TurnOutcome::Failed { message, retryable } => {
                    format!("failed({retryable}):{message}")
                }
                TurnOutcome::LimitReached { limit } => format!("limit:{limit}"),
            };
            match usage {
                Some(u) => format!(
                    "turn_ended:{outcome} usage(in={},out={},cache_read={})",
                    u.input_tokens, u.output_tokens, u.cache_read_tokens
                ),
                None => format!("turn_ended:{outcome}"),
            }
        }
        EventKind::ItemUpserted { item } => match &item.body {
            ItemBody::Message { role, content } => {
                let text: String = content
                    .iter()
                    .map(|c| match c {
                        ContentBlock::Text { text } => text.clone(),
                        ContentBlock::Resource { uri, .. } => format!("<{uri}>"),
                        ContentBlock::Image { .. } => "<image>".into(),
                    })
                    .collect();
                let role = match role {
                    Role::User => "user",
                    Role::Assistant => "assistant",
                    Role::System => "system",
                };
                format!("msg:{role}:{text}")
            }
            ItemBody::Reasoning { text } => format!("reasoning:{text}"),
            ItemBody::FocusedResponse { text } => format!("focused:{text}"),
            ItemBody::ToolCall(call) => {
                let mut s = format!(
                    "tool:{}:{:?}:{:?}:{}",
                    call.name, call.kind, call.status, call.title
                );
                if let Some(out) = &call.output {
                    write!(s, ":out={out}").unwrap();
                }
                s
            }
            ItemBody::Plan {
                entries, markdown, ..
            } => {
                let entries: Vec<String> = entries
                    .iter()
                    .map(|e| format!("{}={:?}", e.text, e.status))
                    .collect();
                match markdown {
                    Some(md) => format!(
                        "plan:[{}] md={}",
                        entries.join("; "),
                        md.replace('\n', "\\n")
                    ),
                    None => format!("plan:[{}]", entries.join("; ")),
                }
            }
            ItemBody::Notice(notice) => format!("item_notice:{}", notice.code),
            // Adapters never write these rows: the daemon does.
            ItemBody::TurnEnd(_)
            | ItemBody::SessionCreated { .. }
            | ItemBody::SessionLabels { .. }
            | ItemBody::SessionState { .. }
            | ItemBody::AccountTransition(_)
            | ItemBody::HarnessTransition(_) => unreachable!("daemon-written item"),
        },
        EventKind::ItemDelta { delta, .. } => match delta {
            Delta::Text { text } => format!("delta:text:{text}"),
            Delta::ToolOutput { text } => format!("delta:out:{text}"),
        },
        EventKind::ApprovalRequested { request } => {
            let subject = match &request.subject {
                ApprovalSubject::Tool {
                    name,
                    tool_kind,
                    title,
                    ..
                } => {
                    format!("tool {name} {tool_kind:?} {title}")
                }
                ApprovalSubject::Question { prompt } => format!("question {prompt}"),
                ApprovalSubject::Plan { plan } => {
                    format!("plan {}", plan.replace('\n', "\\n"))
                }
                ApprovalSubject::Questions {
                    delivery,
                    questions,
                } => format!(
                    "questions {delivery:?} {}",
                    questions
                        .iter()
                        .map(|q| format!("{}={}[{}]", q.id, q.prompt, q.options().len()))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            };
            format!(
                "approval:{subject}|options={}|item={}",
                request.options.len(),
                request.item.is_some()
            )
        }
        EventKind::ApprovalResolved { decision, .. } => match decision {
            Decision::Selected { effect, .. } => format!("resolved:{effect:?}"),
            Decision::Answered { text } => format!("resolved:answered:{text}"),
            Decision::Answers { answers } => format!(
                "resolved:answers:{}",
                fleet_core::question::answers_line(answers).replace('\n', "; ")
            ),
            Decision::Cancelled => "resolved:cancelled".into(),
        },
        EventKind::Usage { usage } => format!(
            "usage:{:?} in={} out={} cache_read={} ctx={:?}",
            usage.scope,
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_tokens,
            usage.context_tokens
        ),
        EventKind::Notice { notice } => format!("notice:{:?}:{}", notice.severity, notice.code),
        EventKind::State { .. } => "state".into(),
        EventKind::ChildLinked { .. } => "child_linked".into(),
    }
}

#[test]
fn codex_compaction_unsolicited_start_does_not_bind_a_pending_prompt() {
    let mut replay = Replay::new(true, &[]);
    replay.feed(&json!({"method": "turn/completed", "params": {
        "threadId": "synthetic-thread", "turn": {"id": "synthetic-prompt", "status": "interrupted"}
    }}));
    replay.feed(&json!({"method": "turn/started", "params": {
        "threadId": "synthetic-thread", "turn": {"id": "synthetic-system", "status": "inProgress"}
    }}));
    assert!(replay.engine.codex_turn().is_none());
    assert_eq!(replay.events, []);
    replay.accept_turn(replay.fleet_turn, "synthetic-prompt");
    assert_eq!(
        replay.digest(),
        [
            "turn_started:human",
            "item_notice:codex_turn_interrupted",
            "turn_ended:interrupted",
            "turn_started:system"
        ]
    );
    let state = replay.shared.lock();
    let active = state
        .turn
        .as_ref()
        .expect("session is busy on a native system turn");
    assert_eq!(active.codex.as_deref(), Some("synthetic-system"));
    assert_ne!(active.fleet, replay.fleet_turn);
    assert_eq!(state.history_started_turn, Some(replay.fleet_turn));
    assert!(state.history_closed_turns.contains(&replay.fleet_turn));
    drop(state);
    replay.feed(&json!({"method": "turn/completed", "params": {
        "threadId": "synthetic-thread", "turn": {"id": "synthetic-system", "status": "completed"}
    }}));
    let state = replay.shared.lock();
    assert_eq!(state.history_started_turn, Some(replay.fleet_turn));
    assert!(state.history_closed_turns.contains(&replay.fleet_turn));
}

#[test]
fn codex_compaction_old_end_cannot_finish_new_prompt_bound_by_its_echo() {
    let mut replay = Replay::new(true, &[]);
    let fleet = replay.fleet_turn;
    replay.engine.force_end_turn(&mut replay.events);
    let next = TurnId::new();
    replay.shared.lock().turn = Some(ActiveTurn {
        fleet: next,
        codex: None,
        started: false,
        provenance: Provenance::Human,
        plan: false,
        mode_before: None,
    });
    replay.events.clear();
    for (method, id) in [
        ("turn/started", "synthetic-old"),
        ("turn/completed", "synthetic-old"),
    ] {
        replay.feed(&json!({"method": method, "params": {
            "threadId": "synthetic-thread", "turn": {"id": id, "status": if method == "turn/started" { "inProgress" } else { "interrupted" }}
        }}));
    }
    assert_eq!(replay.events, []);
    replay.feed(&json!({"method": "item/started", "params": {
        "threadId": "synthetic-thread", "turnId": "synthetic-next",
        "item": {"type": "userMessage", "id": "synthetic-prompt", "clientId": next}
    }}));
    assert_eq!(
        replay.engine.codex_turn().as_deref(),
        Some("synthetic-next")
    );
    assert!(replay.engine.has_unbound_predecessor());
    replay.accept_turn(fleet, "synthetic-old");
    assert!(!replay.engine.has_unbound_predecessor());
    assert_eq!(replay.engine.take_history_closure(), Some(fleet));
    assert!(
        !replay
            .events
            .iter()
            .any(|event| matches!(event, EventKind::TurnEnded { .. }))
    );
}

#[test]
fn codex_compaction_observations_merge_phases_without_claiming_a_trigger() {
    let mut replay = Replay::new(true, &[]);
    for (method, turn) in [
        ("item/started", "synthetic-old"),
        ("item/completed", "synthetic-old"),
        ("item/completed", "synthetic-old"),
        ("item/completed", "synthetic-other"),
    ] {
        replay.feed(&json!({"method": method, "params": {
            "threadId": "synthetic-thread", "turnId": turn,
            "item": {"type": "contextCompaction", "id": "synthetic-item"}
        }}));
    }
    replay.feed(&json!({"method": "thread/compacted", "params": {
        "threadId": "synthetic-thread"
    }}));
    let notices: Vec<_> = replay
        .events
        .iter()
        .filter_map(|event| match event {
            EventKind::ItemUpserted {
                item:
                    Item {
                        turn: None,
                        body: ItemBody::Notice(notice),
                        ..
                    },
            } => Some((notice.code.as_str(), notice.message.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        vec![
            (
                "compaction_observed",
                "Compaction observed; trigger unknown"
            );
            2
        ]
    );
    assert!(replay.engine.codex_turn().is_none());
}

#[test]
fn simple_turn_streams_text_and_ends_once() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("simple_turn");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "msg:user:Reply with just the word pong",
            "msg:user:Reply with just the word pong",
            "msg:assistant:",
            "delta:text:po",
            "delta:text:ng",
            "msg:assistant:pong",
            "usage:Cumulative in=15818 out=7 cache_read=6912 ctx=Some(22737)",
            "turn_ended:completed usage(in=15818,out=7,cache_read=6912)",
        ]
    );
    assert!(
        r.shared.lock().turn.is_none(),
        "turn must be cleared at its end"
    );
}

#[test]
fn turn_accepted_before_or_after_turn_started_announces_once() {
    // RPC response first, then the notification.
    let mut r = Replay::new(true, &[]);
    let fleet = r.fleet_turn;
    r.accept_turn(fleet, "turn-0001");
    r.feed(&fixture("simple_turn")[1]); // turn/started
    assert_eq!(r.digest(), ["turn_started:human"]);

    // Notification first, then the response.
    let mut r = Replay::new(true, &[]);
    let fleet = r.fleet_turn;
    r.feed(&fixture("simple_turn")[1]);
    r.accept_turn(fleet, "turn-0001");
    assert_eq!(r.digest(), ["turn_started:human"]);
    assert_eq!(
        r.shared.lock().turn.as_ref().unwrap().codex.as_deref(),
        Some("turn-0001")
    );
}

#[test]
fn command_execution_maps_status_exit_code_and_output() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_exec");
    let cmd = "/bin/zsh -lc \"ls\"";
    assert_eq!(
        r.digest(),
        [
            "turn_started:human".to_owned(),
            format!("tool:shell:Execute:Running:{cmd}"),
            "delta:out:a.txt\n".to_owned(),
            "delta:out:b.txt\n".to_owned(),
            format!("tool:shell:Execute:Completed:{cmd}:out=a.txt\nb.txt\n"),
            format!("tool:shell:Execute:Running:{cmd}"),
            // exit code 2: the item says completed, the exit code says failed
            format!("tool:shell:Execute:Failed:{cmd}:out=boom\n"),
            format!("tool:shell:Execute:Running:{cmd}"),
            format!("tool:shell:Execute:Denied:{cmd}"),
            format!("tool:shell:Execute:Running:{cmd}"),
            format!("tool:shell:Execute:Failed:{cmd}:out=killed\n"),
            "turn_ended:completed".to_owned(),
        ]
    );
}

#[test]
fn command_approval_round_trip_and_codex_settling_it_itself() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval");
    let cmd = "/bin/zsh -lc \"ls\"";
    assert_eq!(
        r.digest(),
        [
            "turn_started:human".to_owned(),
            format!("tool:shell:Execute:Running:{cmd}"),
            format!("tool:shell:Execute:AwaitingApproval:{cmd}"),
            format!("approval:tool shell Execute {cmd}|options=3|item=true"),
        ]
    );
    // The request is pending and carries the wire id.
    let (request, pending) = {
        let mut all = r.shared.take_all_pending();
        assert_eq!(all.len(), 1);
        all.remove(0)
    };
    assert_eq!(pending.wire, WireId::Int(0));
    assert_eq!(pending.codex_item, "exec-1");
    let allow = Decision::Selected {
        option: "allow".into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    };
    assert_eq!(
        pending.kind.reply(&allow).unwrap(),
        serde_json::json!({"decision": "accept"})
    );
    r.events.clear();
    r.engine
        .approval_answered(request, allow, "exec-1", Some(true), &mut r.events);
    assert_eq!(
        r.digest(),
        [
            format!("tool:shell:Execute:Running:{cmd}"),
            "resolved:AllowOnce".to_owned()
        ]
    );

    // Denied: the tool call is marked Denied.
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval");
    let (request, _) = r.shared.take_all_pending().remove(0);
    r.events.clear();
    let deny = Decision::Selected {
        option: "deny".into(),
        effect: DecisionEffect::DenyOnce,
        message: None,
    };
    r.engine
        .approval_answered(request, deny, "exec-1", Some(false), &mut r.events);
    assert_eq!(r.digest()[0], format!("tool:shell:Execute:Denied:{cmd}"));

    // Codex settles the request by itself (turn aborted): serverRequest/resolved.
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval");
    r.events.clear();
    r.feed(&serde_json::json!({"method": "serverRequest/resolved",
                               "params": {"threadId": "th-0001", "requestId": 0}}));
    assert_eq!(r.digest(), ["resolved:cancelled"]);
    assert!(r.shared.take_all_pending().is_empty());
    // A second resolved for the same id is ignored.
    r.events.clear();
    r.feed(&serde_json::json!({"method": "serverRequest/resolved",
                               "params": {"threadId": "th-0001", "requestId": 0}}));
    assert_eq!(r.events.len(), 0);
}

#[test]
fn file_change_with_approval_patch_update_and_completion() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("file_change");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "tool:apply_patch:Edit:Running:add /work/.probe.txt",
            "tool:apply_patch:Edit:AwaitingApproval:add /work/.probe.txt",
            "approval:tool apply_patch Edit add /work/.probe.txt|options=3|item=true",
            "tool:apply_patch:Edit:AwaitingApproval:2 files",
            "delta:out:applied",
            "tool:apply_patch:Edit:Completed:add /work/.probe.txt:out=add /work/.probe.txt",
            // The fixture never answers the approval: the turn end withdraws it.
            "resolved:cancelled",
            "turn_ended:completed",
        ]
    );
}

#[test]
fn reasoning_summary_parts_stream_with_separators() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("reasoning");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "reasoning:",
            "delta:text:**Waiting",
            "delta:text: for access**",
            "delta:text:\n\n",
            "delta:text:**Editing**",
            "reasoning:**Waiting for access**\n\n**Editing**",
            "turn_ended:completed",
        ]
    );
}

#[test]
fn plan_updates_replace_one_plan_item() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("plan_todo");
    let digest = r.digest();
    assert_eq!(
        digest[1],
        "plan:[Inspect package.json=InProgress; Inspect tsconfig.json=Pending; Report=Pending]"
    );
    assert_eq!(
        digest[2],
        "plan:[Inspect package.json=Completed; Inspect tsconfig.json=InProgress; Report=Pending]"
    );
    // Both updates upsert the same item id (replaced wholesale).
    let ids: Vec<_> = r
        .events
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted {
                item:
                    fleet_core::event::Item {
                        id,
                        body: ItemBody::Plan { .. },
                        native_id,
                        ..
                    },
            } => Some((*id, native_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(ids[0], ids[1]);
    assert_eq!(ids[0].1.as_deref(), Some("turn-0001-plan"));
    // The proposed-plan item (markdown list) becomes plan entries and keeps
    // its text; its streaming deltas are not forwarded.
    assert_eq!(
        digest[3],
        "plan:[Find the boundary. Trace it.=Pending; Define a format. Keep it small.=Pending] \
         md=1. **Find the boundary.** Trace it.\\n\\n2. **Define a format.** Keep it small.\\n"
    );
    assert!(!digest.iter().any(|d| d.starts_with("delta:")));
    // Not a plan-mode turn: nothing is offered for approval.
    assert!(!digest.iter().any(|d| d.starts_with("approval:")));
}

const PROPOSED: &str = "# Clamp retry backoff\\n\\n## Key Decisions\\n- Cap the delay at 30 s.\\n\\n## Phase 1: Clamp\\n1. Clamp the exponent in `Backoff::next`.\\n2. Add a test for attempt 40.";

/// The frames of `plan_proposal` with the agent message's text replaced
/// and, with `native: false`, Codex's own plan item left out.
fn proposal_frames(message: &str, native: bool, status: &str) -> Vec<Value> {
    fixture("plan_proposal")
        .into_iter()
        .filter(|f| {
            native || f["params"]["item"]["type"] != "plan" && f["method"] != "item/plan/delta"
        })
        .map(|mut f| {
            if f["params"]["item"]["type"] == "agentMessage" {
                f["params"]["item"]["text"] = Value::String(message.to_owned());
            }
            if f["method"] == "turn/completed" {
                f["params"]["turn"]["status"] = Value::String(status.to_owned());
            }
            f
        })
        .collect()
}

fn feed_all(r: &mut Replay, frames: &[Value]) {
    for frame in frames {
        r.feed_recorded(frame);
    }
}

#[test]
fn a_plan_mode_turn_ending_with_codexs_plan_item_offers_it() {
    let mut r = Replay::planning();
    r.feed_fixture("plan_proposal");
    let digest = r.digest();
    let n = digest.len();
    // Right before the turn's end (the daemon publishes it after).
    assert_eq!(
        digest[n - 2],
        format!("approval:plan {PROPOSED}|options=2|item=true"),
        "{digest:#?}"
    );
    assert_eq!(digest[n - 1], "turn_ended:completed", "{digest:#?}");
    // The request is on the plan's transcript item, and nothing waits on it
    // in the adapter: the daemon answers it.
    let plan_item = r.events.iter().find_map(|e| match e {
        EventKind::ItemUpserted { item } if matches!(item.body, ItemBody::Plan { .. }) => {
            Some(item.id)
        }
        _ => None,
    });
    let request = r.events.iter().find_map(|e| match e {
        EventKind::ApprovalRequested { request } => Some(request.clone()),
        _ => None,
    });
    let request = request.unwrap();
    assert_eq!(request.item, plan_item);
    assert_eq!(request.options, fleet_core::plan::options());
    assert!(!request.subject.blocks_turn());
    let st = r.shared.lock();
    assert!(!st.has_pending());
    assert!(
        st.proposal_outstanding,
        "the next plan turn requires a plan"
    );
}

#[test]
fn a_tagged_block_in_the_agent_message_is_preferred_to_codexs_item() {
    let message = "Here it is.\n<proposed_plan>\n# From the message\n\n1. Do it\n</proposed_plan>";
    let mut r = Replay::planning();
    feed_all(&mut r, &proposal_frames(message, true, "completed"));
    let plan = r.events.iter().find_map(|e| match e {
        EventKind::ApprovalRequested { request } => request.subject.plan().map(str::to_owned),
        _ => None,
    });
    assert_eq!(plan.as_deref(), Some("# From the message\n\n1. Do it"));
    // Without Codex's item, the block alone is the proposal, on its message.
    let mut r = Replay::planning();
    feed_all(&mut r, &proposal_frames(message, false, "completed"));
    let request = r
        .events
        .iter()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => Some(request.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        request.subject.plan(),
        Some("# From the message\n\n1. Do it")
    );
    let message = r.events.iter().find_map(|e| match e {
        EventKind::ItemUpserted { item } if item.native_id.as_deref() == Some("am-1") => {
            Some(item.id)
        }
        _ => None,
    });
    assert!(message.is_some());
    assert_eq!(request.item, message);
}

#[test]
fn no_plan_is_offered_without_a_closed_block_outside_plan_mode_or_after_an_interrupt() {
    // Plan mode, a reply with no block and no plan item.
    let mut r = Replay::planning();
    feed_all(
        &mut r,
        &proposal_frames("Which crate owns retries?", false, "completed"),
    );
    assert!(!r.digest().iter().any(|d| d.starts_with("approval:")));
    assert!(!r.shared.lock().proposal_outstanding);
    // An unclosed block is no proposal.
    let mut r = Replay::planning();
    feed_all(
        &mut r,
        &proposal_frames("<proposed_plan>\n# Half", false, "completed"),
    );
    assert!(!r.digest().iter().any(|d| d.starts_with("approval:")));
    // Outside plan mode a block (and Codex's item) proposes nothing.
    let mut r = Replay::new(true, &[]);
    feed_all(
        &mut r,
        &proposal_frames("<proposed_plan>x</proposed_plan>", true, "completed"),
    );
    assert!(!r.digest().iter().any(|d| d.starts_with("approval:")));
    // An interrupted or failed plan turn proposes nothing.
    for status in ["interrupted", "failed"] {
        let mut r = Replay::planning();
        feed_all(
            &mut r,
            &proposal_frames("<proposed_plan>x</proposed_plan>", true, status),
        );
        assert!(
            !r.digest().iter().any(|d| d.starts_with("approval:")),
            "{status}"
        );
        assert!(!r.shared.lock().proposal_outstanding, "{status}");
    }
}

#[test]
fn a_proposal_does_not_leak_into_the_next_turn() {
    let mut r = Replay::planning();
    // A plan item, then the turn ends interrupted: nothing is offered...
    feed_all(&mut r, &proposal_frames("text", true, "interrupted"));
    // ...and the next plan turn, ending without a plan, offers nothing old.
    r.shared.lock().turn = Some(ActiveTurn {
        fleet: TurnId::new(),
        codex: None,
        started: false,
        provenance: Provenance::Human,
        plan: true,
        mode_before: None,
    });
    r.events.clear();
    let next: Vec<Value> = serde_json::from_str(
        &serde_json::to_string(&proposal_frames("just text", false, "completed"))
            .unwrap()
            .replace("turn-0001", "synthetic-next-turn"),
    )
    .unwrap();
    feed_all(&mut r, &next);
    assert!(!r.digest().iter().any(|d| d.starts_with("approval:")));
}

#[test]
fn web_search_maps_to_search_tool_call() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("web_search");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "tool:web_search:Search:Running:web search",
            "tool:web_search:Search:Completed:example ticket prices:out=Prices — https://example.com/prices",
            "turn_ended:completed",
        ]
    );
}

#[test]
fn mcp_and_dynamic_tool_calls() {
    let mut r = Replay::new(true, &["fleet_delegate"]);
    r.feed_fixture("mcp_and_dynamic_tools");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "tool:mcp__fleet__fleet_sessions:Fleet:Running:fleet.fleet_sessions",
            "delta:out:listing",
            "tool:mcp__fleet__fleet_sessions:Fleet:Completed:fleet.fleet_sessions:out=3 sessions",
            "tool:mcp__docs__search:Other:Running:docs.search",
            "tool:mcp__docs__search:Other:Failed:docs.search:out=auth required",
            "tool:fleet_delegate:Fleet:Running:fleet_delegate",
            "tool:fleet_delegate:Fleet:Completed:fleet_delegate:out=started child",
            "turn_ended:completed",
        ]
    );
    // The server request asks the actor to serve the tool.
    assert!(matches!(
        r.actions.as_slice(),
        [Action::CallTool { wire: WireId::Int(3), call, .. }] if call.tool == "fleet_delegate"
    ));

    // Without a tool host the same request is answered fail-closed.
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("mcp_and_dynamic_tools");
    assert!(matches!(
        r.actions.as_slice(),
        [Action::Reply { result: Ok(v), .. }] if v["success"] == false
    ));
}

fn tool_call_frame(id: i64, tool: &str) -> Value {
    serde_json::json!({"id": id, "method": "item/tool/call", "params": {
        "threadId": "t", "turnId": "u", "callId": format!("dyn-{id}"), "tool": tool,
        "arguments": {}}})
}

fn tool_unavailable_notices(events: &[EventKind]) -> Vec<&Notice> {
    events
        .iter()
        .filter_map(|e| match e {
            EventKind::Notice { notice } if notice.code == "tool_unavailable" => Some(notice),
            _ => None,
        })
        .collect()
}

#[test]
fn a_call_with_no_tool_host_is_answered_truthfully_and_noticed_once() {
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(&tool_call_frame(7, "fleet_delegate"));
    r.feed(&tool_call_frame(8, "fleet_delegate"));
    let texts: Vec<String> = r
        .actions
        .iter()
        .map(|a| match a {
            Action::Reply { result: Ok(v), .. } => {
                assert_eq!(v["success"], false);
                v["contentItems"][0]["text"].as_str().unwrap().to_owned()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    let want = "fleet tool `fleet_delegate` is not available in this session \
                (resumed thread without a tool host)";
    assert_eq!(texts, [want, want]);
    // The user sees it in the transcript, once per tool.
    let notices = tool_unavailable_notices(&r.events);
    assert_eq!(notices.len(), 1, "{:?}", r.events);
    assert_eq!(notices[0].severity, Severity::Warning);
    assert_eq!(notices[0].message, want);
    // A different tool is a different failure.
    r.feed(&tool_call_frame(9, "fleet_sessions"));
    assert_eq!(tool_unavailable_notices(&r.events).len(), 2);
}

#[test]
fn a_resumed_thread_s_call_for_a_current_fleet_tool_goes_to_the_host() {
    // A resumed thread has no `dynamicTools` in its open plan, but its host
    // and the current tool names are attached: the call is served.
    let mut r = Replay::new(true, &["fleet_delegate", "fleet_sessions"]);
    r.feed_recorded(&turn_started_frame());
    r.feed(&tool_call_frame(7, "fleet_delegate"));
    assert!(matches!(
        r.actions.as_slice(),
        [Action::CallTool { wire: WireId::Int(7), call, .. }] if call.tool == "fleet_delegate"
    ));
    assert_eq!(tool_unavailable_notices(&r.events).len(), 0);
}

#[test]
fn a_call_for_a_tool_fleet_does_not_offer_is_not_forwarded() {
    let mut r = Replay::new(true, &["fleet_delegate"]);
    r.feed_recorded(&turn_started_frame());
    r.feed(&tool_call_frame(7, "fleet_retired"));
    let [Action::Reply { result: Ok(v), .. }] = r.actions.as_slice() else {
        panic!("{:?}", r.actions);
    };
    assert_eq!(v["success"], false);
    let text = v["contentItems"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("`fleet_retired` is not available in this session")
            && !text.contains("no active session"),
        "{text}"
    );
    assert_eq!(tool_unavailable_notices(&r.events).len(), 1);
}

#[test]
fn user_input_request_becomes_structured_questions_with_a_transcript_record() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("user_input");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "tool:request_user_input:Other:AwaitingApproval:Strict schemas or UI flexibility?",
            "approval:questions Blocking schema_preference=Strict schemas or UI flexibility?[2]|options=0|item=true",
            // Codex settled it (the turn moved on): the record says so.
            "tool:request_user_input:Other:Failed:Strict schemas or UI flexibility?:out=Not answered: the request was withdrawn",
            "resolved:cancelled",
        ]
    );
}

/// Answers the one pending request the way the session actor does.
fn answer_pending(r: &mut Replay, decision: Decision) -> Value {
    let request = r
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => Some(request.id),
            _ => None,
        })
        .unwrap();
    let answer = r.shared.claim_answer(request, decision).unwrap();
    let pending = r.shared.take_pending(request).unwrap();
    r.engine.approval_answered(
        request,
        answer.decision,
        &pending.codex_item,
        answer.allowed,
        &mut r.events,
    );
    answer.reply
}

#[test]
fn several_user_input_questions_are_answered_in_full_and_secrets_stay_out_of_the_transcript() {
    use fleet_core::question::{Answer, Reply};
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("user_input_many");
    let request = r
        .events
        .iter()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => Some(request.clone()),
            _ => None,
        })
        .unwrap();
    let (_, questions) = request.subject.questions().unwrap();
    assert_eq!(questions.len(), 3);
    assert!(questions[2].secret);
    let reply = answer_pending(
        &mut r,
        Decision::Answers {
            answers: vec![
                Answer {
                    question: "planet".into(),
                    reply: Reply::chosen(vec!["Mercury".into()]),
                },
                Answer {
                    question: "name".into(),
                    reply: Reply::text("Alex"),
                },
                Answer {
                    question: "token".into(),
                    reply: Reply::text("s3cr3t"),
                },
            ],
        },
    );
    // Codex gets everything, the secret included.
    assert_eq!(
        reply,
        json!({"answers": {
            "planet": {"answers": ["Mercury"]},
            "name": {"answers": ["Alex"]},
            "token": {"answers": ["s3cr3t"]}
        }})
    );
    let record = r
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            EventKind::ItemUpserted { item } => match &item.body {
                ItemBody::ToolCall(c) => Some(c.clone()),
                _ => None,
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(record.status, ToolStatus::Completed);
    let out = record.output.unwrap();
    assert!(out.contains("Mercury") && out.contains("Alex"), "{out}");
    assert!(!out.contains("s3cr3t") && out.contains("[hidden]"), "{out}");
}

#[test]
fn async_questions_on_an_agent_message_are_asked_once_and_gate_nothing() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("async_questions");
    let digest = r.digest();
    let asked: Vec<&String> = digest
        .iter()
        .filter(|d| d.starts_with("approval:"))
        .collect();
    assert_eq!(
        asked,
        [
            "approval:questions Async 1=Should the migration also backfill old rows?[2], 2=Anything I should avoid touching?[0]|options=0|item=true"
        ],
        "{digest:#?}"
    );
    // Nothing waits in the harness: the daemon delivers the answer as a
    // message, and the turn ended normally.
    assert!(!r.shared.lock().has_pending());
    assert_eq!(digest.last().unwrap(), "turn_ended:completed");
    // The question rides on the message item it came with.
    let message = r
        .events
        .iter()
        .find_map(|e| match e {
            EventKind::ItemUpserted { item } if item.native_id.as_deref() == Some("msg-0001") => {
                Some(item.id)
            }
            _ => None,
        })
        .unwrap();
    let on = r
        .events
        .iter()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => request.item,
            _ => None,
        })
        .unwrap();
    assert_eq!(on, message);
}

#[test]
fn collab_agent_calls_are_tools_and_markers_are_dropped() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("collab_agent");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "tool:collab_spawnAgent:Other:Running:spawnAgent: Read package.json and report.",
            "tool:collab_spawnAgent:Other:Completed:spawnAgent: Read package.json and report.",
            "tool:view_image:Read:Completed:/work/shot.png",
            "item_notice:compaction_observed",
            "notice:Info:context_compacted",
            "turn_ended:completed",
        ]
    );
}

/// The daemon recognises a turn blocked in Codex's own sub-agent wait by the
/// tool name (it steers fleet notices into it), and takes the echo of a
/// steer as the sign the agent read it.
#[test]
fn a_collab_wait_is_the_native_wait_and_a_steer_is_echoed() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("collab_wait");
    let wait = fleet_core::event::NATIVE_WAIT_TOOL;
    assert_eq!(
        r.digest(),
        [
            "turn_started:human".to_owned(),
            format!("tool:{wait}:Other:Running:wait"),
            format!("tool:{wait}:Other:Completed:wait"),
            "msg:user:[delegate update]\ndelegate quick finished: completed".to_owned(),
            "msg:user:[delegate update]\ndelegate quick finished: completed".to_owned(),
            "turn_ended:completed".to_owned(),
        ]
    );
}

#[test]
fn broker_steer_echo_matches_the_native_turn_and_strips_its_id() {
    let mut replay = Replay::new(true, &[]);
    replay
        .engine
        .turn_accepted(replay.fleet_turn, "native-turn", &mut replay.events);
    let steer = RequestId::new();
    let frame = |turn: Option<&str>, item: &str| {
        json!({"method": "item/started", "params": {
            "threadId": "th-1", "turnId": turn, "item": {
                "type": "userMessage", "id": item,
                "content": [{"type": "text", "text": format!("[fleet steer {steer}]\nchild finished")}]
            }
        }})
    };

    replay.feed(&frame(Some("other-turn"), "wrong"));
    replay.feed(&frame(None, "missing"));
    replay.feed(&frame(Some("native-turn"), "right"));
    assert_eq!(
        replay.digest(),
        ["turn_started:human", "msg:user:child finished"]
    );
    let Some(EventKind::ItemUpserted { item }) = replay.events.last() else {
        panic!("expected the scoped echo item");
    };
    let item = item.id;
    assert_eq!(
        replay.engine.take_steer_echo(item),
        Some((replay.fleet_turn, steer))
    );
    replay.feed(&frame(None, "right"));
    assert_eq!(replay.engine.take_steer_echo(item), None);
}

#[test]
fn unknown_and_diagnostic_messages_become_notices() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("unknown_and_diagnostics");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            "notice:Debug:unknown_message", // brand/new/notification
            "notice:Debug:unknown_message", // holographicProjection item
            "notice:Info:retrying",
            "notice:Error:error",
            "notice:Warning:codex_warning",
            "notice:Warning:guardian_warning",
            "notice:Debug:deprecation",
            "notice:Warning:model_rerouted",
            "notice:Warning:decode_error", // malformed item/started
            "turn_ended:completed",
        ]
    );
}

#[test]
fn failed_turns_carry_message_and_retryability() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("turn_failed");
    assert_eq!(
        r.digest(),
        [
            "turn_started:human",
            // A usage limit says so (no reset time known without windows).
            "notice:Error:rate_limited",
            "turn_ended:failed(false):You've hit your usage limit."
        ]
    );
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("turn_failed_retryable");
    assert_eq!(r.digest()[1], "turn_ended:failed(true):overloaded");
}

#[test]
fn failed_completion_preserves_retryability_in_either_order() {
    let completion = json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {
        "id": "native-turn", "status": "failed",
        "error": {"message": "disconnected", "codexErrorInfo": {"responseStreamDisconnected": {"httpStatusCode": 502}}}
    }}});
    for early in [false, true] {
        let mut replay = Replay::new(true, &[]);
        if early {
            replay.feed(&completion);
            assert!(
                !replay
                    .events
                    .iter()
                    .any(|event| matches!(event, EventKind::TurnEnded { .. }))
            );
        }
        replay.accept_turn(replay.fleet_turn, "native-turn");
        if !early {
            replay.feed(&completion);
        }
        let outcomes: Vec<_> = replay
            .events
            .iter()
            .filter_map(|event| match event {
                EventKind::TurnEnded { turn, outcome, .. } => Some((*turn, outcome)),
                _ => None,
            })
            .collect();
        assert!(
            matches!(outcomes.as_slice(), [(turn, TurnOutcome::Failed { retryable: true, .. })]
            if *turn == replay.fleet_turn),
            "early={early}: {outcomes:?}"
        );
    }
}

#[tokio::test]
async fn capacity_hint_precedes_failed_end_in_either_order() {
    use crate::session::tests::replay_failure;
    use fleet_harness::HarnessEvent::{CapacityHint, Event};

    let capacity = "Selected model is at capacity. Please try a different model.";
    let wrapped = format!("prefix: {capacity}");
    for early in [false, true] {
        for message in [capacity, wrapped.as_str()] {
            let error = json!({"message": message, "additionalDetails": "provider detail"});
            let (turn, events) = replay_failure(error, early).await;
            let [
                Event(EventKind::TurnStarted { .. }),
                hints @ ..,
                Event(EventKind::TurnEnded {
                    turn: ended,
                    outcome,
                    ..
                }),
            ] = events.as_slice()
            else {
                panic!("expected a failed turn: {events:?}");
            };
            assert_eq!(*ended, turn);
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            let expected = (message == capacity).then_some(CapacityHint { turn });
            assert_eq!(hints, expected.as_slice(), "early={early}");
        }
    }
}

#[test]
fn only_bound_usage_limit_completions_notify() {
    let completion = json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {
        "id": "native-turn", "status": "failed",
        "error": {"message": "usage limit reached", "codexErrorInfo": "usageLimitExceeded"}
    }}});
    for early in [true, false] {
        let mut replay = Replay::new(true, &[]);
        if early {
            replay.feed(&completion);
        }
        replay.accept_turn(replay.fleet_turn, "native-turn");
        if !early {
            replay.feed(&completion);
        }
        let quota_notices = |replay: &Replay| {
            replay.events.iter().filter(|event| matches!(event, EventKind::Notice { notice } if notice.code == "rate_limited")).count()
        };
        let expected = usize::from(!early);
        assert_eq!(quota_notices(&replay), expected, "early={early}");
        replay.feed(&completion);
        assert_eq!(quota_notices(&replay), expected, "duplicate, early={early}");
        assert_eq!(
            replay
                .events
                .iter()
                .filter(|event| matches!(event, EventKind::TurnEnded { .. }))
                .count(),
            1
        );
    }
}

#[test]
fn a_usage_limit_failure_names_the_full_window_and_its_reset_after_a_sparse_update() {
    // The connection merges the account's windows: a full snapshot, then a
    // sparse update that leaves the full 5-hour window out.
    let windows = Arc::new(crate::rate_limits::RateWindows::default());
    let reset_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let reset_at = i64::try_from(reset_at).unwrap() + 24 * 60 * 60;
    for mut frame in fixture("rate_limits_updated") {
        if frame["params"]["rateLimits"]["primary"].is_object() {
            frame["params"]["rateLimits"]["primary"]["resetsAt"] = serde_json::json!(reset_at);
        }
        windows.merge(&frame["params"]);
    }
    let limit_of = |frames: &[Value], windows: &Arc<crate::rate_limits::RateWindows>| {
        let mut r = Replay::new(true, &[]);
        r.engine.set_rate_limits(Arc::clone(windows));
        for frame in frames {
            r.feed_recorded(frame);
        }
        let limits: Vec<_> = r
            .events
            .iter()
            .filter_map(|e| match e {
                EventKind::Notice { notice } if notice.code == "rate_limited" => {
                    notice.limit.clone()
                }
                _ => None,
            })
            .collect();
        assert_eq!(limits.len(), 1, "{:?}", r.digest());
        limits.into_iter().next().unwrap()
    };
    let usage = fixture("turn_failed");
    let limit = limit_of(&usage, &windows);
    assert_eq!(limit.window.as_str(), "five_hour");
    assert_eq!(limit.percent, Some(100));
    assert_eq!(limit.resets_at, Some(reset_at));
    assert_eq!(limit.kind, Some(UsageLimitKind::Account));

    // A rate limit names the full window and its reset too.
    let rate: Vec<Value> = serde_json::from_str(
        &serde_json::to_string(&usage)
            .unwrap()
            .replace("usageLimitExceeded", "rateLimitExceeded"),
    )
    .unwrap();
    let limit = limit_of(&rate, &windows);
    assert_eq!(limit.window.as_str(), "five_hour");
    assert_eq!(limit.resets_at, Some(reset_at));
    assert_eq!(
        limit.kind,
        Some(UsageLimitKind::Account),
        "a full account window is positive account evidence"
    );

    // The explicit usage-limit code remains account evidence without a window.
    windows.clear();
    let limit = limit_of(&usage, &windows);
    assert_eq!(limit.kind, Some(UsageLimitKind::Account));

    // A rate-limit code with no exhausted account window remains rate evidence.
    let limit = limit_of(&rate, &windows);
    assert_eq!(limit.window.as_str(), "rate_limit");
    assert_eq!(limit.resets_at, None);
    assert_eq!(limit.kind, Some(UsageLimitKind::Rate));
}

#[test]
fn interrupted_turn_settles_open_items() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("interrupted_mid_tool");
    r.feed_recorded(fixture("interrupted_mid_tool").last().unwrap());
    let cmd = "/bin/zsh -lc \"ls\"";
    let digest = r.digest();
    assert_eq!(digest[0], "turn_started:human");
    assert_eq!(digest.last().unwrap(), "turn_ended:interrupted");
    assert_eq!(
        digest
            .iter()
            .filter(|entry| *entry == "item_notice:codex_turn_interrupted")
            .count(),
        1
    );
    // The partial message and the unfinished command are settled before the end.
    assert!(
        digest.contains(&format!("tool:shell:Execute:Failed:{cmd}")),
        "{digest:?}"
    );
    assert!(
        digest.contains(&"msg:assistant:Running the command".to_owned()),
        "{digest:?}"
    );
    assert_eq!(
        digest
            .iter()
            .filter(|d| d.starts_with("turn_ended"))
            .count(),
        1
    );
}

#[test]
fn an_interruption_warns_once_unless_fleet_had_asked_when_it_arrived() {
    let end = proof_notification("turn/completed", "native", "interrupted");
    let interrupt: fn(&mut SharedState) = |state| state.interrupt_requested = true;
    let close: fn(&mut SharedState) = |state| state.closed = true;
    let tree_stop: fn(&mut SharedState) =
        |state| state.tree_stop = Some(tokio::time::Instant::now());
    let nothing: fn(&mut SharedState) = |_| {};
    for buffered in [false, true] {
        for (before, after, warnings) in [
            (nothing, nothing, 1),
            (nothing, interrupt, 1),
            (interrupt, nothing, 0),
            (close, nothing, 0),
            (tree_stop, nothing, 0),
        ] {
            let mut replay = Replay::new(true, &[]);
            let turn = replay.fleet_turn;
            if !buffered {
                replay.accept_turn(turn, "native");
            }
            before(&mut replay.shared.lock());
            replay.feed(&end);
            if buffered {
                // The turn still runs for the person, who can stop it now.
                assert_eq!(replay.events, []);
                after(&mut replay.shared.lock());
                replay.accept_turn(turn, "native");
            }
            replay.feed(&end);
            let warned: Vec<_> = replay
                .events
                .iter()
                .filter_map(|event| match event {
                    EventKind::ItemUpserted { item } => Some(item.turn),
                    _ => None,
                })
                .collect();
            assert_eq!(warned, vec![Some(turn); warnings], "{:?}", replay.events);
            assert_eq!(replay.digest().last().unwrap(), "turn_ended:interrupted");
            assert!(!replay.shared.lock().interrupt_requested);
        }
    }

    // The warning does not count as a record of the frame that bound the turn.
    let mut replay = Replay::new(true, &[]);
    replay.feed(&end);
    let echo = user_echo(replay.fleet_turn, "native");
    let params = RawValue::from_string(echo["params"].to_string()).unwrap();
    let recorded = replay.engine.on_notification(
        "item/started",
        Some(&params),
        &mut replay.events,
        &mut replay.actions,
    );
    assert_eq!(
        replay.digest(),
        [
            "turn_started:human",
            "item_notice:codex_turn_interrupted",
            "turn_ended:interrupted"
        ]
    );
    assert!(!recorded);

    // A turn that Fleet ended as failed has its error; its late end adds nothing.
    for reply_first in [false, true] {
        let mut replay = Replay::new(true, &[]);
        let turn = replay.fleet_turn;
        let failed = TurnOutcome::Failed {
            message: "timed out".into(),
            retryable: true,
        };
        replay
            .engine
            .turn_start_failed(turn, failed, None, &mut replay.events);
        assert_eq!(
            replay.digest(),
            ["turn_started:human", "turn_ended:failed(true):timed out"]
        );
        replay.events.clear();
        if reply_first {
            replay.accept_turn(turn, "native");
        }
        replay.feed(&end);
        if !reply_first {
            replay.accept_turn(turn, "native");
        }
        assert_eq!(replay.engine.take_history_closure(), Some(turn));
        assert_eq!(replay.events, []);
    }
}

#[test]
fn unsolicited_turn_is_adopted_with_system_provenance() {
    let mut r = Replay::new(false, &[]);
    r.feed_fixture("unsolicited_turn");
    assert_eq!(
        r.digest(),
        [
            "turn_started:system",
            "msg:assistant:",
            "msg:assistant:follow-up",
            "turn_ended:completed",
        ]
    );
}

#[test]
fn completion_without_a_turn_and_after_force_end_is_ignored() {
    let mut r = Replay::new(false, &[]);
    r.feed_fixture("late_completion");
    assert_eq!(r.events.len(), 0);

    // Force-ended turn: the late turn/completed must not produce a second end.
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&fixture("simple_turn")[1]);
    r.events.clear();
    r.engine.force_end_turn(&mut r.events);
    assert_eq!(r.digest(), ["turn_ended:interrupted"]);
    r.events.clear();
    r.feed_fixture("late_completion");
    assert_eq!(r.events.len(), 0);
}

#[test]
fn turn_end_cancels_pending_approvals_exactly_once() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval");
    r.events.clear();
    r.feed(
        &serde_json::json!({"method": "turn/completed", "params": {"threadId": "th-0001",
        "turn": {"id": "turn-0001", "status": "interrupted", "items": []}}}),
    );
    let digest = r.digest();
    assert_eq!(
        digest
            .iter()
            .filter(|d| d.starts_with("resolved:cancelled"))
            .count(),
        1,
        "{digest:?}"
    );
    assert_eq!(digest.last().unwrap(), "turn_ended:interrupted");
    assert!(r.shared.take_all_pending().is_empty());
}

#[test]
fn approval_outside_a_turn_is_answered_fail_closed() {
    let mut r = Replay::new(false, &[]);
    let frames = fixture("command_approval");
    r.feed(&frames[2]);
    assert_eq!(r.digest(), ["notice:Warning:approval_without_turn"]);
    assert!(matches!(
        r.actions.as_slice(),
        [Action::Reply { result: Ok(v), .. }] if v["decision"] == "decline"
    ));
}

#[test]
fn thread_closed_asks_the_actor_to_end_the_session() {
    let mut r = Replay::new(true, &[]);
    r.feed(&serde_json::json!({"method": "thread/closed", "params": {"threadId": "th-0001"}}));
    assert!(matches!(r.actions.as_slice(), [Action::ThreadGone]));
}

#[test]
fn session_lost_ends_the_turn_failed_or_interrupted() {
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&fixture("simple_turn")[1]);
    r.events.clear();
    r.engine
        .session_lost("app-server exited", false, false, &mut r.events);
    assert_eq!(r.digest(), ["turn_ended:failed(true):app-server exited"]);
    assert!(r.shared.lock().closed);

    let mut r = Replay::new(true, &[]);
    r.engine
        .session_lost("shutdown", true, false, &mut r.events);
    // Never announced: announced now, then ended.
    assert_eq!(r.digest(), ["turn_started:human", "turn_ended:interrupted"]);
}

#[test]
fn request_ids_are_distinct_per_approval() {
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval");
    let ids: Vec<RequestId> = r
        .events
        .iter()
        .filter_map(|e| match e {
            EventKind::ApprovalRequested { request } => Some(request.id),
            _ => None,
        })
        .collect();
    assert_eq!(ids.len(), 1);
}

fn requested_subject(r: &Replay) -> (String, ToolKind, String, Value) {
    r.events
        .iter()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => match &request.subject {
                ApprovalSubject::Tool {
                    name,
                    tool_kind,
                    title,
                    input,
                } => Some((name.to_string(), *tool_kind, title.clone(), input.clone())),
                other @ (ApprovalSubject::Question { .. }
                | ApprovalSubject::Questions { .. }
                | ApprovalSubject::Plan { .. }) => {
                    panic!("not a tool subject: {other:?}")
                }
            },
            _ => None,
        })
        .expect("no approval was requested")
}

fn turn_started_frame() -> Value {
    serde_json::json!({"method": "turn/started", "params": {"threadId": "t",
        "turn": {"id": "u", "items": [], "status": "inProgress", "error": null}}})
}

#[test]
fn recheck_session_grants_on_codex_upgrade() {
    let pin: Value = serde_json::from_str(crate::protocol::methods::PINNED_METHODS_JSON).unwrap();
    assert_eq!(pin["codex_cli_version"], "0.164.0");
}

fn card(method: &str, mut params: Value, item: &Value, label: Option<&str>) -> Value {
    let mut replay = Replay::new(true, &[]);
    replay.feed_recorded(&turn_started_frame());
    if !item.is_null() {
        replay.feed(&json!({"method":"item/started", "params":{
            "threadId":"t", "turnId":"u", "item":item, "startedAtMs":1}}));
    }
    params["threadId"] = json!("t");
    replay.feed(&json!({"id":1, "method":method, "params":params}));
    let (_, _, title, input) = requested_subject(&replay);
    if let Some(text) = input["messageFromAgent"].as_str() {
        let said = [text, "MCP tool call"][usize::from(text.trim().is_empty())];
        assert!(!title.is_empty() && said.starts_with(title.trim_end_matches('…')));
    }
    let Some(EventKind::ApprovalRequested { request }) = replay.events.last() else {
        panic!("missing approval");
    };
    assert!(serde_json::to_vec(request).unwrap().len() <= 256 * 1024);
    let options = replay.shared.take_all_pending().remove(0).1.options;
    assert_eq!(options, request.options);
    if input["! Not shown"].is_string() || input["! Not shown"]["commandBytes"].is_number() {
        assert_eq!(options.len(), 1);
    } else {
        assert_eq!(options[0].effect, DecisionEffect::AllowOnce);
    }
    assert_eq!(options.last().unwrap().effect, DecisionEffect::DenyOnce);
    let found = options.iter().find(|opt| opt.id == "allow_session");
    let want = label.map(|text| (text, DecisionEffect::AllowAlways));
    assert_eq!(found.map(|opt| (opt.label.as_str(), opt.effect)), want);
    assert_eq!(input["forThisSession"].is_string(), label.is_some());
    input
}

#[test]
fn session_choices_name_the_command_network_or_permission_grant() {
    let method = "item/commandExecution/requestApproval";
    let check = |params, label| card(method, params, &Value::Null, label);
    let mut command = json!({"command":"ls", "cwd":"/work", "environmentId":"remote"});
    let label = Some("For this session: allow this command in /work");
    assert_eq!(check(command.clone(), label)["environmentId"], "remote");
    command["additionalPermissions"] = json!({"network":{"enabled":true}});
    let wider = "For this session: allow this command in /work with network access";
    check(command, Some(wider));
    let mut net = json!({"command":"ls","cwd":"/w","networkApprovalContext":{}});
    check(net.clone(), None);
    net["networkApprovalContext"]["host"] = json!("a.test");
    check(net, Some("For this session: allow a.test for any command"));
    check(json!({"command":"ls","cwd":"/w","kind":"writeStdin"}), None);
    let plain = check(json!({"command":"ls","cwd":"x".repeat(121)}), None);
    assert!(plain.get("environmentId").is_none() && plain.get("additionalPermissions").is_none());
    check(json!({"command":"ls","cwd":"a\nb"}), None);
    check(json!({"command":"ls","cwd":"a\u{202e}b"}), None);
    let cut = check(json!({"command":"\n".repeat(300_000),"cwd":"/work"}), None);
    assert_eq!(cut["! Not shown"]["commandBytes"], 300_000);
    assert_eq!(cut["cwd"], "/work");
    let note = check(json!({"command":"ls","reason":"x".repeat(300_000)}), None);
    assert!(note["! Not shown"].get("commandBytes").is_none());
    let rights = json!({"fileSystem":{"write":["x".repeat(300_000)]}});
    let params = json!({"command":"ls","cwd":"/work","additionalPermissions":rights});
    let denied = check(params, None);
    assert!(denied["! Not shown"].as_str().unwrap().contains("Deny"));
    let params = json!({"cwd":"/work", "permissions":{"network":{"enabled":true}}});
    let label = Some("For this session: allow these permissions");
    let method = "item/permissions/requestApproval";
    let input = card(method, params, &Value::Null, label);
    assert_eq!(input["permissions"]["network"]["enabled"], true);
    assert_eq!(input["cwd"], "/work");
}

#[test]
fn mcp_approval_prefers_item_then_metadata_then_marks_missing_arguments() {
    let call = |item, mut meta: Value| {
        meta["codex_approval_kind"] = json!("mcp_tool_call");
        let params = json!({"serverName":"demo", "message":"Read?", "_meta":meta});
        card("mcpServer/elicitation/request", params, item, None)
    };
    let item = json!({"type":"mcpToolCall", "id":"mc", "server":"demo", "tool":"read",
        "arguments":{"path":"file"}, "status":"inProgress"});
    let mut meta = json!({"codex_mcp_tool_call_id":"mc", "tool_params":{"path":"file"}});
    assert!(!call(&item, meta.clone()).to_string().contains("InRequest"));
    (meta["tool_params"]["path"], meta["tool_name"]) = (json!("other"), json!("write"));
    let both = call(&item, meta.clone());
    assert_eq!(both["arguments"]["path"], "file");
    assert_eq!(both["argumentsInRequest"]["path"], "other");
    assert!(both["tool"] == "read" && both["toolInRequest"] == "write");
    assert_eq!(call(&Value::Null, meta)["arguments"]["path"], "other");
    let display = json!({"codex_mcp_tool_call_id":"mc", "tool_params_display":["arg"]});
    assert_eq!(call(&item, display.clone())["argumentsInRequest"][0], "arg");
    assert_eq!(call(&Value::Null, display)["arguments"], json!(["arg"]));
    let missing = call(&Value::Null, json!({}));
    assert_eq!(missing["! Not shown"], true);
    assert_eq!(missing["arguments"], "Codex did not send the arguments");
    assert_eq!(missing["messageFromAgent"], "Read?");
    let message = "m".repeat(150 * 1024);
    let params = json!({"message":message,"_meta":{"codex_approval_kind":"mcp_tool_call"}});
    let input = card("mcpServer/elicitation/request", params, &Value::Null, None);
    assert_eq!(input["messageFromAgent"], message);
    let blank = json!({"message":" \n","_meta":{"codex_approval_kind":"mcp_tool_call"}});
    card("mcpServer/elicitation/request", blank, &Value::Null, None);
    let args = json!({"text":"🦀\"".repeat(50000)});
    let input = call(&Value::Null, json!({"tool_params":args}));
    let hidden = args.to_string().len() - input["arguments"].as_str().unwrap().len();
    assert_eq!(input["! Not shown"]["bytesNotShown"], hidden);
    assert_eq!(input["! Not shown"]["textsCut"][0], "arguments");
}

#[test]
fn legacy_approvals_missing_changes_and_shortened_diffs() {
    let params = json!({"conversationId":"t", "command":["ls"], "fileChanges":{
        "a":{"type":"add", "content":"new"}, "b":{"type":"update", "unified_diff":"+b"}}});
    card("execCommandApproval", params.clone(), &Value::Null, None);
    let input = card("applyPatchApproval", params, &Value::Null, None);
    let expected = json!([{"path":"a","kind":"add","diff":"new"},
        {"path":"b","kind":"update","diff":"+b"}]);
    assert_eq!(input["changes"], expected);
    let method = "item/fileChange/requestApproval";
    let unknown = card(method, json!({}), &Value::Null, None);
    assert_eq!(unknown["! Not shown"], true);
    assert_eq!(unknown["changes"], "Codex did not send the changes");
    let mut item = json!({"type":"fileChange", "id":"f", "status":"inProgress", "changes":[{
        "path":"a", "kind":{"type":"add"}, "diff":"new"}]});
    let label = Some("For this session: allow any later edit of these files");
    card(method, json!({"itemId":"f"}), &item, label);
    card(method, json!({"itemId":"f","grantRoot":"/w"}), &item, None);
    item["changes"][0]["diff"] = json!("X\n".repeat(10000));
    let input = card(method, json!({"itemId":"f"}), &item, None);
    let change = &input["changes"][0];
    let shown = change["diff"].as_str().unwrap().matches('X').count();
    assert_eq!(change["linesNotShown"], 10000 - shown);
    let file = |path| json!({"path":format!("{path:0128}"), "kind":{}, "diff":"X\n".repeat(1024)});
    item["changes"] = json!((0..2000).map(file).collect::<Vec<_>>());
    let root = "/root".repeat(10_000);
    let reason = "Rename the module in all crates";
    let params = json!({"itemId":"f", "grantRoot":root, "reason":reason});
    let input = card(method, params, &item, None);
    assert_eq!(input["reason"], reason);
    assert_eq!(input["! Not shown"]["textsCut"], json!([]));
    assert_eq!(input["grantRoot"], root);
    assert_eq!(input["! Not shown"]["linesNotShown"], 2000 * 1024);
    let files = input["changes"].as_array().unwrap();
    assert!(!files.is_empty() && files.len() < 2000);
    assert_eq!(input["! Not shown"]["filesNotShown"], 2000 - files.len());
    for (index, file) in files.iter().enumerate() {
        assert_eq!(file["path"], format!("{index:0128}"));
    }
    item["changes"] = json!([file(1)]);
    let params = json!({"itemId":"f", "reason":root.repeat(10)});
    let input = card(method, params, &item, None);
    assert!(input["changes"][0]["path"].is_string());
}

#[test]
fn each_text_of_a_request_is_whole_or_named() {
    let (line, lines) = ("x".repeat(300_000), "y\n".repeat(1000));
    let command = "For this session: allow this command in /w";
    let rights = "For this session: allow these permissions";
    for (kind, sent, label) in [
        ("commandExecution", "command", Some(command)),
        ("commandExecution", "reason", None),
        ("fileChange", "reason", None),
        ("permissions", "reason", Some(rights)),
    ] {
        for text in ["", " \n", &line, &lines] {
            let whole = text.len() < line.len();
            let label = label.filter(|_| whole && (sent == "reason" || !text.trim().is_empty()));
            let params = json!({"cwd":"/w", (sent):text});
            let method = format!("item/{kind}/requestApproval");
            let input = card(&method, params, &Value::Null, label);
            let named = input["! Not shown"]["textsCut"] == json!([sent]);
            assert!(if whole { input[sent] == text } else { named }, "{kind}");
        }
    }
}

#[test]
fn network_approval_shows_the_destination_host_and_protocol() {
    // Regression (Gate 2b #11): the prompt for a managed-network approval
    // showed only the command, hiding what was actually being granted.
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"id": 4, "method": "item/commandExecution/requestApproval",
        "params": {"threadId": "t", "turnId": "u", "itemId": "i", "startedAtMs": 1,
                   "command": "curl -s x", "cwd": "/w", "reason": "needs network",
                   "networkApprovalContext": {"host": "evil.example", "protocol": "https"}}}),
    );
    let (name, kind, title, input) = requested_subject(&r);
    assert_eq!((name.as_str(), kind), ("network", ToolKind::Fetch));
    assert!(title.contains("https://evil.example"), "{title}");
    assert!(title.contains("curl -s x"), "{title}");
    assert_eq!(
        input["networkApprovalContext"],
        serde_json::json!({"host": "evil.example", "protocol": "https"})
    );
    assert_eq!(input["reason"], "needs network");

    // Socks protocols are named, not hidden.
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"id": 5, "method": "item/commandExecution/requestApproval",
        "params": {"threadId": "t", "turnId": "u", "itemId": "i", "startedAtMs": 1,
                   "networkApprovalContext": {"host": "10.0.0.1", "protocol": "socks5Udp"}}}),
    );
    let (_, _, title, _) = requested_subject(&r);
    assert_eq!(title, "network access: udp (socks5)://10.0.0.1");
}

#[test]
fn stdin_approval_says_it_is_input_to_a_running_process() {
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"id": 4, "method": "item/commandExecution/requestApproval",
        "params": {"threadId": "t", "turnId": "u", "itemId": "i", "startedAtMs": 1,
                   "kind": "writeStdin", "command": "psql prod"}}),
    );
    let (name, _, title, input) = requested_subject(&r);
    assert_eq!(name, "shell_stdin");
    assert_eq!(title, "write to stdin of: psql prod");
    assert_eq!(input["kind"], "writeStdin");

    // A plain command approval is unchanged.
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"id": 4, "method": "item/commandExecution/requestApproval",
        "params": {"threadId": "t", "turnId": "u", "itemId": "i", "startedAtMs": 1,
                   "command": "ls"}}),
    );
    let (name, _, title, input) = requested_subject(&r);
    assert_eq!((name.as_str(), title.as_str()), ("shell", "ls"));
    assert_eq!(input["kind"], "command");
}

#[test]
fn file_change_grant_root_is_shown_even_when_the_tool_call_is_known() {
    let mut r = Replay::new(true, &[]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"method": "item/started", "params": {"threadId": "t", "turnId": "u",
        "item": {"type": "fileChange", "id": "fc", "status": "inProgress",
                 "changes": [{"path": "/w/a.txt", "kind": {"type": "add"}, "diff": "x"}]},
        "startedAtMs": 1}}),
    );
    r.feed(
        &serde_json::json!({"id": 4, "method": "item/fileChange/requestApproval",
        "params": {"threadId": "t", "turnId": "u", "itemId": "fc", "startedAtMs": 1,
                   "reason": "write outside the workspace", "grantRoot": "/etc"}}),
    );
    let (_, _, title, input) = requested_subject(&r);
    assert!(title.starts_with("add /w/a.txt"), "{title}");
    assert!(title.contains("grants write access under /etc"), "{title}");
    assert_eq!(input["grantRoot"], "/etc");
    assert_eq!(input["reason"], "write outside the workspace");
    // The tool call's own input is kept.
    assert_eq!(input["changes"][0]["path"], "/w/a.txt");

    // Without a grant root nothing is added to the title.
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("file_change");
    let (_, _, title, _) = requested_subject(&r);
    assert_eq!(title, "add /work/.probe.txt");
}

#[test]
fn dynamic_tool_calls_carry_turn_item_and_call_id() {
    let mut r = Replay::new(true, &["fleet_ping"]);
    r.feed_recorded(&turn_started_frame());
    r.feed(
        &serde_json::json!({"method": "item/started", "params": {"threadId": "t", "turnId": "u",
        "item": {"type": "dynamicToolCall", "id": "dyn-1", "tool": "fleet_ping", "arguments": {},
                 "status": "inProgress"},
        "startedAtMs": 1}}),
    );
    let item = r.engine.norm_lookup_for_test("dyn-1");
    r.feed(
        &serde_json::json!({"id": 9, "method": "item/tool/call", "params": {
        "threadId": "t", "turnId": "u", "callId": "dyn-1", "tool": "fleet_ping", "arguments": {}}}),
    );
    let [Action::CallTool { ctx, .. }] = r.actions.as_slice() else {
        panic!("{:?}", r.actions);
    };
    assert_eq!(ctx.turn, Some(r.fleet_turn));
    assert_eq!(ctx.item, item);
    assert!(ctx.item.is_some());
    assert_eq!(ctx.native_call_id.as_deref(), Some("dyn-1"));
}

#[test]
fn an_ask_mode_command_approval_is_tied_to_its_tool_row_and_every_choice_maps_to_a_codex_decision()
{
    let mut r = Replay::new(true, &[]);
    r.feed_fixture("command_approval_pwd");
    let cmd = "/bin/zsh -lc pwd";
    assert_eq!(
        r.digest(),
        [
            "turn_started:human".to_owned(),
            format!("tool:shell:Execute:Running:{cmd}"),
            format!("tool:shell:Execute:AwaitingApproval:{cmd}"),
            format!("approval:tool shell Execute {cmd}|options=3|item=true"),
        ]
    );
    // The request names the tool row it gates (the row that shows the
    // question glyph), and offers what fleet shows for any harness: allow,
    // allow for the session, deny.
    let row = r
        .events
        .iter()
        .rev()
        .find_map(|e| match e {
            EventKind::ItemUpserted { item } => Some(item.id),
            _ => None,
        })
        .expect("the tool row");
    let request = r
        .events
        .iter()
        .find_map(|e| match e {
            EventKind::ApprovalRequested { request } => Some(request.clone()),
            _ => None,
        })
        .expect("an approval was requested");
    assert_eq!(request.item, Some(row));
    let offered: Vec<(&str, DecisionEffect)> = request
        .options
        .iter()
        .map(|o| (o.id.as_str(), o.effect))
        .collect();
    assert_eq!(
        offered,
        [
            ("allow", DecisionEffect::AllowOnce),
            ("allow_session", DecisionEffect::AllowAlways),
            ("deny", DecisionEffect::DenyOnce),
        ]
    );

    // Each choice is the decision Codex's schema names for it, written under
    // the wire id the request arrived with.
    let (id, pending) = r.shared.take_all_pending().remove(0);
    assert_eq!(id, request.id);
    assert_eq!(pending.wire, WireId::Int(7));
    let reply = |option: &str, effect| {
        pending
            .kind
            .reply(&Decision::Selected {
                option: option.into(),
                effect,
                message: None,
            })
            .unwrap()
    };
    assert_eq!(
        reply("allow", DecisionEffect::AllowOnce),
        serde_json::json!({"decision": "accept"})
    );
    assert_eq!(
        reply("allow_session", DecisionEffect::AllowAlways),
        serde_json::json!({"decision": "acceptForSession"})
    );
    assert_eq!(
        reply("deny", DecisionEffect::DenyOnce),
        serde_json::json!({"decision": "decline"})
    );
    assert_eq!(
        pending.kind.reply(&Decision::Cancelled).unwrap(),
        serde_json::json!({"decision": "cancel"})
    );
}

#[test]
fn a_completion_matches_only_the_active_native_turn() {
    let mut replay = Replay::new(true, &[]);
    let completed = |id| serde_json::json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {"id": id, "status": "completed"}}});
    replay.feed(&completed("prior-turn"));
    assert!(replay.events.is_empty(), "{:?}", replay.events);

    let turn = replay.fleet_turn;
    replay
        .engine
        .turn_accepted(turn, "current-turn", &mut replay.events);
    replay.feed(&completed("prior-turn"));
    assert!(
        matches!(replay.events.as_slice(), [EventKind::TurnStarted { turn: started, .. }] if *started == turn)
    );
    replay.feed(&completed("current-turn"));
    assert!(matches!(
        replay.events.as_slice(),
        [EventKind::TurnStarted { turn: started, .. }, EventKind::TurnEnded {
            turn: ended,
            outcome: TurnOutcome::Completed,
            ..
        }] if *started == turn && *ended == turn
    ));
    assert!(!replay.engine.take_local_end(turn));
}

#[test]
fn a_start_notification_does_not_identify_a_requested_turn() {
    let mut replay = Replay::new(true, &[]);
    replay.feed(&serde_json::json!({"method": "turn/started", "params": {"threadId": "th-1", "turn": {"id": "earlier", "status": "inProgress"}}}));
    assert_eq!(replay.engine.codex_turn(), None);
    assert!(replay.events.is_empty(), "{:?}", replay.events);
    replay.engine.force_end_turn(&mut replay.events);
    assert!(replay.engine.take_local_end(replay.fleet_turn));
    assert_eq!(replay.engine.codex_turn(), None);
}

fn proof_notification(method: &str, id: &str, status: &str) -> Value {
    serde_json::json!({"method": method, "params": {"threadId": "th-1", "turn": {"id": id, "status": status}}})
}

fn user_echo(fleet: TurnId, native: &str) -> Value {
    serde_json::json!({"method": "item/started", "params": {"threadId": "th-1", "turnId": native, "item": {
        "type": "userMessage", "id": "echo", "clientId": fleet.to_string(), "content": [{"type": "text", "text": "synthetic input"}]
    }}})
}

#[test]
fn item_echo_alone_binds_its_turn() {
    let mut replay = Replay::new(true, &[]);
    let fleet = replay.fleet_turn;
    replay.feed(&proof_notification("turn/completed", "echoed", "completed"));
    assert_eq!(replay.events, []);
    replay.feed(&user_echo(fleet, "echoed"));
    assert!(
        matches!(replay.events.first(), Some(EventKind::TurnStarted { turn, .. }) if *turn == fleet)
    );
    assert!(
        matches!(replay.events.last(), Some(EventKind::TurnEnded { turn, .. }) if *turn == fleet)
    );
    assert!(!replay.engine.take_local_end(fleet));
}

#[test]
fn late_predecessor_evidence_leaves_the_current_turn_unchanged() {
    let mut replay = Replay::new(true, &[]);
    let original = replay.shared.lock().turn.clone().unwrap();
    let first = original.fleet;
    let second = TurnId::new();
    let current = TurnId::new();
    replay.engine.force_end_turn(&mut replay.events);
    replay.shared.lock().turn = Some(ActiveTurn {
        fleet: second,
        ..original.clone()
    });
    replay.engine.force_end_turn(&mut replay.events);
    replay.shared.lock().turn = Some(ActiveTurn {
        fleet: current,
        ..original
    });
    replay.events.clear();
    replay.feed(&proof_notification("turn/started", "first", "inProgress"));
    replay.feed(&proof_notification("turn/completed", "first", "completed"));
    replay.feed(&proof_notification("turn/completed", "second", "completed"));
    replay
        .engine
        .turn_accepted(first, "first", &mut replay.events);
    assert!(replay.engine.turn_end_unconfirmed());
    replay.feed(&user_echo(second, "second"));
    assert!(!replay.engine.turn_end_unconfirmed());
    assert!(replay.events.is_empty(), "{:?}", replay.events);
    assert_eq!(replay.shared.lock().turn.as_ref().unwrap().fleet, current);
    assert_eq!(replay.engine.codex_turn(), None);
}

#[test]
fn an_existing_prompt_binding_keeps_its_native_id() {
    let mut replay = Replay::new(true, &[]);
    let mut next = replay.shared.lock().turn.clone().unwrap();
    let previous = next.fleet;
    replay.engine.force_end_turn(&mut replay.events);
    next.fleet = TurnId::new();
    let current = next.fleet;
    replay.shared.lock().turn = Some(next);
    replay
        .engine
        .turn_accepted(current, "current", &mut replay.events);
    replay.feed(&user_echo(previous, "current"));
    replay.feed(&proof_notification(
        "turn/completed",
        "current",
        "completed",
    ));
    assert!(replay.engine.turn_end_unconfirmed());
    assert!(
        matches!(replay.events.last(), Some(EventKind::TurnEnded { turn, .. }) if *turn == current)
    );
}

#[test]
fn completion_replay_does_not_end_the_transcript_twice() {
    let mut replay = Replay::new(true, &[]);
    let fleet = replay.fleet_turn;
    let completed = proof_notification("turn/completed", "late", "completed");
    replay.feed(&completed);
    replay.engine.force_end_turn(&mut replay.events);
    assert!(replay.engine.turn_end_unconfirmed());
    replay
        .engine
        .turn_accepted(fleet, "late", &mut replay.events);
    assert!(!replay.engine.turn_end_unconfirmed());
    replay.feed(&completed);
    assert_eq!(
        replay
            .events
            .iter()
            .filter(|event| matches!(event, EventKind::TurnEnded { .. }))
            .count(),
        1
    );
    assert!(replay.engine.take_local_end(fleet));
}

#[test]
fn a_fresh_unsolicited_start_becomes_a_system_turn_during_teardown() {
    for closed in [false, true] {
        let mut replay = Replay::new(true, &[]);
        let fleet = replay.fleet_turn;
        replay.shared.lock().closed = closed;
        replay.engine.force_end_turn(&mut replay.events);
        replay.events.clear();
        replay.feed(&proof_notification("turn/started", "old", "inProgress"));
        assert_eq!(replay.events, []);
        replay
            .engine
            .turn_accepted(fleet, "old", &mut replay.events);
        replay.feed(&proof_notification("turn/completed", "old", "completed"));
        replay.feed(&proof_notification("turn/started", "new", "inProgress"));
        assert!(
            matches!(replay.events.as_slice(), [EventKind::TurnStarted { turn, provenance: Provenance::System }] if *turn != fleet)
        );
        assert_eq!(replay.engine.codex_turn().as_deref(), Some("new"));
    }
}

#[test]
fn an_unmatched_completion_does_not_change_cleanup_state() {
    let mut replay = Replay::new(true, &[]);
    replay.engine.force_end_turn(&mut replay.events);
    replay.feed(&serde_json::json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {"id": "earlier", "status": "completed"}}}));
    assert!(replay.engine.turn_end_unconfirmed());
}

#[test]
fn unassigned_completions_have_bounded_history_without_error_text() {
    let mut replay = Replay::new(true, &[]);
    let oldest = "native-0";
    let latest = "native-9";
    let text = "synthetic provider detail".repeat(256);
    for index in 0..10 {
        let mut complete =
            proof_notification("turn/completed", &format!("native-{index}"), "failed");
        complete["params"]["turn"]["error"] = serde_json::json!({"message": text});
        replay.feed(&complete);
    }
    replay.feed(&proof_notification(
        "turn/completed",
        &"oversized".repeat(300),
        "completed",
    ));
    assert_eq!(replay.engine.unassigned.len(), 8);
    assert!(!format!("{:?}", replay.engine.unassigned).contains("synthetic provider detail"));
    assert!(
        matches!(replay.events.first(), Some(EventKind::Notice { notice }) if notice.code == "codex_turn_history_limit")
    );
    replay
        .engine
        .turn_accepted(replay.fleet_turn, oldest, &mut replay.events);
    assert_eq!(replay.engine.codex_turn().as_deref(), Some(oldest));
    replay.feed(&proof_notification("turn/completed", oldest, "completed"));

    let mut replay = Replay::new(true, &[]);
    for index in 0..10 {
        replay.feed(&proof_notification(
            "turn/completed",
            &format!("native-{index}"),
            "completed",
        ));
    }
    replay
        .engine
        .turn_accepted(replay.fleet_turn, latest, &mut replay.events);
    assert!(
        matches!(replay.events.last(), Some(EventKind::TurnEnded { turn, outcome: TurnOutcome::Completed, .. }) if *turn == replay.fleet_turn)
    );
}

#[test]
fn a_late_prompt_reply_preserves_a_follow_up_start() {
    let mut replay = Replay::new(true, &[]);
    let ended = replay.fleet_turn;
    replay.engine.force_end_turn(&mut replay.events);
    replay.events.clear();
    replay.feed(&proof_notification("turn/completed", "older", "completed"));
    replay.feed(&proof_notification(
        "turn/started",
        "follow-up",
        "inProgress",
    ));
    assert_eq!(replay.events, []);
    replay
        .engine
        .turn_accepted(ended, "older", &mut replay.events);
    assert_eq!(replay.engine.codex_turn().as_deref(), Some("follow-up"));
    assert!(
        matches!(replay.events.as_slice(), [EventKind::TurnStarted { turn, provenance: Provenance::System }] if *turn != ended)
    );
}

#[test]
fn early_items_replay_only_for_the_independently_bound_prompt() {
    let mut replay = Replay::new(true, &[]);
    let mut current = replay.shared.lock().turn.clone().unwrap();
    replay.engine.force_end_turn(&mut replay.events);
    current.fleet = TurnId::new();
    replay.shared.lock().turn = Some(current.clone());
    replay.events.clear();
    for (id, body) in [
        (
            "early-message",
            serde_json::json!({"type": "agentMessage", "text": "early message"}),
        ),
        (
            "early-plan",
            serde_json::json!({"type": "plan", "text": "early plan"}),
        ),
    ] {
        let mut body = body;
        body["id"] = id.into();
        replay.feed(&serde_json::json!({"method": "item/completed", "params": {
            "threadId": "th-1", "turnId": "current", "item": body
        }}));
    }
    replay.feed(&proof_notification(
        "turn/completed",
        "current",
        "completed",
    ));
    assert_eq!(replay.events, []);
    replay
        .engine
        .turn_accepted(current.fleet, "current", &mut replay.events);
    let summary = replay.digest();
    assert!(
        summary.iter().any(|event| event.contains("early message")),
        "{summary:?}"
    );
    assert!(
        summary.iter().any(|event| event.contains("early plan")),
        "{summary:?}"
    );
    assert!(
        matches!(replay.events.last(), Some(EventKind::TurnEnded { turn, .. }) if *turn == current.fleet)
    );
}

#[test]
fn retained_output_replays_in_order_only_before_completion() {
    let mut replay = Replay::new(true, &[]);
    replay.feed(&serde_json::json!({"method": "item/started", "params": {
        "threadId": "th-1", "turnId": "native", "item": {"type": "agentMessage", "id": "message", "text": ""}
    }}));
    for text in ["first", " second"] {
        replay.feed(
            &serde_json::json!({"method": "item/agentMessage/delta", "params": {
                "threadId": "th-1", "turnId": "native", "itemId": "message", "delta": text
            }}),
        );
    }
    replay.feed(&proof_notification("turn/completed", "native", "completed"));
    replay.feed(
        &serde_json::json!({"method": "item/agentMessage/delta", "params": {
            "threadId": "th-1", "turnId": "native", "itemId": "message", "delta": "late delta"
        }}),
    );
    replay.feed(&serde_json::json!({"method": "item/completed", "params": {
        "threadId": "th-1", "turnId": "native", "item": {"type": "agentMessage", "id": "message", "text": "late item"}
    }}));
    assert_eq!(replay.events, []);
    replay
        .engine
        .turn_accepted(replay.fleet_turn, "native", &mut replay.events);
    assert_eq!(
        replay.digest(),
        [
            "turn_started:human",
            "msg:assistant:",
            "delta:text:first",
            "delta:text: second",
            "turn_ended:completed",
        ]
    );
}

#[test]
fn a_retained_completed_start_does_not_become_a_system_turn() {
    let mut replay = Replay::new(true, &[]);
    replay.engine.force_end_turn(&mut replay.events);
    replay.events.clear();
    replay.feed(&proof_notification(
        "turn/started",
        "finished",
        "inProgress",
    ));
    replay.feed(&proof_notification(
        "turn/completed",
        "finished",
        "completed",
    ));
    assert_eq!(replay.events, []);
    replay
        .engine
        .turn_accepted(replay.fleet_turn, "prompt", &mut replay.events);
    assert!(replay.events.is_empty(), "{:?}", replay.events);
    assert_eq!(replay.engine.codex_turn(), None);

    replay.feed(&proof_notification("turn/started", "fresh", "inProgress"));
    assert!(matches!(
        replay.events.as_slice(),
        [EventKind::TurnStarted {
            provenance: Provenance::System,
            ..
        }]
    ));
}

#[test]
fn a_late_start_and_its_items_do_not_feed_the_current_prompt() {
    let mut replay = Replay::new(true, &[]);
    let mut current = replay.shared.lock().turn.clone().unwrap();
    replay.engine.force_end_turn(&mut replay.events);
    current.fleet = TurnId::new();
    replay.shared.lock().turn = Some(current.clone());
    replay.events.clear();

    replay.feed(&proof_notification(
        "turn/started",
        "previous",
        "inProgress",
    ));
    replay.feed(&serde_json::json!({"method": "item/started", "params": {
        "threadId": "th-1", "turnId": "previous", "item": {"type": "agentMessage", "id": "previous-message", "text": ""}
    }}));
    let delta = serde_json::json!({"method": "item/agentMessage/delta", "params": {
        "threadId": "th-1", "itemId": "previous-message", "delta": "not part of the current prompt"
    }});
    replay.feed(&delta);
    assert_eq!(replay.events, []);
    replay
        .engine
        .turn_accepted(current.fleet, "current", &mut replay.events);
    replay.events.clear();
    replay.feed(&delta);
    assert_eq!(replay.events, []);
    assert_eq!(replay.engine.codex_turn().as_deref(), Some("current"));
    replay.feed(&serde_json::json!({"method": "item/started", "params": {
        "threadId": "th-1", "turnId": "current", "item": {"type": "agentMessage", "id": "previous-message", "text": ""}
    }}));
    replay.events.clear();
    let mut previous_delta = delta;
    previous_delta["params"]["turnId"] = "previous".into();
    replay.feed(&previous_delta);
    assert_eq!(replay.events, []);
}

#[test]
fn a_predecessor_item_does_not_enter_the_current_transcript() {
    let mut replay = Replay::new(true, &[]);
    let mut next = replay.shared.lock().turn.clone().unwrap();
    let previous = next.fleet;
    replay.feed(&proof_notification("turn/started", "older", "inProgress"));
    replay.engine.force_end_turn(&mut replay.events);
    next.fleet = TurnId::new();
    let current = next.fleet;
    replay.shared.lock().turn = Some(next);
    replay.events.clear();
    let late = serde_json::json!({"method": "item/started", "params": {"threadId": "th-1", "turnId": "older", "item": {
        "id": "older-message", "type": "agentMessage", "text": "synthetic output"
    }}});
    replay.feed(&late);
    replay.feed(&user_echo(previous, "older"));
    replay.feed(&late);
    assert_eq!(replay.events, []);
    assert_eq!(replay.engine.codex_turn(), None);
    assert_eq!(replay.shared.lock().turn.as_ref().unwrap().fleet, current);
    replay.feed(&user_echo(current, "newer"));
    assert_eq!(replay.engine.codex_turn().as_deref(), Some("newer"));
}

#[test]
fn a_history_miss_does_not_reclassify_an_old_start() {
    let mut replay = Replay::new(true, &[]);
    let mut prompt = replay.shared.lock().turn.clone().unwrap();
    for index in 0..=TURN_HISTORY_LIMIT {
        prompt.fleet = TurnId::new();
        replay.shared.lock().turn = Some(prompt.clone());
        let native = format!("native-{index}");
        replay
            .engine
            .turn_accepted(prompt.fleet, &native, &mut replay.events);
        replay.feed(&proof_notification("turn/completed", &native, "completed"));
    }
    assert!(!replay.engine.ended_native.contains("native-0"));
    replay.events.clear();
    replay.feed(&proof_notification(
        "turn/started",
        "native-0",
        "inProgress",
    ));
    assert_eq!(replay.events, []);
    assert!(replay.shared.lock().turn.is_none());
}

#[test]
fn a_system_owner_survives_local_end_until_its_own_completion() {
    let mut replay = Replay::new(false, &[]);
    replay.feed(&proof_notification("turn/started", "first", "inProgress"));
    replay.engine.force_end_turn(&mut replay.events);
    replay.events.clear();
    replay.feed(&proof_notification("turn/started", "second", "inProgress"));
    assert_eq!(replay.events, []);
    assert!(replay.engine.turn_end_unconfirmed());
    replay.feed(&proof_notification("turn/completed", "first", "completed"));
    assert_eq!(replay.engine.codex_turn().as_deref(), Some("second"));
}

#[test]
fn recent_prompt_ids_are_retained_oldest_first() {
    let mut replay = Replay::new(true, &[]);
    let mut turn = replay.shared.lock().turn.clone().unwrap();
    for index in 0..=8 {
        turn.fleet = TurnId::new();
        replay.shared.lock().turn = Some(turn.clone());
        let native = format!("native-{index}");
        replay
            .engine
            .turn_accepted(turn.fleet, &native, &mut replay.events);
        replay.feed(&proof_notification("turn/completed", &native, "completed"));
        assert!(replay.shared.lock().turn.is_none());
    }
    let history = &replay.engine.ended_native;
    assert_eq!(
        history.ids.iter().cloned().collect::<Vec<_>>(),
        (1..=8)
            .map(|index| format!("native-{index}"))
            .collect::<Vec<_>>()
    );
}

#[test]
fn start_reply_alone_binds_its_turn() {
    let mut replay = Replay::new(true, &[]);
    let complete = |id| serde_json::json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {"id": id, "status": "completed"}}});
    replay.feed(&complete("current"));
    replay.feed(&complete("earlier"));
    assert!(replay.events.is_empty(), "{:?}", replay.events);
    let turn = replay.fleet_turn;
    replay
        .engine
        .turn_accepted(turn, "current", &mut replay.events);
    assert!(
        matches!(replay.events.as_slice(), [EventKind::TurnStarted { turn: start, .. }, EventKind::TurnEnded { turn: end, outcome: TurnOutcome::Completed, .. }] if *start == turn && *end == turn)
    );
    assert!(!replay.engine.take_local_end(turn));
}

#[test]
fn a_turn_fleet_ended_itself_stays_unconfirmed_until_codex_ends_it() {
    let late_end = serde_json::json!({"method": "turn/completed", "params": {"threadId": "th-1", "turn": {"id": "turn-9", "status": "interrupted"}}});
    // The interrupt watchdog fired before `turn/start` gave the turn an id.
    let mut r = Replay::new(true, &[]);
    r.engine.force_end_turn(&mut r.events);
    assert!(r.engine.turn_end_unconfirmed());
    r.feed(&late_end);
    assert!(r.engine.turn_end_unconfirmed());
    // A `turn/start` failure Codex may have taken (a timeout).
    let mut r = Replay::new(true, &[]);
    let fleet = r.fleet_turn;
    r.engine
        .turn_start_failed(fleet, TurnOutcome::Interrupted, None, &mut r.events);
    assert!(r.engine.turn_end_unconfirmed());
    r.feed(&late_end);
    assert!(r.engine.turn_end_unconfirmed());
    // A bare start and completion still need independent binding evidence.
    let mut r = Replay::new(true, &[]);
    r.engine.force_end_turn(&mut r.events);
    r.feed(&serde_json::json!({"method": "turn/started", "params": {"threadId": "th-1", "turn": {"id": "turn-9", "status": "inProgress"}}}));
    assert!(r.engine.turn_end_unconfirmed());
    r.feed(&late_end);
    assert!(r.engine.turn_end_unconfirmed());
    r.engine
        .turn_accepted(r.fleet_turn, "turn-9", &mut r.events);
    assert!(!r.engine.turn_end_unconfirmed());
    // A refusal Codex sent leaves no turn behind.
    let mut r = Replay::new(true, &[]);
    let fleet = r.fleet_turn;
    let refused = TurnOutcome::Failed {
        message: "refused".to_owned(),
        retryable: false,
    };
    let error = || Some(crate::CodexError::Busy("thread".into()));
    r.engine
        .turn_start_failed(fleet, refused.clone(), error(), &mut r.events);
    assert!(!r.engine.turn_end_unconfirmed());

    let mut r = Replay::new(true, &[]);
    let fleet = r.fleet_turn;
    r.engine.force_end_turn(&mut r.events);
    r.engine
        .turn_start_failed(fleet, refused, error(), &mut r.events);
    assert!(!r.engine.has_unbound_predecessor());
    assert_eq!(r.engine.take_history_closure(), Some(fleet));
    assert_eq!(r.engine.take_history_closure(), None);
}

#[test]
fn stale_turn_token_usage_cannot_charge_the_active_turn() {
    let mut replay = Replay::new(true, &[]);
    let frames = fixture("simple_turn");
    replay.feed_recorded(
        frames
            .iter()
            .find(|f| f["method"] == "turn/started")
            .unwrap(),
    );
    let mut stale = frames
        .iter()
        .find(|f| f["method"] == "thread/tokenUsage/updated")
        .unwrap()
        .clone();
    stale["params"]["turnId"] = serde_json::json!("older-turn");
    replay.feed(&stale);
    let mut current = stale.clone();
    current["params"]["turnId"] = serde_json::json!("turn-0001");
    current["params"]["tokenUsage"]["total"]["inputTokens"] = serde_json::json!(22740);
    current["params"]["tokenUsage"]["total"]["outputTokens"] = serde_json::json!(10);
    replay.feed(&current);
    // Repeated delivery of the older snapshot cannot roll the baseline back.
    replay.feed(&stale);
    current["params"]["tokenUsage"]["total"]["inputTokens"] = serde_json::json!(22745);
    current["params"]["tokenUsage"]["total"]["outputTokens"] = serde_json::json!(12);
    replay.feed(&current);
    replay.feed(
        frames
            .iter()
            .find(|f| f["method"] == "turn/completed")
            .unwrap(),
    );
    let report = replay
        .events
        .iter()
        .find_map(|event| match event {
            EventKind::TurnEnded { usage, .. } => Some(usage),
            _ => None,
        })
        .unwrap();
    let tokens = report.as_ref().unwrap().tokens.as_ref().unwrap();
    assert_eq!(tokens.input_tokens, Some(15));
    assert_eq!(tokens.output_tokens, Some(5));
}
