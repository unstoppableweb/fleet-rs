use fleet_core::event::{ItemBody, PlanStatus, ToolStatus, UsageScope};
use pretty_assertions::assert_eq;

use super::*;
use crate::protocol::items::ItemStatus;

fn command(id: &str, status: ItemStatus, output: Option<String>, exit: Option<i64>) -> ThreadItem {
    ThreadItem::CommandExecution {
        id: id.to_owned(),
        command: "ls".to_owned(),
        cwd: Some("/w".to_owned()),
        status,
        aggregated_output: output,
        exit_code: exit,
    }
}

fn tool_of(event: &EventKind) -> &ToolCall {
    match event {
        EventKind::ItemUpserted {
            item:
                Item {
                    body: ItemBody::ToolCall(call),
                    ..
                },
        } => call,
        other => panic!("not a tool upsert: {other:?}"),
    }
}

#[test]
fn preview_keeps_small_text_and_bounds_large_text() {
    assert!(matches!(preview("short"), Cow::Borrowed("short")));
    let big = format!("HEAD{}TAIL", "x".repeat(100_000));
    let p = preview(&big);
    assert!(p.len() <= OUTPUT_PREVIEW_BYTES, "{} bytes", p.len());
    assert!(p.starts_with("HEAD") && p.ends_with("TAIL"));
    assert!(p.contains("bytes truncated"));
}

#[test]
fn preview_never_splits_a_multibyte_char() {
    // 3-byte chars so every cut position is likely to land mid-char.
    let big: String = std::iter::repeat_n('€', 20_000).collect();
    let p = preview(&big);
    assert!(p.len() <= OUTPUT_PREVIEW_BYTES);
    assert!(p.is_char_boundary(p.len()));
    assert!(
        p.chars()
            .all(|c| c == '€' || "\n… []0123456789bytestruncated".contains(c))
    );
}

#[test]
fn completed_command_output_is_truncated_to_the_preview_limit() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.item_started(
        None,
        &command("c", ItemStatus::InProgress, None, None),
        &mut out,
    );
    out.clear();
    let foreign = fleet_core::SessionId::new();
    let huge = format!("{foreign}.{} {}", "e".repeat(64), "y".repeat(200_000));
    n.item_completed(
        None,
        &command("c", ItemStatus::Completed, Some(huge), Some(0)),
        &mut out,
    );
    let EventKind::ItemUpserted { item } = &mut out[0] else {
        panic!("expected tool")
    };
    fleet_core::session_credential::item(item);
    let call = tool_of(&out[0]);
    assert_eq!(call.status, ToolStatus::Completed);
    let output = call.output.as_ref().unwrap();
    assert!(output.len() <= OUTPUT_PREVIEW_BYTES);
    assert!(output.starts_with(&format!("{foreign}.[redacted] ")));
}

#[test]
fn a_cut_output_holds_no_part_of_a_credential_and_counts_right() {
    use fleet_core::session_credential::{SessionCredential, display_text};
    let value = SessionCredential::new(fleet_core::SessionId::new(), [0xab; 32]).to_env_value();
    for shift in 0..=value.len() {
        let huge = " ".repeat(shift) + &format!("{value} ").repeat(400);
        let mut out = Vec::new();
        Normalizer::default().item_completed(
            None,
            &command("c", ItemStatus::Completed, Some(huge.clone()), Some(0)),
            &mut out,
        );
        let output = tool_of(&out[0]).output.as_ref().unwrap();
        assert!(!display_text(output).contains("abababab"), "shift {shift}");
        let (head, rest) = output.split_once("\n… [").unwrap();
        let (omitted, tail) = rest.split_once(" bytes truncated] …\n").unwrap();
        let omitted: usize = omitted.parse().unwrap();
        assert_eq!(head.len() + omitted + tail.len(), huge.len());
    }
}

#[test]
fn upserts_for_one_codex_item_share_one_fleet_item_id() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.item_started(
        None,
        &command("c", ItemStatus::InProgress, None, None),
        &mut out,
    );
    n.item_completed(
        None,
        &command("c", ItemStatus::Completed, None, Some(0)),
        &mut out,
    );
    let ids: Vec<_> = out
        .iter()
        .filter_map(|e| match e {
            EventKind::ItemUpserted { item } => Some(item.id),
            _ => None,
        })
        .collect();
    assert_eq!(ids[0], ids[1]);
    assert_eq!(n.lookup("c"), Some(ids[0]));
}

#[test]
fn deltas_for_unknown_items_create_the_item_first() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.delta(None, DeltaKind::Message, "orphan", "hi", None, &mut out);
    assert!(matches!(out[0], EventKind::ItemUpserted { .. }));
    assert!(matches!(
        &out[1],
        EventKind::ItemDelta { delta: Delta::Text { text }, .. } if text == "hi"
    ));
    // Tool output with no tool to attach to is dropped.
    out.clear();
    n.delta(None, DeltaKind::CommandOutput, "nope", "x", None, &mut out);
    assert_eq!(out.len(), 0);
}

#[test]
fn per_turn_item_cap_reports_once_and_stops_tracking() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    for i in 0..(MAX_ITEMS_PER_TURN + 25) {
        n.item_started(
            None,
            &command(&format!("c{i}"), ItemStatus::InProgress, None, None),
            &mut out,
        );
    }
    let warnings = out
        .iter()
        .filter(|e| matches!(e, EventKind::Notice { notice } if notice.code == "item_cap_reached"))
        .count();
    assert_eq!(warnings, 1);
    assert_eq!(out.len(), MAX_ITEMS_PER_TURN + 1);
    // An id an input's proof fixed early is under the same cap.
    let early = ItemId::new();
    n.bind_echo("late", early);
    out.clear();
    n.item_started(
        None,
        &command("late", ItemStatus::InProgress, None, None),
        &mut out,
    );
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(n.items.len(), MAX_ITEMS_PER_TURN);
    // A new turn starts fresh.
    n.begin_turn();
    out.clear();
    n.item_started(
        None,
        &command("again", ItemStatus::InProgress, None, None),
        &mut out,
    );
    assert_eq!(out.len(), 1);
}

#[test]
fn usage_is_cumulative_per_event_and_per_turn_in_the_end_event() {
    let b = |i, c, o| TokenBreakdown {
        input_tokens: Some(i),
        cached_input_tokens: Some(c),
        cache_write_input_tokens: Some(0),
        output_tokens: Some(o),
        reasoning_output_tokens: None,
        total_tokens: Some(i + o),
    };
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    // Turn 1 (first update ever: `last` is the turn's share).
    n.begin_turn();
    n.usage_updated(
        &ThreadTokenUsage {
            total: b(100, 40, 10),
            last: b(100, 40, 10),
            model_context_window: None,
        },
        &mut out,
    );
    let u1 = n.finish_turn().unwrap();
    assert_eq!(
        (
            u1.scope,
            u1.input_tokens,
            u1.output_tokens,
            u1.cache_read_tokens
        ),
        (UsageScope::Turn, 60, 10, 40)
    );
    // Turn 2: two requests; the turn usage is the delta of the totals.
    n.begin_turn();
    n.usage_updated(
        &ThreadTokenUsage {
            total: b(250, 100, 30),
            last: b(150, 60, 20),
            model_context_window: None,
        },
        &mut out,
    );
    n.usage_updated(
        &ThreadTokenUsage {
            total: b(430, 190, 45),
            last: b(180, 90, 15),
            model_context_window: None,
        },
        &mut out,
    );
    let u2 = n.finish_turn().unwrap();
    assert_eq!(
        (u2.input_tokens, u2.output_tokens, u2.cache_read_tokens),
        (330 - 150, 35, 150)
    );
    // Cumulative snapshots are emitted as Usage events; a turn without
    // updates has no usage.
    let cumulative: Vec<_> = out
        .iter()
        .filter_map(|e| match e {
            EventKind::Usage { usage } => Some(usage.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(cumulative.len(), 3);
    assert!(cumulative.iter().all(|u| u.scope == UsageScope::Cumulative));
    assert_eq!(cumulative[2].output_tokens, 45);
    n.begin_turn();
    assert!(n.finish_turn().is_none());
}

#[test]
fn settling_denies_awaiting_tools_and_fails_running_ones() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.item_started(
        None,
        &command("run", ItemStatus::InProgress, None, None),
        &mut out,
    );
    n.item_started(
        None,
        &command("ask", ItemStatus::InProgress, None, None),
        &mut out,
    );
    n.awaiting_approval(None, "ask", &mut out);
    out.clear();
    n.settle_open_items(None, &mut out);
    let statuses: Vec<_> = out.iter().map(|e| tool_of(e).status).collect();
    assert_eq!(statuses.len(), 2);
    assert!(statuses.contains(&ToolStatus::Denied) && statuses.contains(&ToolStatus::Failed));
    // Settled items are terminal: settling again emits nothing.
    out.clear();
    n.settle_open_items(None, &mut out);
    assert_eq!(out.len(), 0);
}

#[test]
fn markdown_plans_split_into_entries() {
    let entries =
        plan_entries_from_markdown("Intro\n1. **First** step\n2) Second\n- third\n  * nested\n");
    let texts: Vec<&str> = entries.iter().map(|e| e.text.as_str()).collect();
    assert_eq!(texts, ["First step", "Second", "third", "nested"]);
    assert!(entries.iter().all(|e| e.status == PlanStatus::Pending));
    let single = plan_entries_from_markdown("Just do it.");
    assert_eq!(single.len(), 1);
    assert_eq!(plan_entries_from_markdown("  \n").len(), 0);
}

#[test]
fn completed_items_do_not_retain_their_payloads() {
    // Regression (Gate 2b #15): every item's payload (tool output previews,
    // message text, up to 256 KB each, 4096 items) was kept until the turn
    // ended.
    let mut n = Normalizer::new([]);
    n.begin_turn();
    let mut out = Vec::new();
    let big = "x".repeat(64 * 1024);
    for i in 0..50 {
        let id = format!("exec-{i}");
        n.item_started(
            None,
            &command(&id, ItemStatus::InProgress, None, None),
            &mut out,
        );
        n.item_completed(
            None,
            &command(&id, ItemStatus::Completed, Some(big.clone()), Some(0)),
            &mut out,
        );
        let msg = format!("m-{i}");
        n.item_started(
            None,
            &ThreadItem::AgentMessage {
                id: msg.clone(),
                text: String::new(),
                delivery: None,
                questions: None,
            },
            &mut out,
        );
        n.delta(None, DeltaKind::Message, &msg, &big, None, &mut out);
        n.item_completed(
            None,
            &ThreadItem::AgentMessage {
                id: msg,
                text: big.clone(),
                delivery: None,
                questions: None,
            },
            &mut out,
        );
    }
    assert_eq!(n.retained_payload_bytes(), 0);
    // The ids are still known (late events find their item) ...
    assert!(n.lookup("exec-3").is_some());
    // ... a late delta does not resurrect a payload, and an interrupt
    // settles nothing that already completed.
    n.delta(None, DeltaKind::Message, "m-3", "late", None, &mut out);
    let before = out.len();
    n.settle_open_items(None, &mut out);
    assert_eq!(out.len(), before);
    assert_eq!(n.retained_payload_bytes(), 0);

    // Items still in flight keep what settling them needs.
    n.item_started(
        None,
        &command("open", ItemStatus::InProgress, None, None),
        &mut out,
    );
    assert!(n.retained_payload_bytes() > 0);
    n.settle_open_items(None, &mut out);
    assert_eq!(tool_of(out.last().unwrap()).status, ToolStatus::Failed);
}

fn reasoning_text(event: &EventKind) -> &str {
    match event {
        EventKind::ItemUpserted {
            item:
                Item {
                    body: ItemBody::Reasoning { text },
                    ..
                },
        } => text,
        other => panic!("not a reasoning upsert: {other:?}"),
    }
}

fn reasoning(summary: &[&str]) -> ThreadItem {
    ThreadItem::Reasoning {
        id: "rs".to_owned(),
        summary: summary.iter().map(|s| (*s).to_owned()).collect(),
        content: Vec::new(),
    }
}

/// Streamed summary text survives a completed item that repeats none of it
/// (Canopy guards the same case), and a completed item with text wins.
#[test]
fn completed_reasoning_without_text_keeps_the_streamed_summary() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.item_started(None, &reasoning(&[]), &mut out);
    n.reasoning_part_added("rs", 0, &mut out);
    n.delta(
        None,
        DeltaKind::ReasoningSummary,
        "rs",
        "**Plan**",
        Some(0),
        &mut out,
    );
    n.reasoning_part_added("rs", 1, &mut out);
    n.delta(
        None,
        DeltaKind::ReasoningSummary,
        "rs",
        "then act",
        Some(1),
        &mut out,
    );
    out.clear();
    n.item_completed(None, &reasoning(&[]), &mut out);
    assert_eq!(reasoning_text(&out[0]), "**Plan**\n\nthen act");

    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.delta(
        None,
        DeltaKind::ReasoningSummary,
        "rs",
        "early",
        Some(0),
        &mut out,
    );
    out.clear();
    // A start that arrives after its first delta does not blank it either.
    n.item_started(None, &reasoning(&[]), &mut out);
    assert_eq!(reasoning_text(&out[0]), "early");
    out.clear();
    n.item_completed(None, &reasoning(&["final"]), &mut out);
    assert_eq!(reasoning_text(&out[0]), "final");
}

/// Reasoning with nothing streamed and nothing on completion (no summary was
/// requested, or the model shared none) is stored empty.
#[test]
fn reasoning_without_any_text_stays_empty() {
    let mut n = Normalizer::default();
    let mut out = Vec::new();
    n.item_started(None, &reasoning(&[]), &mut out);
    out.clear();
    n.item_completed(None, &reasoning(&[]), &mut out);
    assert_eq!(reasoning_text(&out[0]), "");
}

#[test]
fn token_usage_deduplicates_preserves_reasoning_and_excludes_resumed_history() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../tests/fixtures/simple_turn.json")).unwrap();
    let reports: Vec<ThreadTokenUsage> = fixture["frames"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|frame| frame["method"] == "thread/tokenUsage/updated")
        .map(|frame| serde_json::from_value(frame["params"]["tokenUsage"].clone()).unwrap())
        .collect();
    let mut normalizer = Normalizer::default();
    let mut events = Vec::new();
    normalizer.begin_turn();
    for report in &reports {
        normalizer.usage_updated(report, &mut events);
    }
    let usage = normalizer.finish_turn().unwrap().tokens.unwrap();
    assert_eq!(
        (
            usage.input_tokens,
            usage.cache_read_tokens,
            usage.output_tokens,
            usage.reasoning_tokens
        ),
        (Some(15818), Some(6912), Some(7), Some(0))
    );
    assert_eq!(usage.context_window, Some(258_400));
    // Resume: the first report includes historical totals but only `last` belongs to new work.
    let mut resumed = Normalizer::default();
    let mut report = reports[0];
    report.total.input_tokens = Some(100_000);
    report.total.cached_input_tokens = Some(50_000);
    report.total.total_tokens = Some(100_007);
    resumed.begin_turn();
    resumed.usage_updated(&report, &mut events);
    assert_eq!(
        resumed.finish_turn().unwrap().tokens.unwrap().input_tokens,
        Some(15818)
    );
    // An idle restoration notification is only a baseline.
    resumed.usage_updated(&report, &mut events);
    resumed.begin_turn();
    assert!(resumed.finish_turn().is_none());
    // An unchanged native total reported for a new turn measures zero new consumption.
    resumed.begin_turn();
    resumed.usage_updated(&report, &mut events);
    resumed.usage_updated(&report, &mut events);
    assert_eq!(
        resumed.finish_turn().unwrap().tokens.unwrap().input_tokens,
        Some(0)
    );
    // A counter reset uses the latest response, never a negative delta or historical totals.
    resumed.begin_turn();
    resumed.usage_updated(&reports[0], &mut events);
    assert_eq!(
        resumed.finish_turn().unwrap().tokens.unwrap().input_tokens,
        Some(15818)
    );
    let partial: ThreadTokenUsage =
        serde_json::from_str(r#"{"total":{"inputTokens":1},"last":{"inputTokens":0}}"#).unwrap();
    let mut normalizer = Normalizer::default();
    normalizer.begin_turn();
    normalizer.usage_updated(&partial, &mut events);
    let usage = normalizer.finish_turn().unwrap().tokens.unwrap();
    assert_eq!(
        (
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_write_tokens
        ),
        (None, None, None)
    );
}
