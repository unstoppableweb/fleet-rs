//! Rollout extraction, rollout lookup, batching and the plugin marker.

use pretty_assertions::assert_eq;
use serde_json::{Value, json};

use super::*;

fn line(kind: &str, payload: Value) -> String {
    let mut record = json!({"timestamp": "2026-11-02T00:00:00Z", "type": kind});
    record["payload"] = payload;
    record.to_string()
}

fn msg(role: &str, text: &str) -> Value {
    let kind = if role == "assistant" {
        "output_text"
    } else {
        "input_text"
    };
    json!({"type": "message", "role": role, "content": [{"type": kind, "text": text}]})
}

fn rollout(lines: &[String]) -> String {
    let mut out = lines.join("\n");
    out.push('\n');
    out
}

fn seed(text: &str) -> Seed {
    seed_from_reader(text.as_bytes()).unwrap()
}

/// A real rollout's shape: session meta, the context prefix, `turn_context`,
/// then the conversation.
fn prefix() -> Vec<String> {
    vec![
        line("session_meta", json!({"id": "t"})),
        line(
            "response_item",
            json!({"type": "additional_tools", "tools": []}),
        ),
        line("response_item", msg("developer", "You are Codex")),
        line(
            "response_item",
            msg("developer", "<skills_instructions>\n## Skills\n- old-skill"),
        ),
        line("response_item", msg("user", "# AGENTS.md instructions")),
        line("world_state", json!({"full": true})),
        line("turn_context", json!({"turn_id": "t1"})),
        line("event_msg", json!({"type": "thread_settings_applied"})),
    ]
}

#[test]
fn the_context_prefix_is_not_replayed_but_the_conversation_is_in_order() {
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "first question")));
    lines.push(line("event_msg", json!({"type": "item_completed"})));
    lines.push(line("response_item", msg("assistant", "first answer")));
    let got = seed(&rollout(&lines));
    assert_eq!(
        got.items,
        vec![
            msg("user", "first question"),
            msg("assistant", "first answer")
        ]
    );
    assert_eq!(got.dropped_reasoning, 0);
}

#[test]
fn a_thread_that_never_ran_has_nothing_to_replay() {
    // Prefix only (the rollout of a thread that was started and never used).
    let mut lines = prefix();
    lines.truncate(5);
    assert_eq!(seed(&rollout(&lines)), Seed::default());
    assert_eq!(seed(""), Seed::default());
}

#[test]
fn reasoning_and_stale_listings_are_dropped_everywhere() {
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "q")));
    lines.push(line(
        "response_item",
        json!({"type": "reasoning", "summary": [], "encrypted_content": "x"}),
    ));
    lines.push(line(
        "response_item",
        msg("developer", "<skills_instructions>\n- stale"),
    ));
    lines.push(line(
        "response_item",
        json!({"type": "function_call", "name": "shell", "arguments": "{}", "call_id": "c1"}),
    ));
    lines.push(line(
        "response_item",
        json!({"type": "function_call_output", "call_id": "c1", "output": "ok"}),
    ));
    lines.push(line(
        "response_item",
        msg("developer", "<permissions instructions>"),
    ));
    let got = seed(&rollout(&lines));
    let kinds: Vec<_> = got
        .items
        .iter()
        .map(|i| i["type"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        kinds,
        [
            "message",
            "function_call",
            "function_call_output",
            "message"
        ]
    );
    assert_eq!(got.dropped_reasoning, 1);
    // A call and its output stay paired even though the reasoning between
    // them and their request is gone.
    assert_eq!(got.items[1]["call_id"], got.items[2]["call_id"]);
}

#[test]
fn a_truncated_last_line_and_garbage_are_skipped() {
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "q")));
    lines.push("not json at all".to_owned());
    lines.push(line("response_item", msg("assistant", "a")));
    let mut text = rollout(&lines);
    text.push_str("{\"type\":\"response_item\",\"payload\":{\"type\":\"mess");
    let got = seed(&text);
    assert_eq!(got.items, vec![msg("user", "q"), msg("assistant", "a")]);
}

#[test]
fn compaction_replaces_everything_before_it() {
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "old question")));
    lines.push(line("response_item", msg("assistant", "old answer")));
    lines.push(line(
        "compacted",
        json!({"replacement_history": [
            msg("user", "summary of the past"),
            {"type": "reasoning", "summary": []},
        ]}),
    ));
    lines.push(line("response_item", msg("user", "new question")));
    let got = seed(&rollout(&lines));
    assert_eq!(
        got.items,
        vec![
            msg("user", "summary of the past"),
            msg("user", "new question")
        ]
    );
    assert_eq!(got.dropped_reasoning, 1);
}

#[test]
fn a_legacy_compaction_becomes_one_user_message() {
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "old")));
    lines.push(line("compacted", json!({"message": "the summary"})));
    lines.push(line("response_item", msg("assistant", "after")));
    let got = seed(&rollout(&lines));
    assert_eq!(
        got.items,
        vec![msg("user", "the summary"), msg("assistant", "after")]
    );

    let empty = seed(&rollout(&[line("compacted", json!({"message": ""}))]));
    assert_eq!(empty.items, vec![msg("user", "(no summary available)")]);

    // A compaction record of an unknown shape leaves the history alone.
    let mut lines = prefix();
    lines.push(line("response_item", msg("user", "kept")));
    lines.push(line("compacted", json!({"something": "else"})));
    assert_eq!(seed(&rollout(&lines)).items, vec![msg("user", "kept")]);
}

#[test]
fn the_size_cap_is_enforced_and_reported() {
    let mut lines = prefix();
    for i in 0..10 {
        lines.push(line(
            "response_item",
            msg("user", &format!("{i}{}", "x".repeat(100))),
        ));
    }
    let text = rollout(&lines);
    let err = seed_from_reader_limited(text.as_bytes(), 500).unwrap_err();
    assert!(
        matches!(err, SeedError::TooLarge { limit: 500, .. }),
        "{err}"
    );
    assert!(err.to_string().contains("too large"));
    assert!(seed_from_reader_limited(text.as_bytes(), 1 << 20).is_ok());
    // The cap counts what is replayed: compaction resets it.
    let mut lines = vec![line("turn_context", json!({}))];
    for _ in 0..10 {
        lines.push(line("response_item", msg("user", &"y".repeat(100))));
    }
    lines.push(line(
        "compacted",
        json!({"replacement_history": [msg("user", "s")]}),
    ));
    assert!(seed_from_reader_limited(rollout(&lines).as_bytes(), 1500).is_ok());
}

#[test]
fn rollouts_are_found_in_sessions_and_the_archive_but_not_by_traversal() {
    let home = tempfile::tempdir().unwrap();
    let day = home.path().join("sessions/2026/11/02");
    std::fs::create_dir_all(&day).unwrap();
    let live = day.join("rollout-2026-11-02T10-00-00-th-live.jsonl");
    std::fs::write(&live, "").unwrap();
    std::fs::create_dir_all(home.path().join("archived_sessions")).unwrap();
    let archived = home
        .path()
        .join("archived_sessions/rollout-2026-10-01T10-00-00-th-old.jsonl");
    std::fs::write(&archived, "").unwrap();
    std::fs::write(day.join("rollout-2026-11-02T11-00-00-th-other.jsonl"), "").unwrap();

    assert_eq!(find_rollout(home.path(), "th-live"), Some(live));
    assert_eq!(find_rollout(home.path(), "th-old"), Some(archived));
    assert_eq!(find_rollout(home.path(), "th-missing"), None);
    // A suffix of another id is not that id.
    assert_eq!(find_rollout(home.path(), "live"), None);
    assert_eq!(find_rollout(home.path(), "../th-live"), None);
    assert_eq!(find_rollout(home.path(), ""), None);
}

#[test]
fn newest_rollout_directories_are_searched_first() {
    let home = tempfile::tempdir().unwrap();
    for day in ["2026/01/01", "2026/11/02"] {
        let dir = home.path().join("sessions").join(day);
        std::fs::create_dir_all(&dir).unwrap();
    }
    // Same thread id in two places cannot happen for real; this only pins
    // the order of the walk.
    let old = home
        .path()
        .join("sessions/2026/01/01/rollout-2026-01-01T00-00-00-dup.jsonl");
    let new = home
        .path()
        .join("sessions/2026/11/02/rollout-2026-11-02T00-00-00-dup.jsonl");
    std::fs::write(&old, "").unwrap();
    std::fs::write(&new, "").unwrap();
    assert_eq!(find_rollout(home.path(), "dup"), Some(new));
}

#[test]
fn batches_respect_the_item_and_byte_bounds() {
    let small: Vec<Value> = (0..600).map(|i| json!({"i": i})).collect();
    let batches = chunks(small.clone());
    assert_eq!(
        batches.iter().map(Vec::len).collect::<Vec<_>>(),
        [256, 256, 88]
    );
    assert_eq!(batches.concat(), small);

    let big = "z".repeat(3 * 1024 * 1024);
    let items = vec![json!({"t": big}), json!({"t": big}), json!({"t": "tiny"})];
    let batches = chunks(items);
    assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(chunks(Vec::new()).len(), 0);
}

#[test]
fn the_plugin_marker_round_trips_and_keeps_other_keys() {
    assert_eq!(recorded_fingerprint(&Value::Null), "");
    assert_eq!(recorded_fingerprint(&json!({"other": 1})), "");
    let extra = extra_with_fingerprint(&json!({"other": 1}), "fp1");
    assert_eq!(extra, json!({"other": 1, "plugins": "fp1"}));
    assert_eq!(recorded_fingerprint(&extra), "fp1");
    // No plugins: the key goes away, and an empty object collapses to null so
    // refs without plugins stay what they were.
    assert_eq!(extra_with_fingerprint(&extra, ""), json!({"other": 1}));
    assert_eq!(extra_with_fingerprint(&Value::Null, ""), Value::Null);
    assert_eq!(
        extra_with_fingerprint(&json!({"plugins": "x"}), ""),
        Value::Null
    );
}
