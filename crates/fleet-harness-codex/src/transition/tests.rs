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
    let live = day.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V4_ID}.jsonl"));
    std::fs::write(&live, "").unwrap();
    let archive = home.path().join("archived_sessions");
    std::fs::create_dir_all(&archive).unwrap();
    let archived_id = "00000000-0000-4000-8000-000000000002";
    let archived = archive.join(format!("rollout-2026-11-02T10-00-00-{archived_id}.jsonl"));
    std::fs::write(&archived, "").unwrap();
    let uppercase = "00000000-0000-4000-8000-00000000000A";
    std::fs::write(
        archive.join(format!("rollout-2026-11-02T10-00-00-{uppercase}.jsonl")),
        "",
    )
    .unwrap();

    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V4_ID, 4),
        RolloutLookup::Found(live)
    );
    assert_eq!(
        find_rollout(home.path(), archived_id, 4),
        RolloutLookup::Found(archived)
    );
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
    for invalid in ["../th-live", "", "000000000001", uppercase] {
        assert_eq!(
            find_rollout(home.path(), invalid, 4),
            RolloutLookup::InvalidId
        );
    }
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
    let old = home.path().join(format!(
        "sessions/2026/01/01/rollout-2026-01-01T00-00-00-{ROLLOUT_V4_ID}.jsonl"
    ));
    let new = home.path().join(format!(
        "sessions/2026/11/02/rollout-2026-11-02T00-00-00-{ROLLOUT_V4_ID}.jsonl"
    ));
    std::fs::write(&old, "").unwrap();
    std::fs::write(&new, "").unwrap();
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V4_ID, 5),
        RolloutLookup::Found(new)
    );
}

const ROLLOUT_V7_ID: &str = "00000000-0000-7000-8000-000000000001";
const ROLLOUT_V4_ID: &str = "00000000-0000-4000-8000-000000000001";

fn exact_archive_path(home: &Path) -> PathBuf {
    let time = "1970-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
    let local = time.to_zoned(jiff::tz::TimeZone::system());
    let stamp = local.strftime("%Y-%m-%dT%H-%M-%S");
    home.join(format!(
        "archived_sessions/rollout-{stamp}-{ROLLOUT_V7_ID}.jsonl"
    ))
}

fn write_session_entries(home: &Path, count: usize) {
    let sessions = home.join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    for index in 0..count {
        std::fs::write(sessions.join(format!("entry-{index}")), "").unwrap();
    }
}

#[test]
fn rollout_lookup_checks_exact_archive_path_before_walk() {
    let home = tempfile::tempdir().unwrap();
    let day = home.path().join("sessions/2026/11/02");
    std::fs::create_dir_all(&day).unwrap();
    let active = day.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V7_ID}.jsonl"));
    std::fs::write(active, "").unwrap();
    let exact = exact_archive_path(home.path());
    std::fs::create_dir_all(exact.parent().unwrap()).unwrap();
    std::fs::write(&exact, "").unwrap();

    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::Found(exact.clone())
    );
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 0),
        RolloutLookup::Found(exact)
    );
}

#[cfg(unix)]
#[test]
fn rollout_lookup_rejects_symlink_files_and_roots() {
    let home = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let target = exact_archive_path(outside.path());
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, "").unwrap();
    let exact = exact_archive_path(home.path());
    std::fs::create_dir_all(exact.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&target, &exact).unwrap();
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 0),
        RolloutLookup::LimitReached("archived_sessions")
    );
    assert!(matches!(
        read_seed(home.path(), &exact),
        Err(SeedError::Io(_))
    ));

    let linked_root = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(
        target.parent().unwrap(),
        linked_root.path().join("archived_sessions"),
    )
    .unwrap();
    assert_eq!(
        find_rollout(linked_root.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
    assert!(matches!(
        read_seed(linked_root.path(), &exact_archive_path(linked_root.path())),
        Err(SeedError::Io(_))
    ));

    let time = "1970-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
    let local = time.to_zoned(jiff::tz::TimeZone::system());
    let day = home
        .path()
        .join("sessions")
        .join(local.strftime("%Y/%m/%d").to_string());
    std::fs::create_dir_all(day.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(target.parent().unwrap(), day).unwrap();
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );

    let year_home = tempfile::tempdir().unwrap();
    let sessions = year_home.path().join("sessions");
    let year = sessions.join(local.strftime("%Y").to_string());
    let matching_day = outside.path().join(local.strftime("%m/%d").to_string());
    std::fs::create_dir(&sessions).unwrap();
    std::fs::create_dir_all(&matching_day).unwrap();
    std::fs::write(matching_day.join(target.file_name().unwrap()), "").unwrap();
    std::os::unix::fs::symlink(outside.path(), &year).unwrap();

    let mut probes = Vec::new();
    let id = ROLLOUT_V7_ID.parse().unwrap();
    let suffix = format!("-{id}.jsonl");
    assert_eq!(
        exact_rollout(year_home.path(), id, &suffix, |path| {
            probes.push(path.to_path_buf());
            std::fs::symlink_metadata(path)
        }),
        None
    );
    assert_eq!(
        probes,
        [sessions, year, year_home.path().join("archived_sessions")]
    );
    assert_eq!(
        find_rollout(year_home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
}

#[cfg(any(unix, windows))]
#[test]
fn rollout_read_accepts_hard_linked_files() {
    let home = tempfile::tempdir().unwrap();
    let source = home.path().join("entry-0");
    let exact = exact_archive_path(home.path());
    let item = msg("user", "remember the word pelican");
    let mut lines = prefix();
    lines.push(line("response_item", item.clone()));
    std::fs::create_dir_all(exact.parent().unwrap()).unwrap();
    std::fs::write(&source, rollout(&lines)).unwrap();
    std::fs::hard_link(&source, &exact).unwrap();

    let seed = read_seed(home.path(), &exact).unwrap();
    assert_eq!(seed.items, vec![item]);
}

#[cfg(windows)]
fn make_ntfs_junction(link: &Path, target: &Path) -> io::Result<()> {
    use std::os::windows::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let status = Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(0x0800_0000)
        .status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!("mklink /J exited with {status}")))
    }
}

#[cfg(windows)]
#[test]
fn windows_rollout_lookup_and_read_reject_ntfs_junctions() {
    let outside = tempfile::tempdir().unwrap();
    let target = exact_archive_path(outside.path());
    let item = msg("user", "hello from windows rollout");
    let mut lines = prefix();
    lines.push(line("response_item", item.clone()));
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, rollout(&lines)).unwrap();

    // Case-insensitive and verbatim home vs rollout path succeeds for real files.
    let verbatim_target = target.canonicalize().unwrap();
    let alt_home = PathBuf::from(outside.path().to_string_lossy().to_ascii_uppercase());
    let seed = read_seed(&alt_home, &verbatim_target).unwrap();
    assert_eq!(seed.items, vec![item]);

    // Rollout outside codex home or containing parent traversal is refused.
    let other_home = tempfile::tempdir().unwrap();
    assert!(matches!(
        read_seed(other_home.path(), &target),
        Err(SeedError::Io(_))
    ));
    let escape_root = tempfile::tempdir().unwrap();
    let nested_home = escape_root.path().join("home");
    std::fs::create_dir_all(nested_home.join("sessions")).unwrap();
    let outside_file = escape_root.path().join("outside.jsonl");
    std::fs::write(&outside_file, rollout(&lines)).unwrap();
    let dotdot_path = nested_home.join(r"sessions\..\..\outside.jsonl");
    assert!(matches!(
        read_seed(&nested_home, &dotdot_path),
        Err(SeedError::Io(_))
    ));
    assert_eq!(
        open_rollout(&dotdot_path).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    // NTFS junction at archived_sessions is refused by lookup and read.
    let archive_home = tempfile::tempdir().unwrap();
    let archive_link = archive_home.path().join("archived_sessions");
    make_ntfs_junction(&archive_link, target.parent().unwrap()).unwrap();
    assert_eq!(
        find_rollout(archive_home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
    assert!(matches!(
        read_seed(
            archive_home.path(),
            &archive_link.join(target.file_name().unwrap())
        ),
        Err(SeedError::Io(_))
    ));

    // NTFS junction at sessions/<Y> stops exact probes before traversing inside.
    let year_home = tempfile::tempdir().unwrap();
    let time = "1970-01-01T00:00:00Z".parse::<jiff::Timestamp>().unwrap();
    let local = time.to_zoned(jiff::tz::TimeZone::system());
    let sessions = year_home.path().join("sessions");
    let year = sessions.join(local.strftime("%Y").to_string());
    let matching_day = outside.path().join(local.strftime("%m/%d").to_string());
    std::fs::create_dir(&sessions).unwrap();
    std::fs::create_dir_all(&matching_day).unwrap();
    let day_file = matching_day.join(target.file_name().unwrap());
    std::fs::write(&day_file, rollout(&lines)).unwrap();
    make_ntfs_junction(&year, outside.path()).unwrap();

    let mut probes = Vec::new();
    let id = ROLLOUT_V7_ID.parse().unwrap();
    let suffix = format!("-{id}.jsonl");
    assert_eq!(
        exact_rollout(year_home.path(), id, &suffix, |path| {
            probes.push(path.to_path_buf());
            std::fs::symlink_metadata(path)
        }),
        None
    );
    assert_eq!(
        probes,
        [
            sessions,
            year.clone(),
            year_home.path().join("archived_sessions")
        ]
    );
    assert_eq!(
        find_rollout(year_home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::NotFound
    );
    let via_junction = year
        .join(local.strftime("%m/%d").to_string())
        .join(target.file_name().unwrap());
    assert!(matches!(
        read_seed(year_home.path(), &via_junction),
        Err(SeedError::Io(_))
    ));
}

#[test]
fn rollout_lookup_walks_after_timestamp_mismatch() {
    let home = tempfile::tempdir().unwrap();
    write_session_entries(home.path(), 4);
    let archive = home.path().join("archived_sessions");
    std::fs::create_dir_all(&archive).unwrap();
    let mismatch = archive.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V7_ID}.jsonl"));
    std::fs::write(&mismatch, "").unwrap();

    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::Found(mismatch)
    );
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
