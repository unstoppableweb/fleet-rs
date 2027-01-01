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
        line("session_meta", json!({"id": ROLLOUT_V7_ID})),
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
    let old = json!([{"type": "namespace", "name": "mcp__old", "tools": []}]);
    for item in [
        json!({"type": "additional_tools", "role": "developer", "tools": old}),
        json!({"type": "tool_search_call", "call_id": "s1", "execution": "client", "arguments": {}}),
        json!({"type": "tool_search_output", "call_id": "s1", "status": "completed",
            "execution": "client", "tools": old}),
    ] {
        lines.push(line("response_item", item));
    }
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
            "message",
            "tool_search_call"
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
            {"type": "additional_tools", "role": "developer", "tools": []},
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

    let local = jiff::Timestamp::from_second(1)
        .unwrap()
        .to_zoned(jiff::tz::TimeZone::system());
    let day = home
        .path()
        .join(local.strftime("sessions/%Y/%m/%d").to_string());
    std::fs::create_dir_all(&day).unwrap();
    let target = day.join(format!(
        "rollout-{}-{ROLLOUT_V7_ID}.jsonl",
        local.strftime("%Y-%m-%dT%H-%M-%S")
    ));
    std::fs::write(&target, "").unwrap();
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 4),
        RolloutLookup::LimitReached("sessions")
    );
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 5),
        RolloutLookup::Found(target)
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
#[expect(unsafe_code, reason = "Windows test-only NTFS junction ioctl")]
fn make_ntfs_junction(link: &Path, target: &Path) -> io::Result<()> {
    use std::ffi::{OsStr, c_void};
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
    use std::ptr;

    const FILE_GENERIC_WRITE: u32 = 0x4000_0000;
    const SHARE_ALL: u32 = 0x0000_0007;
    const OPEN_EXISTING: u32 = 3;
    const FILE_FLAG_OPEN_REPARSE_POINT_AND_BACKUP: u32 = 0x0220_0000;
    const FSCTL_SET_REPARSE_POINT: u32 = 0x0009_00A4;
    const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share: u32,
            sec: *const c_void,
            disp: u32,
            flags: u32,
            tmpl: *mut c_void,
        ) -> *mut c_void;
        fn DeviceIoControl(
            handle: *mut c_void,
            code: u32,
            in_buf: *const u8,
            in_len: u32,
            out_buf: *mut c_void,
            out_len: u32,
            returned: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
    }

    std::fs::create_dir(link)?;
    let print = fleet_core::file_uri::strip_verbatim(&target.canonicalize()?.to_string_lossy());
    let sub = format!(r"\??\{print}");
    let sw: Vec<u16> = OsStr::new(&sub).encode_wide().collect();
    let pw: Vec<u16> = OsStr::new(&print).encode_wide().collect();
    let sb = u16::try_from(sw.len() * 2)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "junction target too long"))?;
    let pb = u16::try_from(pw.len() * 2)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "junction target too long"))?;
    let dlen = 8u16 + sb + 2 + pb + 2;
    let mut buf = Vec::with_capacity(8 + usize::from(dlen));
    buf.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
    for word in [dlen, 0, 0, sb, sb + 2, pb] {
        buf.extend_from_slice(&word.to_le_bytes());
    }
    for unit in sw.into_iter().chain(Some(0)).chain(pw).chain(Some(0)) {
        buf.extend_from_slice(&unit.to_le_bytes());
    }
    let jw: Vec<u16> = link.as_os_str().encode_wide().chain(Some(0)).collect();
    let len = u32::try_from(buf.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "reparse buffer too large"))?;
    let mut returned = 0u32;
    // SAFETY: `jw` is NUL-terminated UTF-16 and `buf` holds a valid
    // REPARSE_DATA_BUFFER of `len` bytes for `FSCTL_SET_REPARSE_POINT`.
    unsafe {
        let raw = CreateFileW(
            jw.as_ptr(),
            FILE_GENERIC_WRITE,
            SHARE_ALL,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT_AND_BACKUP,
            ptr::null_mut(),
        );
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let handle = OwnedHandle::from_raw_handle(raw);
        let ok = DeviceIoControl(
            handle.as_raw_handle(),
            FSCTL_SET_REPARSE_POINT,
            buf.as_ptr(),
            len,
            ptr::null_mut(),
            0,
            &raw mut returned,
            ptr::null_mut(),
        );
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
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
        open_rollout_in_home(&nested_home, Path::new(r"sessions\..\..\outside.jsonl"))
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // NTFS junction at codex_home itself is refused by lookup and read.
    let home_link_root = tempfile::tempdir().unwrap();
    let home_link = home_link_root.path().join("codex-home");
    make_ntfs_junction(&home_link, outside.path()).unwrap();
    assert_eq!(
        find_rollout(&home_link, ROLLOUT_V7_ID, 4),
        RolloutLookup::Unreadable("CODEX_HOME")
    );
    assert!(matches!(
        read_seed(&home_link, &exact_archive_path(&home_link)),
        Err(SeedError::Io(err)) if err.kind() == io::ErrorKind::PermissionDenied
    ));

    // NTFS junction at an ancestor of codex_home is refused by lookup and read.
    let real_parent = tempfile::tempdir().unwrap();
    let real_child_home = real_parent.path().join("nested_home");
    let real_child_target = exact_archive_path(&real_child_home);
    std::fs::create_dir_all(real_child_target.parent().unwrap()).unwrap();
    std::fs::write(&real_child_target, rollout(&lines)).unwrap();
    let ancestor_root = tempfile::tempdir().unwrap();
    let ancestor_link = ancestor_root.path().join("linked_parent");
    make_ntfs_junction(&ancestor_link, real_parent.path()).unwrap();
    let nested_via_junction = ancestor_link.join("nested_home");
    assert_eq!(
        find_rollout(&nested_via_junction, ROLLOUT_V7_ID, 4),
        RolloutLookup::Unreadable("CODEX_HOME")
    );
    assert!(matches!(
        read_seed(
            &nested_via_junction,
            &exact_archive_path(&nested_via_junction)
        ),
        Err(SeedError::Io(err)) if err.kind() == io::ErrorKind::PermissionDenied
    ));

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

    let id = ROLLOUT_V7_ID.parse().unwrap();
    let suffix = format!("-{id}.jsonl");
    let year_home_pinned = open_codex_home(year_home.path()).unwrap();
    let year_home_handle = year_home_pinned.last().unwrap();
    assert_eq!(
        exact_rollout_win(year_home_handle, year_home.path(), id, &suffix),
        None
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

    // Enumeration descent skips reparse directories via handle enumeration
    // while descending real directories and skipping non-matching files.
    let real_year = sessions.join("2025");
    std::fs::create_dir(&real_year).unwrap();
    std::fs::write(real_year.join("notes.txt"), "ignore").unwrap();
    let real_rollout = real_year.join(format!("rollout-2025-01-01T00-00-00-{ROLLOUT_V7_ID}.jsonl"));
    std::fs::write(&real_rollout, rollout(&lines)).unwrap();
    let ChildDirOpen::Dir(sessions_handle) =
        open_child_dir_no_follow(year_home_handle, std::ffi::OsStr::new("sessions"))
    else {
        panic!("expected readable sessions directory handle");
    };
    let mut saw_junction = false;
    let mut saw_real = false;
    fleet_core::win_fs::visit_dir_entries(&sessions_handle, |name, attrs| {
        if name == year.file_name().unwrap() {
            saw_junction = true;
            assert!(!should_descend_win_entry(&name, attrs, 0));
        } else if name == real_year.file_name().unwrap() {
            saw_real = true;
            assert!(should_descend_win_entry(&name, attrs, 0));
        }
        true
    })
    .unwrap();
    drop(sessions_handle);
    drop(year_home_pinned);
    assert!(saw_junction && saw_real);
    assert_eq!(
        find_rollout(year_home.path(), ROLLOUT_V7_ID, 8),
        RolloutLookup::Found(real_rollout)
    );
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows test-only READ_CONTROL access probe")]
fn open_read_control_only(path: &Path) -> io::Result<()> {
    use std::ffi::c_void;
    use std::os::windows::io::{FromRawHandle as _, OwnedHandle};
    use std::ptr;

    const SHARE_ALL: u32 = 0x0000_0007;
    const OPEN_EXISTING: u32 = 3;
    const BACKUP_NO_FOLLOW: u32 = 0x0220_0000;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share: u32,
            sec: *const c_void,
            disp: u32,
            flags: u32,
            tmpl: *mut c_void,
        ) -> *mut c_void;
    }

    let wide = fleet_core::win_ipc_acl::encode_wide_nul(path.as_os_str())?;
    // SAFETY: `wide` is NUL-terminated UTF-16; owned handle is dropped on return.
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            fleet_core::win_fs::READ_CONTROL,
            SHARE_ALL,
            ptr::null(),
            OPEN_EXISTING,
            BACKUP_NO_FOLLOW,
            ptr::null_mut(),
        )
    };
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `CreateFileW` returned a fresh valid handle.
    let _owned = unsafe { OwnedHandle::from_raw_handle(raw) };
    Ok(())
}

#[cfg(windows)]
struct DirDaclGuard {
    handle: std::os::windows::io::OwnedHandle,
    full_sd: fleet_core::win_ipc_acl::OwnerOnlySd,
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows test-only DACL setup and cleanup")]
impl DirDaclGuard {
    fn apply(path: &Path, access_mask: &str) -> io::Result<Self> {
        use std::ffi::c_void;
        use std::os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle};
        use std::ptr;

        const WRITE_DAC: u32 = 0x0004_0000;
        const SHARE_ALL: u32 = 0x0000_0007;
        const OPEN_EXISTING: u32 = 3;
        const BACKUP_NO_FOLLOW: u32 = 0x0220_0000;
        const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;
        const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateFileW(
                name: *const u16,
                access: u32,
                share: u32,
                sec: *const c_void,
                disp: u32,
                flags: u32,
                tmpl: *mut c_void,
            ) -> *mut c_void;
        }
        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn SetKernelObjectSecurity(handle: *mut c_void, sec_info: u32, sd: *mut c_void) -> i32;
        }

        let wide = fleet_core::win_ipc_acl::encode_wide_nul(path.as_os_str())?;
        let sid = fleet_core::win_ipc_acl::current_user_sid_string()?;
        // Include an Owner Rights (`OW` / `S-1-3-4`) ACE with the same exact
        // mask so Windows does not implicitly grant the owner `READ_CONTROL`.
        let body = format!("(A;;{access_mask};;;{sid})(A;;{access_mask};;;OW)");
        let restricted_sd = fleet_core::win_ipc_acl::OwnerOnlySd::from_dacl_body(&body)?;
        let full_sd = fleet_core::win_ipc_acl::OwnerOnlySd::for_user_ace("A;OICI;FA")?;
        // SAFETY: `wide` is NUL-terminated UTF-16 and `restricted_sd` holds a
        // valid self-relative Win32 descriptor alive across the call.
        let handle = unsafe {
            let raw = CreateFileW(
                wide.as_ptr(),
                WRITE_DAC,
                SHARE_ALL,
                ptr::null(),
                OPEN_EXISTING,
                BACKUP_NO_FOLLOW,
                ptr::null_mut(),
            );
            if raw.is_null() || raw == INVALID_HANDLE_VALUE {
                return Err(io::Error::last_os_error());
            }
            let owned = OwnedHandle::from_raw_handle(raw);
            if SetKernelObjectSecurity(
                owned.as_raw_handle(),
                DACL_SECURITY_INFORMATION,
                restricted_sd.raw_descriptor(),
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            owned
        };
        Ok(Self { handle, full_sd })
    }
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows test-only DACL setup and cleanup")]
impl Drop for DirDaclGuard {
    fn drop(&mut self) {
        use std::ffi::c_void;
        use std::os::windows::io::AsRawHandle as _;

        const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;

        #[link(name = "advapi32")]
        unsafe extern "system" {
            fn SetKernelObjectSecurity(handle: *mut c_void, sec_info: u32, sd: *mut c_void) -> i32;
        }

        // SAFETY: `self.handle` holds `WRITE_DAC` and `self.full_sd` holds a
        // valid self-relative Win32 descriptor.
        let _ = unsafe {
            SetKernelObjectSecurity(
                self.handle.as_raw_handle(),
                DACL_SECURITY_INFORMATION,
                self.full_sd.raw_descriptor(),
            )
        };
    }
}

#[cfg(windows)]
#[test]
fn win_rollout_lookup_and_read_support_non_listable_home_acl() {
    let outer = tempfile::tempdir().unwrap();
    let home = outer.path().join("codex-home");
    let exact = exact_archive_path(&home);
    let item = msg("user", "traverse only item");
    let mut lines = prefix();
    lines.push(line("response_item", item.clone()));
    std::fs::create_dir_all(exact.parent().unwrap()).unwrap();
    std::fs::write(&exact, rollout(&lines)).unwrap();

    let sessions = home.join("sessions");
    let day = sessions.join("2026/11/02");
    std::fs::create_dir_all(&day).unwrap();
    let v4_rollout = day.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V4_ID}.jsonl"));
    std::fs::write(&v4_rollout, rollout(&lines)).unwrap();

    // Grant only FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE (no
    // FILE_LIST_DIRECTORY and no READ_CONTROL) on CODEX_HOME.
    let _home_guard = DirDaclGuard::apply(&home, "0x001000A0").unwrap();
    assert_eq!(
        open_read_control_only(&home).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        std::fs::read_dir(&home).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        fleet_core::win_fs::open_dir_walk_no_follow(&home)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        find_rollout(&home, ROLLOUT_V7_ID, 4),
        RolloutLookup::Found(exact.clone())
    );
    assert_eq!(read_seed(&home, &exact).unwrap().items, vec![item]);

    // Fallback enumeration opens `sessions` without READ_CONTROL.
    {
        let _sessions_list_only = DirDaclGuard::apply(&sessions, "0x001000A1").unwrap();
        assert_eq!(
            open_read_control_only(&sessions).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            find_rollout(&home, ROLLOUT_V4_ID, 8),
            RolloutLookup::Found(v4_rollout)
        );
    }

    // A non-listable `sessions` directory reports unreadable on fallback walk.
    {
        let _sessions_no_list = DirDaclGuard::apply(&sessions, "0x001000A0").unwrap();
        assert_eq!(
            open_read_control_only(&sessions).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            find_rollout(&home, ROLLOUT_V4_ID, 8),
            RolloutLookup::Unreadable("sessions")
        );
    }
}

#[cfg(windows)]
#[test]
fn win_rollout_open_pins_ancestors_without_delete_share() {
    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    let day = sessions.join("2026/11/02");
    std::fs::create_dir_all(&day).unwrap();
    let target = day.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V4_ID}.jsonl"));
    std::fs::write(&target, "").unwrap();
    let moved = home.path().join("sessions-moved");
    let rel = Path::new(r"sessions\2026\11\02").join(target.file_name().unwrap());

    let mut rename_os_error = None;
    let (file, _size) = open_rollout_in_home_with(home.path(), &rel, || {
        rename_os_error = std::fs::rename(&sessions, &moved)
            .err()
            .and_then(|err| err.raw_os_error());
    })
    .unwrap();
    assert_eq!(rename_os_error, Some(32));
    drop(file);
    std::fs::rename(&sessions, &moved).unwrap();
}

#[cfg(windows)]
#[test]
fn win_rollout_lookup_and_read_reject_unc_home_before_open() {
    for unc_home in [
        Path::new(r"\\server\share\codex"),
        Path::new(r"\\?\UNC\server\share\codex"),
    ] {
        assert_eq!(
            find_rollout(unc_home, ROLLOUT_V7_ID, 4),
            RolloutLookup::Unreadable("CODEX_HOME"),
            "{unc_home:?}"
        );
        let rollout_path = exact_archive_path(unc_home);
        assert!(
            matches!(
                read_seed(unc_home, &rollout_path),
                Err(SeedError::Io(err)) if err.kind() == io::ErrorKind::PermissionDenied
            ),
            "{unc_home:?}"
        );
    }
}

#[cfg(windows)]
#[test]
fn win_rollout_read_rejects_drive_qualified_or_rooted_suffix() {
    let home = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let outside_rollout = outside
        .path()
        .join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V7_ID}.jsonl"));
    let item = msg("user", "outside item");
    let mut lines = prefix();
    lines.push(line("response_item", item));
    std::fs::write(&outside_rollout, rollout(&lines)).unwrap();

    // `strip_prefix_ci` accepts a drive-qualified suffix after `home\`;
    // `strip_codex_home` and `read_seed` must refuse non-normal components.
    let crafted = PathBuf::from(format!(
        r"{}\{}",
        home.path().display(),
        outside_rollout.display()
    ));
    assert!(fleet_core::win_fs::strip_prefix_ci(&crafted, home.path()).is_some());
    assert_eq!(
        strip_codex_home(home.path(), &crafted).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(matches!(
        read_seed(home.path(), &crafted),
        Err(SeedError::Io(err)) if err.kind() == io::ErrorKind::InvalidInput
    ));
    assert_eq!(
        strip_codex_home(home.path(), home.path())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    for bad in [
        Path::new(""),
        Path::new(r"D:rollout.jsonl"),
        Path::new(r"D:\rollout.jsonl"),
        Path::new(r"\rooted.jsonl"),
        Path::new(r".\rollout.jsonl"),
        Path::new(r"sessions\..\rollout.jsonl"),
    ] {
        assert_eq!(
            validated_relative_components(bad).unwrap_err().kind(),
            io::ErrorKind::InvalidInput,
            "{bad:?}"
        );
    }
}

#[test]
fn bounded_rollout_reader_enforces_raw_byte_cap() {
    struct CountingReader<'a> {
        data: &'a [u8],
        pos: usize,
        pulled: usize,
    }

    impl Read for CountingReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let remaining = &self.data[self.pos..];
            let n = remaining.len().min(buf.len()).min(64);
            buf[..n].copy_from_slice(&remaining[..n]);
            self.pos += n;
            self.pulled += n;
            Ok(n)
        }
    }

    // Skipped records keep the replayed seed size at zero so only the raw
    // file-byte cap bounds the read.
    let skipped_line = line("event_msg", json!({"type": "heartbeat"}));
    let mut lines = vec![skipped_line; 64];
    lines[0] = line("session_meta", json!({"id": ROLLOUT_V7_ID}));
    let text = rollout(&lines);
    let exact_len = text.len() as u64;
    assert!(exact_len > 512);

    assert_eq!(
        seed_from_bounded_reader(text.as_bytes(), exact_len, ROLLOUT_V7_ID).unwrap(),
        Seed::default()
    );

    let cap = 256u64;
    let mut reader = CountingReader {
        data: text.as_bytes(),
        pos: 0,
        pulled: 0,
    };
    let err = seed_from_bounded_reader(&mut reader, cap, ROLLOUT_V7_ID).unwrap_err();
    assert!(
        matches!(
            err,
            SeedError::TooLarge {
                size: 257,
                limit: 256
            }
        ),
        "{err}"
    );
    assert_eq!(reader.pulled, 257);

    let home = tempfile::tempdir().unwrap();
    let exact = exact_archive_path(home.path());
    std::fs::create_dir_all(exact.parent().unwrap()).unwrap();
    std::fs::write(&exact, &text).unwrap();
    assert!(matches!(
        read_seed_limited(home.path(), &exact, cap),
        Err(SeedError::TooLarge { limit: 256, .. })
    ));
    assert_eq!(
        read_seed_limited(home.path(), &exact, exact_len).unwrap(),
        Seed::default()
    );
}

#[test]
fn only_the_first_record_identifies_a_fork() {
    let home = tempfile::tempdir().unwrap();
    let archive = home.path().join("archived_sessions");
    std::fs::create_dir(&archive).unwrap();
    let path = |stamp: &str, id: &str| archive.join(format!("rollout-{stamp}-{id}.jsonl"));
    let stamp = "2026-11-02T10-00-00";
    let child = path(stamp, ROLLOUT_V7_ID);
    let item = msg("user", "from parent");
    let records = [
        line("session_meta", json!({"id": ROLLOUT_V7_ID})),
        line("session_meta", json!({"id": ROLLOUT_V4_ID})),
        line("turn_context", json!({})),
        line("response_item", item.clone()),
    ];
    let fork = rollout(&records);
    std::fs::write(&child, &fork).unwrap();
    assert_eq!(read_seed(home.path(), &child).unwrap().items, vec![item]);
    for wrong in [
        path(stamp, ROLLOUT_V4_ID),
        path("2026-11-02T25-00-00", ROLLOUT_V7_ID),
    ] {
        std::fs::write(&wrong, &fork).unwrap();
        assert!(read_seed(home.path(), &wrong).is_err());
    }
    for bad in [
        rollout(&records[2..]),
        format!("{{\n{fork}"),
        format!("{{}}\n{fork}"),
    ] {
        std::fs::write(&child, bad).unwrap();
        assert!(read_seed(home.path(), &child).is_err());
    }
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

#[test]
fn rollout_dir_descent_checks_depth_type_and_utf8_names() {
    assert!(is_utf8_dir_name(std::ffi::OsStr::new("2026")));
    #[cfg(windows)]
    {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt as _;

        use fleet_core::win_fs::{FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT};

        assert!(should_descend_win_entry(
            std::ffi::OsStr::new("2026"),
            FILE_ATTRIBUTE_DIRECTORY,
            3
        ));
        assert!(!should_descend_win_entry(
            std::ffi::OsStr::new("2026"),
            FILE_ATTRIBUTE_DIRECTORY,
            4
        ));
        assert!(!should_descend_win_entry(
            std::ffi::OsStr::new("2026"),
            FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT,
            0
        ));
        assert!(!should_descend_win_entry(
            std::ffi::OsStr::new("note.txt"),
            0,
            0
        ));

        let non_utf8 = OsString::from_wide(&[u16::from(b'z'), 0xD800]);
        assert!(!is_utf8_dir_name(&non_utf8));
        assert!(!should_descend_win_entry(
            &non_utf8,
            FILE_ATTRIBUTE_DIRECTORY,
            0
        ));
    }
    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt as _;

        assert!(!is_utf8_dir_name(OsStr::from_bytes(b"zzz-\xff")));
    }
}

#[cfg(unix)]
#[test]
fn unix_non_utf8_dir_is_skipped_without_spending_budget() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt as _;

    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let bad_dir = sessions.join(OsStr::from_bytes(b"zzz-\xff"));
    if std::fs::create_dir(&bad_dir).is_err() {
        return;
    }
    for i in 0..16 {
        std::fs::write(bad_dir.join(format!("f{i:02}")), "").unwrap();
    }
    let real_dir = sessions.join("2026/11/02");
    std::fs::create_dir_all(&real_dir).unwrap();
    let target = real_dir.join(format!("rollout-2026-11-02T10-00-00-{ROLLOUT_V7_ID}.jsonl"));
    std::fs::write(&target, "").unwrap();
    assert_eq!(
        find_rollout(home.path(), ROLLOUT_V7_ID, 6),
        RolloutLookup::Found(target)
    );
}

#[cfg(unix)]
#[test]
fn unix_non_utf8_entry_skips_file_type_and_returns_not_found() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt as _;

    let suffix = format!("-{ROLLOUT_V7_ID}.jsonl");
    let expected_len = ROLLOUT_PREFIX.len() + ROLLOUT_STAMP_LEN + suffix.len();
    let mut probed = false;
    let action = classify_entry(
        OsStr::from_bytes(b"bad-\xff"),
        expected_len,
        &suffix,
        0,
        || {
            probed = true;
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        },
    );
    assert_eq!(action, EntryAction::Skip);
    assert!(!probed);

    let unreadable = classify_entry(OsStr::new("valid-entry"), expected_len, &suffix, 0, || {
        Err(io::Error::from(io::ErrorKind::PermissionDenied))
    });
    assert_eq!(unreadable, EntryAction::Unreadable);

    let home = tempfile::tempdir().unwrap();
    let sessions = home.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let bad_entry = sessions.join(OsStr::from_bytes(b"bad-\xff"));
    if std::fs::write(&bad_entry, "").is_ok() {
        assert_eq!(
            find_rollout_with(home.path(), ROLLOUT_V7_ID, 4, |_| {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            }),
            RolloutLookup::NotFound
        );
        assert_eq!(
            find_rollout(home.path(), ROLLOUT_V7_ID, 4),
            RolloutLookup::NotFound
        );
    }
}
