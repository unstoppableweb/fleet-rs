//! Capability transition: carrying a conversation to a fresh thread whose
//! plugin roots differ.
//!
//! `thread/resume` cannot change a thread's `selectedCapabilityRoots` (it
//! keeps the ones the thread was started with; verified against codex-cli
//! 0.164.0), so a changed plugin selection is applied the way Canopy does it
//! (`codex/capability-transition.ts`): start a **new** thread with the new
//! roots, replay the old conversation into it with `thread/inject_items`, and
//! make the new thread id the session's native ref.
//!
//! # What is replayed
//!
//! The model-visible history is read from the old thread's rollout (a JSONL
//! file under `$CODEX_HOME/sessions`, read-only; fleet never writes there),
//! exactly as Canopy's `readCodexRolloutSeedItems` does, with these
//! additions found by looking at real rollouts:
//!
//! * Every rollout starts with the thread's **context prefix** as
//!   `response_item`s (tool declarations, the base instructions, the
//!   `<skills_instructions>` listing, `AGENTS.md`, the environment) before the
//!   first `turn_context` record. The new thread writes its own prefix, with
//!   *its* skills; replaying the old one would show the model a stale skill
//!   list. So only items after the first `turn_context` are carried over.
//! * Developer messages that list skills, apps or plugins
//!   (`<skills_instructions>`, `<apps_instructions>`,
//!   `<plugins_instructions>`) are dropped wherever they appear, for the same
//!   reason.
//! * Tool lists (`additional_tools`, `tool_search_output`) are dropped wherever
//!   they appear: Codex writes them again later in a thread, and in the history
//!   they declare the old thread's tools to the model. A `tool_search_call`
//!   stays; Codex (read at 0.177.1) gives it an empty result.
//!
//! A `compacted` record replaces everything before it with its
//! `replacement_history` (a legacy record with only a `message` becomes one
//! user message). All `reasoning` items are dropped: they are provider-private
//! and optional in a Responses input list, and we do not track route
//! families.

use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use compact_str::CompactString;
use serde_json::{Value, json};
use uuid::Uuid;

/// Key under `NativeRef.extra` that records the plugin fingerprint a thread
/// was started with.
pub(crate) const PLUGINS_KEY: &str = "plugins";

/// Key under `NativeRef.extra` that records the fleet tools the thread was
/// started with as dynamic tools (an array of names). Codex persists a
/// thread's dynamic tool definitions and keeps offering them to the model on
/// `thread/resume`, which cannot add or change them; the key is how a later
/// open knows they are there. Absent for a thread that has none, for a fork
/// (whether Codex carries them across is unverified), and for rows that
/// predate the record.
pub(crate) const DYNAMIC_TOOLS_KEY: &str = "dynamic_tools";

/// Most history (serialized bytes of the kept items) one transition replays.
pub(crate) const MAX_SEED_BYTES: u64 = 64 * 1024 * 1024;
/// While reading, history may grow to this many times the cap before the
/// read is abandoned (a compaction later in the file can shrink it again).
const STREAMING_SLACK: u64 = 4;
/// Longest single rollout line accepted.
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;
/// Rollouts bigger than this are refused without reading.
const MAX_ROLLOUT_FILE_BYTES: u64 = 1024 * 1024 * 1024;
/// Maximum number of directory entries to check in each history root.
pub(crate) const MAX_SCANNED_ENTRIES: usize = 1_000_000;
/// Start of a rollout file name, and the length of the timestamp after it.
const ROLLOUT_PREFIX: &str = "rollout-";
const ROLLOUT_STAMP_LEN: usize = "2026-11-02T10-00-00".len();
/// Items per `thread/inject_items` request.
const CHUNK_ITEMS: usize = 256;
/// Serialized bytes per `thread/inject_items` request.
const CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// The fingerprint recorded in a native ref's `extra` (`""` = no plugins, or
/// a ref that predates plugin support).
pub(crate) fn recorded_fingerprint(extra: &Value) -> &str {
    extra
        .get(PLUGINS_KEY)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// `previous` with the plugin fingerprint set to `fingerprint`; other keys of
/// an object are kept.
pub(crate) fn extra_with_fingerprint(previous: &Value, fingerprint: &str) -> Value {
    let mut map = match previous {
        Value::Object(map) => map.clone(),
        _ => serde_json::Map::new(),
    };
    if fingerprint.is_empty() {
        map.remove(PLUGINS_KEY);
    } else {
        map.insert(PLUGINS_KEY.to_owned(), Value::from(fingerprint));
    }
    if map.is_empty() {
        Value::Null
    } else {
        Value::Object(map)
    }
}

/// Whether the native ref records dynamic fleet tools on its thread.
pub(crate) fn has_dynamic_tools(extra: &Value) -> bool {
    extra
        .get(DYNAMIC_TOOLS_KEY)
        .and_then(Value::as_array)
        .is_some_and(|names| !names.is_empty())
}

/// `extra` with the dynamic fleet tools of the thread set to `names`; an empty
/// slice removes the record. Other keys are kept.
pub(crate) fn extra_with_dynamic_tools(extra: Value, names: &[CompactString]) -> Value {
    let mut map = match extra {
        Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    if names.is_empty() {
        map.remove(DYNAMIC_TOOLS_KEY);
    } else {
        map.insert(
            DYNAMIC_TOOLS_KEY.to_owned(),
            names.iter().map(CompactString::as_str).collect(),
        );
    }
    if map.is_empty() {
        Value::Null
    } else {
        Value::Object(map)
    }
}

/// Why a conversation could not be read for replay.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SeedError {
    #[error("Cannot carry over history: the file name has an invalid date or time.")]
    InvalidTime,
    #[error("Cannot carry over history: the first record does not identify this thread.")]
    InvalidHeader,
    /// The rollout could not be read.
    #[error("reading the thread's history: {0}")]
    Io(#[from] io::Error),
    /// The history is too large to replay.
    #[error("the thread's history is too large to carry over ({size} bytes, limit {limit})")]
    TooLarge {
        /// Size found.
        size: u64,
        /// Limit.
        limit: u64,
    },
}

/// A conversation read from a rollout, ready to inject.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Seed {
    /// Items to inject, oldest first.
    pub(crate) items: Vec<Value>,
    /// `reasoning` items left out.
    pub(crate) dropped_reasoning: usize,
}

fn is_dropped(item: &Value) -> bool {
    let kind = item.get("type").and_then(Value::as_str);
    // A tool list would declare the old thread's tools to the model.
    if let Some("reasoning" | "additional_tools" | "tool_search_output") = kind {
        return true;
    }
    // A listing of skills/apps/plugins goes stale with the roots.
    if kind == Some("message") && item.get("role").and_then(Value::as_str) == Some("developer") {
        let first_text = item
            .get("content")
            .and_then(Value::as_array)
            .and_then(|parts| parts.first())
            .and_then(|part| part.get("text"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        return [
            "<skills_instructions>",
            "<apps_instructions>",
            "<plugins_instructions>",
        ]
        .iter()
        .any(|tag| first_text.trim_start().starts_with(tag));
    }
    false
}

/// Reads one line (without the newline) into `buf`, refusing lines longer
/// than [`MAX_LINE_BYTES`]. `Ok(false)` at end of input.
fn read_line<R: BufRead>(reader: &mut R, buf: &mut Vec<u8>) -> Result<bool, SeedError> {
    buf.clear();
    let mut limited = reader.by_ref().take(MAX_LINE_BYTES as u64 + 1);
    let read = limited.read_until(b'\n', buf)?;
    if read == 0 {
        return Ok(false);
    }
    if buf.len() > MAX_LINE_BYTES {
        return Err(SeedError::TooLarge {
            size: buf.len() as u64,
            limit: MAX_LINE_BYTES as u64,
        });
    }
    Ok(true)
}

/// Extracts the replayable conversation from rollout JSONL (see the module
/// docs for the rules). Unparseable lines are skipped, which is what makes a
/// rollout truncated by a crash usable.
pub(crate) fn seed_from_reader<R: BufRead>(reader: R) -> Result<Seed, SeedError> {
    seed_from_reader_limited(reader, MAX_SEED_BYTES)
}

/// [`seed_from_reader`] with an explicit cap on the replayed bytes.
fn seed_from_reader_limited<R: BufRead>(mut reader: R, max_bytes: u64) -> Result<Seed, SeedError> {
    let mut items: Vec<Value> = Vec::new();
    let mut sizes: u64 = 0;
    let mut started = false;
    let mut dropped = 0usize;
    let mut buf = Vec::new();
    while read_line(&mut reader, &mut buf)? {
        let line = buf.trim_ascii();
        if line.is_empty() {
            continue;
        }
        let Ok(record) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        match record.get("type").and_then(Value::as_str) {
            Some("turn_context") => started = true,
            Some("response_item") if started => {
                let Some(payload) = record.get("payload").filter(|p| p.is_object()) else {
                    continue;
                };
                if is_dropped(payload) {
                    dropped += usize::from(
                        payload.get("type").and_then(Value::as_str) == Some("reasoning"),
                    );
                    continue;
                }
                sizes += line.len() as u64;
                // History before a later compaction is discarded, so the
                // strict cap is checked on the final result; this looser one
                // only bounds memory while reading.
                if sizes > max_bytes.saturating_mul(STREAMING_SLACK) {
                    return Err(SeedError::TooLarge {
                        size: sizes,
                        limit: max_bytes,
                    });
                }
                items.push(payload.clone());
            }
            Some("compacted") => {
                let payload = record.get("payload");
                let replacement: Option<Vec<Value>> = payload
                    .and_then(|p| p.get("replacement_history"))
                    .and_then(Value::as_array)
                    .filter(|a| a.iter().all(Value::is_object))
                    .cloned();
                let history = match (replacement, payload.and_then(|p| p.get("message"))) {
                    (Some(history), _) => history,
                    (None, Some(Value::String(message))) => vec![json!({
                        "type": "message",
                        "role": "user",
                        "content": [{
                            "type": "input_text",
                            "text": if message.is_empty() { "(no summary available)" } else { message },
                        }],
                    })],
                    // Neither shape: leave the history alone.
                    _ => continue,
                };
                started = true;
                items.clear();
                sizes = 0;
                for item in history {
                    if is_dropped(&item) {
                        dropped += usize::from(
                            item.get("type").and_then(Value::as_str) == Some("reasoning"),
                        );
                        continue;
                    }
                    sizes += serde_json::to_vec(&item).map_or(0, |v| v.len() as u64);
                    items.push(item);
                }
                if sizes > max_bytes.saturating_mul(STREAMING_SLACK) {
                    return Err(SeedError::TooLarge {
                        size: sizes,
                        limit: max_bytes,
                    });
                }
            }
            _ => {}
        }
    }
    if sizes > max_bytes {
        return Err(SeedError::TooLarge {
            size: sizes,
            limit: max_bytes,
        });
    }
    Ok(Seed {
        items,
        dropped_reasoning: dropped,
    })
}

/// Reads a bounded raw stream into a [`Seed`], refusing inputs larger than
/// `max_file_bytes` even if the file grows while being read.
fn seed_from_bounded_reader<R: Read>(
    reader: R,
    max_file_bytes: u64,
    thread_id: &str,
) -> Result<Seed, SeedError> {
    let cap = max_file_bytes.saturating_add(1);
    let mut buffered = BufReader::with_capacity(256 * 1024, reader.take(cap));
    check_header(&mut buffered, thread_id)?;
    let seed = seed_from_reader(&mut buffered)?;
    let read_bytes = cap - buffered.get_ref().limit();
    if read_bytes > max_file_bytes {
        return Err(SeedError::TooLarge {
            size: read_bytes,
            limit: max_file_bytes,
        });
    }
    Ok(seed)
}

fn check_header(reader: &mut impl BufRead, thread_id: &str) -> Result<(), SeedError> {
    // Codex 0.80 writes the child's metadata first; a fork may include its parent's later.
    let mut first = Vec::new();
    read_line(reader, &mut first)?;
    let header: Value = serde_json::from_slice(&first).map_err(|_| SeedError::InvalidHeader)?;
    if header["type"] != "session_meta" || header["payload"]["id"] != thread_id {
        return Err(SeedError::InvalidHeader);
    }
    Ok(())
}

fn validated_relative_components(relative: &Path) -> io::Result<Vec<&std::ffi::OsStr>> {
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part),
            std::path::Component::Prefix(_)
            | std::path::Component::RootDir
            | std::path::Component::CurDir
            | std::path::Component::ParentDir => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "rollout path must be a normal relative path under codex home",
                ));
            }
        }
    }
    if parts.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rollout path must name a file under codex home",
        ));
    }
    Ok(parts)
}

fn strip_codex_home(home: &Path, path: &Path) -> io::Result<PathBuf> {
    #[cfg(windows)]
    let relative = fleet_core::win_fs::strip_prefix_ci(path, home)
        .ok_or_else(|| io::Error::other("rollout path is outside codex home"))?;
    #[cfg(not(windows))]
    let relative = path
        .strip_prefix(home)
        .map_err(io::Error::other)?
        .to_path_buf();
    let _ = validated_relative_components(&relative)?;
    Ok(relative)
}

/// Reads the rollout at `path` (see [`seed_from_reader`]).
pub(crate) fn read_seed(home: &Path, path: &Path) -> Result<Seed, SeedError> {
    read_seed_limited(home, path, MAX_ROLLOUT_FILE_BYTES)
}

fn read_seed_limited(home: &Path, path: &Path, max_file_bytes: u64) -> Result<Seed, SeedError> {
    let relative = strip_codex_home(home, path)?;
    let (file, size) = open_rollout_in_home(home, &relative)?;
    if size > max_file_bytes {
        return Err(SeedError::TooLarge {
            size,
            limit: max_file_bytes,
        });
    }
    let (stamp, suffix) = path
        .file_stem()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(ROLLOUT_PREFIX))
        .and_then(|name| name.split_at_checked(ROLLOUT_STAMP_LEN))
        .ok_or(SeedError::InvalidTime)?;
    let format = "%Y-%m-%dT%H-%M-%S";
    let time =
        jiff::civil::DateTime::strptime(format, stamp).map_err(|_| SeedError::InvalidTime)?;
    if time.strftime(format).to_string() != stamp {
        return Err(SeedError::InvalidTime);
    }
    let thread_id = suffix.strip_prefix('-').ok_or(SeedError::InvalidHeader)?;
    seed_from_bounded_reader(file, max_file_bytes, thread_id)
}

#[cfg(unix)]
fn open_rollout_in_home(home: &Path, relative: &Path) -> io::Result<(std::fs::File, u64)> {
    let parts = validated_relative_components(relative)?;
    let mut resolved = home.canonicalize()?;
    for part in parts {
        resolved.push(part);
    }
    open_rollout(&resolved)
}

#[cfg(unix)]
fn open_rollout(path: &Path) -> io::Result<(std::fs::File, u64)> {
    use rustix::fs::{Mode, OFlags, openat};
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let name = path.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let dir = fleet_core::attachment::paths::open_directory(parent)?;
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let file = std::fs::File::from(openat(&dir, name, flags | OFlags::RDONLY, Mode::empty())?);
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok((file, metadata.len()))
}

#[cfg(windows)]
fn open_codex_home(home: &Path) -> io::Result<Vec<std::fs::File>> {
    let mut components = home.components();
    let drive = match components.next() {
        Some(std::path::Component::Prefix(prefix)) => match prefix.kind() {
            std::path::Prefix::Disk(drive) | std::path::Prefix::VerbatimDisk(drive) => drive,
            std::path::Prefix::UNC(..) | std::path::Prefix::VerbatimUNC(..) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "non-local codex home",
                ));
            }
            std::path::Prefix::DeviceNS(_) | std::path::Prefix::Verbatim(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "unsupported codex home prefix",
                ));
            }
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "codex home must be an absolute local drive path",
            ));
        }
    };
    if !matches!(components.next(), Some(std::path::Component::RootDir)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "codex home must be an absolute local drive path",
        ));
    }
    fleet_core::win_fs::ensure_local_drive_letter(drive)?;
    let (pinned, tail) =
        fleet_core::win_fs::walk_existing_prefix_pinned_no_follow(&home.join("sessions"))?;
    if tail.len() != 1 {
        return Err(io::Error::from(io::ErrorKind::NotFound));
    }
    let dir = pinned
        .last()
        .ok_or_else(|| io::Error::other("missing codex home handle"))?;
    fleet_core::win_fs::ensure_handle_on_local_disk(dir)?;
    Ok(pinned)
}

#[cfg(windows)]
fn open_rollout_in_home(home: &Path, relative: &Path) -> io::Result<(std::fs::File, u64)> {
    open_rollout_in_home_with(home, relative, || {})
}

#[cfg(windows)]
fn open_rollout_in_home_with(
    home: &Path,
    relative: &Path,
    before_leaf: impl FnOnce(),
) -> io::Result<(std::fs::File, u64)> {
    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, FILE_GENERIC_READ, FILE_READ_ATTRIBUTES, FILE_TRAVERSE,
        SHARE_ALL, SHARE_NO_DELETE, SYNCHRONIZE, ensure_handle_on_local_disk, file_identity,
        open_child_no_follow,
    };

    let parts = validated_relative_components(relative)?;
    let Some((leaf, dirs)) = parts.split_last() else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    let mut pinned = open_codex_home(home)?;
    let dir_access = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    for part in dirs {
        let parent = pinned
            .last()
            .ok_or_else(|| io::Error::other("missing rollout parent handle"))?;
        let next = open_child_no_follow(
            parent,
            part,
            dir_access,
            SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            ChildKind::Directory,
        )?;
        ensure_handle_on_local_disk(&next)?;
        pinned.push(next);
    }
    before_leaf();
    let parent = pinned
        .last()
        .ok_or_else(|| io::Error::other("missing rollout parent handle"))?;
    let file = open_child_no_follow(
        parent,
        leaf,
        FILE_GENERIC_READ,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::File,
    )?;
    ensure_handle_on_local_disk(&file)?;
    let id = file_identity(&file)?;
    if id.is_reparse_point() || id.is_dir() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    drop(pinned);
    Ok((file, id.size))
}

#[cfg(not(any(unix, windows)))]
fn open_rollout_in_home(_home: &Path, _relative: &Path) -> io::Result<(std::fs::File, u64)> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(not(windows))]
fn is_link_meta(meta: &std::fs::Metadata) -> bool {
    meta.file_type().is_symlink()
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RolloutLookup {
    Found(PathBuf),
    NotFound,
    LimitReached(&'static str),
    Unreadable(&'static str),
    InvalidId,
}

fn rollout_time(id: Uuid) -> Option<jiff::Zoned> {
    if id.get_version_num() != 7 || id.get_variant() != uuid::Variant::RFC4122 {
        return None;
    }
    let (seconds, _) = id.get_timestamp()?.to_unix();
    let timestamp = jiff::Timestamp::from_second(seconds.try_into().ok()?).ok()?;
    Some(timestamp.to_zoned(jiff::tz::TimeZone::system()))
}

fn rollout_day(home: &Path, id: Uuid) -> Option<PathBuf> {
    rollout_time(id).map(|local| home.join(local.strftime("sessions/%Y/%m/%d").to_string()))
}

fn sort_rollout_dirs<T: AsRef<Path> + Ord>(dirs: &mut [T], dir: &Path, day: Option<&Path>) {
    // The date branch pops first, followed by the newest remaining siblings.
    dirs.sort();
    if let Some(name) = day
        .and_then(|day| day.strip_prefix(dir).ok())
        .and_then(|tail| tail.iter().next())
        && let Some(index) = dirs
            .iter()
            .position(|child| child.as_ref().file_name() == Some(name))
    {
        dirs[index..].rotate_left(1);
    }
}

#[cfg(not(windows))]
fn exact_rollout(
    home: &Path,
    id: Uuid,
    suffix: &str,
    mut metadata: impl FnMut(&Path) -> io::Result<std::fs::Metadata>,
) -> Option<PathBuf> {
    let local = rollout_time(id)?;
    let stamp = local.strftime("%Y-%m-%dT%H-%M-%S");
    let name = format!("{ROLLOUT_PREFIX}{stamp}{suffix}");
    let day = Path::new("sessions").join(local.strftime("%Y/%m/%d").to_string());
    [day.as_path(), Path::new("archived_sessions")]
        .into_iter()
        .find_map(|dir| {
            let mut path = home.to_path_buf();
            for part in dir {
                path.push(part);
                if !metadata(&path).is_ok_and(|meta| meta.is_dir() && !is_link_meta(&meta)) {
                    return None;
                }
            }
            path.push(&name);
            let meta = metadata(&path).ok()?;
            (meta.is_file() && !is_link_meta(&meta)).then_some(path)
        })
}

#[cfg(windows)]
fn exact_rollout_win(
    home_dir: &std::fs::File,
    home: &Path,
    id: Uuid,
    suffix: &str,
) -> Option<PathBuf> {
    use std::ffi::OsStr;

    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, FILE_READ_ATTRIBUTES, FILE_TRAVERSE, SHARE_ALL,
        SHARE_NO_DELETE, SYNCHRONIZE, ensure_handle_on_local_disk, file_identity,
        open_child_no_follow,
    };

    let local = rollout_time(id)?;
    let stamp = local.strftime("%Y-%m-%dT%H-%M-%S");
    let name = format!("{ROLLOUT_PREFIX}{stamp}{suffix}");
    let year = local.strftime("%Y").to_string();
    let month = local.strftime("%m").to_string();
    let day = local.strftime("%d").to_string();
    let session_parts = ["sessions", year.as_str(), month.as_str(), day.as_str()];
    let archive_parts = ["archived_sessions"];
    let candidates: [&[&str]; 2] = [&session_parts, &archive_parts];
    let dir_access = FILE_TRAVERSE | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    candidates.into_iter().find_map(|parts| {
        let mut held: Vec<std::fs::File> = Vec::with_capacity(parts.len());
        let mut path = home.to_path_buf();
        for part in parts {
            let parent = held.last().unwrap_or(home_dir);
            let next = open_child_no_follow(
                parent,
                OsStr::new(part),
                dir_access,
                SHARE_NO_DELETE,
                ChildDisposition::OpenExisting,
                ChildKind::Directory,
            )
            .ok()?;
            ensure_handle_on_local_disk(&next).ok()?;
            path.push(part);
            held.push(next);
        }
        let parent = held.last()?;
        let file = open_child_no_follow(
            parent,
            OsStr::new(&name),
            FILE_READ_ATTRIBUTES | SYNCHRONIZE,
            SHARE_ALL,
            ChildDisposition::OpenExisting,
            ChildKind::File,
        )
        .ok()?;
        ensure_handle_on_local_disk(&file).ok()?;
        let info = file_identity(&file).ok()?;
        if info.is_reparse_point() || info.is_dir() {
            return None;
        }
        drop(held);
        path.push(&name);
        Some(path)
    })
}

#[cfg(any(windows, test))]
fn is_utf8_dir_name(name: &std::ffi::OsStr) -> bool {
    name.to_str().is_some()
}

#[cfg(windows)]
fn should_descend_win_entry(name: &std::ffi::OsStr, attrs: u32, depth: u8) -> bool {
    (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_DIRECTORY) != 0
        && (attrs & fleet_core::win_fs::FILE_ATTRIBUTE_REPARSE_POINT) == 0
        && depth < 4
        && is_utf8_dir_name(name)
}

#[cfg(windows)]
enum ChildDirOpen {
    Dir(std::fs::File),
    Skip,
    NotFound,
    Err,
}

#[cfg(windows)]
fn open_child_dir_no_follow(parent: &std::fs::File, name: &std::ffi::OsStr) -> ChildDirOpen {
    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, SHARE_NO_DELETE,
        SYNCHRONIZE, ensure_handle_on_local_disk, file_identity, open_child_no_follow_raw,
    };

    let list_access = FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    let child = match open_child_no_follow_raw(
        parent,
        name,
        (
            list_access,
            SHARE_NO_DELETE,
            ChildDisposition::OpenExisting,
            ChildKind::Any,
        ),
    ) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return ChildDirOpen::NotFound,
        Err(_) => return ChildDirOpen::Err,
    };
    let Ok(info) = file_identity(&child) else {
        return ChildDirOpen::Err;
    };
    if info.is_reparse_point() || !info.is_dir() {
        return ChildDirOpen::Skip;
    }
    if info.stable_id().is_err() || ensure_handle_on_local_disk(&child).is_err() {
        return ChildDirOpen::Err;
    }
    ChildDirOpen::Dir(child)
}

#[cfg(windows)]
fn verify_child_rollout_file(parent: &std::fs::File, name: &std::ffi::OsStr) -> bool {
    use fleet_core::win_fs::{
        ChildDisposition, ChildKind, FILE_READ_ATTRIBUTES, SHARE_ALL, SYNCHRONIZE,
        ensure_handle_on_local_disk, file_identity, open_child_no_follow,
    };

    let Ok(file) = open_child_no_follow(
        parent,
        name,
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        SHARE_ALL,
        ChildDisposition::OpenExisting,
        ChildKind::File,
    ) else {
        return false;
    };
    if ensure_handle_on_local_disk(&file).is_err() {
        return false;
    }
    file_identity(&file).is_ok_and(|info| !info.is_reparse_point() && !info.is_dir())
}

#[cfg(not(windows))]
#[derive(Debug, PartialEq, Eq)]
enum EntryAction {
    Skip,
    Unreadable,
    MatchFile,
    DescendDir,
}

#[cfg(not(windows))]
fn classify_entry(
    name: &std::ffi::OsStr,
    expected_len: usize,
    suffix: &str,
    depth: u8,
    file_type: impl FnOnce() -> io::Result<std::fs::FileType>,
) -> EntryAction {
    let Some(name) = name.to_str() else {
        return EntryAction::Skip;
    };
    let Ok(kind) = file_type() else {
        return EntryAction::Unreadable;
    };
    if kind.is_file() {
        if name.len() == expected_len && name.starts_with(ROLLOUT_PREFIX) && name.ends_with(suffix)
        {
            return EntryAction::MatchFile;
        }
    } else if kind.is_dir() && depth < 4 {
        return EntryAction::DescendDir;
    }
    EntryAction::Skip
}

/// Check exact paths before the bounded search.
pub(crate) fn find_rollout(codex_home: &Path, thread_id: &str, budget: usize) -> RolloutLookup {
    #[cfg(windows)]
    {
        find_rollout_win(codex_home, thread_id, budget)
    }
    #[cfg(not(windows))]
    {
        find_rollout_with(codex_home, thread_id, budget, std::fs::DirEntry::file_type)
    }
}

#[cfg(windows)]
fn find_rollout_win(codex_home: &Path, thread_id: &str, budget: usize) -> RolloutLookup {
    use std::ffi::{OsStr, OsString};

    use fleet_core::win_fs::{
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, visit_dir_entries,
    };

    struct WalkFrame {
        dir: std::fs::File,
        path: PathBuf,
        children: Option<Vec<OsString>>,
        depth: u8,
    }

    let id = match thread_id.parse::<Uuid>() {
        Ok(id) if id.hyphenated().to_string() == thread_id => id,
        _ => return RolloutLookup::InvalidId,
    };
    let suffix = format!("-{id}.jsonl");
    let home_pinned = match open_codex_home(codex_home) {
        Ok(pinned) => pinned,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return RolloutLookup::NotFound,
        Err(_) => return RolloutLookup::Unreadable("CODEX_HOME"),
    };
    let Some(home_dir) = home_pinned.last() else {
        return RolloutLookup::Unreadable("CODEX_HOME");
    };
    if let Some(path) = exact_rollout_win(home_dir, codex_home, id, &suffix) {
        return RolloutLookup::Found(path);
    }
    let day = rollout_day(codex_home, id);
    let expected_len = ROLLOUT_PREFIX.len() + ROLLOUT_STAMP_LEN + suffix.len();
    let mut limited = None;
    let mut unreadable = None;
    'roots: for root in ["sessions", "archived_sessions"] {
        let root_dir = match open_child_dir_no_follow(home_dir, OsStr::new(root)) {
            ChildDirOpen::Dir(dir) => dir,
            ChildDirOpen::NotFound | ChildDirOpen::Skip => continue 'roots,
            ChildDirOpen::Err => {
                unreadable.get_or_insert(root);
                continue 'roots;
            }
        };
        let mut stack = vec![WalkFrame {
            dir: root_dir,
            path: codex_home.join(root),
            children: None,
            depth: 0,
        }];
        let mut remaining = budget;
        while let Some(frame) = stack.last_mut() {
            if frame.children.is_none() {
                let mut subdirs = Vec::new();
                let mut found = None;
                let mut hit_limit = false;
                let depth = frame.depth;
                let dir_path = &frame.path;
                let dir_handle = &frame.dir;
                let visit_res = visit_dir_entries(dir_handle, |name, attrs| {
                    if remaining == 0 {
                        hit_limit = true;
                        return false;
                    }
                    remaining -= 1;
                    if (attrs & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                        return true;
                    }
                    if (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                        if should_descend_win_entry(&name, attrs, depth) {
                            subdirs.push(name);
                        }
                        return true;
                    }
                    let Some(name_str) = name.to_str() else {
                        return true;
                    };
                    if name_str.len() == expected_len
                        && name_str.starts_with(ROLLOUT_PREFIX)
                        && name_str.ends_with(&suffix)
                        && verify_child_rollout_file(dir_handle, &name)
                    {
                        found = Some(dir_path.join(&name));
                        return false;
                    }
                    true
                });
                if let Some(path) = found {
                    return RolloutLookup::Found(path);
                }
                if hit_limit {
                    limited.get_or_insert(root);
                    continue 'roots;
                }
                if visit_res.is_err() {
                    unreadable.get_or_insert(root);
                    stack.pop();
                    continue;
                }
                sort_rollout_dirs(&mut subdirs, dir_path, day.as_deref());
                frame.children = Some(subdirs);
            }
            let Some(child_name) = frame.children.as_mut().and_then(Vec::pop) else {
                stack.pop();
                continue;
            };
            match open_child_dir_no_follow(&frame.dir, &child_name) {
                ChildDirOpen::Dir(child_dir) => {
                    let child_path = frame.path.join(&child_name);
                    let next_depth = frame.depth + 1;
                    stack.push(WalkFrame {
                        dir: child_dir,
                        path: child_path,
                        children: None,
                        depth: next_depth,
                    });
                }
                ChildDirOpen::Skip => {}
                ChildDirOpen::NotFound | ChildDirOpen::Err => {
                    unreadable.get_or_insert(root);
                }
            }
        }
    }
    limited
        .map(RolloutLookup::LimitReached)
        .or_else(|| unreadable.map(RolloutLookup::Unreadable))
        .unwrap_or(RolloutLookup::NotFound)
}

#[cfg(not(windows))]
fn find_rollout_with(
    codex_home: &Path,
    thread_id: &str,
    budget: usize,
    mut entry_file_type: impl FnMut(&std::fs::DirEntry) -> io::Result<std::fs::FileType>,
) -> RolloutLookup {
    let id = match thread_id.parse::<Uuid>() {
        Ok(id) if id.hyphenated().to_string() == thread_id => id,
        _ => return RolloutLookup::InvalidId,
    };
    // `rollout-<YYYY-MM-DDTHH-MM-SS>-<thread id>.jsonl`: matching the whole
    // shape keeps an id that is the tail of another id from matching.
    let suffix = format!("-{id}.jsonl");
    let metadata = |path: &Path| std::fs::symlink_metadata(path);
    if let Some(path) = exact_rollout(codex_home, id, &suffix, metadata) {
        return RolloutLookup::Found(path);
    }
    let day = rollout_day(codex_home, id);
    let expected_len = ROLLOUT_PREFIX.len() + ROLLOUT_STAMP_LEN + suffix.len();
    let mut limited = None;
    let mut unreadable = None;
    'roots: for root in ["sessions", "archived_sessions"] {
        let mut stack = vec![(codex_home.join(root), 0u8)];
        let mut remaining = budget;
        while let Some((dir, depth)) = stack.pop() {
            if std::fs::symlink_metadata(&dir).is_ok_and(|meta| is_link_meta(&meta)) {
                continue;
            }
            let Ok(entries) = std::fs::read_dir(&dir).inspect_err(|err| {
                if depth != 0 || err.kind() != io::ErrorKind::NotFound {
                    unreadable.get_or_insert(root);
                }
            }) else {
                continue;
            };
            let mut subdirs = Vec::new();
            for entry in entries {
                if remaining == 0 {
                    limited.get_or_insert(root);
                    continue 'roots;
                }
                remaining -= 1;
                let Ok(entry) = entry else {
                    unreadable.get_or_insert(root);
                    continue;
                };
                match classify_entry(&entry.file_name(), expected_len, &suffix, depth, || {
                    entry_file_type(&entry)
                }) {
                    EntryAction::Skip => {}
                    EntryAction::Unreadable => {
                        unreadable.get_or_insert(root);
                    }
                    EntryAction::MatchFile => return RolloutLookup::Found(entry.path()),
                    EntryAction::DescendDir => subdirs.push(entry.path()),
                }
            }
            sort_rollout_dirs(&mut subdirs, &dir, day.as_deref());
            stack.extend(subdirs.into_iter().map(|d| (d, depth + 1)));
        }
    }
    limited
        .map(RolloutLookup::LimitReached)
        .or_else(|| unreadable.map(RolloutLookup::Unreadable))
        .unwrap_or(RolloutLookup::NotFound)
}

/// Splits `items` into `thread/inject_items` batches bounded by count and
/// serialized size (an item larger than the size bound travels alone).
pub(crate) fn chunks(items: Vec<Value>) -> Vec<Vec<Value>> {
    let mut out: Vec<Vec<Value>> = Vec::new();
    let mut current: Vec<Value> = Vec::new();
    let mut bytes = 0usize;
    for item in items {
        let size = serde_json::to_vec(&item).map_or(0, |v| v.len());
        if !current.is_empty() && (current.len() >= CHUNK_ITEMS || bytes + size > CHUNK_BYTES) {
            out.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += size;
        current.push(item);
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

#[cfg(test)]
mod tests;
