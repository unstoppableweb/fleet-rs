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
//! exactly as Canopy's `readCodexRolloutSeedItems` does, with two additions
//! found by looking at real 0.164 rollouts:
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
/// Most directory entries examined while looking for a rollout.
const MAX_SCANNED_ENTRIES: usize = 50_000;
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
    if kind == Some("reasoning") {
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

/// Reads the rollout at `path` (see [`seed_from_reader`]).
pub(crate) fn read_seed(path: &Path) -> Result<Seed, SeedError> {
    let file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    if size > MAX_ROLLOUT_FILE_BYTES {
        return Err(SeedError::TooLarge {
            size,
            limit: MAX_ROLLOUT_FILE_BYTES,
        });
    }
    seed_from_reader(BufReader::with_capacity(256 * 1024, file))
}

/// Finds the rollout of `thread_id` under `codex_home` (`sessions/Y/M/D/` and
/// `archived_sessions/`), newest directories first. Bounded: at most
/// [`MAX_SCANNED_ENTRIES`] entries are looked at.
pub(crate) fn find_rollout(codex_home: &Path, thread_id: &str) -> Option<PathBuf> {
    if thread_id.is_empty() || thread_id.contains(['/', '\\']) {
        return None;
    }
    // `rollout-<YYYY-MM-DDTHH-MM-SS>-<thread id>.jsonl`: matching the whole
    // shape keeps an id that is the tail of another id from matching.
    let suffix = format!("-{thread_id}.jsonl");
    let expected_len = ROLLOUT_PREFIX.len() + ROLLOUT_STAMP_LEN + suffix.len();
    let mut scanned = 0usize;
    for root in ["sessions", "archived_sessions"] {
        let mut stack = vec![(codex_home.join(root), 0u8)];
        while let Some((dir, depth)) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            let mut subdirs = Vec::new();
            for entry in entries.flatten() {
                scanned += 1;
                if scanned > MAX_SCANNED_ENTRIES {
                    return None;
                }
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let Ok(kind) = entry.file_type() else {
                    continue;
                };
                if kind.is_file() {
                    if name.len() == expected_len
                        && name.starts_with(ROLLOUT_PREFIX)
                        && name.ends_with(&suffix)
                    {
                        return Some(entry.path());
                    }
                } else if kind.is_dir() && depth < 4 {
                    subdirs.push(entry.path());
                }
            }
            // Pushed so the lexically greatest (newest date) pops first.
            subdirs.sort();
            stack.extend(subdirs.into_iter().map(|d| (d, depth + 1)));
        }
    }
    None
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
