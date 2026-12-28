//! Content-addressed blob files under `$FLEET_HOME/blobs/<sha256>`.
//!
//! Large tool outputs do not belong in the items table (or in subscriber
//! queues): the item keeps a bounded preview and an `output_blob =
//! "sha256:<hex>"` reference, and the full text lives here. Blobs are
//! immutable and named by the SHA-256 of their bytes, so writing the same
//! content twice is a no-op and a reference can never point at changed data.
//!
//! Writes are durable before they are visible (temp file, `fsync`, rename,
//! directory `fsync`) and use unique temp names, so concurrent writers of the
//! same content and a crash mid-write cannot corrupt or confuse anything.
//! A blob becomes garbage when the item that pointed at it is overwritten
//! (a streaming tool call re-offloads its growing output on every upsert) or
//! deleted; [`collect`] / [`start_gc`] remove such files on a timer.
//!
//! The functions are blocking (plain file I/O); async callers use
//! `spawn_blocking`.

use std::fmt::Write as _;
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use fleet_core::event::{Item, ItemBody};
use fleet_protocol::MAX_BLOB_CHUNK;
use fleet_protocol::response::BlobChunk;
use sha2::{Digest as _, Sha256};

use crate::error::ServiceError;

/// Reference prefix on items (`ContentBlock::Image::blob`,
/// `ToolCall::output_blob`).
pub const BLOB_PREFIX: &str = "sha256:";

/// Tool output longer than this (bytes) is moved out of the item.
pub const OFFLOAD_ABOVE: usize = 64 * 1024;

/// Bytes of the output kept inline as the item's preview.
pub const PREVIEW_BYTES: usize = 16 * 1024;

/// Why a blob could not be read.
#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    /// The reference is not `sha256:` followed by 64 lowercase hex digits.
    #[error("malformed blob reference")]
    Malformed,
    /// No such blob.
    #[error("blob not found")]
    NotFound,
    /// The offset lies beyond the end of the blob.
    #[error("offset {offset} is past the end of the blob ({total} bytes)")]
    OutOfRange {
        /// Requested offset.
        offset: u64,
        /// Blob size.
        total: u64,
    },
    /// Filesystem failure.
    #[error("blob i/o: {0}")]
    Io(#[from] std::io::Error),
}

impl From<BlobError> for ServiceError {
    fn from(error: BlobError) -> Self {
        match error {
            BlobError::Malformed | BlobError::OutOfRange { .. } => Self::invalid(error.to_string()),
            BlobError::NotFound => Self::not_found("blob"),
            BlobError::Io(_) => Self::internal("blob read failed"),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Marks temp files in the blob directory (`<digest>.tmp-<pid>-<n>`).
const TMP_MARK: &str = ".tmp-";

/// An existing blob is touched when written again if it is older than this,
/// so a collector's age threshold protects it while the item that now points
/// at it is still being written.
const TOUCH_AFTER: Duration = Duration::from_secs(60);

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Writes `data` as a blob under `dir` and returns its reference
/// (`sha256:<hex>`). Idempotent: an existing blob is left alone (its
/// modification time is refreshed if it is old, see [`collect`]).
///
/// The file appears atomically and durably: the bytes go to a uniquely named
/// temp file in `dir`, which is synced, renamed into place, and the directory
/// is synced, so a reader never sees a partial blob and a blob an item points
/// at survives a crash.
///
/// # Errors
///
/// Filesystem failures.
pub fn put(dir: &Path, data: &[u8]) -> std::io::Result<String> {
    let digest = hex(&Sha256::digest(data));
    let path = dir.join(&digest);
    let reference = format!("{BLOB_PREFIX}{digest}");
    if let Ok(meta) = std::fs::metadata(&path) {
        let stale = meta
            .modified()
            .ok()
            .and_then(|m| SystemTime::now().duration_since(m).ok())
            .is_some_and(|age| age > TOUCH_AFTER);
        if stale {
            // Best effort: the blob exists either way.
            let _ = File::options()
                .write(true)
                .open(&path)
                .and_then(|f| f.set_modified(SystemTime::now()));
        }
        return Ok(reference);
    }
    // Unique per process, per call: two threads (or two daemons) writing the
    // same content never share a temp file.
    let tmp = dir.join(format!(
        "{digest}{TMP_MARK}{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let written = (|| {
        let mut file = File::options().write(true).create_new(true).open(&tmp)?;
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, &path)
    })();
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    // Make the rename itself durable (best effort: not every platform can
    // open a directory for syncing).
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(reference)
}

/// The file name for a reference, validated so it cannot escape the blob
/// directory.
fn file_name(reference: &str) -> Result<&str, BlobError> {
    let digest = reference
        .strip_prefix(BLOB_PREFIX)
        .ok_or(BlobError::Malformed)?;
    let ok = digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if ok {
        Ok(digest)
    } else {
        Err(BlobError::Malformed)
    }
}

/// Reads about `limit` bytes of the blob from `offset` as text.
///
/// `limit` is clamped to `1..=`[`MAX_BLOB_CHUNK`] (0 means the maximum). The
/// chunk is aligned to character boundaries: a start inside a multi-byte
/// character skips to the next one, and the end is extended (by at most three
/// bytes) to finish the character it cuts. Invalid UTF-8 is replaced, never
/// an error. `next` is where the following chunk starts.
///
/// # Errors
///
/// [`BlobError`] for a malformed reference, a missing blob, an offset past
/// the end, or I/O failure.
pub fn read_chunk(
    dir: &Path,
    reference: &str,
    offset: u64,
    limit: u32,
) -> Result<BlobChunk, BlobError> {
    let name = file_name(reference)?;
    let mut file = File::open(dir.join(name)).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            BlobError::NotFound
        } else {
            BlobError::Io(e)
        }
    })?;
    let total = file.metadata()?.len();
    if offset > total || (offset == total && total > 0) {
        return Err(BlobError::OutOfRange { offset, total });
    }
    let want = match limit {
        0 => MAX_BLOB_CHUNK,
        n => n.min(MAX_BLOB_CHUNK),
    } as usize;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = Vec::with_capacity(want + 3);
    file.take(want as u64 + 3).read_to_end(&mut buf)?;

    let is_continuation = |b: u8| b & 0xC0 == 0x80;
    let mut start = 0;
    if offset > 0 {
        while start < buf.len().min(3) && is_continuation(buf[start]) {
            start += 1;
        }
    }
    let mut end = buf.len().min(start + want);
    while end < buf.len() && is_continuation(buf[end]) {
        end += 1;
    }
    let text = String::from_utf8_lossy(&buf[start..end]).into_owned();
    let chunk_end = offset + end as u64;
    Ok(BlobChunk {
        text,
        offset: offset + start as u64,
        total,
        next: (chunk_end < total).then_some(chunk_end),
    })
}

/// Cuts `text` to at most [`PREVIEW_BYTES`] on a character boundary and notes
/// the omission.
#[must_use]
pub fn preview_of(text: &str) -> String {
    let mut cut = PREVIEW_BYTES.min(text.len());
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = String::with_capacity(cut + 64);
    out.push_str(&text[..cut]);
    let _ = write!(
        out,
        "\n… [truncated {} bytes; full output in blob]",
        text.len() - cut
    );
    out
}

/// What one [`collect`] pass did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GcReport {
    /// Unreferenced blobs and stale temp files removed.
    pub removed: u64,
    /// Bytes those files held.
    pub freed: u64,
    /// Blobs examined and kept (referenced, too young, or from before the
    /// collector's cut-off).
    pub kept: u64,
}

/// Removes blobs no item points at.
///
/// A file is removed only if all of these hold, so a blob that is about to be
/// referenced, or may be referenced by a row the store cannot answer for, is
/// never lost:
///
/// - it is named like a blob (64 lowercase hex digits) and `referenced`
///   says no item uses it;
/// - it was last written at least `min_age` before `now` (a blob is written
///   before the item that points at it, and rewriting content refreshes the
///   time);
/// - it was last written after `since`: items stored before the store tracked
///   blob references (schema v8) are unknown to `referenced`, so everything
///   older than the first run of the collector is kept for good.
///
/// Temp files left by a crash (`*.tmp-*`) are removed once they are older than
/// `min_age`. Anything else in the directory is left alone.
///
/// # Errors
///
/// Failure to list the directory; a file that cannot be examined or removed is
/// skipped and counted in `kept`.
pub fn collect(
    dir: &Path,
    now: SystemTime,
    min_age: Duration,
    since: SystemTime,
    mut referenced: impl FnMut(&str) -> bool,
) -> std::io::Result<GcReport> {
    let mut report = GcReport::default();
    for entry in std::fs::read_dir(dir)? {
        let Ok(entry) = entry else { continue };
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let is_tmp = name.contains(TMP_MARK);
        if !is_tmp && file_name(&format!("{BLOB_PREFIX}{name}")).is_err() {
            continue;
        }
        let Ok(meta) = entry.metadata() else { continue };
        if !meta.is_file() {
            continue;
        }
        let written = meta.modified().unwrap_or(now);
        let old_enough = now.duration_since(written).is_ok_and(|age| age >= min_age);
        let removable = old_enough && (is_tmp || (written >= since && !referenced(name)));
        if removable && std::fs::remove_file(entry.path()).is_ok() {
            report.removed += 1;
            report.freed += meta.len();
        } else {
            report.kept += 1;
        }
    }
    Ok(report)
}

/// `kv` key holding when the collector first ran on this store, in
/// milliseconds since the epoch (see [`collect`]).
const GC_SINCE_KEY: &str = "blobs.gc_since";

/// Starts the periodic blob collector (every `interval`; `0` disables it).
/// The first pass runs one interval after start. Ends on shutdown.
pub fn start_gc(
    store: fleet_store::Store,
    dir: std::path::PathBuf,
    interval: Duration,
    min_age: Duration,
    shutdown: tokio_util::sync::CancellationToken,
) {
    if interval.is_zero() {
        return;
    }
    tokio::spawn(async move {
        // Record the cut-off before anything can be collected.
        let since = match gc_since(&store).await {
            Ok(since) => since,
            Err(e) => {
                tracing::warn!(error = %e, "blob collector disabled: could not record its start");
                return;
            }
        };
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                _ = tick.tick() => {}
            }
            let (store, dir) = (store.clone(), dir.clone());
            let pass = tokio::task::spawn_blocking(move || {
                // One reader for the whole pass.
                store.read_blocking(|conn| {
                    collect(&dir, SystemTime::now(), min_age, since, |digest| {
                        // A failed lookup counts as "referenced": never delete
                        // on a store error.
                        fleet_store::items::blob_referenced(conn, digest).unwrap_or(true)
                    })
                    .map_err(|e| fleet_store::StoreError::Corrupt(format!("blob directory: {e}")))
                })
            })
            .await;
            match pass {
                Ok(Ok(report)) if report.removed > 0 => {
                    tracing::info!(
                        removed = report.removed,
                        freed_bytes = report.freed,
                        kept = report.kept,
                        "collected unreferenced blobs"
                    );
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::warn!(error = %e, "blob collection failed"),
                Err(e) => tracing::warn!(error = %e, "blob collection task failed"),
            }
        }
    });
}

/// When the collector first ran on this store; recorded now if never.
async fn gc_since(store: &fleet_store::Store) -> Result<SystemTime, fleet_store::StoreError> {
    let stored = store
        .read(|conn| fleet_store::kv::get(conn, GC_SINCE_KEY))
        .await?
        .and_then(|v| <[u8; 8]>::try_from(v.as_slice()).ok())
        .map(u64::from_le_bytes);
    let millis = if let Some(millis) = stored {
        millis
    } else {
        let now = u64::try_from(fleet_core::Timestamp::now().as_millis()).unwrap_or(0);
        store
            .write(fleet_store::WriteCmd::PutKv {
                key: GC_SINCE_KEY.to_owned(),
                value: now.to_le_bytes().to_vec(),
            })
            .await?;
        now
    };
    Ok(SystemTime::UNIX_EPOCH + Duration::from_millis(millis))
}

/// Moves a tool call's oversized output into a blob: the item keeps a
/// bounded preview and `output_blob`. Returns whether it offloaded.
///
/// # Errors
///
/// Filesystem failures writing the blob leave the cleaned output inline.
pub fn offload_tool_output(dir: &Path, item: &mut Item) -> std::io::Result<bool> {
    fleet_core::session_credential::item(item);
    let ItemBody::ToolCall(call) = &mut item.body else {
        return Ok(false);
    };
    let Some(output) = call.output.as_deref() else {
        return Ok(false);
    };
    if output.len() <= OFFLOAD_ABOVE {
        return Ok(false);
    }
    let reference = put(dir, output.as_bytes())?;
    call.output = Some(preview_of(output));
    call.output_blob = Some(reference.into());
    Ok(true)
}

#[cfg(test)]
mod tests {
    use fleet_core::event::{ToolCall, ToolKind, ToolStatus};

    use super::*;

    fn tool(output: &str) -> Item {
        Item {
            id: fleet_core::ItemId::new(),
            turn: None,
            body: ItemBody::ToolCall(ToolCall {
                name: "Bash".into(),
                kind: ToolKind::Execute,
                title: "cat big".into(),
                input: serde_json::Value::Null,
                status: ToolStatus::Completed,
                output: Some(output.to_owned()),
                output_blob: None,
            }),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    #[test]
    fn large_tool_output_is_offloaded_with_a_preview_and_a_reference() {
        let dir = tempfile::tempdir().unwrap();
        let big = "line of output\n".repeat(10_000);
        assert!(big.len() > OFFLOAD_ABOVE);
        let foreign = fleet_core::SessionId::new();
        let mut item = tool(&format!("{big}{foreign}.{}", "bc".repeat(32)));
        assert!(offload_tool_output(dir.path(), &mut item).unwrap());
        let ItemBody::ToolCall(call) = &item.body else {
            unreachable!()
        };
        let preview = call.output.as_deref().unwrap();
        assert!(preview.len() < PREVIEW_BYTES + 80 && preview.starts_with("line of output"));
        let reference = call.output_blob.as_deref().unwrap();
        // The whole output is recoverable from the reference, chunk by chunk.
        let mut rebuilt = String::new();
        let mut offset = 0;
        loop {
            let chunk = read_chunk(dir.path(), reference, offset, 0).unwrap();
            rebuilt.push_str(&chunk.text);
            match chunk.next {
                Some(next) => offset = next,
                None => break,
            }
        }
        assert_eq!(rebuilt, format!("{big}{foreign}.[redacted]"));
    }

    #[test]
    fn small_outputs_and_other_items_are_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let mut small = tool("ok");
        let before = small.clone();
        assert!(!offload_tool_output(dir.path(), &mut small).unwrap());
        assert_eq!(small, before);
        let mut text = Item {
            body: ItemBody::Reasoning {
                text: "x".repeat(OFFLOAD_ABOVE * 2),
            },
            ..tool("")
        };
        assert!(!offload_tool_output(dir.path(), &mut text).unwrap());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn put_is_content_addressed_and_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let a = put(dir.path(), b"hello").unwrap();
        let b = put(dir.path(), b"hello").unwrap();
        assert_eq!(a, b);
        assert_eq!(
            a,
            "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_ne!(a, put(dir.path(), b"hello!").unwrap());
        // No temp files left behind.
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert!(names.iter().all(|n| !n.contains("tmp")), "{names:?}");
    }

    #[test]
    fn concurrent_writers_of_the_same_content_do_not_collide() {
        let dir = tempfile::tempdir().unwrap();
        let data = "shared output ".repeat(5_000);
        let refs: Vec<String> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| put(dir.path(), data.as_bytes()).unwrap()))
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(refs.windows(2).all(|w| w[0] == w[1]));
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names.len(), 1, "one blob, no temp files: {names:?}");
        let chunk = read_chunk(dir.path(), &refs[0], 0, 0).unwrap();
        assert_eq!(chunk.total, data.len() as u64);
    }

    fn age(dir: &Path, name: &str, by: Duration) {
        let file = File::options().write(true).open(dir.join(name)).unwrap();
        file.set_modified(SystemTime::now() - by).unwrap();
    }

    #[test]
    fn collect_removes_only_old_unreferenced_blobs_written_after_the_cutoff() {
        let dir = tempfile::tempdir().unwrap();
        let digest = |r: String| r.strip_prefix(BLOB_PREFIX).unwrap().to_owned();
        let kept_ref = digest(put(dir.path(), b"still referenced").unwrap());
        let garbage = digest(put(dir.path(), b"superseded output").unwrap());
        let young = digest(put(dir.path(), b"just written").unwrap());
        let ancient = digest(put(dir.path(), b"from before the cut-off").unwrap());
        let hour = Duration::from_hours(1);
        age(dir.path(), &kept_ref, hour * 3);
        age(dir.path(), &garbage, hour * 3);
        age(dir.path(), &ancient, hour * 30);
        // A crashed writer's temp file, an old one and a fresh one, plus a
        // stranger that is none of our business.
        let tmp_old = format!("{garbage}{TMP_MARK}1-1");
        let tmp_new = format!("{garbage}{TMP_MARK}1-2");
        std::fs::write(dir.path().join(&tmp_old), b"partial").unwrap();
        std::fs::write(dir.path().join(&tmp_new), b"partial").unwrap();
        std::fs::write(dir.path().join("README"), b"hi").unwrap();
        age(dir.path(), &tmp_old, hour * 3);
        age(dir.path(), "README", hour * 3);

        let since = SystemTime::now() - hour * 24;
        let report = collect(dir.path(), SystemTime::now(), hour, since, |d| {
            d == kept_ref
        })
        .unwrap();
        assert_eq!(report.removed, 2, "{report:?}");
        let left: std::collections::BTreeSet<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        let expected: std::collections::BTreeSet<String> =
            [kept_ref, young, ancient, tmp_new, "README".to_owned()]
                .into_iter()
                .collect();
        assert_eq!(left, expected);
    }

    #[test]
    fn rewriting_old_content_refreshes_it_so_the_age_guard_protects_it() {
        let dir = tempfile::tempdir().unwrap();
        let reference = put(dir.path(), b"reused output").unwrap();
        let name = reference.strip_prefix(BLOB_PREFIX).unwrap().to_owned();
        age(dir.path(), &name, Duration::from_hours(5));
        // A new item produced the same content; the item is not stored yet.
        assert_eq!(put(dir.path(), b"reused output").unwrap(), reference);
        let report = collect(
            dir.path(),
            SystemTime::now(),
            Duration::from_hours(1),
            SystemTime::now() - Duration::from_hours(24),
            |_| false,
        )
        .unwrap();
        assert_eq!((report.removed, report.kept), (0, 1));
        assert!(dir.path().join(name).exists());
    }

    #[test]
    fn chunks_page_through_the_whole_blob_on_character_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        // Multi-byte characters everywhere so every cut lands mid-character.
        let text: String = "héllo wörld ✓ 日本語\n".repeat(50);
        let reference = put(dir.path(), text.as_bytes()).unwrap();
        for limit in [1u32, 2, 3, 7, 64, 0] {
            let mut rebuilt = String::new();
            let mut offset = 0;
            loop {
                let chunk = read_chunk(dir.path(), &reference, offset, limit).unwrap();
                assert_eq!(chunk.total, text.len() as u64);
                assert_eq!(chunk.offset, offset, "limit {limit}");
                rebuilt.push_str(&chunk.text);
                match chunk.next {
                    Some(next) => {
                        assert!(next > offset);
                        offset = next;
                    }
                    None => break,
                }
            }
            assert_eq!(rebuilt, text, "limit {limit}");
        }
    }

    #[test]
    fn a_start_inside_a_character_skips_to_the_next_one() {
        let dir = tempfile::tempdir().unwrap();
        let reference = put(dir.path(), "a✓b".as_bytes()).unwrap();
        // '✓' is bytes 1..4; offset 2 is inside it.
        let chunk = read_chunk(dir.path(), &reference, 2, 10).unwrap();
        assert_eq!(chunk.text, "b");
        assert_eq!(chunk.offset, 4);
    }

    #[test]
    fn bad_references_and_ranges_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let reference = put(dir.path(), b"abc").unwrap();
        for bad in [
            "",
            "sha256:",
            "sha256:../../etc/passwd",
            "sha256:ABCDEF",
            "md5:00",
            &format!("{BLOB_PREFIX}{}", "g".repeat(64)),
        ] {
            assert!(
                matches!(read_chunk(dir.path(), bad, 0, 0), Err(BlobError::Malformed)),
                "{bad}"
            );
        }
        let missing = format!("{BLOB_PREFIX}{}", "0".repeat(64));
        assert!(matches!(
            read_chunk(dir.path(), &missing, 0, 0),
            Err(BlobError::NotFound)
        ));
        assert!(matches!(
            read_chunk(dir.path(), &reference, 4, 0),
            Err(BlobError::OutOfRange { .. })
        ));
        assert!(matches!(
            read_chunk(dir.path(), &reference, 3, 0),
            Err(BlobError::OutOfRange { .. })
        ));
    }

    #[test]
    fn preview_is_bounded_and_marks_the_cut() {
        let text = "é".repeat(PREVIEW_BYTES);
        let preview = preview_of(&text);
        assert!(preview.len() < PREVIEW_BYTES + 80);
        assert!(preview.contains("full output in blob"));
        assert!(preview.starts_with('é'));
    }
}
