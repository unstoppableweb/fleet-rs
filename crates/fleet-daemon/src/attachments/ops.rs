//! Windows attachment move intent records and startup leftover sweep.

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::ops::ControlFlow;
use std::path::Path;

use fleet_core::SessionId;
use fleet_core::win_fs::{self as w, ChildDisposition as Cd, ChildKind as Ck};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::STAGED;
use super::directory::Directory;
use crate::server::VaultSweepGuard;
use crate::win_fs::{
    create_private_op_record_in, create_private_stage_copy_in, flush_dir_if_supported,
    for_each_dir_child_id, is_move_stage_name, is_op_record_name, is_reserved_prefix,
    nt_file_index, open_existing_private_child_dir, try_recover_empty_dacl_verified,
    unlink_child_verified, verify_ow_locked_security, verify_private_handle,
};

#[cfg(test)]
thread_local! {
    static CORRUPT_COPY_READBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAUSE_AFTER_HANDOFF_DISPOSE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

const OP_VERSION: u32 = 1;
const CLAIM_PREFIX: &str = ".claim-";
const MAX_OP_RECORD_BYTES: u64 = 4096;
const MAX_OP_RECORDS: usize = 4096;
const STAGED_LOCK: &str = ".staged.lock";
const OPERATIONS_DIR: &str = ".operations";

/// Counts of entries handled or retained by the Windows attachment startup sweep.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentSweepSummary {
    /// Recorded disposable entries removed during the sweep.
    pub disposed: usize,
    /// Recorded sole-copy entries recovered or unlocked in place.
    pub recovered: usize,
    /// Intent records removed after confirming no stranded target remained.
    pub records_cleared: usize,
    /// Unrecorded, unverifiable, or conflicted leftovers kept on disk.
    pub kept_leftovers: usize,
    /// Session directories skipped because `.staged.lock` was busy.
    pub skipped_sessions: usize,
    /// Subtrees refused due to reparse points, privacy checks, or cap limits.
    pub refused_subtrees: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum OpDir {
    Root,
    RootOps,
    Session,
    Staged,
    SessionOps,
}
impl OpDir {
    const fn label(self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::RootOps => "root_ops",
            Self::Session => "session",
            Self::Staged => "staged",
            Self::SessionOps => "session_ops",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DisposeRecord {
    v: u32,
    op: String,
    id: w::StableFileId,
    is_dir: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_dir: Option<OpDir>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_name: Option<String>,
    stage_dir: OpDir,
    stage_name: String,
    claim_dir: OpDir,
    claim_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreRecord {
    v: u32,
    op: String,
    id: w::StableFileId,
    is_dir: bool,
    home_dir: OpDir,
    home_name: String,
    src_dir: OpDir,
    src_name: String,
    stage_dir: OpDir,
    stage_name: String,
    dst_dir: OpDir,
    dst_name: String,
}

#[derive(Deserialize)]
struct OpKindPeek {
    op: String,
}
enum ParsedRecord {
    Dispose(DisposeRecord),
    Restore(RestoreRecord),
}

pub(super) struct OpRecordFile {
    ops_dir: Directory,
    name: String,
    id: w::StableFileId,
}
impl OpRecordFile {
    fn write_json(ops_dir: &Directory, rec: &impl Serialize) -> io::Result<Self> {
        let (name, id) = write_json_in_fd(&ops_dir.fd, rec)?;
        Ok(Self {
            ops_dir: ops_dir.clone(),
            name,
            id,
        })
    }
    pub(super) fn write_dispose(
        ops_dir: &Directory,
        id: w::StableFileId,
        is_dir: bool,
        source: Option<(OpDir, String)>,
        (stage_dir, stage_name): (OpDir, String),
        (claim_dir, claim_name): (OpDir, String),
    ) -> io::Result<Self> {
        let (source_dir, source_name) = source.unzip();
        let rec = DisposeRecord {
            v: OP_VERSION,
            op: "dispose".to_owned(),
            id,
            is_dir,
            source_dir,
            source_name,
            stage_dir,
            stage_name,
            claim_dir,
            claim_name,
        };
        Self::write_json(ops_dir, &rec)
    }
    pub(super) fn write_restore(
        ops_dir: &Directory,
        id: w::StableFileId,
        (home_dir, home_name): (OpDir, String),
        (src_dir, src_name): (OpDir, String),
        (stage_dir, stage_name): (OpDir, String),
        (dst_dir, dst_name): (OpDir, String),
    ) -> io::Result<Self> {
        let rec = RestoreRecord {
            v: OP_VERSION,
            op: "restore".to_owned(),
            id,
            is_dir: false,
            home_dir,
            home_name,
            src_dir,
            src_name,
            stage_dir,
            stage_name,
            dst_dir,
            dst_name,
        };
        Self::write_json(ops_dir, &rec)
    }
    pub(super) fn remove(self) -> io::Result<()> {
        unlink_child_verified(&self.ops_dir.fd, OsStr::new(&self.name), false, self.id)?;
        flush_dir_if_supported(&self.ops_dir.fd)
    }
    pub(super) fn remove_best_effort(self) {
        if let Err(err) = self.remove()
            && err.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(kind = ?err.kind(), "attachment intent record unlink did not complete");
        }
    }
}
fn write_json_in_fd<T: Serialize>(
    ops_fd: &File,
    record: &T,
) -> io::Result<(String, w::StableFileId)> {
    let bytes =
        serde_json::to_vec(record).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if bytes.len() as u64 > MAX_OP_RECORD_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "record too large",
        ));
    }
    let name = format!(".fleet-op-{:032x}.json", rand::random::<u128>());
    let mut file = create_private_op_record_in(ops_fd, OsStr::new(&name))?;
    if let Err(err) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
        let _ = w::delete_handle(&file);
        return Err(err);
    }
    let id = w::file_identity(&file)?.stable_id()?;
    drop(file);
    flush_dir_if_supported(ops_fd)?;
    Ok((name, id))
}

pub(super) fn new_stage_name() -> String {
    format!(".fleet-move-{:032x}", rand::random::<u128>())
}
fn copy_stage_name(stage_name: &str) -> String {
    format!(".fleet-stage-{}", &stage_name[".fleet-move-".len()..])
}

/// Returns `true` if `name` is reserved at the user-supplied attachment name boundary.
pub(super) fn is_reserved_user_name(name: &OsStr) -> bool {
    is_reserved_prefix(name)
        || has_prefix_ci(name, CLAIM_PREFIX.as_bytes())
        || name.to_str().is_some_and(|s| {
            s.eq_ignore_ascii_case(STAGED_LOCK)
                || s.eq_ignore_ascii_case(OPERATIONS_DIR)
                || w::is_reserved_device_name(s)
        })
}
fn has_prefix_ci(name: &OsStr, prefix: &[u8]) -> bool {
    name.as_encoded_bytes()
        .get(..prefix.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
}
fn is_claim_name(name: &str) -> bool {
    let rest = name.get(CLAIM_PREFIX.len()..).unwrap_or("");
    has_prefix_ci(OsStr::new(name), CLAIM_PREFIX.as_bytes())
        && !rest.is_empty()
        && rest.len() <= 64
        && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}
fn is_leftover_name(name: &OsStr) -> bool {
    has_prefix_ci(name, b".fleet-move-")
        || has_prefix_ci(name, b".fleet-stage-")
        || has_prefix_ci(name, b".claim-")
}
fn is_valid_live_leaf(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.bytes().any(|b| matches!(b, 0 | b'/' | b'\\' | b':'))
        && !is_reserved_user_name(OsStr::new(name))
}
fn validate_dispose(rec: &DisposeRecord, scope: OpDir) -> bool {
    let base = rec.v == OP_VERSION
        && rec.op == "dispose"
        && rec.id.0 != 0
        && rec.id.1 != 0
        && is_move_stage_name(OsStr::new(&rec.stage_name))
        && is_claim_name(&rec.claim_name);
    base && match scope {
        OpDir::RootOps => {
            rec.stage_dir == OpDir::RootOps
                && rec.claim_dir == OpDir::RootOps
                && rec.source_dir == Some(OpDir::Root)
                && rec.source_name.as_deref().is_some_and(is_claim_name)
        }
        OpDir::SessionOps => {
            !rec.is_dir
                && rec.source_dir.is_none()
                && rec.source_name.is_none()
                && rec.claim_dir == OpDir::SessionOps
                && matches!(
                    rec.stage_dir,
                    OpDir::SessionOps | OpDir::Session | OpDir::Staged
                )
        }
        OpDir::Root | OpDir::Session | OpDir::Staged => false,
    }
}
fn validate_restore(rec: &RestoreRecord, scope: OpDir) -> bool {
    let in_s = |d: OpDir| matches!(d, OpDir::Session | OpDir::Staged | OpDir::SessionOps);
    let leaf = |d: OpDir, n: &str| {
        if d == OpDir::SessionOps {
            is_claim_name(n)
        } else {
            is_valid_live_leaf(n)
        }
    };
    scope == OpDir::SessionOps
        && rec.v == OP_VERSION
        && rec.op == "restore"
        && !rec.is_dir
        && rec.id.0 != 0
        && rec.id.1 != 0
        && matches!(rec.home_dir, OpDir::Session | OpDir::Staged)
        && is_valid_live_leaf(&rec.home_name)
        && in_s(rec.stage_dir)
        && is_move_stage_name(OsStr::new(&rec.stage_name))
        && in_s(rec.src_dir)
        && in_s(rec.dst_dir)
        && (rec.src_dir == OpDir::SessionOps) != (rec.dst_dir == OpDir::SessionOps)
        && leaf(rec.src_dir, &rec.src_name)
        && leaf(rec.dst_dir, &rec.dst_name)
}
fn fmt_sid(id: w::StableFileId) -> String {
    format!("{:016x}:{:032x}", id.0, id.1)
}
fn fmt_nt(vol: u64, nt_idx: i64) -> String {
    format!("{vol:016x}:{:016x}", nt_idx.cast_unsigned())
}
fn log_kept(dir_scope: &'static str, reason: &'static str, stable_id: &str) {
    tracing::warn!(
        dir_scope,
        reason,
        stable_id,
        "attachment startup sweep kept leftover entry"
    );
}
fn log_refused(dir_scope: &'static str, reason: &'static str, stable_id: &str) {
    tracing::warn!(
        dir_scope,
        reason,
        stable_id,
        "attachment startup sweep refused subtree"
    );
}
fn open_existing(dir: &File, name: &OsStr, acc: u32, share: u32, kind: Ck) -> io::Result<File> {
    w::open_child_no_follow(dir, name, acc, share, Cd::OpenExisting, kind)
}
fn probe_child(dir: &File, name: &OsStr) -> io::Result<File> {
    let acc = w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
    w::open_child_no_follow_raw(dir, name, (acc, w::SHARE_ALL, Cd::OpenExisting, Ck::Any))
}
fn sid_or_nt(vol: u64, dir: &File, name: &OsStr, nt_idx: i64) -> String {
    probe_child(dir, name)
        .and_then(|h| w::file_identity(&h)?.stable_id())
        .map_or_else(|_| fmt_nt(vol, nt_idx), fmt_sid)
}
fn check_info(
    info: &w::FileIdentity,
    is_dir: bool,
    expected: Option<w::StableFileId>,
) -> Option<&'static str> {
    if info.is_reparse_point() {
        Some("reparse_point")
    } else if info.is_dir() != is_dir {
        Some("type_mismatch")
    } else if expected.is_some_and(|exp| info.stable_id().ok() != Some(exp)) {
        Some("identity_mismatch")
    } else if !is_dir && info.links != 1 {
        Some("link_count")
    } else {
        None
    }
}
fn fl(d: &File) -> Result<(), &'static str> {
    flush_dir_if_supported(d).map_err(|_| "flush_failed")
}
fn verify_copy_matches(src_len: u64, src_h: [u8; 32], dst_len: u64, dst_h: [u8; 32]) -> bool {
    src_len == dst_len && src_h == dst_h
}
fn stream_sha256(
    mut r: &File,
    mut dst: Option<&mut File>,
) -> Result<(u64, [u8; 32]), &'static str> {
    r.seek(SeekFrom::Start(0)).map_err(|_| "recover_failed")?;
    let (mut h, mut total, mut buf) = (Sha256::new(), 0u64, [0u8; 16_384]);
    loop {
        let n = r.read(&mut buf).map_err(|_| "recover_failed")?;
        if n == 0 {
            return Ok((total, h.finalize().into()));
        }
        h.update(&buf[..n]);
        if let Some(out) = dst.as_deref_mut() {
            out.write_all(&buf[..n]).map_err(|_| "recover_failed")?;
        }
        total = total.saturating_add(n as u64);
    }
}
fn cleanup_stage_copy(ops_fd: &File, copy_name: &OsStr) -> Result<(), &'static str> {
    let acc = w::DELETE | w::FILE_READ_ATTRIBUTES | w::READ_CONTROL | w::SYNCHRONIZE;
    let prior = match open_existing(ops_fd, copy_name, acc, w::SHARE_NO_DELETE, Ck::Any) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("recover_failed"),
    };
    let Ok(info) = w::file_identity(&prior) else {
        return Err("recover_failed");
    };
    if check_info(&info, false, None).is_some()
        || verify_private_handle(&prior, false, true).is_err()
    {
        return Err("recover_failed");
    }
    w::delete_handle(&prior).map_err(|_| "recover_failed")?;
    drop(prior);
    flush_dir_if_supported(ops_fd).map_err(|_| "flush_failed")
}
fn copy_and_verify_ow(
    src: &File,
    expected_size: u64,
    ops_fd: &File,
    copy_name: &OsStr,
) -> Result<File, &'static str> {
    cleanup_stage_copy(ops_fd, copy_name)?;
    let mut dst = create_private_stage_copy_in(ops_fd, copy_name).map_err(|_| "recover_failed")?;
    let res = (|| -> Result<(), &'static str> {
        let (copied, src_h) = stream_sha256(src, Some(&mut dst))?;
        if copied != expected_size {
            return Err("copy_mismatch");
        }
        dst.sync_all().map_err(|_| "recover_failed")?;
        #[cfg(test)]
        if CORRUPT_COPY_READBACK.with(|c| c.replace(false)) {
            dst.seek(SeekFrom::Start(0)).map_err(|_| "recover_failed")?;
            let mut b = [0u8; 1];
            let _ = dst.read(&mut b);
            dst.seek(SeekFrom::Start(0)).map_err(|_| "recover_failed")?;
            dst.write_all(&[b[0] ^ 0xFF])
                .map_err(|_| "recover_failed")?;
            dst.sync_all().map_err(|_| "recover_failed")?;
        }
        let dst_info = w::file_identity(&dst).map_err(|_| "recover_failed")?;
        if check_info(&dst_info, false, None).is_some() || dst_info.size != copied {
            return Err("copy_mismatch");
        }
        let (read_len, dst_h) = stream_sha256(&dst, None)?;
        if !verify_copy_matches(expected_size, src_h, read_len, dst_h) {
            return Err("copy_mismatch");
        }
        verify_private_handle(&dst, false, true).map_err(|_| "dacl_mismatch")
    })();
    if let Err(reason) = res {
        let _ = w::delete_handle(&dst);
        return Err(reason);
    }
    Ok(dst)
}
enum LiveIdentity {
    Absent,
    Matches(u64),
}
fn check_live_identity(
    info: &w::FileIdentity,
    expected: w::StableFileId,
    vol: u64,
) -> Result<LiveIdentity, (&'static str, String)> {
    if info.is_reparse_point() {
        let sid = info.stable_id().map_or_else(|_| fmt_nt(vol, 0), fmt_sid);
        return Err(("reparse_point", sid));
    }
    if info.is_dir() {
        return Ok(LiveIdentity::Absent);
    }
    let Ok(actual) = info.stable_id() else {
        return Err(("identity_mismatch", fmt_nt(vol, 0)));
    };
    if actual != expected {
        return Ok(LiveIdentity::Absent);
    }
    if info.links != 1 {
        return Err(("link_count", fmt_sid(expected)));
    }
    Ok(LiveIdentity::Matches(info.size))
}
type OpenTarget = (File, bool, u64);

enum Outcome {
    Absent,
    Handled,
    HandledCleared,
    Kept(&'static str, String),
}

#[derive(Clone, Copy)]
struct SessionDirs<'a> {
    d3: &'a File,
    d4: Option<&'a File>,
    d5: &'a File,
}

impl<'a> SessionDirs<'a> {
    fn get(self, dir: OpDir) -> Option<&'a File> {
        match dir {
            OpDir::Session => Some(self.d3),
            OpDir::Staged => self.d4,
            OpDir::SessionOps => Some(self.d5),
            OpDir::Root | OpDir::RootOps => None,
        }
    }
}
struct SweepCtx<'a> {
    vol: u64,
    ops_fd: &'a File,
    counted: HashSet<(OpDir, String)>,
    summary: &'a mut AttachmentSweepSummary,
}
impl SweepCtx<'_> {
    fn note_kept(&mut self, dir: OpDir, name: Option<&str>, reason: &'static str, sid: &str) {
        if name.is_none_or(|n| self.counted.insert((dir, n.to_ascii_lowercase()))) {
            self.summary.kept_leftovers += 1;
            log_kept(dir.label(), reason, sid);
        }
    }
    fn clear_record(&mut self, rec_file: &File) -> bool {
        if w::delete_handle(rec_file).is_err() {
            return false;
        }
        self.summary.records_cleared += 1;
        if let Err(err) = flush_dir_if_supported(self.ops_fd) {
            tracing::warn!(kind = ?err.kind(), "attachment intent record directory flush failed");
            return false;
        }
        true
    }
    fn collect_records(&mut self, scope: OpDir) -> io::Result<Option<Vec<(OsString, i64)>>> {
        let (mut records, mut exceeded) = (Vec::new(), false);
        for_each_dir_child_id(self.ops_fd, |name, _, fid| {
            if has_prefix_ci(name, b".fleet-op-") {
                if records.len() >= MAX_OP_RECORDS {
                    exceeded = true;
                    return Ok(ControlFlow::Break(()));
                }
                records.push((name.to_os_string(), fid));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if exceeded {
            self.summary.refused_subtrees += 1;
            log_refused(scope.label(), "record_cap_exceeded", &fmt_nt(self.vol, 0));
            return Ok(None);
        }
        Ok(Some(records))
    }
    fn open_record(
        &self,
        name: &OsStr,
        scope: OpDir,
        enum_id: i64,
    ) -> Result<(File, ParsedRecord), (&'static str, String)> {
        let fb = || sid_or_nt(self.vol, self.ops_fd, name, enum_id);
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL | w::DELETE | w::SYNCHRONIZE;
        if !is_op_record_name(name) {
            return Err(("invalid_record", fb()));
        }
        let Ok(file) = open_existing(self.ops_fd, name, acc, w::SHARE_NO_DELETE, Ck::File) else {
            return Err(("invalid_record", fb()));
        };
        let Ok(info) = w::file_identity(&file) else {
            return Err(("invalid_record", fmt_nt(self.vol, enum_id)));
        };
        let sid = info
            .stable_id()
            .map_or_else(|_| fmt_nt(self.vol, enum_id), fmt_sid);
        let parse = || -> Result<ParsedRecord, &'static str> {
            if let Some(reason) = check_info(&info, false, None) {
                return Err(reason);
            }
            if info.size > MAX_OP_RECORD_BYTES {
                return Err("invalid_record");
            }
            verify_private_handle(&file, false, true).map_err(|_| "dacl_mismatch")?;
            let mut buf = Vec::new();
            (&file)
                .take(MAX_OP_RECORD_BYTES + 1)
                .read_to_end(&mut buf)
                .map_err(|_| "invalid_record")?;
            if buf.len() as u64 > MAX_OP_RECORD_BYTES {
                return Err("invalid_record");
            }
            let peek = serde_json::from_slice::<OpKindPeek>(&buf).map_err(|_| "invalid_record")?;
            match peek.op.as_str() {
                "dispose" => serde_json::from_slice::<DisposeRecord>(&buf)
                    .ok()
                    .filter(|r| validate_dispose(r, scope))
                    .map(ParsedRecord::Dispose),
                "restore" => serde_json::from_slice::<RestoreRecord>(&buf)
                    .ok()
                    .filter(|r| validate_restore(r, scope))
                    .map(ParsedRecord::Restore),
                _ => None,
            }
            .ok_or("invalid_record")
        };
        parse().map(|p| (file, p)).map_err(|r| (r, sid))
    }
    fn open_target(
        &self,
        dir: &File,
        name: &OsStr,
        is_dir: bool,
        expected: w::StableFileId,
        acc: u32,
    ) -> Result<Option<OpenTarget>, (&'static str, String)> {
        let open = || open_existing(dir, name, acc, w::SHARE_NO_DELETE, Ck::Any);
        let h = match open() {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if let Ok(p) = probe_child(dir, name)
                    && let Ok(fi) = w::file_identity(&p)
                    && fi.is_reparse_point()
                {
                    return Err((
                        "reparse_point",
                        fi.stable_id().map_or_else(|_| fmt_nt(self.vol, 0), fmt_sid),
                    ));
                }
                if try_recover_empty_dacl_verified(dir, name, is_dir, expected).is_err() {
                    return Err(("dacl_mismatch", sid_or_nt(self.vol, dir, name, 0)));
                }
                match open() {
                    Ok(h) => h,
                    Err(e2) if e2.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(_) => return Err(("dacl_mismatch", sid_or_nt(self.vol, dir, name, 0))),
                }
            }
            Err(_) => return Err(("identity_mismatch", sid_or_nt(self.vol, dir, name, 0))),
        };
        let Ok(info) = w::file_identity(&h) else {
            return Err(("identity_mismatch", fmt_nt(self.vol, 0)));
        };
        let sid = info
            .stable_id()
            .map_or_else(|_| fmt_nt(self.vol, 0), fmt_sid);
        if let Some(reason) = check_info(&info, is_dir, Some(expected)) {
            return Err((reason, sid));
        }
        let is_priv = if verify_private_handle(&h, is_dir, true).is_ok() {
            true
        } else if verify_ow_locked_security(&h, w::FILE_GENERIC_READ).is_ok() {
            false
        } else {
            return Err(("dacl_mismatch", sid));
        };
        Ok(Some((h, is_priv, info.size)))
    }
    fn dispose_target(
        &self,
        dir: &File,
        name: &OsStr,
        is_dir: bool,
        expected: w::StableFileId,
    ) -> Outcome {
        let acc = if is_dir { w::FILE_LIST_DIRECTORY } else { 0 }
            | w::DELETE
            | w::FILE_READ_ATTRIBUTES
            | w::READ_CONTROL
            | w::SYNCHRONIZE;
        let (h, _, _) = match self.open_target(dir, name, is_dir, expected, acc) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err((r, s)) => return Outcome::Kept(r, s),
        };
        let sid = fmt_sid(expected);
        let run = || -> Result<(), &'static str> {
            if is_dir && !matches!(w::dir_is_empty(&h), Ok(true)) {
                return Err("non_empty_dir");
            }
            w::delete_handle(&h).map_err(|_| "dispose_failed")?;
            drop(h);
            fl(dir)
        };
        run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled)
    }
    fn publish_and_dispose_handoff(
        &mut self,
        copy_file: File,
        (target_fd, target_name): (&File, &OsStr),
        (old_fd, old_h): (&File, File),
        rec: &RestoreRecord,
        claim_name: &str,
        rec_file: &File,
    ) -> Outcome {
        let sid = fmt_sid(rec.id);
        let run = || -> Result<(), &'static str> {
            if w::rename_handle_to(&copy_file, target_fd, target_name, false).is_err() {
                let _ = w::delete_handle(&copy_file);
                return Err("restore_conflict");
            }
            drop(copy_file);
            fl(target_fd)?;
            let disp = DisposeRecord {
                v: OP_VERSION,
                op: "dispose".to_owned(),
                id: rec.id,
                is_dir: false,
                source_dir: None,
                source_name: None,
                stage_dir: rec.stage_dir,
                stage_name: rec.stage_name.clone(),
                claim_dir: OpDir::SessionOps,
                claim_name: claim_name.to_owned(),
            };
            let (dname, did) =
                write_json_in_fd(self.ops_fd, &disp).map_err(|_| "recover_failed")?;
            #[cfg(test)]
            if PAUSE_AFTER_HANDOFF_DISPOSE.with(|p| p.replace(false)) {
                return Err("handoff_paused");
            }
            if !self.clear_record(rec_file) {
                return Err("flush_failed");
            }
            w::delete_handle(&old_h).map_err(|_| "dispose_failed")?;
            drop(old_h);
            fl(old_fd)?;
            unlink_child_verified(self.ops_fd, OsStr::new(&dname), false, did)
                .map_err(|_| "dispose_failed")?;
            fl(self.ops_fd)
        };
        run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::HandledCleared)
    }
    fn recover_stranded(
        &mut self,
        (src_fd, src_name): (&File, &OsStr),
        (home_dir, home_name): (Option<&File>, &OsStr),
        rec: &RestoreRecord,
        claim_name: &str,
        rec_file: &File,
    ) -> Outcome {
        let acc = w::DELETE | w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
        let (h, is_priv, size) = match self.open_target(src_fd, src_name, false, rec.id, acc) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err((r, s)) => return Outcome::Kept(r, s),
        };
        let sid = fmt_sid(rec.id);
        let Some(home_fd) = home_dir else {
            return Outcome::Kept("missing_home_dir", sid);
        };
        if !matches!(probe_child(home_fd, home_name), Err(e) if e.kind() == io::ErrorKind::NotFound)
        {
            return Outcome::Kept("restore_conflict", sid);
        }
        let copy_name = copy_stage_name(&rec.stage_name);
        if is_priv {
            let run = || -> Result<(), &'static str> {
                w::rename_handle_to(&h, home_fd, home_name, false)
                    .map_err(|_| "restore_conflict")?;
                drop(h);
                fl(home_fd)?;
                fl(src_fd)?;
                cleanup_stage_copy(self.ops_fd, OsStr::new(&copy_name))
            };
            return run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled);
        }
        match copy_and_verify_ow(&h, size, self.ops_fd, OsStr::new(&copy_name)) {
            Ok(f) => self.publish_and_dispose_handoff(
                f,
                (home_fd, home_name),
                (src_fd, h),
                rec,
                claim_name,
                rec_file,
            ),
            Err(r) => Outcome::Kept(r, sid),
        }
    }
    fn recover_empty_live(
        &self,
        dir_fd: &File,
        name: &OsStr,
        expected: w::StableFileId,
    ) -> Outcome {
        let sid = fmt_sid(expected);
        if try_recover_empty_dacl_verified(dir_fd, name, false, expected).is_ok() {
            return if flush_dir_if_supported(dir_fd).is_err() {
                Outcome::Kept("flush_failed", sid)
            } else {
                Outcome::Handled
            };
        }
        Outcome::Kept("dacl_mismatch", fmt_nt(self.vol, 0))
    }
    fn check_live_h(
        &self,
        h: &File,
        expected: w::StableFileId,
        fb: &str,
    ) -> Result<Option<u64>, Outcome> {
        let Ok(info) = w::file_identity(h) else {
            return Err(Outcome::Kept("identity_mismatch", fb.to_owned()));
        };
        match check_live_identity(&info, expected, self.vol) {
            Ok(LiveIdentity::Absent) => Ok(None),
            Ok(LiveIdentity::Matches(sz)) => Ok(Some(sz)),
            Err((r, s)) => Err(Outcome::Kept(r, s)),
        }
    }
    fn probe_live_ow(
        &self,
        dir_fd: &File,
        name: &OsStr,
        expected: w::StableFileId,
    ) -> Result<Option<(File, u64)>, Outcome> {
        let (sid, z) = (fmt_sid(expected), fmt_nt(self.vol, 0));
        match probe_child(dir_fd, name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Err(self.recover_empty_live(dir_fd, name, expected));
            }
            Err(_) => return Err(Outcome::Kept("probe_failed", z)),
            Ok(p) if self.check_live_h(&p, expected, &z)?.is_none() => return Ok(None),
            Ok(_) => {}
        }
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
        let h_chk = match open_existing(dir_fd, name, acc, w::SHARE_ALL, Ck::File) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Err(self.recover_empty_live(dir_fd, name, expected));
            }
            Err(_) => return Err(Outcome::Kept("probe_failed", sid)),
        };
        if self.check_live_h(&h_chk, expected, &sid)?.is_none() {
            return Ok(None);
        }
        if verify_private_handle(&h_chk, false, true).is_ok() {
            drop(h_chk);
            return flush_dir_if_supported(dir_fd)
                .map(|()| None)
                .map_err(|_| Outcome::Kept("flush_failed", sid));
        }
        if verify_ow_locked_security(&h_chk, w::FILE_GENERIC_READ).is_err() {
            return Err(Outcome::Kept("dacl_mismatch", sid));
        }
        drop(h_chk);
        let rw_acc = w::DELETE | acc;
        let h = match open_existing(dir_fd, name, rw_acc, w::SHARE_NO_DELETE, Ck::File) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(Outcome::Kept("probe_failed", sid)),
        };
        let Some(size) = self.check_live_h(&h, expected, &sid)? else {
            return Ok(None);
        };
        verify_ow_locked_security(&h, w::FILE_GENERIC_READ)
            .map_err(|_| Outcome::Kept("dacl_mismatch", sid))?;
        Ok(Some((h, size)))
    }
    fn unlock_live_ow(
        &mut self,
        (dir_op, dir, name): (OpDir, Option<&File>, &OsStr),
        dirs: SessionDirs<'_>,
        rec: &RestoreRecord,
        claim_name: &str,
        rec_file: &File,
    ) -> Outcome {
        let Some(dir_fd) = dir else {
            return Outcome::Absent;
        };
        let (h, size) = match self.probe_live_ow(dir_fd, name, rec.id) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err(out) => return out,
        };
        let sid = fmt_sid(rec.id);
        let Some(stage_fd) = dirs.get(rec.stage_dir) else {
            return Outcome::Kept("missing_stage_dir", sid);
        };
        let stage_name = OsStr::new(&rec.stage_name);
        if !matches!(probe_child(stage_fd, stage_name), Err(e) if e.kind() == io::ErrorKind::NotFound)
        {
            return Outcome::Kept("restore_conflict", sid);
        }
        let copy_name = copy_stage_name(&rec.stage_name);
        let copy_file = match copy_and_verify_ow(&h, size, self.ops_fd, OsStr::new(&copy_name)) {
            Ok(f) => f,
            Err(r) => return Outcome::Kept(r, sid),
        };
        let rename_ok = w::rename_handle_to(&h, stage_fd, stage_name, false)
            .map_err(|_| "restore_conflict")
            .and_then(|()| {
                let f1 = flush_dir_if_supported(stage_fd);
                let f2 = if rec.stage_dir == dir_op {
                    Ok(())
                } else {
                    flush_dir_if_supported(dir_fd)
                };
                f1.and(f2).map_err(|_| "flush_failed")
            });
        if let Err(r) = rename_ok {
            let _ = w::delete_handle(&copy_file);
            return Outcome::Kept(r, sid);
        }
        self.publish_and_dispose_handoff(
            copy_file,
            (dir_fd, name),
            (stage_fd, h),
            rec,
            claim_name,
            rec_file,
        )
    }
    fn scan_unrecorded(&mut self, dir: OpDir, dir_fd: &File) -> io::Result<()> {
        for_each_dir_child_id(dir_fd, |name, _, fid| {
            if is_leftover_name(name)
                && !name
                    .to_str()
                    .is_some_and(|s| self.counted.contains(&(dir, s.to_ascii_lowercase())))
            {
                self.summary.kept_leftovers += 1;
                log_kept(
                    dir.label(),
                    "unrecorded_entry",
                    &sid_or_nt(self.vol, dir_fd, name, fid),
                );
            }
            Ok(ControlFlow::Continue(()))
        })
    }
    fn reconcile_dispose(
        &mut self,
        scope: OpDir,
        rec: &DisposeRecord,
        rec_file: &File,
        stage_fd: Option<&File>,
        source_fd: Option<&File>,
    ) {
        let mut targets = vec![
            (rec.stage_dir, stage_fd, rec.stage_name.as_str()),
            (rec.claim_dir, Some(self.ops_fd), rec.claim_name.as_str()),
        ];
        if let (Some(sd), Some(sn)) = (rec.source_dir, rec.source_name.as_deref()) {
            targets.push((sd, source_fd, sn));
        }
        for (dir, fd_opt, name) in targets {
            let Some(fd) = fd_opt else {
                continue;
            };
            match self.dispose_target(fd, OsStr::new(name), rec.is_dir, rec.id) {
                Outcome::Handled | Outcome::HandledCleared => {
                    self.summary.disposed += 1;
                    let _ = self.clear_record(rec_file);
                    return;
                }
                Outcome::Kept(r, s) => {
                    self.note_kept(dir, Some(name), r, &s);
                    return;
                }
                Outcome::Absent => {}
            }
        }
        let stage_err = rec.stage_dir != scope
            && stage_fd.is_some_and(|fd| flush_dir_if_supported(fd).is_err());
        let src_err = source_fd.is_some_and(|fd| flush_dir_if_supported(fd).is_err());
        if stage_err || src_err || flush_dir_if_supported(self.ops_fd).is_err() {
            self.note_kept(scope, None, "flush_failed", &fmt_sid(rec.id));
            return;
        }
        let _ = self.clear_record(rec_file);
    }
    fn finish_restore_step(
        &mut self,
        out: Outcome,
        dir: OpDir,
        name: Option<&str>,
        rec_file: &File,
    ) -> bool {
        match out {
            Outcome::Handled => {
                self.summary.recovered += 1;
                let _ = self.clear_record(rec_file);
                true
            }
            Outcome::HandledCleared => {
                self.summary.recovered += 1;
                true
            }
            Outcome::Kept(r, s) => {
                self.note_kept(dir, name, r, &s);
                true
            }
            Outcome::Absent => false,
        }
    }
    fn reconcile_restore(&mut self, rec: &RestoreRecord, rec_file: &File, dirs: SessionDirs<'_>) {
        let home = (dirs.get(rec.home_dir), OsStr::new(&rec.home_name));
        let claim = if rec.src_dir == OpDir::SessionOps {
            rec.src_name.as_str()
        } else {
            rec.dst_name.as_str()
        };
        for (dir, name) in [
            (rec.stage_dir, rec.stage_name.as_str()),
            (OpDir::SessionOps, claim),
        ] {
            if let Some(fd) = dirs.get(dir) {
                let out = self.recover_stranded((fd, OsStr::new(name)), home, rec, claim, rec_file);
                if self.finish_restore_step(out, dir, Some(name), rec_file) {
                    return;
                }
            }
        }
        let mut seen = Vec::new();
        for (dir, name) in [
            (rec.home_dir, rec.home_name.as_str()),
            (rec.src_dir, rec.src_name.as_str()),
            (rec.dst_dir, rec.dst_name.as_str()),
        ] {
            if dir == OpDir::SessionOps || seen.contains(&(dir, name)) {
                continue;
            }
            seen.push((dir, name));
            let loc = (dir, dirs.get(dir), OsStr::new(name));
            let out = self.unlock_live_ow(loc, dirs, rec, claim, rec_file);
            if self.finish_restore_step(out, dir, None, rec_file) {
                return;
            }
        }
        let copy_name = copy_stage_name(&rec.stage_name);
        if let Err(r) = cleanup_stage_copy(self.ops_fd, OsStr::new(&copy_name)) {
            self.note_kept(OpDir::SessionOps, Some(&copy_name), r, &fmt_sid(rec.id));
            return;
        }
        let stage_err = rec.stage_dir != OpDir::SessionOps
            && dirs
                .get(rec.stage_dir)
                .is_some_and(|fd| flush_dir_if_supported(fd).is_err());
        if stage_err || flush_dir_if_supported(self.ops_fd).is_err() {
            self.note_kept(OpDir::SessionOps, None, "flush_failed", &fmt_sid(rec.id));
            return;
        }
        let _ = self.clear_record(rec_file);
    }
}
impl AttachmentSweepSummary {
    fn refuse(&mut self, scope: &'static str, reason: &'static str, sid: &str) {
        self.refused_subtrees += 1;
        log_refused(scope, reason, sid);
    }
    fn open_opt(
        &mut self,
        parent: &File,
        name: &str,
        scope: &'static str,
        vid: (u64, i64),
        allow_reg: Option<&Directory>,
    ) -> Result<Option<File>, ()> {
        match open_existing_private_child_dir(parent, OsStr::new(name)) {
            Ok(fd) => Ok(Some(fd)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e)
                if e.kind() == io::ErrorKind::NotADirectory
                    && allow_reg.is_some_and(|d| d.entry(OsStr::new(name)).is_ok()) =>
            {
                Ok(None)
            }
            Err(_) => {
                self.refuse(scope, "non_private_or_reparse", &fmt_nt(vid.0, vid.1));
                Err(())
            }
        }
    }
}
fn sweep_root_ops(
    d1_fd: &File,
    d1_vol: u64,
    summary: &mut AttachmentSweepSummary,
) -> io::Result<HashSet<(OpDir, String)>> {
    let Ok(Some(d2_fd)) = summary.open_opt(d1_fd, OPERATIONS_DIR, "root_ops", (d1_vol, 0), None)
    else {
        return Ok(HashSet::new());
    };
    let vol = w::file_identity(&d2_fd)?.stable_id()?.0;
    let mut ctx = SweepCtx {
        vol,
        ops_fd: &d2_fd,
        counted: HashSet::new(),
        summary,
    };
    if let Some(records) = ctx.collect_records(OpDir::RootOps)? {
        for (name, id) in records {
            match ctx.open_record(&name, OpDir::RootOps, id) {
                Ok((rf, ParsedRecord::Dispose(r))) => {
                    ctx.reconcile_dispose(OpDir::RootOps, &r, &rf, Some(&d2_fd), Some(d1_fd));
                }
                Ok((_, ParsedRecord::Restore(_))) => {
                    ctx.note_kept(OpDir::RootOps, None, "invalid_record", &fmt_nt(vol, id));
                }
                Err((r, s)) => ctx.note_kept(OpDir::RootOps, None, r, &s),
            }
        }
        ctx.scan_unrecorded(OpDir::RootOps, &d2_fd)?;
    }
    Ok(ctx.counted)
}
fn sweep_session_dir(
    d1_fd: &File,
    d1_vol: u64,
    sess_name: &OsStr,
    enum_id: i64,
    summary: &mut AttachmentSweepSummary,
) -> io::Result<()> {
    let d3_fd = match open_existing_private_child_dir(d1_fd, sess_name) {
        Ok(fd) => fd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            summary.refuse(
                "session",
                "non_private_or_reparse",
                &fmt_nt(d1_vol, enum_id),
            );
            return Ok(());
        }
    };
    if nt_file_index(&d3_fd).ok() != Some(enum_id) {
        summary.refuse("session", "identity_mismatch", &fmt_nt(d1_vol, enum_id));
        return Ok(());
    }
    let vol = w::file_identity(&d3_fd)?.stable_id()?.0;
    let d3 = Directory::from_open_handle(d3_fd);
    let _lock = match d3.try_lock_staged_exclusive_if_present() {
        Ok(g) => g,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
            summary.skipped_sessions += 1;
            return Ok(());
        }
        Err(_) => {
            summary.refuse("session", "staged_lock_invalid", &fmt_nt(vol, enum_id));
            return Ok(());
        }
    };
    let vid = (vol, enum_id);
    let Ok(d4) = summary.open_opt(&d3.fd, STAGED, "staged", vid, Some(&d3)) else {
        return Ok(());
    };
    let Ok(d5) = summary.open_opt(&d3.fd, OPERATIONS_DIR, "session_ops", vid, None) else {
        return Ok(());
    };
    let ops_ref = d5.as_ref().unwrap_or(&d3.fd);
    let mut ctx = SweepCtx {
        vol,
        ops_fd: ops_ref,
        counted: HashSet::new(),
        summary,
    };
    if let Some(d5_fd) = &d5 {
        let Some(recs) = ctx.collect_records(OpDir::SessionOps)? else {
            return Ok(());
        };
        let mut parsed = Vec::with_capacity(recs.len());
        for (name, id) in recs {
            match ctx.open_record(&name, OpDir::SessionOps, id) {
                Ok(v) => parsed.push(v),
                Err((r, s)) => ctx.note_kept(OpDir::SessionOps, None, r, &s),
            }
        }
        parsed.sort_by_key(|(_, p)| match p {
            ParsedRecord::Dispose(_) => 0u8,
            ParsedRecord::Restore(r) if r.stage_dir != OpDir::SessionOps => 1u8,
            ParsedRecord::Restore(_) => 2u8,
        });
        let dirs = SessionDirs {
            d3: &d3.fd,
            d4: d4.as_ref(),
            d5: d5_fd,
        };
        for (rf, rec) in parsed {
            match rec {
                ParsedRecord::Dispose(r) => {
                    ctx.reconcile_dispose(OpDir::SessionOps, &r, &rf, dirs.get(r.stage_dir), None);
                }
                ParsedRecord::Restore(r) => ctx.reconcile_restore(&r, &rf, dirs),
            }
        }
    }
    for (dir, fd) in [
        (OpDir::Session, Some(&*d3.fd)),
        (OpDir::Staged, d4.as_ref()),
        (OpDir::SessionOps, d5.as_ref()),
    ] {
        if let Some(fd) = fd {
            ctx.scan_unrecorded(dir, fd)?;
        }
    }
    Ok(())
}

/// Runs the Windows attachment startup sweep under proof of the daemon `InstanceLock`.
pub(super) fn sweep_startup_leftovers_with_guard(
    home: &Path,
    root_path: &Path,
    guard: &VaultSweepGuard,
) -> io::Result<AttachmentSweepSummary> {
    let home_fd = w::open_dir_walk_no_follow(&std::path::absolute(home)?)?;
    let (rp, leaf) = w::open_parent_and_leaf_no_follow(&std::path::absolute(root_path)?)?;
    let ok_leaf = leaf
        .to_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("attachments"));
    if w::file_identity(&home_fd)?.stable_id()? != guard.home_id()
        || w::file_identity(rp.dir())?.stable_id()? != guard.home_id()
        || !ok_leaf
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment startup sweep root did not match locked data root",
        ));
    }
    drop(rp);
    let d1_fd = match open_existing_private_child_dir(&home_fd, OsStr::new("attachments")) {
        Ok(fd) => fd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(AttachmentSweepSummary::default());
        }
        Err(e) => return Err(e),
    };
    verify_private_handle(&d1_fd, true, true)?;
    let d1_vol = w::file_identity(&d1_fd)?.stable_id()?.0;
    let mut summary = AttachmentSweepSummary::default();
    let root_counted = sweep_root_ops(&d1_fd, d1_vol, &mut summary)?;

    let mut sessions = Vec::new();
    for_each_dir_child_id(&d1_fd, |name, attrs, fid| {
        if name.eq_ignore_ascii_case(OPERATIONS_DIR) {
            return Ok(ControlFlow::Continue(()));
        }
        if is_leftover_name(name) {
            let seen = name
                .to_str()
                .is_some_and(|s| root_counted.contains(&(OpDir::Root, s.to_ascii_lowercase())));
            if !seen {
                summary.kept_leftovers += 1;
                log_kept(
                    "root",
                    "unrecorded_entry",
                    &sid_or_nt(d1_vol, &d1_fd, name, fid),
                );
            }
            return Ok(ControlFlow::Continue(()));
        }
        if let Some(s) = name.to_str()
            && s.parse::<SessionId>().is_ok_and(|id| id.to_string() == s)
        {
            if (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                summary.refused_subtrees += 1;
                log_refused("session", "reparse_point", &fmt_nt(d1_vol, fid));
            } else if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
                sessions.push((name.to_os_string(), fid));
            }
        }
        Ok(ControlFlow::Continue(()))
    })?;
    for (sess_name, enum_id) in sessions {
        sweep_session_dir(&d1_fd, d1_vol, &sess_name, enum_id, &mut summary)?;
    }
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::attachments::directory::{Claim, EntryToken};
    use crate::attachments::{Attachments, Step, Undo, copy_file, display_name, with_free_name};
    use crate::config::Paths;
    use crate::server::InstanceLock;
    use crate::win_fs::{
        MoveCrashPoint as Cp, arm_flush_dir_failure, arm_move_crash, arm_move_rollback_failure,
        clear_flush_dir_failure, clear_move_crash, clear_move_rollback_failure,
        create_private_child_dir, create_private_file_new_in, create_test_junction,
        is_simulated_crash, test_apply_sddl, test_sd_snapshot,
    };

    const POINTS: [Cp; 5] = [Cp::M0, Cp::M1, Cp::M2, Cp::M3, Cp::M4];
    const CL: &str = ".claim-00000000-0000-7000-8000-000000000099";

    struct Env {
        base: tempfile::TempDir,
        lock: InstanceLock,
        store: Attachments,
    }
    impl Env {
        async fn new() -> Self {
            let base = tempfile::tempdir().unwrap();
            let paths = Paths::new(base.path());
            paths.create_private_dirs().unwrap();
            let lock = InstanceLock::acquire(&paths).await.unwrap();
            Self {
                store: Attachments::new(&paths),
                base,
                lock,
            }
        }
        fn sweep(&self) -> AttachmentSweepSummary {
            self.store.sweep_startup_leftovers(&self.lock).unwrap()
        }
        fn session(&self) -> (SessionId, Directory) {
            let sid = SessionId::new();
            (sid, Directory::session(self.base.path(), sid).unwrap())
        }
        fn sess3(&self) -> (Directory, Directory, Directory) {
            let (_, d) = self.session();
            let (s, o) = (d.child(STAGED).unwrap(), d.child(".operations").unwrap());
            (d, s, o)
        }
    }
    fn run_crash<T>(skip: usize, pt: Cp, f: impl FnOnce() -> io::Result<T>) {
        arm_move_crash(skip, pt);
        let err = f().err().unwrap();
        clear_move_crash();
        assert!(is_simulated_crash(&err));
    }
    fn assert_path_free(logs: &str, home: &Path, extras: &[&str]) {
        assert!(!logs.contains(home.to_string_lossy().as_ref()) && !logs.contains(":\\"));
        assert!(
            home.file_name()
                .and_then(OsStr::to_str)
                .is_none_or(|l| !logs.contains(l))
        );
        assert!(extras.iter().all(|t| !logs.contains(t)));
    }
    fn id_of(path: &Path) -> w::StableFileId {
        let (p, l) = w::open_parent_and_leaf_no_follow(path).unwrap();
        w::file_identity(&probe_child(p.dir(), &l).unwrap())
            .unwrap()
            .stable_id()
            .unwrap()
    }
    fn create_file(dir: &Directory, name: &str, body: &[u8]) -> EntryToken {
        let mut f = dir.create(name).unwrap();
        f.write_all(body).unwrap();
        f.sync_all().unwrap();
        EntryToken::from_file(&f).unwrap()
    }
    fn plant_move(parent: &Directory, name: &str, body: &[u8], ow: bool) {
        let mut f = parent.create("seed.tmp").unwrap();
        f.write_all(body).unwrap();
        f.sync_all().unwrap();
        w::rename_handle_to(&f, &parent.fd, OsStr::new(name), false).unwrap();
        drop(f);
        if ow {
            test_apply_sddl(&parent.path.join(name), "D:P(A;;FR;;;OW)", false);
        }
    }
    fn root_dispose(
        d2: &Directory,
        id: w::StableFileId,
        is_dir: bool,
        src: &str,
        stg: &str,
    ) -> OpRecordFile {
        let (r, ro) = (OpDir::Root, OpDir::RootOps);
        let (a, b, c) = (Some((r, src.into())), (ro, stg.into()), (ro, CL.into()));
        OpRecordFile::write_dispose(d2, id, is_dir, a, b, c).unwrap()
    }
    fn sd_of(dir: &Directory, name: &str) -> String {
        let acc = w::READ_CONTROL | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let sp = (acc, w::SHARE_ALL, Cd::OpenExisting, Ck::Any);
        test_sd_snapshot(&w::open_child_no_follow_raw(&dir.fd, OsStr::new(name), sp).unwrap())
    }
    fn ops_count(d: &Directory) -> usize {
        d.existing(OsStr::new(".operations"))
            .unwrap()
            .count()
            .unwrap()
    }
    fn tally(s: AttachmentSweepSummary, d: &Directory) -> (usize, usize, usize, usize, usize) {
        let o = ops_count(d);
        (
            s.disposed,
            s.recovered,
            s.records_cleared,
            s.kept_leftovers,
            o,
        )
    }
    fn lock_ow(d: &Directory, n: &str) {
        test_apply_sddl(&d.path.join(n), "D:P(A;;FR;;;OW)", false);
    }
    fn mk_file(d: &Directory, n: &str, body: &[u8]) -> w::StableFileId {
        let _ = create_file(d, n, body);
        id_of(&d.path.join(n))
    }
    fn read_f(d: &Directory, n: &str) -> Vec<u8> {
        fs::read(d.path.join(n)).unwrap()
    }
    fn id_f(d: &Directory, n: &str) -> w::StableFileId {
        id_of(&d.path.join(n))
    }
    fn chk(d: &Directory, n: &str, id: w::StableFileId, b: &[u8]) {
        assert_eq!((id_f(d, n), read_f(d, n)), (id, b.to_vec()));
    }
    fn chk_sd(d: &Directory, n: &str, id: w::StableFileId, sd: &str) {
        assert_eq!((id_f(d, n), sd_of(d, n)), (id, sd.to_owned()));
    }
    fn with_rst<T>(
        stg: &Directory,
        d: &Directory,
        n: &str,
        tok: &EntryToken,
        f: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        stg.with_claim_restore(OsStr::new(n), tok, d, OpDir::Staged, OpDir::Session, f)
    }
    fn seed_r(
        d5: &Directory,
        id: w::StableFileId,
        leaf: &str,
        stg: &str,
        prom: bool,
    ) -> OpRecordFile {
        let (st, sess, op) = (OpDir::Staged, OpDir::Session, OpDir::SessionOps);
        let (home, src, stage, dst) = if prom {
            (
                (st, leaf.into()),
                (op, CL.into()),
                (sess, stg.into()),
                (sess, leaf.into()),
            )
        } else {
            (
                (st, leaf.into()),
                (st, leaf.into()),
                (op, stg.into()),
                (op, CL.into()),
            )
        };
        OpRecordFile::write_restore(d5, id, home, src, stage, dst).unwrap()
    }
    fn sess_disp(d5: &Directory, id: w::StableFileId, stg: OpDir, sname: &str) -> OpRecordFile {
        let (a, b) = ((stg, sname.into()), (OpDir::SessionOps, CL.into()));
        OpRecordFile::write_dispose(d5, id, false, None, a, b).unwrap()
    }
    fn assert_flush_replay(env: &Env, d: &Directory) {
        arm_flush_dir_failure(0);
        let s1 = env.sweep();
        clear_flush_dir_failure();
        assert_eq!(tally(s1, d), (0, 0, 0, 1, 1));
        assert_eq!(tally(env.sweep(), d), (0, 0, 1, 0, 0));
    }

    #[tokio::test]
    async fn unrecorded_move_and_claim_entries_are_kept_counted_and_logged_without_paths() {
        let env = Env::new().await;
        let d1 = Directory::prepare_root(env.base.path()).unwrap();
        let d2 = d1.child(".operations").unwrap();
        let (sid, d3) = env.session();
        let (d4, d5) = (d3.child(STAGED).unwrap(), d3.child(".operations").unwrap());
        let mut tracked = Vec::new();
        for (dir, ch, body, ow) in [
            (&d1, '1', b"d1".as_slice(), true),
            (&d2, '3', b"d2", false),
            (&d3, '4', b"d3", true),
            (&d4, '5', b"d4", false),
            (&d5, '6', b"d5", true),
        ] {
            let name = format!(".fleet-move-{}", ch.to_string().repeat(32));
            plant_move(dir, &name, body, ow);
            let p = dir.path.join(&name);
            tracked.push((p.clone(), id_of(&p), Some(body)));
        }
        let d1_dir = ".fleet-move-22222222222222222222222222222222";
        drop(create_private_child_dir(&d1.fd, OsStr::new("seed_dir")).unwrap());
        fs::rename(d1.path.join("seed_dir"), d1.path.join(d1_dir)).unwrap();
        test_apply_sddl(&d1.path.join(d1_dir), "D:P(A;;FR;;;OW)", true);
        tracked.push((d1.path.join(d1_dir), id_of(&d1.path.join(d1_dir)), None));
        let c1 = ".claim-00000000-0000-7000-8000-000000000001";
        let c5 = ".claim-00000000-0000-7000-8000-000000000002";
        for (dir, name, body) in [(&d1, c1, b"c1".as_slice()), (&d5, c5, b"c5")] {
            create_private_file_new_in(&dir.fd, OsStr::new(name))
                .unwrap()
                .write_all(body)
                .unwrap();
            let p = dir.path.join(name);
            tracked.push((p.clone(), id_of(&p), Some(body)));
        }
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        assert_eq!(
            (s.disposed, s.recovered, s.records_cleared, s.kept_leftovers),
            (0, 0, 0, 8)
        );
        assert!(text.contains("unrecorded_entry") && text.contains("stable_id="));
        assert_path_free(&text, env.base.path(), &[&sid.to_string(), d1_dir]);
        for (p, orig, body) in tracked {
            assert!(p.exists() && id_of(&p) == orig);
            assert!(body.is_none_or(|b| fs::read(&p).unwrap() == b));
        }
    }

    #[tokio::test]
    async fn dispose_record_crash_points_m0_through_m4_across_root_and_session() {
        let env = Env::new().await;
        let ext = tempfile::tempdir().unwrap();
        let src = ext.path().join("src.txt");
        fs::write(&src, b"copied").unwrap();
        let (_, norm) = env.session();
        let (leaf, copied, _, _) = copy_file(File::open(&src).unwrap(), &norm, "src.txt").unwrap();
        drop(copied);
        assert!(fs::read(norm.path.join(&leaf)).unwrap() == b"copied" && ops_count(&norm) == 0);
        let root = Directory::prepare_root(env.base.path()).unwrap();
        for pt in POINTS {
            let (_, dir) = env.session();
            let _ = create_file(&dir, "keep.txt", b"sib");
            run_crash(0, pt, || {
                copy_file(File::open(&src).unwrap(), &dir, "fresh.txt")
            });
            let disp = usize::from(matches!(pt, Cp::M0 | Cp::M1 | Cp::M2));
            assert_eq!(tally(env.sweep(), &dir), (disp, 0, 1, 0, 0));
            assert!(
                read_f(&dir, "keep.txt") == b"sib"
                    && dir.path.join("fresh.txt").exists() == (disp == 0)
            );

            let (_, dir4) = env.session();
            let t4 = create_file(&dir4, "s4.txt", b"s4");
            run_crash(0, pt, || {
                dir4.with_claim_dispose(OsStr::new("s4.txt"), &t4, &dir4, Claim::discard)
            });
            let in_ops = usize::from(matches!(pt, Cp::M2 | Cp::M3 | Cp::M4));
            assert_eq!(tally(env.sweep(), &dir4), (in_ops, 0, 1, 0, 0));
            assert_eq!(dir4.path.join("s4.txt").exists(), in_ops == 0);

            let (_, dir5) = env.session();
            let t5 = create_file(&dir5, "s5.txt", b"s5");
            run_crash(0, pt, || {
                dir5.claim_in(OsStr::new("s5.txt"), &t5, root.clone(), |c| c.dispose(&t5))
            });
            assert_eq!(tally(env.sweep(), &root), (1, 0, 1, 0, 0));
        }
    }

    #[tokio::test]
    async fn dispose_record_directory_handles_empty_nonempty_and_rollback() {
        let env = Env::new().await;
        let root = Directory::prepare_root(env.base.path()).unwrap();
        let d2 = root.child(".operations").unwrap();
        for pt in [Cp::M1, Cp::M2] {
            let (_, se) = env.session();
            let ed = se.child(STAGED).unwrap();
            let etok = EntryToken::from_file(&ed.fd).unwrap();
            drop(ed);
            run_crash(0, pt, || {
                se.claim_in(OsStr::new(STAGED), &etok, root.clone(), |c| {
                    c.dispose(&etok)
                })
            });
            assert_eq!(tally(env.sweep(), &root), (1, 0, 1, 0, 0));
        }
        // Non-empty D1/.claim-* root source stays kept and deduped from D1 unrecorded scan.
        let src_claim = ".claim-00000000-0000-7000-8000-000000000077";
        let ne = create_private_child_dir(&root.fd, OsStr::new("ne_seed")).unwrap();
        drop(create_private_file_new_in(&ne, OsStr::new("inner.txt")).unwrap());
        let ne_id = w::file_identity(&ne).unwrap().stable_id().unwrap();
        drop(ne);
        fs::rename(root.path.join("ne_seed"), root.path.join(src_claim)).unwrap();
        test_apply_sddl(&root.path.join(src_claim), "D:P(A;;FR;;;OW)", true);
        let rf = root_dispose(&d2, ne_id, true, src_claim, &new_stage_name());
        let logs = crate::secrets::log_capture::logs();
        let (sb, text) = (env.sweep(), logs.text());
        assert!(sb.disposed == 0 && sb.kept_leftovers == 1 && text.contains("non_empty_dir"));
        assert_path_free(&text, env.base.path(), &[src_claim, "inner.txt"]);
        assert!(root.path.join(src_claim).join("inner.txt").exists());
        rf.remove().unwrap();
        fs::remove_dir_all(root.path.join(src_claim)).unwrap();

        let (_, sne) = env.session();
        let st = sne.child(STAGED).unwrap();
        let _ = create_file(&st, "keep.txt", b"k");
        let ntok = EntryToken::from_file(&st.fd).unwrap();
        drop(st);
        let err = sne
            .claim_in(OsStr::new(STAGED), &ntok, root.clone(), |c| {
                c.dispose(&ntok)
            })
            .unwrap_err();
        assert!(err.kind() == io::ErrorKind::DirectoryNotEmpty && d2.count().unwrap() == 0);
        assert!(sne.path.join(STAGED).join("keep.txt").exists());
    }

    #[tokio::test]
    async fn restore_record_crash_points_m0_through_m4_for_promote_and_undo() {
        let env = Env::new().await;
        for skip in [0usize, 1usize] {
            for pt in POINTS {
                let (dir, stg, _) = env.sess3();
                let body = format!("p-{skip}-{pt:?}");
                let tok = create_file(&stg, "up.txt", body.as_bytes());
                run_crash(skip, pt, || {
                    with_rst(&stg, &dir, "up.txt", &tok, |e| {
                        with_free_name("up.txt", |n| e.move_to(&dir, n.as_ref()))
                    })
                });
                let s = env.sweep();
                assert_eq!((s.kept_leftovers, ops_count(&dir)), (0, 0));
                let pub_live = skip == 1 && matches!(pt, Cp::M3 | Cp::M4);
                let (live, absent) = if pub_live { (&dir, &stg) } else { (&stg, &dir) };
                let exp = usize::from(if pub_live {
                    pt == Cp::M3
                } else {
                    !(skip == 0 && pt == Cp::M0)
                });
                verify_private_handle(&live.entry(OsStr::new("up.txt")).unwrap(), false, true)
                    .unwrap();
                assert_eq!(read_f(live, "up.txt"), body.as_bytes());
                assert!(!absent.path.join("up.txt").exists() && s.recovered == exp);
            }
        }
        let (dc, sc_dir, _) = env.sess3();
        let tc = create_file(&sc_dir, "rb.txt", b"move-c");
        run_crash(1, Cp::M2, || {
            with_rst(&sc_dir, &dc, "rb.txt", &tc, |_| {
                Err::<(), _>(io::Error::other("abort"))
            })
        });
        assert_eq!(tally(env.sweep(), &dc), (0, 1, 2, 0, 0));
        assert_eq!(read_f(&sc_dir, "rb.txt"), b"move-c");

        for pt in [Cp::M2, Cp::M3] {
            let (du, su_dir, _) = env.sess3();
            let tu = create_file(&du, "sent.txt", b"undo");
            arm_move_crash(1, pt);
            let step = Step::Restore {
                dir: du.clone(),
                now: "sent.txt".into(),
                staged: su_dir.clone(),
                was: "orig.txt".into(),
                expected: tu,
            };
            let _ = Undo(vec![step]).apply();
            clear_move_crash();
            let su = env.sweep();
            assert_eq!((su.recovered, su.kept_leftovers), (1, 0));
            let (d, n) = if pt == Cp::M2 {
                (&du, "sent.txt")
            } else {
                (&su_dir, "orig.txt")
            };
            assert_eq!(read_f(d, n), b"undo");
        }
        // Non-simulated post-M1 rollback failures keep op records on disk for startup recovery.
        let (da, stg_a, _) = env.sess3();
        let tok_a = create_file(&stg_a, "rb-a.txt", b"rb-a");
        arm_move_rollback_failure();
        let err_a = with_rst(&stg_a, &da, "rb-a.txt", &tok_a, |e| {
            e.move_to(&da, OsStr::new("rb-a.txt"))
        })
        .unwrap_err();
        clear_move_rollback_failure();
        assert!(!is_simulated_crash(&err_a) && ops_count(&da) == 1);
        assert_eq!(tally(env.sweep(), &da), (0, 1, 1, 0, 0));
        assert_eq!(read_f(&stg_a, "rb-a.txt"), b"rb-a");

        let (db, stg_b, _) = env.sess3();
        let tok_b = create_file(&stg_b, "rb-b.txt", b"rb-b");
        let err_b = with_rst(&stg_b, &db, "rb-b.txt", &tok_b, |e| {
            arm_move_rollback_failure();
            let res = e.move_to(&db, OsStr::new("rb-b.txt"));
            clear_move_rollback_failure();
            res
        })
        .unwrap_err();
        assert!(!is_simulated_crash(&err_b) && ops_count(&db) >= 2);
        let sb = env.sweep();
        assert_eq!((sb.recovered, sb.kept_leftovers, ops_count(&db)), (1, 0, 0));
        assert_eq!(read_f(&stg_b, "rb-b.txt"), b"rb-b");
    }

    #[tokio::test]
    async fn restore_record_conflict_keeps_both_files_counted_and_logged_without_paths() {
        let env = Env::new().await;
        let (dir, stg, _) = env.sess3();
        let tok = create_file(&stg, "c.txt", b"orig");
        run_crash(1, Cp::M2, || {
            with_rst(&stg, &dir, "c.txt", &tok, |e| {
                e.move_to(&dir, OsStr::new("c.txt"))
            })
        });
        let new_id = mk_file(&stg, "c.txt", b"new");
        let logs = crate::secrets::log_capture::logs();
        let s = env.sweep();
        let text = logs.text();
        assert_eq!((s.recovered, s.disposed, s.kept_leftovers), (0, 0, 1));
        assert!(text.contains("restore_conflict") && text.contains("stable_id="));
        assert_path_free(&text, env.base.path(), &["c.txt"]);
        chk(&stg, "c.txt", new_id, b"new");
        let moves: Vec<_> = fs::read_dir(&dir.path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(".fleet-move-"))
            .collect();
        assert_eq!(moves.len(), 1);
        assert_eq!(fs::read(moves[0].path()).unwrap(), b"orig");
    }

    #[tokio::test]
    async fn verification_failures_and_reparse_points_fail_closed() {
        let env = Env::new().await;
        let outside = tempfile::tempdir().unwrap();
        let canary = outside.path().join("canary.txt");
        fs::write(&canary, b"keep-canary").unwrap();
        let d2 = Directory::prepare_root(env.base.path())
            .unwrap()
            .child(".operations")
            .unwrap();
        let (sa, sb, src_d) = (new_stage_name(), new_stage_name(), CL);
        plant_move(&d2, &sa, b"swapped", false);
        let ra = id_f(&d2, &sa);
        let _rfa = root_dispose(&d2, (ra.0, ra.1 ^ 1), false, src_d, &sa);
        plant_move(&d2, &sb, b"linked", false);
        let peer = env.base.path().join("peer.txt");
        fs::hard_link(d2.path.join(&sb), &peer).unwrap();
        let _rfb = root_dispose(&d2, id_f(&d2, &sb), false, src_d, &sb);
        for (ch, body) in [
            ('a', b"{bad".as_slice()),
            ('b', br#"{"v":1,"op":"dispose","x":1}"#),
            ('c', &vec![b' '; 5120]),
        ] {
            let name = format!(".fleet-op-{}.json", ch.to_string().repeat(32));
            let mut f = create_private_op_record_in(&d2.fd, OsStr::new(&name)).unwrap();
            f.write_all(body).unwrap();
            f.sync_all().unwrap();
        }
        let (_, sj) = env.session();
        let (ops_j, rec_j, tgt) = (
            sj.path.join(".operations"),
            d2.path
                .join(".fleet-op-dddddddddddddddddddddddddddddddd.json"),
            new_stage_name(),
        );
        let tgt_j = d2.path.join(&tgt);
        for j in [&ops_j, &rec_j, &tgt_j] {
            create_test_junction(j, outside.path());
        }
        let _rfj = root_dispose(&d2, id_of(&tgt_j), true, src_d, &tgt);
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        assert_eq!(
            (
                s.disposed,
                s.records_cleared,
                s.refused_subtrees,
                s.kept_leftovers
            ),
            (0, 0, 1, 7)
        );
        for tok in [
            "identity_mismatch",
            "link_count",
            "invalid_record",
            "reparse_point",
        ] {
            assert!(text.contains(tok));
        }
        assert_path_free(&text, env.base.path(), &[&sa, &sb, "canary.txt"]);
        assert_eq!(
            (read_f(&d2, &sa), read_f(&d2, &sb)),
            (b"swapped".to_vec(), b"linked".to_vec())
        );
        assert_eq!(
            (fs::read(&peer).unwrap(), fs::read(&canary).unwrap()),
            (b"linked".to_vec(), b"keep-canary".to_vec())
        );
        for j in [&ops_j, &rec_j, &tgt_j] {
            fs::remove_dir(j).unwrap();
        }
    }

    #[tokio::test]
    async fn completed_records_staged_lock_and_mismatched_instance_lock() {
        let (env, other) = (Env::new().await, Env::new().await);
        let d2 = Directory::prepare_root(env.base.path())
            .unwrap()
            .child(".operations")
            .unwrap();
        let (_, live) = env.session();
        let id = mk_file(&live, "alive.txt", b"alive");
        let _rf = root_dispose(&d2, id, false, CL, &new_stage_name());
        let pd = io::ErrorKind::PermissionDenied;
        assert_eq!(
            env.store
                .sweep_startup_leftovers(&other.lock)
                .unwrap_err()
                .kind(),
            pd
        );
        let g = env.lock.vault_sweep_guard();
        let (v, f) = g.home_id();
        let err = env
            .store
            .sweep_startup_leftovers_with_guard(&g.with_home_id((v, f ^ 1)))
            .unwrap_err();
        assert_eq!((err.kind(), d2.count().unwrap()), (pd, 1));
        let sa = env.sweep();
        assert_eq!(
            (sa.disposed, sa.records_cleared, d2.count().unwrap()),
            (0, 1, 0)
        );
        assert_eq!(read_f(&live, "alive.txt"), b"alive");

        let (_, busy) = env.session();
        let tok = create_file(&busy, "busy.txt", b"busy");
        run_crash(0, Cp::M2, || {
            busy.with_claim_dispose(OsStr::new("busy.txt"), &tok, &busy, Claim::discard)
        });
        let shared = busy.try_lock_staged_shared().unwrap();
        let sb = env.sweep();
        assert!(sb.skipped_sessions == 1 && sb.disposed == 0 && ops_count(&busy) > 0);
        drop(shared);
        assert_eq!(tally(env.sweep(), &busy), (1, 0, 1, 0, 0));
        assert!(busy.path.join(".staged.lock").exists());
    }

    #[test]
    fn reserved_name_boundaries_block_internal_names_without_breaking_claim() {
        use std::os::windows::ffi::OsStringExt as _;
        assert!(is_reserved_prefix(OsStr::new(".fleet-op-x.json")));
        assert!(is_reserved_prefix(OsStr::new(".FLEET-OP-X.JSON")));
        assert!(!is_reserved_prefix(OsStr::new(".claim-x")));
        assert!(!is_reserved_prefix(OsStr::new(".operations")));
        let mut w: Vec<u16> = b".claim-".iter().map(|&b| u16::from(b)).collect();
        w.push(0xD800);
        assert!(is_reserved_user_name(&OsString::from_wide(&w)));

        let base = tempfile::tempdir().unwrap();
        let sess = Directory::session(base.path(), SessionId::new()).unwrap();
        let staged = sess.child(STAGED).unwrap();
        let (claim, mut f) = Claim::create(&sess).unwrap();
        f.write_all(b"body").unwrap();
        drop(f);
        let bads = ".fleet-op-x.json .FLEET-OP-X.JSON .claim-x .CLAIM-X .operations .OPERATIONS .staged.lock .fleet-stage-1 .fleet-move-1 con.txt";
        for bad in bads.split(' ') {
            assert!(display_name(bad).is_err());
            assert_eq!(
                sess.create(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                sess.entry(OsStr::new(bad)).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
            assert_eq!(
                claim.move_to(&sess, OsStr::new(bad)).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        claim.discard().unwrap();
        let tok = create_file(&staged, "ok.txt", b"ok");
        with_rst(&staged, &sess, "ok.txt", &tok, |c| {
            c.move_to(&sess, OsStr::new("ok.txt"))
        })
        .unwrap();
        assert_eq!(
            (read_f(&sess, "ok.txt"), ops_count(&sess)),
            (b"ok".to_vec(), 0)
        );
    }

    #[tokio::test]
    async fn copy_replace_recovery_states_and_flush_replays() {
        let env = Env::new().await;
        // Private DACL stranded in D5/.claim-* renames back with unchanged StableFileId.
        let (d2s, stg2, d5_2) = env.sess3();
        plant_move(&d5_2, CL, b"r2-body", false);
        let id2 = id_f(&d5_2, CL);
        let _r2 = seed_r(&d5_2, id2, "r2.txt", &new_stage_name(), false);
        assert_eq!(tally(env.sweep(), &d2s), (0, 1, 1, 0, 0));
        chk(&stg2, "r2.txt", id2, b"r2-body");
        // Live private file at home retains record on flush error and clears on replay.
        let (d3s, stg3, d5_3) = env.sess3();
        let id3 = mk_file(&stg3, "r3.txt", b"r3-body");
        let _r3 = seed_r(&d5_3, id3, "r3.txt", &new_stage_name(), true);
        assert_flush_replay(&env, &d3s);
        assert_eq!(id_f(&stg3, "r3.txt"), id3);
        // Empty DACL unlocks live file in place with unchanged StableFileId and zero temps.
        let (d4e, stg4e, d5_4e) = env.sess3();
        let id4e = mk_file(&stg4e, "empty.txt", b"r4-empty");
        test_apply_sddl(&stg4e.path.join("empty.txt"), "D:P", false);
        let _r4e = seed_r(&d5_4e, id4e, "empty.txt", &new_stage_name(), false);
        assert_eq!(tally(env.sweep(), &d4e), (0, 1, 1, 0, 0));
        chk(&stg4e, "empty.txt", id4e, b"r4-empty");
        // Copy mismatch aborts before publish and leaves live OW-locked file untouched.
        let (d4m, stg4m, d5_4m) = env.sess3();
        let id4m = mk_file(&stg4m, "bad.txt", b"original-data");
        lock_ow(&stg4m, "bad.txt");
        let sd4m = sd_of(&stg4m, "bad.txt");
        let _r4m = seed_r(&d5_4m, id4m, "bad.txt", &new_stage_name(), false);
        CORRUPT_COPY_READBACK.with(|c| c.set(true));
        let s4m = env.sweep();
        CORRUPT_COPY_READBACK.with(|c| c.set(false));
        assert_eq!(tally(s4m, &d4m), (0, 0, 0, 1, 1));
        chk_sd(&stg4m, "bad.txt", id4m, &sd4m);
        assert_eq!(tally(env.sweep(), &d4m), (0, 1, 1, 0, 0));
        assert_eq!(read_f(&stg4m, "bad.txt"), b"original-data");
        // Absent dispose targets retain record on flush error and unlink on replay.
        let (ddf, _, d5_df) = env.sess3();
        let _rdf = sess_disp(&d5_df, (1, 99), OpDir::Session, &new_stage_name());
        assert_flush_replay(&env, &ddf);
    }

    #[tokio::test]
    async fn inconclusive_live_probes_keep_record_without_mutation() {
        let env = Env::new().await;
        let z = w::FileIdentity {
            volume_serial: 0,
            file_id: 0,
            attributes: 0,
            links: 1,
            size: 4,
        };
        assert!(matches!(
            check_live_identity(&z, (1, 2), 1),
            Err(("identity_mismatch", _))
        ));
        let (d_sh, stg_sh, d5_sh) = env.sess3();
        let id_sh = mk_file(&stg_sh, "busy.txt", b"share-lock");
        lock_ow(&stg_sh, "busy.txt");
        let sd_sh = sd_of(&stg_sh, "busy.txt");
        let _r_sh = seed_r(&d5_sh, id_sh, "busy.txt", &new_stage_name(), false);
        let hold = open_existing(
            &stg_sh.fd,
            OsStr::new("busy.txt"),
            w::FILE_GENERIC_READ,
            0,
            Ck::File,
        )
        .unwrap();
        assert_eq!(tally(env.sweep(), &d_sh), (0, 0, 0, 1, 1));
        drop(hold);
        chk_sd(&stg_sh, "busy.txt", id_sh, &sd_sh);
        assert_eq!(read_f(&stg_sh, "busy.txt"), b"share-lock");
        let (d_hl, stg_hl, d5_hl) = env.sess3();
        let id_hl = mk_file(&stg_hl, "hl.txt", b"linked");
        let peer = env.base.path().join("r5-peer.txt");
        fs::hard_link(stg_hl.path.join("hl.txt"), &peer).unwrap();
        lock_ow(&stg_hl, "hl.txt");
        let sd_hl = sd_of(&stg_hl, "hl.txt");
        let _r_hl = seed_r(&d5_hl, id_hl, "hl.txt", &new_stage_name(), false);
        let (d_acl, stg_acl, d5_acl) = env.sess3();
        let id_acl = mk_file(&stg_acl, "acl.txt", b"weak-dacl");
        test_apply_sddl(&stg_acl.path.join("acl.txt"), "D:P(A;;FA;;;WD)", false);
        let sd_acl = sd_of(&stg_acl, "acl.txt");
        let _r_acl = seed_r(&d5_acl, id_acl, "acl.txt", &new_stage_name(), false);
        let outside = tempfile::tempdir().unwrap();
        let (d_rp, stg_rp, d5_rp) = env.sess3();
        let jpath = stg_rp.path.join("junc.txt");
        create_test_junction(&jpath, outside.path());
        let jid = id_of(&jpath);
        let _r_rp = seed_r(&d5_rp, jid, "junc.txt", &new_stage_name(), false);
        assert_eq!(env.sweep().recovered, 1);
        assert_eq!(
            (ops_count(&d_hl), ops_count(&d_acl), ops_count(&d_rp)),
            (1, 1, 1)
        );
        chk_sd(&stg_hl, "hl.txt", id_hl, &sd_hl);
        chk_sd(&stg_acl, "acl.txt", id_acl, &sd_acl);
        assert_eq!(id_of(&jpath), jid);
        fs::remove_dir(&jpath).unwrap();
    }

    #[tokio::test]
    async fn copy_replace_step_restart_states_recover_cleanly() {
        let env = Env::new().await;
        // Pre-existing stage copy in D5 + live OW-locked file recovers cleanly.
        let (d1, stg1, d5_1) = env.sess3();
        let id1 = mk_file(&stg1, "cw.txt", b"cw-payload");
        lock_ow(&stg1, "cw.txt");
        let stage1 = new_stage_name();
        let cname = copy_stage_name(&stage1);
        let mut prior = create_private_stage_copy_in(&d5_1.fd, OsStr::new(&cname)).unwrap();
        prior.write_all(b"part").unwrap();
        drop(prior);
        let _r1 = seed_r(&d5_1, id1, "cw.txt", &stage1, false);
        assert_eq!(tally(env.sweep(), &d1), (0, 1, 1, 0, 0));
        verify_private_handle(&stg1.entry(OsStr::new("cw.txt")).unwrap(), false, true).unwrap();
        assert_eq!(read_f(&stg1, "cw.txt"), b"cw-payload");
        // OW-locked live file already moved to recorded stage with home absent.
        let (d2, stg2, d5_2) = env.sess3();
        let stage2 = new_stage_name();
        plant_move(&d2, &stage2, b"renamed-to-stage", true);
        let _r2 = seed_r(&d5_2, id_f(&d2, &stage2), "rs.txt", &stage2, true);
        assert_eq!(tally(env.sweep(), &d2), (0, 1, 1, 0, 0));
        assert!(!d2.path.join(&stage2).exists() && read_f(&stg2, "rs.txt") == b"renamed-to-stage");
        // Copy published with DisposeRecord written before RestoreRecord unlink.
        let (d3, stg3, d5_3) = env.sess3();
        let id3 = mk_file(&stg3, "pub.txt", b"pub-before");
        lock_ow(&stg3, "pub.txt");
        let _r3 = seed_r(&d5_3, id3, "pub.txt", &new_stage_name(), false);
        PAUSE_AFTER_HANDOFF_DISPOSE.with(|p| p.set(true));
        let _ = env.sweep();
        let live3 = id_f(&stg3, "pub.txt");
        assert!(ops_count(&d3) == 3 && live3 != id3);
        assert_eq!(tally(env.sweep(), &d3), (1, 0, 2, 0, 0));
        chk(&stg3, "pub.txt", live3, b"pub-before");
        // Copy published after RestoreRecord unlink: DisposeRecord and OW-locked stage remain.
        let (d4, stg4, d5_4) = env.sess3();
        let id4 = mk_file(&stg4, "pub2.txt", b"pub-after");
        let stage4 = new_stage_name();
        plant_move(&d4, &stage4, b"old-ow", true);
        let _d4 = sess_disp(&d5_4, id_f(&d4, &stage4), OpDir::Session, &stage4);
        assert_eq!(tally(env.sweep(), &d4), (1, 0, 1, 0, 0));
        assert!(!d4.path.join(&stage4).exists() && id_f(&stg4, "pub2.txt") == id4);
        // Stage already unlinked: DisposeRecord flushes target dir then unlinks.
        let (d5s, stg5, d5_5) = env.sess3();
        let id5 = mk_file(&stg5, "done.txt", b"done");
        let _d5 = sess_disp(&d5_5, (1, 777), OpDir::Staged, &new_stage_name());
        assert_flush_replay(&env, &d5s);
        assert_eq!(id_f(&stg5, "done.txt"), id5);
    }
}
