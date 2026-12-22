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
    is_stage_copy_name, nt_file_index, open_existing_private_child_dir,
    try_recover_empty_dacl_verified, unlink_child_verified, verify_ow_locked_security,
    verify_private_handle,
};

#[cfg(test)]
thread_local! {
    static CORRUPT_COPY_READBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAUSE_REPLACE_STAGE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAUSE_REPLACE_PUBLISH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

const OP_VERSION: u32 = 1;
const CLAIM_PREFIX: &str = ".claim-";
const MAX_OP_RECORD_BYTES: u64 = 4096;
const MAX_OP_RECORDS: usize = 4096;
const STAGED_LOCK: &str = ".staged.lock";
const OPERATIONS_DIR: &str = ".operations";
const RD: u32 = w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
const DEL_RD: u32 = w::DELETE | RD;
type Sid = w::StableFileId;
type Res<T> = Result<T, &'static str>;
type DirName = (OpDir, String);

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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceRecord {
    v: u32,
    op: String,
    orig_id: w::StableFileId,
    copy_id: w::StableFileId,
    copy_name: String,
    target_dir: OpDir,
    target_name: String,
    stage_dir: OpDir,
    stage_name: String,
}
#[derive(Deserialize)]
struct OpKindPeek {
    op: String,
}
enum ParsedRecord {
    Replace(ReplaceRecord),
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
        d: &Directory,
        id: Sid,
        is_dir: bool,
        src: Option<DirName>,
        (stage_dir, stage_name): DirName,
        (claim_dir, claim_name): DirName,
    ) -> io::Result<Self> {
        let (source_dir, source_name) = src.unzip();
        let rec = DisposeRecord {
            v: OP_VERSION,
            op: "dispose".into(),
            id,
            is_dir,
            source_dir,
            source_name,
            stage_dir,
            stage_name,
            claim_dir,
            claim_name,
        };
        Self::write_json(d, &rec)
    }
    pub(super) fn write_restore(
        d: &Directory,
        id: Sid,
        (home_dir, home_name): DirName,
        (src_dir, src_name): DirName,
        (stage_dir, stage_name): DirName,
        (dst_dir, dst_name): DirName,
    ) -> io::Result<Self> {
        let rec = RestoreRecord {
            v: OP_VERSION,
            op: "restore".into(),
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
        Self::write_json(d, &rec)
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
fn write_json_in_fd<T: Serialize>(ops_fd: &File, rec: &T) -> io::Result<(String, w::StableFileId)> {
    let bytes =
        serde_json::to_vec(rec).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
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
fn id_ok(id: Sid) -> bool {
    id.0 != 0 && id.1 != 0
}
fn in_sess(d: OpDir) -> bool {
    matches!(d, OpDir::Session | OpDir::Staged | OpDir::SessionOps)
}
fn is_live_dir(d: OpDir) -> bool {
    matches!(d, OpDir::Session | OpDir::Staged)
}
fn validate_dispose(r: &DisposeRecord, scope: OpDir) -> bool {
    let base = r.v == OP_VERSION
        && r.op == "dispose"
        && id_ok(r.id)
        && is_move_stage_name(OsStr::new(&r.stage_name))
        && is_claim_name(&r.claim_name);
    let root = r.stage_dir == OpDir::RootOps && r.claim_dir == OpDir::RootOps;
    let src =
        r.source_dir == Some(OpDir::Root) && r.source_name.as_deref().is_some_and(is_claim_name);
    let sess = !r.is_dir && r.source_dir.is_none() && r.source_name.is_none();
    base && match scope {
        OpDir::RootOps => root && src,
        OpDir::SessionOps => sess && r.claim_dir == OpDir::SessionOps && in_sess(r.stage_dir),
        OpDir::Root | OpDir::Session | OpDir::Staged => false,
    }
}
fn validate_restore(r: &RestoreRecord, scope: OpDir) -> bool {
    let leaf = |d, n| {
        if d == OpDir::SessionOps {
            is_claim_name(n)
        } else {
            is_valid_live_leaf(n)
        }
    };
    let head = scope == OpDir::SessionOps
        && r.v == OP_VERSION
        && r.op == "restore"
        && !r.is_dir
        && id_ok(r.id);
    let home = is_live_dir(r.home_dir) && is_valid_live_leaf(&r.home_name);
    let stg = in_sess(r.stage_dir) && is_move_stage_name(OsStr::new(&r.stage_name));
    let ends = in_sess(r.src_dir)
        && in_sess(r.dst_dir)
        && (r.src_dir == OpDir::SessionOps) != (r.dst_dir == OpDir::SessionOps);
    head && home && stg && ends && leaf(r.src_dir, &r.src_name) && leaf(r.dst_dir, &r.dst_name)
}
fn validate_replace(r: &ReplaceRecord, scope: OpDir) -> bool {
    let head = scope == OpDir::SessionOps && r.v == OP_VERSION && r.op == "replace";
    let ids = id_ok(r.orig_id) && id_ok(r.copy_id) && r.copy_id != r.orig_id;
    let tgt = is_stage_copy_name(OsStr::new(&r.copy_name))
        && is_live_dir(r.target_dir)
        && is_valid_live_leaf(&r.target_name);
    let stg = is_move_stage_name(OsStr::new(&r.stage_name))
        || (r.stage_dir == OpDir::SessionOps && is_claim_name(&r.stage_name));
    head && ids && tgt && in_sess(r.stage_dir) && stg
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
fn parse_rec<T: serde::de::DeserializeOwned>(buf: &[u8], f: impl FnOnce(&T) -> bool) -> Option<T> {
    serde_json::from_slice(buf).ok().filter(f)
}
fn open_existing(dir: &File, name: &OsStr, acc: u32, share: u32, kind: Ck) -> io::Result<File> {
    w::open_child_no_follow(dir, name, acc, share, Cd::OpenExisting, kind)
}
fn probe_child(dir: &File, name: &OsStr) -> io::Result<File> {
    let sp = (
        w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE,
        w::SHARE_ALL,
        Cd::OpenExisting,
        Ck::Any,
    );
    w::open_child_no_follow_raw(dir, name, sp)
}
fn sid_or_nt(vol: u64, dir: &File, name: &OsStr, nt_idx: i64) -> String {
    let id = probe_child(dir, name).and_then(|h| w::file_identity(&h)?.stable_id());
    id.map_or_else(|_| fmt_nt(vol, nt_idx), fmt_sid)
}
fn check_info(
    info: &w::FileIdentity,
    is_dir: bool,
    exp: Option<w::StableFileId>,
) -> Option<&'static str> {
    if info.is_reparse_point() {
        Some("reparse_point")
    } else if info.is_dir() != is_dir {
        Some("type_mismatch")
    } else if exp.is_some_and(|e| info.stable_id().ok() != Some(e)) {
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
fn fl_err(d: Option<&File>) -> bool {
    d.is_some_and(|fd| flush_dir_if_supported(fd).is_err())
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
fn copy_and_verify_ow(src: &File, sz: u64, ops: &File, copy_name: &OsStr) -> Res<File> {
    cleanup_stage_copy(ops, copy_name)?;
    let mut dst = create_private_stage_copy_in(ops, copy_name).map_err(|_| "recover_failed")?;
    let res = (|| -> Res<()> {
        let (copied, src_h) = stream_sha256(src, Some(&mut dst))?;
        if copied != sz {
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
        let info = w::file_identity(&dst).map_err(|_| "recover_failed")?;
        if check_info(&info, false, None).is_some() || info.size != copied {
            return Err("copy_mismatch");
        }
        let (read_len, dst_h) = stream_sha256(&dst, None)?;
        if !verify_copy_matches(sz, src_h, read_len, dst_h) {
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
    exp: Sid,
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
    if actual != exp {
        return Ok(LiveIdentity::Absent);
    }
    if info.links != 1 {
        return Err(("link_count", fmt_sid(exp)));
    }
    Ok(LiveIdentity::Matches(info.size))
}
type OpenTarget = (File, bool, u64);
enum Outcome {
    Absent,
    Handled,
    Kept(&'static str, String),
    KeptNoted,
}
fn is_absent(dir: &File, name: &OsStr) -> bool {
    matches!(probe_child(dir, name), Err(e) if e.kind() == io::ErrorKind::NotFound)
}
fn open_checked(dir: &File, name: &OsStr, (acc, sh): (u32, u32), exp: Sid, prv: bool) -> Res<File> {
    let h = open_existing(dir, name, acc, sh, Ck::File).map_err(|_| "probe_failed")?;
    let hi = w::file_identity(&h).map_err(|_| "identity_mismatch")?;
    if let Some(r) = check_info(&hi, false, Some(exp)) {
        return Err(r);
    }
    let ok = if prv {
        verify_private_handle(&h, false, true)
    } else {
        verify_ow_locked_security(&h, w::FILE_GENERIC_READ)
    };
    ok.map_err(|_| "dacl_mismatch")?;
    Ok(h)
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
    active_replace_ids: HashSet<Sid>,
    summary: &'a mut AttachmentSweepSummary,
}
impl SweepCtx<'_> {
    fn new<'a>(
        vol: u64,
        ops_fd: &'a File,
        summary: &'a mut AttachmentSweepSummary,
    ) -> SweepCtx<'a> {
        SweepCtx {
            vol,
            ops_fd,
            counted: HashSet::new(),
            active_replace_ids: HashSet::new(),
            summary,
        }
    }
    fn note_kept(&mut self, dir: OpDir, name: Option<&str>, reason: &'static str, sid: &str) {
        if name.is_none_or(|n| self.counted.insert((dir, n.to_ascii_lowercase()))) {
            self.summary.kept_leftovers += 1;
            log_kept(dir.label(), reason, sid);
        }
    }
    fn note_replace_kept(&mut self, rec: &ReplaceRecord, reason: &'static str, sid: &str) {
        self.active_replace_ids.insert(rec.orig_id);
        self.counted
            .insert((OpDir::SessionOps, rec.copy_name.to_ascii_lowercase()));
        self.note_kept(rec.stage_dir, Some(&rec.stage_name), reason, sid);
    }
    fn clear_record_counted(&mut self, rec_file: &File, count: bool) -> bool {
        if w::delete_handle(rec_file).is_err() {
            return false;
        }
        if count {
            self.summary.records_cleared += 1;
        }
        if let Err(err) = flush_dir_if_supported(self.ops_fd) {
            tracing::warn!(kind = ?err.kind(), "attachment intent record directory flush failed");
            return false;
        }
        true
    }
    fn clear_record(&mut self, rec_file: &File) -> bool {
        self.clear_record_counted(rec_file, true)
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
        eid: i64,
    ) -> Result<(File, ParsedRecord), (&'static str, String)> {
        let fb = || sid_or_nt(self.vol, self.ops_fd, name, eid);
        if !is_op_record_name(name) {
            return Err(("invalid_record", fb()));
        }
        let Ok(file) = open_existing(self.ops_fd, name, DEL_RD, w::SHARE_NO_DELETE, Ck::File)
        else {
            return Err(("invalid_record", fb()));
        };
        let Ok(info) = w::file_identity(&file) else {
            return Err(("invalid_record", fmt_nt(self.vol, eid)));
        };
        let sid = info
            .stable_id()
            .map_or_else(|_| fmt_nt(self.vol, eid), fmt_sid);
        let parse = || -> Res<ParsedRecord> {
            if let Some(reason) = check_info(&info, false, None) {
                return Err(reason);
            }
            if info.size > MAX_OP_RECORD_BYTES {
                return Err("invalid_record");
            }
            verify_private_handle(&file, false, true).map_err(|_| "dacl_mismatch")?;
            let mut buf = Vec::new();
            let lim = MAX_OP_RECORD_BYTES + 1;
            (&file)
                .take(lim)
                .read_to_end(&mut buf)
                .map_err(|_| "invalid_record")?;
            if buf.len() as u64 > MAX_OP_RECORD_BYTES {
                return Err("invalid_record");
            }
            let peek = serde_json::from_slice::<OpKindPeek>(&buf).map_err(|_| "invalid_record")?;
            match peek.op.as_str() {
                "replace" => {
                    parse_rec(&buf, |r| validate_replace(r, scope)).map(ParsedRecord::Replace)
                }
                "dispose" => {
                    parse_rec(&buf, |r| validate_dispose(r, scope)).map(ParsedRecord::Dispose)
                }
                "restore" => {
                    parse_rec(&buf, |r| validate_restore(r, scope)).map(ParsedRecord::Restore)
                }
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
        let z_sid = || sid_or_nt(self.vol, dir, name, 0);
        let h = match open() {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if let Ok(p) = probe_child(dir, name)
                    && let Ok(fi) = w::file_identity(&p)
                    && fi.is_reparse_point()
                {
                    let s = fi.stable_id().map_or_else(|_| fmt_nt(self.vol, 0), fmt_sid);
                    return Err(("reparse_point", s));
                }
                if try_recover_empty_dacl_verified(dir, name, is_dir, expected).is_err() {
                    return Err(("dacl_mismatch", z_sid()));
                }
                match open() {
                    Ok(h) => h,
                    Err(e2) if e2.kind() == io::ErrorKind::NotFound => return Ok(None),
                    Err(_) => return Err(("dacl_mismatch", z_sid())),
                }
            }
            Err(_) => return Err(("identity_mismatch", z_sid())),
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
    fn dispose_target(&self, dir: &File, name: &OsStr, is_dir: bool, expected: Sid) -> Outcome {
        let dir_b = if is_dir { w::FILE_LIST_DIRECTORY } else { 0 };
        let acc = dir_b | w::DELETE | w::FILE_READ_ATTRIBUTES | w::READ_CONTROL | w::SYNCHRONIZE;
        let (h, _, _) = match self.open_target(dir, name, is_dir, expected, acc) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err((r, s)) => return Outcome::Kept(r, s),
        };
        let run = || -> Res<()> {
            if is_dir && !matches!(w::dir_is_empty(&h), Ok(true)) {
                return Err("non_empty_dir");
            }
            w::delete_handle(&h).map_err(|_| "dispose_failed")?;
            drop(h);
            fl(dir)
        };
        let sid = fmt_sid(expected);
        run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled)
    }
    fn execute_replace(
        &mut self,
        rec: &ReplaceRecord,
        rec_file: &File,
        dirs: SessionDirs<'_>,
        count_clear: bool,
    ) -> Outcome {
        let sid = fmt_sid(rec.orig_id);
        let mut run = || -> Res<()> {
            let t_fd = dirs.get(rec.target_dir).ok_or("missing_target_dir")?;
            let s_fd = dirs.get(rec.stage_dir).ok_or("missing_stage_dir")?;
            let (t_n, s_n, c_n) = (
                OsStr::new(&rec.target_name),
                OsStr::new(&rec.stage_name),
                OsStr::new(&rec.copy_name),
            );
            let open_cp = || {
                let sp = (DEL_RD, w::SHARE_NO_DELETE);
                open_checked(self.ops_fd, c_n, sp, rec.copy_id, true).map_err(|r| {
                    if r == "probe_failed" {
                        "recover_failed"
                    } else {
                        r
                    }
                })
            };
            let (mut published, mut orig_h) = (false, None);
            match probe_child(t_fd, t_n) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return Err("probe_failed"),
                Ok(p) => {
                    let info = w::file_identity(&p).map_err(|_| "identity_mismatch")?;
                    if info.is_reparse_point() {
                        return Err("reparse_point");
                    }
                    if info.is_dir() {
                        return Err("restore_conflict");
                    }
                    let actual = info.stable_id().map_err(|_| "identity_mismatch")?;
                    drop(p);
                    if actual == rec.copy_id {
                        open_checked(t_fd, t_n, (RD, w::SHARE_ALL), rec.copy_id, true)?;
                        published = true;
                    } else if actual == rec.orig_id {
                        let sp = (DEL_RD, w::SHARE_NO_DELETE);
                        orig_h = Some(open_checked(t_fd, t_n, sp, rec.orig_id, false)?);
                    } else {
                        return Err("restore_conflict");
                    }
                }
            }
            if let Some(h) = orig_h {
                drop(open_cp()?);
                if !is_absent(s_fd, s_n) {
                    return Err("restore_conflict");
                }
                w::rename_handle_to(&h, s_fd, s_n, false).map_err(|_| "restore_conflict")?;
                drop(h);
                fl(s_fd)?;
                if rec.stage_dir != rec.target_dir {
                    fl(t_fd)?;
                }
                #[cfg(test)]
                if PAUSE_REPLACE_STAGE.with(|p| p.replace(false)) {
                    return Err("replace_paused");
                }
            }
            if !published {
                let copy_h = open_cp()?;
                w::rename_handle_to(&copy_h, t_fd, t_n, false).map_err(|_| "restore_conflict")?;
                drop(copy_h);
                #[cfg(test)]
                if PAUSE_REPLACE_PUBLISH.with(|p| p.replace(false)) {
                    return Err("replace_paused");
                }
            }
            fl(t_fd)?;
            fl(self.ops_fd)?;
            match self.dispose_target(s_fd, s_n, false, rec.orig_id) {
                Outcome::Handled => {}
                Outcome::Absent => fl(s_fd)?,
                Outcome::Kept(r, _) => return Err(r),
                Outcome::KeptNoted => return Err("dispose_failed"),
            }
            if !self.clear_record_counted(rec_file, count_clear) {
                return Err("flush_failed");
            }
            Ok(())
        };
        run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled)
    }
    fn start_replace(
        &mut self,
        (src_h, sz, orig_id): (File, u64, Sid),
        (target_dir, target_name): DirName,
        (stage_dir, stage_name): DirName,
        copy_name: String,
        dirs: SessionDirs<'_>,
    ) -> Outcome {
        let sid = fmt_sid(orig_id);
        let prep = || -> Res<(ReplaceRecord, String)> {
            let cf = copy_and_verify_ow(&src_h, sz, self.ops_fd, OsStr::new(&copy_name))?;
            drop(src_h);
            let copy_id = w::file_identity(&cf)
                .and_then(|i| i.stable_id())
                .map_err(|_| {
                    let _ = w::delete_handle(&cf);
                    "recover_failed"
                })?;
            drop(cf);
            fl(self.ops_fd)?;
            let rep = ReplaceRecord {
                v: OP_VERSION,
                op: "replace".into(),
                orig_id,
                copy_id,
                copy_name,
                target_dir,
                target_name,
                stage_dir,
                stage_name,
            };
            let (rn, _) = write_json_in_fd(self.ops_fd, &rep).map_err(|_| {
                let _ = cleanup_stage_copy(self.ops_fd, OsStr::new(&rep.copy_name));
                "recover_failed"
            })?;
            Ok((rep, rn))
        };
        let (rep, rname) = match prep() {
            Ok(v) => v,
            Err(r) => return Outcome::Kept(r, sid),
        };
        let acc = w::DELETE | w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE;
        let Ok(rf) = open_existing(
            self.ops_fd,
            OsStr::new(&rname),
            acc,
            w::SHARE_NO_DELETE,
            Ck::File,
        ) else {
            self.note_replace_kept(&rep, "recover_failed", &sid);
            return Outcome::KeptNoted;
        };
        match self.execute_replace(&rep, &rf, dirs, false) {
            Outcome::Kept(r, s) => {
                self.note_replace_kept(&rep, r, &s);
                Outcome::KeptNoted
            }
            other => other,
        }
    }
    fn recover_stranded(
        &mut self,
        (src_dir, src_fd, src_name): (OpDir, &File, &str),
        (home_dir, home_name): (Option<&File>, &OsStr),
        rec: &RestoreRecord,
        dirs: SessionDirs<'_>,
    ) -> Outcome {
        if is_absent(src_fd, OsStr::new(src_name)) {
            return Outcome::Absent;
        }
        let sid = fmt_sid(rec.id);
        let Some(home_fd) = home_dir else {
            return Outcome::Kept("missing_home_dir", sid);
        };
        if !is_absent(home_fd, home_name) {
            return Outcome::Kept("restore_conflict", sid);
        }
        let (h, is_priv, sz) =
            match self.open_target(src_fd, OsStr::new(src_name), false, rec.id, DEL_RD) {
                Ok(Some(v)) => v,
                Ok(None) => return Outcome::Absent,
                Err((r, s)) => return Outcome::Kept(r, s),
            };
        let copy_name = copy_stage_name(&rec.stage_name);
        if is_priv {
            let run = || -> Res<()> {
                w::rename_handle_to(&h, home_fd, home_name, false)
                    .map_err(|_| "restore_conflict")?;
                drop(h);
                fl(home_fd)?;
                fl(src_fd)?;
                cleanup_stage_copy(self.ops_fd, OsStr::new(&copy_name))
            };
            return run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled);
        }
        let tgt = (rec.home_dir, rec.home_name.clone());
        let stg = (src_dir, src_name.to_owned());
        self.start_replace((h, sz, rec.id), tgt, stg, copy_name, dirs)
    }
    fn recover_empty_live(&self, dir_fd: &File, name: &OsStr, exp: Sid) -> Outcome {
        if try_recover_empty_dacl_verified(dir_fd, name, false, exp).is_ok() {
            return fl(dir_fd)
                .map_or_else(|r| Outcome::Kept(r, fmt_sid(exp)), |()| Outcome::Handled);
        }
        Outcome::Kept("dacl_mismatch", fmt_nt(self.vol, 0))
    }
    fn check_live_h(&self, h: &File, exp: Sid, fb: &str) -> Result<Option<u64>, Outcome> {
        let Ok(info) = w::file_identity(h) else {
            return Err(Outcome::Kept("identity_mismatch", fb.to_owned()));
        };
        match check_live_identity(&info, exp, self.vol) {
            Ok(LiveIdentity::Absent) => Ok(None),
            Ok(LiveIdentity::Matches(sz)) => Ok(Some(sz)),
            Err((r, s)) => Err(Outcome::Kept(r, s)),
        }
    }
    fn probe_live_ow(
        &self,
        dir_fd: &File,
        name: &OsStr,
        exp: Sid,
    ) -> Result<Option<(File, u64)>, Outcome> {
        let (sid, z) = (fmt_sid(exp), fmt_nt(self.vol, 0));
        let open = |res: io::Result<File>, fb: &str| match res {
            Ok(h) => Ok(Some(h)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                Err(self.recover_empty_live(dir_fd, name, exp))
            }
            Err(_) => Err(Outcome::Kept("probe_failed", fb.to_owned())),
        };
        let Some(p) = open(probe_child(dir_fd, name), &z)? else {
            return Ok(None);
        };
        if self.check_live_h(&p, exp, &z)?.is_none() {
            return Ok(None);
        }
        let Some(h_chk) = open(
            open_existing(dir_fd, name, RD, w::SHARE_ALL, Ck::File),
            &sid,
        )?
        else {
            return Ok(None);
        };
        if self.check_live_h(&h_chk, exp, &sid)?.is_none() {
            return Ok(None);
        }
        if verify_private_handle(&h_chk, false, true).is_ok() {
            drop(h_chk);
            return fl(dir_fd).map(|()| None).map_err(|r| Outcome::Kept(r, sid));
        }
        if verify_ow_locked_security(&h_chk, w::FILE_GENERIC_READ).is_err() {
            return Err(Outcome::Kept("dacl_mismatch", sid));
        }
        drop(h_chk);
        let h = match open_existing(dir_fd, name, DEL_RD, w::SHARE_NO_DELETE, Ck::File) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(Outcome::Kept("probe_failed", sid)),
        };
        let Some(size) = self.check_live_h(&h, exp, &sid)? else {
            return Ok(None);
        };
        verify_ow_locked_security(&h, w::FILE_GENERIC_READ)
            .map_err(|_| Outcome::Kept("dacl_mismatch", sid))?;
        Ok(Some((h, size)))
    }
    fn unlock_live_ow(
        &mut self,
        (dir_op, dir, name): (OpDir, Option<&File>, &str),
        dirs: SessionDirs<'_>,
        rec: &RestoreRecord,
    ) -> Outcome {
        let Some(dir_fd) = dir else {
            return Outcome::Absent;
        };
        let (h, size) = match self.probe_live_ow(dir_fd, OsStr::new(name), rec.id) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err(out) => return out,
        };
        let sid = fmt_sid(rec.id);
        let Some(stage_fd) = dirs.get(rec.stage_dir) else {
            return Outcome::Kept("missing_stage_dir", sid);
        };
        if !is_absent(stage_fd, OsStr::new(&rec.stage_name)) {
            return Outcome::Kept("restore_conflict", sid);
        }
        let target = (dir_op, name.to_owned());
        let stage = (rec.stage_dir, rec.stage_name.clone());
        self.start_replace(
            (h, size, rec.id),
            target,
            stage,
            copy_stage_name(&rec.stage_name),
            dirs,
        )
    }
    fn scan_unrecorded(&mut self, dir: OpDir, dir_fd: &File) -> io::Result<()> {
        for_each_dir_child_id(dir_fd, |name, _, fid| {
            let known = name
                .to_str()
                .is_some_and(|s| self.counted.contains(&(dir, s.to_ascii_lowercase())));
            if is_leftover_name(name) && !known {
                self.summary.kept_leftovers += 1;
                let s = sid_or_nt(self.vol, dir_fd, name, fid);
                log_kept(dir.label(), "unrecorded_entry", &s);
            }
            Ok(ControlFlow::Continue(()))
        })
    }
    fn flush_and_clear(&mut self, scope: OpDir, id: Sid, rf: &File, extra: &[Option<&File>]) {
        if extra.iter().any(|&fd| fl_err(fd)) || fl(self.ops_fd).is_err() {
            self.note_kept(scope, None, "flush_failed", &fmt_sid(id));
            return;
        }
        let _ = self.clear_record(rf);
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
                Outcome::Handled => {
                    self.summary.disposed += 1;
                    let _ = self.clear_record(rec_file);
                    return;
                }
                Outcome::Kept(r, s) => {
                    self.note_kept(dir, Some(name), r, &s);
                    return;
                }
                Outcome::Absent | Outcome::KeptNoted => {}
            }
        }
        let stg = (rec.stage_dir != scope).then_some(stage_fd).flatten();
        self.flush_and_clear(scope, rec.id, rec_file, &[stg, source_fd]);
    }
    fn reconcile_replace(&mut self, rec: &ReplaceRecord, rec_file: &File, dirs: SessionDirs<'_>) {
        match self.execute_replace(rec, rec_file, dirs, true) {
            Outcome::Handled => self.summary.recovered += 1,
            Outcome::Kept(r, s) => self.note_replace_kept(rec, r, &s),
            Outcome::Absent | Outcome::KeptNoted => {}
        }
    }
    fn finish_restore_step(
        &mut self,
        out: Outcome,
        dir: OpDir,
        name: Option<&str>,
        rf: &File,
    ) -> bool {
        match out {
            Outcome::Handled => {
                self.summary.recovered += 1;
                let _ = self.clear_record(rf);
                true
            }
            Outcome::Kept(r, s) => {
                self.note_kept(dir, name, r, &s);
                true
            }
            Outcome::KeptNoted => true,
            Outcome::Absent => false,
        }
    }
    fn reconcile_restore(&mut self, rec: &RestoreRecord, rec_file: &File, dirs: SessionDirs<'_>) {
        if self.active_replace_ids.contains(&rec.id) {
            return;
        }
        let home = (dirs.get(rec.home_dir), OsStr::new(&rec.home_name));
        let claim = if rec.src_dir == OpDir::SessionOps {
            &rec.src_name
        } else {
            &rec.dst_name
        };
        for (dir, name) in [
            (rec.stage_dir, rec.stage_name.as_str()),
            (OpDir::SessionOps, claim.as_str()),
        ] {
            if let Some(fd) = dirs.get(dir) {
                let out = self.recover_stranded((dir, fd, name), home, rec, dirs);
                if self.finish_restore_step(out, dir, Some(name), rec_file) {
                    return;
                }
            }
        }
        let mut seen = Vec::new();
        let lives = [
            (rec.home_dir, rec.home_name.as_str()),
            (rec.src_dir, rec.src_name.as_str()),
            (rec.dst_dir, rec.dst_name.as_str()),
        ];
        for (dir, name) in lives {
            if dir == OpDir::SessionOps || seen.contains(&(dir, name)) {
                continue;
            }
            seen.push((dir, name));
            let out = self.unlock_live_ow((dir, dirs.get(dir), name), dirs, rec);
            if self.finish_restore_step(out, dir, None, rec_file) {
                return;
            }
        }
        let copy_name = copy_stage_name(&rec.stage_name);
        if let Err(r) = cleanup_stage_copy(self.ops_fd, OsStr::new(&copy_name)) {
            self.note_kept(OpDir::SessionOps, Some(&copy_name), r, &fmt_sid(rec.id));
            return;
        }
        let stg = (rec.stage_dir != OpDir::SessionOps)
            .then(|| dirs.get(rec.stage_dir))
            .flatten();
        self.flush_and_clear(OpDir::SessionOps, rec.id, rec_file, &[stg]);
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
    let mut ctx = SweepCtx::new(vol, &d2_fd, summary);
    if let Some(records) = ctx.collect_records(OpDir::RootOps)? {
        for (name, id) in records {
            match ctx.open_record(&name, OpDir::RootOps, id) {
                Ok((rf, ParsedRecord::Dispose(r))) => {
                    ctx.reconcile_dispose(OpDir::RootOps, &r, &rf, Some(&d2_fd), Some(d1_fd));
                }
                Ok((_, ParsedRecord::Replace(_) | ParsedRecord::Restore(_))) => {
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
    d1: &File,
    v1: u64,
    sn: &OsStr,
    eid: i64,
    sum: &mut AttachmentSweepSummary,
) -> io::Result<()> {
    let d3_fd = match open_existing_private_child_dir(d1, sn) {
        Ok(fd) => fd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            sum.refuse("session", "non_private_or_reparse", &fmt_nt(v1, eid));
            return Ok(());
        }
    };
    if nt_file_index(&d3_fd).ok() != Some(eid) {
        sum.refuse("session", "identity_mismatch", &fmt_nt(v1, eid));
        return Ok(());
    }
    let vol = w::file_identity(&d3_fd)?.stable_id()?.0;
    let d3 = Directory::from_open_handle(d3_fd);
    let _lock = match d3.try_lock_staged_exclusive_if_present() {
        Ok(g) => g,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
            sum.skipped_sessions += 1;
            return Ok(());
        }
        Err(_) => {
            sum.refuse("session", "staged_lock_invalid", &fmt_nt(vol, eid));
            return Ok(());
        }
    };
    let vid = (vol, eid);
    let Ok(d4) = sum.open_opt(&d3.fd, STAGED, "staged", vid, Some(&d3)) else {
        return Ok(());
    };
    let Ok(d5) = sum.open_opt(&d3.fd, OPERATIONS_DIR, "session_ops", vid, None) else {
        return Ok(());
    };
    let mut ctx = SweepCtx::new(vol, d5.as_ref().unwrap_or(&d3.fd), sum);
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
            ParsedRecord::Replace(_) => 0u8,
            ParsedRecord::Dispose(_) => 1u8,
            ParsedRecord::Restore(r) if r.stage_dir != OpDir::SessionOps => 2u8,
            ParsedRecord::Restore(_) => 3u8,
        });
        let dirs = SessionDirs {
            d3: &d3.fd,
            d4: d4.as_ref(),
            d5: d5_fd,
        };
        for (rf, rec) in parsed {
            match rec {
                ParsedRecord::Replace(r) => ctx.reconcile_replace(&r, &rf, dirs),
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
    root: &Path,
    guard: &VaultSweepGuard,
) -> io::Result<AttachmentSweepSummary> {
    let home_fd = w::open_dir_walk_no_follow(&std::path::absolute(home)?)?;
    let (rp, leaf) = w::open_parent_and_leaf_no_follow(&std::path::absolute(root)?)?;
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
    let mut sum = AttachmentSweepSummary::default();
    let root_counted = sweep_root_ops(&d1_fd, d1_vol, &mut sum)?;
    let mut sessions = Vec::new();
    for_each_dir_child_id(&d1_fd, |name, attrs, fid| {
        if name.eq_ignore_ascii_case(OPERATIONS_DIR) {
            return Ok(ControlFlow::Continue(()));
        }
        if is_leftover_name(name) {
            let k = name.to_str().map(|s| (OpDir::Root, s.to_ascii_lowercase()));
            if !k.is_some_and(|p| root_counted.contains(&p)) {
                sum.kept_leftovers += 1;
                log_kept(
                    "root",
                    "unrecorded_entry",
                    &sid_or_nt(d1_vol, &d1_fd, name, fid),
                );
            }
            return Ok(ControlFlow::Continue(()));
        }
        let is_sid = name
            .to_str()
            .is_some_and(|s| s.parse::<SessionId>().is_ok_and(|id| id.to_string() == s));
        if is_sid && (attrs & w::FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            sum.refuse("session", "reparse_point", &fmt_nt(d1_vol, fid));
        } else if is_sid && (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
            sessions.push((name.to_os_string(), fid));
        }
        Ok(ControlFlow::Continue(()))
    })?;
    for (sn, eid) in sessions {
        sweep_session_dir(&d1_fd, d1_vol, &sn, eid, &mut sum)?;
    }
    Ok(sum)
}
#[cfg(test)]
mod tests {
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
    use std::fs;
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
            let store = Attachments::new(&paths);
            Self { base, lock, store }
        }
        fn sweep(&self) -> AttachmentSweepSummary {
            self.store.sweep_startup_leftovers(&self.lock).unwrap()
        }
        fn root_ops(&self) -> (Directory, Directory) {
            let r = Directory::prepare_root(self.base.path()).unwrap();
            let o = r.child(".operations").unwrap();
            (r, o)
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
        let h = home.to_string_lossy();
        let leaf = home.file_name().and_then(OsStr::to_str);
        assert!(!logs.contains(h.as_ref()) && !logs.contains(":\\"));
        assert!(leaf.is_none_or(|l| !logs.contains(l)) && extras.iter().all(|t| !logs.contains(t)));
    }
    fn id_of(path: &Path) -> Sid {
        let (p, l) = w::open_parent_and_leaf_no_follow(path).unwrap();
        let h = probe_child(p.dir(), &l).unwrap();
        w::file_identity(&h).unwrap().stable_id().unwrap()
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
            lock_ow(parent, name);
        }
    }
    fn root_dispose(d2: &Directory, id: Sid, is_dir: bool, src: &str, stg: &str) -> OpRecordFile {
        let (r, ro) = (OpDir::Root, OpDir::RootOps);
        let (s, g, c) = (Some((r, src.into())), (ro, stg.into()), (ro, CL.into()));
        OpRecordFile::write_dispose(d2, id, is_dir, s, g, c).unwrap()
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
        (
            s.disposed,
            s.recovered,
            s.records_cleared,
            s.kept_leftovers,
            ops_count(d),
        )
    }
    fn lock_ow(d: &Directory, n: &str) {
        test_apply_sddl(&d.path.join(n), "D:P(A;;FR;;;OW)", false);
    }
    fn mk_file(d: &Directory, n: &str, body: &[u8]) -> Sid {
        let _ = create_file(d, n, body);
        id_of(&d.path.join(n))
    }
    fn read_f(d: &Directory, n: &str) -> Vec<u8> {
        fs::read(d.path.join(n)).unwrap()
    }
    fn id_f(d: &Directory, n: &str) -> Sid {
        id_of(&d.path.join(n))
    }
    fn ex(d: &Directory, n: &str) -> bool {
        d.path.join(n).exists()
    }
    fn chk(d: &Directory, n: &str, id: Sid, b: &[u8]) {
        assert_eq!((id_f(d, n), read_f(d, n)), (id, b.to_vec()));
    }
    fn chk_sd(d: &Directory, n: &str, id: Sid, sd: &str) {
        assert_eq!((id_f(d, n), sd_of(d, n)), (id, sd.to_owned()));
    }
    fn with_rst<T>(
        stg: &Directory,
        dir: &Directory,
        name: &str,
        tok: &EntryToken,
        f: impl FnOnce(&Claim) -> io::Result<T>,
    ) -> io::Result<T> {
        stg.with_claim_restore(OsStr::new(name), tok, dir, OpDir::Staged, OpDir::Session, f)
    }
    fn seed_r(d5: &Directory, id: Sid, leaf: &str, stg: &str, prom: bool) -> OpRecordFile {
        let (st, se, op) = (OpDir::Staged, OpDir::Session, OpDir::SessionOps);
        let h = (st, leaf.into());
        let (s, g, t) = if prom {
            ((op, CL.into()), (se, stg.into()), (se, leaf.into()))
        } else {
            ((st, leaf.into()), (op, stg.into()), (op, CL.into()))
        };
        OpRecordFile::write_restore(d5, id, h, s, g, t).unwrap()
    }
    fn sess_disp(d5: &Directory, id: Sid, stg: OpDir, sname: &str) -> OpRecordFile {
        let (g, c) = ((stg, sname.into()), (OpDir::SessionOps, CL.into()));
        OpRecordFile::write_dispose(d5, id, false, None, g, c).unwrap()
    }
    fn ow_sddl(env: &Env, n: &str, body: &[u8], sddl: &str) -> (Directory, Directory, Sid, String) {
        let (d, stg, d5) = env.sess3();
        let id = mk_file(&stg, n, body);
        test_apply_sddl(&stg.path.join(n), sddl, false);
        let sd = if sddl == "D:P" {
            String::new()
        } else {
            sd_of(&stg, n)
        };
        let _r = seed_r(&d5, id, n, &new_stage_name(), false);
        (d, stg, id, sd)
    }
    fn ow_live(env: &Env, n: &str, b: &[u8]) -> (Directory, Directory, Sid, String) {
        ow_sddl(env, n, b, "D:P(A;;FR;;;OW)")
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
        let (d1, d2) = env.root_ops();
        let (sid, d3) = env.session();
        let (d4, d5) = (d3.child(STAGED).unwrap(), d3.child(".operations").unwrap());
        let mut tracked = Vec::new();
        let specs: [(&Directory, char, &[u8], bool); 5] = [
            (&d1, '1', b"d1", true),
            (&d2, '3', b"d2", false),
            (&d3, '4', b"d3", true),
            (&d4, '5', b"d4", false),
            (&d5, '6', b"d5", true),
        ];
        for (dir, ch, body, ow) in specs {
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
            let mut f = create_private_file_new_in(&dir.fd, OsStr::new(name)).unwrap();
            f.write_all(body).unwrap();
            let p = dir.path.join(name);
            tracked.push((p.clone(), id_of(&p), Some(body)));
        }
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        let got = (s.disposed, s.recovered, s.records_cleared, s.kept_leftovers);
        assert_eq!(got, (0, 0, 0, 8));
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
        let (root, _) = env.root_ops();
        for pt in POINTS {
            let (_, dir) = env.session();
            let _ = create_file(&dir, "keep.txt", b"sib");
            run_crash(0, pt, || {
                copy_file(File::open(&src).unwrap(), &dir, "fresh.txt")
            });
            let disp = usize::from(matches!(pt, Cp::M0 | Cp::M1 | Cp::M2));
            assert_eq!(tally(env.sweep(), &dir), (disp, 0, 1, 0, 0));
            assert!(read_f(&dir, "keep.txt") == b"sib" && ex(&dir, "fresh.txt") == (disp == 0));
            let (_, d4) = env.session();
            let t4 = create_file(&d4, "s4.txt", b"s4");
            run_crash(0, pt, || {
                d4.with_claim_dispose(OsStr::new("s4.txt"), &t4, &d4, Claim::discard)
            });
            let in_ops = usize::from(matches!(pt, Cp::M2 | Cp::M3 | Cp::M4));
            assert_eq!(tally(env.sweep(), &d4), (in_ops, 0, 1, 0, 0));
            assert_eq!(ex(&d4, "s4.txt"), in_ops == 0);
            let (_, d5) = env.session();
            let t5 = create_file(&d5, "s5.txt", b"s5");
            run_crash(0, pt, || {
                d5.claim_in(OsStr::new("s5.txt"), &t5, root.clone(), |c| c.dispose(&t5))
            });
            assert_eq!(tally(env.sweep(), &root), (1, 0, 1, 0, 0));
        }
    }
    #[tokio::test]
    async fn dispose_record_directory_handles_empty_nonempty_and_rollback() {
        let env = Env::new().await;
        let (root, d2) = env.root_ops();
        for pt in [Cp::M1, Cp::M2] {
            let (_, se) = env.session();
            let ed = se.child(STAGED).unwrap();
            let etok = EntryToken::from_file(&ed.fd).unwrap();
            drop(ed);
            let disp = |c: &Claim| c.dispose(&etok);
            run_crash(0, pt, || {
                se.claim_in(OsStr::new(STAGED), &etok, root.clone(), disp)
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
    fn assert_priv(d: &Directory, n: &str, body: &[u8]) {
        verify_private_handle(&d.entry(OsStr::new(n)).unwrap(), false, true).unwrap();
        assert_eq!(read_f(d, n), body);
    }
    fn run_rb_fail(env: &Env, inner: bool) {
        let (d, stg, _) = env.sess3();
        let tok = create_file(&stg, "rb.txt", b"rb");
        if !inner {
            arm_move_rollback_failure();
        }
        let err = with_rst(&stg, &d, "rb.txt", &tok, |e| {
            if inner {
                arm_move_rollback_failure();
            }
            let r = e.move_to(&d, OsStr::new("rb.txt"));
            clear_move_rollback_failure();
            r
        })
        .unwrap_err();
        assert!(!is_simulated_crash(&err) && ops_count(&d) >= if inner { 2 } else { 1 });
        let s = env.sweep();
        assert_eq!((s.recovered, s.kept_leftovers, ops_count(&d)), (1, 0, 0));
        assert_eq!(read_f(&stg, "rb.txt"), b"rb");
    }
    #[tokio::test]
    async fn restore_record_crash_points_m0_through_m4_for_promote_and_undo() {
        let env = Env::new().await;
        for skip in [0usize, 1usize] {
            for pt in POINTS {
                let (dir, stg, _) = env.sess3();
                let body = format!("p-{skip}-{pt:?}");
                let tok = create_file(&stg, "up.txt", body.as_bytes());
                let mv = |e: &Claim| with_free_name("up.txt", |n| e.move_to(&dir, n.as_ref()));
                run_crash(skip, pt, || with_rst(&stg, &dir, "up.txt", &tok, mv));
                let s = env.sweep();
                assert_eq!((s.kept_leftovers, ops_count(&dir)), (0, 0));
                let pub_live = skip == 1 && matches!(pt, Cp::M3 | Cp::M4);
                let (live, abs) = if pub_live { (&dir, &stg) } else { (&stg, &dir) };
                let exp = usize::from(if pub_live {
                    pt == Cp::M3
                } else {
                    skip != 0 || pt != Cp::M0
                });
                assert_priv(live, "up.txt", body.as_bytes());
                assert!(!ex(abs, "up.txt") && s.recovered == exp);
            }
        }
        let (dc, sc, _) = env.sess3();
        let tc = create_file(&sc, "rb.txt", b"move-c");
        let abort = |_: &Claim| Err::<(), _>(io::Error::other("abort"));
        run_crash(1, Cp::M2, || with_rst(&sc, &dc, "rb.txt", &tc, abort));
        assert_eq!(tally(env.sweep(), &dc), (0, 1, 2, 0, 0));
        assert_eq!(read_f(&sc, "rb.txt"), b"move-c");
        for pt in [Cp::M2, Cp::M3] {
            let (du, su_d, _) = env.sess3();
            let expected = create_file(&du, "sent.txt", b"undo");
            arm_move_crash(1, pt);
            let step = Step::Restore {
                dir: du.clone(),
                now: "sent.txt".into(),
                staged: su_d.clone(),
                was: "orig.txt".into(),
                expected,
            };
            let _ = Undo(vec![step]).apply();
            clear_move_crash();
            let su = env.sweep();
            assert_eq!((su.recovered, su.kept_leftovers), (1, 0));
            let (d, n) = if pt == Cp::M2 {
                (&du, "sent.txt")
            } else {
                (&su_d, "orig.txt")
            };
            assert_eq!(read_f(d, n), b"undo");
        }
        // Non-simulated post-M1 rollback failures keep op records on disk for startup recovery.
        run_rb_fail(&env, false);
        run_rb_fail(&env, true);
    }
    #[tokio::test]
    async fn restore_record_conflict_keeps_both_files_counted_and_logged_without_paths() {
        let env = Env::new().await;
        let (dir, stg, _) = env.sess3();
        let tok = create_file(&stg, "c.txt", b"orig");
        let mv = |e: &Claim| e.move_to(&dir, OsStr::new("c.txt"));
        run_crash(1, Cp::M2, || with_rst(&stg, &dir, "c.txt", &tok, mv));
        let new_id = mk_file(&stg, "c.txt", b"new");
        let (de, stge, d5e) = env.sess3();
        plant_move(&d5e, CL, b"ep-orig", false);
        let id_ep = id_f(&d5e, CL);
        test_apply_sddl(&d5e.path.join(CL), "D:P", false);
        let new_ep = mk_file(&stge, "c.txt", b"ep-new");
        let _re = seed_r(&d5e, id_ep, "c.txt", &new_stage_name(), false);
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        assert_eq!(
            (s.recovered, s.disposed, s.kept_leftovers, ops_count(&de)),
            (0, 0, 2, 2)
        );
        assert!(text.contains("restore_conflict") && text.contains("stable_id="));
        assert_path_free(&text, env.base.path(), &["c.txt"]);
        chk(&stg, "c.txt", new_id, b"new");
        chk(&stge, "c.txt", new_ep, b"ep-new");
        let ep_err = File::open(d5e.path.join(CL)).unwrap_err().kind();
        assert_eq!(ep_err, io::ErrorKind::PermissionDenied);
        try_recover_empty_dacl_verified(&d5e.fd, OsStr::new(CL), false, id_ep).unwrap();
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
        let out = tempfile::tempdir().unwrap();
        let canary = out.path().join("canary.txt");
        fs::write(&canary, b"keep-canary").unwrap();
        let (_, d2) = env.root_ops();
        let (sa, sb) = (new_stage_name(), new_stage_name());
        plant_move(&d2, &sa, b"swapped", false);
        let ra = id_f(&d2, &sa);
        let _rfa = root_dispose(&d2, (ra.0, ra.1 ^ 1), false, CL, &sa);
        plant_move(&d2, &sb, b"linked", false);
        let peer = env.base.path().join("peer.txt");
        fs::hard_link(d2.path.join(&sb), &peer).unwrap();
        let _rfb = root_dispose(&d2, id_f(&d2, &sb), false, CL, &sb);
        let big = vec![b' '; 5120];
        let bads: [(char, &[u8]); 3] = [
            ('a', b"{bad"),
            ('b', br#"{"v":1,"op":"dispose","x":1}"#),
            ('c', &big),
        ];
        for (ch, body) in bads {
            let name = format!(".fleet-op-{}.json", ch.to_string().repeat(32));
            let mut f = create_private_op_record_in(&d2.fd, OsStr::new(&name)).unwrap();
            f.write_all(body).unwrap();
            f.sync_all().unwrap();
        }
        let (_, sj) = env.session();
        let tgt = new_stage_name();
        let d_op = ".fleet-op-dddddddddddddddddddddddddddddddd.json";
        let js = [
            sj.path.join(".operations"),
            d2.path.join(d_op),
            d2.path.join(&tgt),
        ];
        for j in &js {
            create_test_junction(j, out.path());
        }
        let _rfj = root_dispose(&d2, id_of(&js[2]), true, CL, &tgt);
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        let got = (
            s.disposed,
            s.records_cleared,
            s.refused_subtrees,
            s.kept_leftovers,
        );
        assert_eq!(got, (0, 0, 1, 7));
        let toks = [
            "identity_mismatch",
            "link_count",
            "invalid_record",
            "reparse_point",
        ];
        assert!(toks.iter().all(|t| text.contains(t)));
        assert_path_free(&text, env.base.path(), &[&sa, &sb, "canary.txt"]);
        assert_eq!(read_f(&d2, &sa), b"swapped");
        assert_eq!(read_f(&d2, &sb), b"linked");
        assert_eq!(fs::read(&peer).unwrap(), b"linked");
        assert_eq!(fs::read(&canary).unwrap(), b"keep-canary");
        for j in &js {
            fs::remove_dir(j).unwrap();
        }
    }
    #[tokio::test]
    async fn completed_records_staged_lock_and_mismatched_instance_lock() {
        let (env, other) = (Env::new().await, Env::new().await);
        let (_, d2) = env.root_ops();
        let (_, live) = env.session();
        let id = mk_file(&live, "alive.txt", b"alive");
        let _rf = root_dispose(&d2, id, false, CL, &new_stage_name());
        let pd = io::ErrorKind::PermissionDenied;
        let e1 = env.store.sweep_startup_leftovers(&other.lock).unwrap_err();
        assert_eq!(e1.kind(), pd);
        let g = env.lock.vault_sweep_guard();
        let (v, f) = g.home_id();
        let e2 = env
            .store
            .sweep_startup_leftovers_with_guard(&g.with_home_id((v, f ^ 1)))
            .unwrap_err();
        assert_eq!((e2.kind(), d2.count().unwrap()), (pd, 1));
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
        let p = |s| is_reserved_prefix(OsStr::new(s));
        assert!(
            p(".fleet-op-x.json") && p(".FLEET-OP-X.JSON") && !p(".claim-x") && !p(".operations")
        );
        let mut w: Vec<u16> = b".claim-".iter().map(|&b| u16::from(b)).collect();
        w.push(0xD800);
        assert!(is_reserved_user_name(&OsString::from_wide(&w)));
        let base = tempfile::tempdir().unwrap();
        let sess = Directory::session(base.path(), SessionId::new()).unwrap();
        let staged = sess.child(STAGED).unwrap();
        let (claim, mut f) = Claim::create(&sess).unwrap();
        f.write_all(b"body").unwrap();
        drop(f);
        let (inv, nf) = (io::ErrorKind::InvalidInput, io::ErrorKind::NotFound);
        let bads = ".fleet-op-x.json .FLEET-OP-X.JSON .claim-x .CLAIM-X .operations .OPERATIONS .staged.lock .fleet-stage-1 .fleet-move-1 con.txt";
        for bad in bads.split(' ') {
            assert!(display_name(bad).is_err());
            let k1 = sess.create(bad).unwrap_err().kind();
            let k2 = sess.entry(OsStr::new(bad)).unwrap_err().kind();
            let k3 = claim.move_to(&sess, OsStr::new(bad)).unwrap_err().kind();
            assert_eq!((k1, k2, k3), (inv, nf, inv));
        }
        claim.discard().unwrap();
        let tok = create_file(&staged, "ok.txt", b"ok");
        let mv = |c: &Claim| c.move_to(&sess, OsStr::new("ok.txt"));
        with_rst(&staged, &sess, "ok.txt", &tok, mv).unwrap();
        assert_eq!(read_f(&sess, "ok.txt"), b"ok");
        assert_eq!(ops_count(&sess), 0);
    }
    #[tokio::test]
    async fn copy_replace_recovery_states_and_flush_replays() {
        let env = Env::new().await;
        let (d2s, stg2, d5_2) = env.sess3();
        plant_move(&d5_2, CL, b"r2-body", false);
        let id2 = id_f(&d5_2, CL);
        let _r2 = seed_r(&d5_2, id2, "r2.txt", &new_stage_name(), false);
        assert_eq!(tally(env.sweep(), &d2s), (0, 1, 1, 0, 0));
        chk(&stg2, "r2.txt", id2, b"r2-body");
        let (d3s, stg3, d5_3) = env.sess3();
        let id3 = mk_file(&stg3, "r3.txt", b"r3-body");
        let _r3 = seed_r(&d5_3, id3, "r3.txt", &new_stage_name(), true);
        assert_flush_replay(&env, &d3s);
        assert_eq!(id_f(&stg3, "r3.txt"), id3);
        let (d4e, stg4e, id4e, _) = ow_sddl(&env, "empty.txt", b"r4-empty", "D:P");
        assert_eq!(tally(env.sweep(), &d4e), (0, 1, 1, 0, 0));
        chk(&stg4e, "empty.txt", id4e, b"r4-empty");
        let (d4m, stg4m, id4m, sd4m) = ow_live(&env, "bad.txt", b"original-data");
        CORRUPT_COPY_READBACK.with(|c| c.set(true));
        let s4m = env.sweep();
        CORRUPT_COPY_READBACK.with(|c| c.set(false));
        assert_eq!(tally(s4m, &d4m), (0, 0, 0, 1, 1));
        chk_sd(&stg4m, "bad.txt", id4m, &sd4m);
        assert_eq!(tally(env.sweep(), &d4m), (0, 1, 1, 0, 0));
        assert_eq!(read_f(&stg4m, "bad.txt"), b"original-data");
        let (ddf, _, d5_df) = env.sess3();
        let _rdf = sess_disp(&d5_df, (1, 99), OpDir::Session, &new_stage_name());
        assert_flush_replay(&env, &ddf);
        let (d_dc, _, _) = env.sess3();
        let (cl, mut cf) = Claim::create(&d_dc).unwrap();
        cf.write_all(b"dc").unwrap();
        drop(cf);
        arm_flush_dir_failure(0);
        assert!(cl.discard().is_err());
        clear_flush_dir_failure();
        assert_eq!(ops_count(&d_dc), 1);
        assert_eq!(tally(env.sweep(), &d_dc), (0, 0, 1, 0, 0));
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
        let z_res = check_live_identity(&z, (1, 2), 1);
        assert!(matches!(z_res, Err(("identity_mismatch", _))));
        let (d_sh, stg_sh, id_sh, sd_sh) = ow_live(&env, "busy.txt", b"share-lock");
        let n_b = OsStr::new("busy.txt");
        let hold = open_existing(&stg_sh.fd, n_b, w::FILE_GENERIC_READ, 0, Ck::File).unwrap();
        assert_eq!(tally(env.sweep(), &d_sh), (0, 0, 0, 1, 1));
        drop(hold);
        chk_sd(&stg_sh, "busy.txt", id_sh, &sd_sh);
        assert_eq!(read_f(&stg_sh, "busy.txt"), b"share-lock");
        let (d_hl, stg_hl, d5_hl) = env.sess3();
        let id_hl = mk_file(&stg_hl, "hl.txt", b"linked");
        fs::hard_link(
            stg_hl.path.join("hl.txt"),
            env.base.path().join("r5-peer.txt"),
        )
        .unwrap();
        lock_ow(&stg_hl, "hl.txt");
        let sd_hl = sd_of(&stg_hl, "hl.txt");
        let _r_hl = seed_r(&d5_hl, id_hl, "hl.txt", &new_stage_name(), false);
        let (d_acl, stg_acl, id_acl, sd_acl) = ow_sddl(&env, "acl.txt", b"weak", "D:P(A;;FA;;;WD)");
        let outside = tempfile::tempdir().unwrap();
        let (d_rp, stg_rp, d5_rp) = env.sess3();
        let jpath = stg_rp.path.join("junc.txt");
        create_test_junction(&jpath, outside.path());
        let jid = id_of(&jpath);
        let _r_rp = seed_r(&d5_rp, jid, "junc.txt", &new_stage_name(), false);
        let rec = env.sweep().recovered;
        assert_eq!(
            (rec, ops_count(&d_hl), ops_count(&d_acl), ops_count(&d_rp)),
            (1, 1, 1, 1)
        );
        chk_sd(&stg_hl, "hl.txt", id_hl, &sd_hl);
        chk_sd(&stg_acl, "acl.txt", id_acl, &sd_acl);
        assert_eq!(id_of(&jpath), jid);
        fs::remove_dir(&jpath).unwrap();
    }
    #[tokio::test]
    async fn copy_replace_step_restart_states_recover_cleanly() {
        let env = Env::new().await;
        let (d1, stg1, d5_1) = env.sess3();
        let id1 = mk_file(&stg1, "cw.txt", b"cw-payload");
        lock_ow(&stg1, "cw.txt");
        let stg_n1 = new_stage_name();
        let cp_n1 = copy_stage_name(&stg_n1);
        let mut prior = create_private_stage_copy_in(&d5_1.fd, OsStr::new(&cp_n1)).unwrap();
        prior.write_all(b"part").unwrap();
        drop(prior);
        let _r1 = seed_r(&d5_1, id1, "cw.txt", &stg_n1, false);
        assert_eq!(tally(env.sweep(), &d1), (0, 1, 1, 0, 0));
        assert_priv(&stg1, "cw.txt", b"cw-payload");
        let (d2, stg2, d5_2) = env.sess3();
        let stg_n2 = new_stage_name();
        plant_move(&d2, &stg_n2, b"renamed-to-stage", true);
        let _r2 = seed_r(&d5_2, id_f(&d2, &stg_n2), "rs.txt", &stg_n2, true);
        assert_eq!(tally(env.sweep(), &d2), (0, 1, 1, 0, 0));
        assert!(!ex(&d2, &stg_n2) && read_f(&stg2, "rs.txt") == b"renamed-to-stage");
        let (d3, stg3, id3, _) = ow_live(&env, "pub.txt", b"pub-before");
        PAUSE_REPLACE_PUBLISH.with(|p| p.set(true));
        let s3p = env.sweep();
        let live3 = id_f(&stg3, "pub.txt");
        assert!(s3p.kept_leftovers == 1 && ops_count(&d3) == 3 && live3 != id3);
        assert_eq!(tally(env.sweep(), &d3), (0, 1, 2, 0, 0));
        chk(&stg3, "pub.txt", live3, b"pub-before");
        let (dm3, stgm3, d5_m3) = env.sess3();
        let idm3 = mk_file(&dm3, "m3.txt", b"m3-live");
        lock_ow(&dm3, "m3.txt");
        let sm3 = new_stage_name();
        let _rm3 = seed_r(&d5_m3, idm3, "m3.txt", &sm3, true);
        PAUSE_REPLACE_STAGE.with(|p| p.set(true));
        let r_m3 = env.sweep();
        assert!(r_m3.kept_leftovers == 1 && ops_count(&dm3) == 3 && ex(&dm3, &sm3));
        assert!(!ex(&dm3, "m3.txt") && !ex(&stgm3, "m3.txt"));
        assert_eq!(tally(env.sweep(), &dm3), (0, 1, 2, 0, 0));
        assert!(!ex(&dm3, &sm3) && !ex(&stgm3, "m3.txt"));
        assert_priv(&dm3, "m3.txt", b"m3-live");
        let (d4, stg4, d5_4) = env.sess3();
        let id4 = mk_file(&stg4, "pub2.txt", b"pub-after");
        let stg_n4 = new_stage_name();
        plant_move(&d4, &stg_n4, b"old-ow", true);
        let _d4 = sess_disp(&d5_4, id_f(&d4, &stg_n4), OpDir::Session, &stg_n4);
        assert_eq!(tally(env.sweep(), &d4), (1, 0, 1, 0, 0));
        assert!(!ex(&d4, &stg_n4) && id_f(&stg4, "pub2.txt") == id4);
        let (d5s, stg5, d5_5) = env.sess3();
        let id5 = mk_file(&stg5, "done.txt", b"done");
        let _d5 = sess_disp(&d5_5, (1, 777), OpDir::Staged, &new_stage_name());
        assert_flush_replay(&env, &d5s);
        assert_eq!(id_f(&stg5, "done.txt"), id5);
    }
}
