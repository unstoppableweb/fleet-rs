//! Windows attachment move intent records and startup leftover sweep.

use std::collections::{BinaryHeap, HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::Mutex;

use fleet_core::SessionId;
use fleet_core::win_fs::{self as w, ChildDisposition as Cd, ChildKind as Ck};
use serde::{Deserialize, Serialize};

use super::STAGED;
use super::directory::Directory;
use crate::server::VaultSweepGuard;
use crate::win_fs::{
    create_private_op_record_in, for_each_dir_child_id, is_move_stage_name, is_op_record_name,
    is_reserved_prefix, nt_file_index, open_existing_private_child_dir, require_dir_flush,
    try_recover_empty_dacl_verified, unlink_child_verified, verify_ow_locked_security,
    verify_private_handle,
};

static OP_RECORD_CREATE_LOCK: Mutex<()> = Mutex::new(());

#[cfg(test)]
type AfterCountHook = std::sync::Arc<dyn Fn() + Send + Sync>;

#[cfg(test)]
thread_local! {
    static OP_RECORD_LIMIT_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    static SWEEP_BATCH_LIMIT_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    static OP_RECORD_AFTER_COUNT_HOOK: std::cell::RefCell<Option<AfterCountHook>> =
        const { std::cell::RefCell::new(None) };
    static SESSION_MATCH_SCAN_COUNT: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

const OP_VERSION: u32 = 1;
const CLAIM_PREFIX: &str = ".claim-";
const MAX_OP_RECORD_BYTES: u64 = 4096;
const MAX_PENDING_OP_RECORDS: usize = 256;
const MAX_SWEEP_BATCH_RECORDS: usize = 512;
const STAGED_LOCK: &str = ".staged.lock";
const OPERATIONS_DIR: &str = ".operations";
const RD: u32 = w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
const DEL_RD: u32 = w::DELETE | RD;
type Sid = w::StableFileId;
type Res<T> = Result<T, &'static str>;
type DirName = (OpDir, String);

fn pending_record_limit() -> usize {
    #[cfg(test)]
    if let Some(lim) = OP_RECORD_LIMIT_OVERRIDE.with(std::cell::Cell::get) {
        return lim;
    }
    MAX_PENDING_OP_RECORDS
}

fn sweep_batch_limit() -> usize {
    #[cfg(test)]
    if let Some(lim) = SWEEP_BATCH_LIMIT_OVERRIDE.with(std::cell::Cell::get) {
        return lim;
    }
    MAX_SWEEP_BATCH_RECORDS
}

/// Counts of entries handled or retained by the Windows attachment startup sweep.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentSweepSummary {
    /// Recorded disposable entries removed during the sweep.
    pub disposed: usize,
    /// Recorded sole-copy entries recovered or unlocked in place.
    pub recovered: usize,
    /// Intent records removed and durably flushed after confirming no stranded target remained.
    pub records_cleared: usize,
    /// Intent records unlinked whose directory metadata flush did not confirm.
    pub unconfirmed_record_unlinks: usize,
    /// Intent records retained on disk after their target was already unlinked or handled.
    pub retained_records: usize,
    /// Unrecorded, unverifiable, locked, or conflicted leftovers kept on disk.
    pub kept_leftovers: usize,
    /// Session directories skipped because `.staged.lock` was busy.
    pub skipped_sessions: usize,
    /// Subtrees refused due to reparse points, privacy checks, or I/O errors.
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
#[derive(Clone, Copy)]
pub(super) enum CapMode {
    Start(usize),
    FollowUp,
}
pub(super) struct OpRecordFile {
    ops_dir: Directory,
    name: String,
    id: w::StableFileId,
}
impl OpRecordFile {
    fn write_json(ops_dir: &Directory, rec: &impl Serialize, cap: CapMode) -> io::Result<Self> {
        let (name, id) = write_json_in_fd(&ops_dir.fd, rec, cap)?;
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
        Self::write_json(d, &rec, CapMode::Start(1))
    }
    pub(super) fn write_restore(
        d: &Directory,
        id: Sid,
        (home_dir, home_name): DirName,
        (src_dir, src_name): DirName,
        (stage_dir, stage_name): DirName,
        (dst_dir, dst_name): DirName,
        cap: CapMode,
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
        Self::write_json(d, &rec, cap)
    }
    pub(super) fn remove(self) -> io::Result<()> {
        unlink_child_verified(&self.ops_dir.fd, OsStr::new(&self.name), false, self.id)?;
        require_dir_flush(&self.ops_dir.fd)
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
    rec: &T,
    cap: CapMode,
) -> io::Result<(String, Sid)> {
    let bytes =
        serde_json::to_vec(rec).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if bytes.len() as u64 > MAX_OP_RECORD_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "record too large",
        ));
    }
    let lim = pending_record_limit();
    let (name, mut file) = {
        let _guard = OP_RECORD_CREATE_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let need = if let CapMode::Start(n) = cap { n } else { 0 };
        let mut pending = 0usize;
        if need > 0 {
            for_each_dir_child_id(ops_fd, |name, _, _| {
                if has_prefix_ci(name, b".fleet-op-") {
                    pending += 1;
                    if pending.saturating_add(need) > lim {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                Ok(ControlFlow::Continue(()))
            })?;
        }
        if need > 0 && pending.saturating_add(need) > lim {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "too many pending attachment intent records",
            ));
        }
        #[cfg(test)]
        if need > 0
            && let Some(hook) = OP_RECORD_AFTER_COUNT_HOOK.with(|h| h.borrow().clone())
        {
            hook();
        }
        let name = format!(".fleet-op-{:032x}.json", rand::random::<u128>());
        let file = create_private_op_record_in(ops_fd, OsStr::new(&name))?;
        (name, file)
    };
    let res = file
        .write_all(&bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| w::file_identity(&file)?.stable_id())
        .and_then(|id| require_dir_flush(ops_fd).map(|()| id));
    match res {
        Ok(id) => Ok((name, id)),
        Err(err) => {
            if let Err(del) = w::delete_handle(&file) {
                tracing::warn!(kind = ?del.kind(), "attachment intent record cleanup unlink failed");
            }
            Err(err)
        }
    }
}
pub(super) fn new_stage_name() -> String {
    format!(".fleet-move-{:032x}", rand::random::<u128>())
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
    let sess_stage = matches!(r.stage_dir, OpDir::Session | OpDir::SessionOps);
    base && match scope {
        OpDir::RootOps => root && src,
        OpDir::SessionOps => sess && r.claim_dir == OpDir::SessionOps && sess_stage,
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
fn lookup_child_fid(dir: &File, name: &OsStr) -> i64 {
    let mut found = 0i64;
    if let Err(err) = for_each_dir_child_id(dir, |n, _, fid| {
        if n.eq_ignore_ascii_case(name) {
            found = fid;
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(()))
    }) {
        tracing::warn!(kind = ?err.kind(), "attachment fallback file index lookup failed");
    }
    found
}
fn sid_or_nt(vol: u64, dir: &File, name: &OsStr, nt_idx: i64) -> String {
    let id = probe_child(dir, name).and_then(|h| w::file_identity(&h)?.stable_id());
    id.map_or_else(
        |_| {
            let fid = if nt_idx != 0 {
                nt_idx
            } else {
                lookup_child_fid(dir, name)
            };
            fmt_nt(vol, fid)
        },
        fmt_sid,
    )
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
    require_dir_flush(d).map_err(|_| "flush_failed")
}
fn fl_err(d: Option<&File>) -> bool {
    d.is_some_and(|fd| require_dir_flush(fd).is_err())
}
fn check_live_identity(
    info: &w::FileIdentity,
    exp: Sid,
    vol: u64,
) -> Result<bool, (&'static str, String)> {
    if info.is_reparse_point() {
        let sid = info.stable_id().map_or_else(|_| fmt_nt(vol, 0), fmt_sid);
        return Err(("reparse_point", sid));
    }
    if info.is_dir() {
        return Ok(false);
    }
    let Ok(actual) = info.stable_id() else {
        return Err(("identity_mismatch", fmt_nt(vol, 0)));
    };
    if actual != exp {
        return Ok(false);
    }
    if info.links != 1 {
        return Err(("link_count", fmt_sid(exp)));
    }
    Ok(true)
}
type OpenTarget = (File, bool);
enum Outcome {
    Absent,
    Handled,
    TargetUnlinkedFlushFailed(String),
    Kept(&'static str, String),
}
fn is_absent(dir: &File, name: &OsStr) -> bool {
    matches!(probe_child(dir, name), Err(e) if e.kind() == io::ErrorKind::NotFound)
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
    fn new<'a>(
        vol: u64,
        ops_fd: &'a File,
        summary: &'a mut AttachmentSweepSummary,
    ) -> SweepCtx<'a> {
        SweepCtx {
            vol,
            ops_fd,
            counted: HashSet::new(),
            summary,
        }
    }
    fn note_kept(&mut self, dir: OpDir, name: Option<&str>, reason: &'static str, sid: &str) {
        if name.is_none_or(|n| self.counted.insert((dir, n.to_ascii_lowercase()))) {
            self.summary.kept_leftovers += 1;
            log_kept(dir.label(), reason, sid);
        }
    }
    fn clear_record(&mut self, rec_file: File) -> bool {
        if w::delete_handle(&rec_file).is_err() {
            self.summary.retained_records += 1;
            tracing::warn!("attachment intent record unlink failed");
            return false;
        }
        drop(rec_file);
        if let Err(err) = require_dir_flush(self.ops_fd) {
            self.summary.unconfirmed_record_unlinks += 1;
            tracing::warn!(
                kind = ?err.kind(),
                "attachment intent record unlink directory flush did not confirm"
            );
            return false;
        }
        self.summary.records_cleared += 1;
        true
    }
    fn collect_record_batch(
        &self,
        after: Option<&OsStr>,
    ) -> io::Result<(Vec<(OsString, i64)>, bool)> {
        let lim = sweep_batch_limit().max(1);
        let (mut heap, mut has_more) = (BinaryHeap::<(OsString, i64)>::with_capacity(lim), false);
        for_each_dir_child_id(self.ops_fd, |name, _, fid| {
            if !has_prefix_ci(name, b".fleet-op-") || after.is_some_and(|c| name <= c) {
                return Ok(ControlFlow::Continue(()));
            }
            if heap.len() < lim {
                heap.push((name.to_os_string(), fid));
            } else {
                has_more = true;
                if heap.peek().is_some_and(|(top, _)| name < top.as_os_str()) {
                    let _ = heap.pop();
                    heap.push((name.to_os_string(), fid));
                }
            }
            Ok(ControlFlow::Continue(()))
        })?;
        Ok((heap.into_sorted_vec(), has_more))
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
        ow_sec: impl FnOnce(&File) -> io::Result<()>,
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
                if is_dir || try_recover_empty_dacl_verified(dir, name, false, expected).is_err() {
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
        let nt_fb = || fmt_nt(self.vol, nt_file_index(&h).unwrap_or(0));
        let Ok(info) = w::file_identity(&h) else {
            return Err(("identity_mismatch", nt_fb()));
        };
        let sid = info.stable_id().map_or_else(|_| nt_fb(), fmt_sid);
        if let Some(reason) = check_info(&info, is_dir, Some(expected)) {
            return Err((reason, sid));
        }
        let is_priv = match verify_private_handle(&h, is_dir, true) {
            Ok(()) => true,
            Err(e) if !crate::win_fs::is_policy_mismatch(&e) => {
                return Err(("probe_failed", sid));
            }
            Err(_) => match ow_sec(&h) {
                Ok(()) => false,
                Err(e) if crate::win_fs::is_policy_mismatch(&e) => {
                    return Err(("dacl_mismatch", sid));
                }
                Err(_) => return Err(("probe_failed", sid)),
            },
        };
        Ok(Some((h, is_priv)))
    }
    fn dispose_target(&self, dir: &File, name: &OsStr, is_dir: bool, expected: Sid) -> Outcome {
        let ow = |h: &File| verify_ow_locked_security(h, w::FILE_GENERIC_READ);
        self.dispose_target_with((dir, name), (is_dir, expected), ow)
    }
    fn dispose_target_with(
        &self,
        (dir, name): (&File, &OsStr),
        (is_dir, expected): (bool, Sid),
        ow_sec: impl FnOnce(&File) -> io::Result<()>,
    ) -> Outcome {
        let dir_b = if is_dir { w::FILE_LIST_DIRECTORY } else { 0 };
        let acc = dir_b | w::DELETE | w::FILE_READ_ATTRIBUTES | w::READ_CONTROL | w::SYNCHRONIZE;
        let (h, _) = match self.open_target(dir, name, is_dir, expected, acc, ow_sec) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err((r, s)) => return Outcome::Kept(r, s),
        };
        let sid = fmt_sid(expected);
        if is_dir && !matches!(w::dir_is_empty(&h), Ok(true)) {
            return Outcome::Kept("non_empty_dir", sid);
        }
        if w::delete_handle(&h).is_err() {
            return Outcome::Kept("dispose_failed", sid);
        }
        drop(h);
        if fl(dir).is_err() {
            return Outcome::TargetUnlinkedFlushFailed(sid);
        }
        Outcome::Handled
    }
    fn recover_stranded(
        &self,
        (src_fd, src_name): (&File, &str),
        (home_dir, home_name): (Option<&File>, &OsStr),
        rec: &RestoreRecord,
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
        let ow = |h: &File| verify_ow_locked_security(h, w::FILE_GENERIC_READ);
        let (h, is_priv) =
            match self.open_target(src_fd, OsStr::new(src_name), false, rec.id, DEL_RD, ow) {
                Ok(Some(v)) => v,
                Ok(None) => return Outcome::Absent,
                Err((r, s)) => return Outcome::Kept(r, s),
            };
        if !is_priv {
            return Outcome::Kept("ow_locked", sid);
        }
        let run = || -> Res<()> {
            w::rename_handle_to(&h, home_fd, home_name, false).map_err(|_| "restore_conflict")?;
            drop(h);
            fl(home_fd)?;
            fl(src_fd)
        };
        run().map_or_else(|r| Outcome::Kept(r, sid), |()| Outcome::Handled)
    }
    fn recover_empty_live(&self, dir_fd: &File, name: &OsStr, exp: Sid) -> Outcome {
        if try_recover_empty_dacl_verified(dir_fd, name, false, exp).is_ok() {
            return fl(dir_fd)
                .map_or_else(|r| Outcome::Kept(r, fmt_sid(exp)), |()| Outcome::Handled);
        }
        Outcome::Kept("dacl_mismatch", sid_or_nt(self.vol, dir_fd, name, 0))
    }
    fn check_live_h(&self, h: &File, exp: Sid, fb: &str) -> Result<bool, Outcome> {
        let Ok(info) = w::file_identity(h) else {
            return Err(Outcome::Kept("identity_mismatch", fb.to_owned()));
        };
        check_live_identity(&info, exp, self.vol).map_err(|(r, s)| Outcome::Kept(r, s))
    }
    fn check_live_entry(&self, dir: Option<&File>, name: &OsStr, exp: Sid) -> Outcome {
        let Some(dir_fd) = dir else {
            return Outcome::Absent;
        };
        let sid = fmt_sid(exp);
        let z = || sid_or_nt(self.vol, dir_fd, name, 0);
        let open = |res: io::Result<File>, fb: &dyn Fn() -> String| match res {
            Ok(h) => Ok(Some(h)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                Err(self.recover_empty_live(dir_fd, name, exp))
            }
            Err(_) => Err(Outcome::Kept("probe_failed", fb())),
        };
        let run = || -> Result<(), Outcome> {
            let Some(p) = open(probe_child(dir_fd, name), &z)? else {
                return Ok(());
            };
            if !self.check_live_h(&p, exp, &z())? {
                return Ok(());
            }
            drop(p);
            let sid_fb = || sid.clone();
            let Some(h_chk) = open(
                open_existing(dir_fd, name, RD, w::SHARE_ALL, Ck::File),
                &sid_fb,
            )?
            else {
                return Ok(());
            };
            if !self.check_live_h(&h_chk, exp, &sid)? {
                return Ok(());
            }
            if verify_private_handle(&h_chk, false, true).is_ok() {
                drop(h_chk);
                return fl(dir_fd).map_err(|r| Outcome::Kept(r, sid));
            }
            let reason = if verify_ow_locked_security(&h_chk, w::FILE_GENERIC_READ).is_ok() {
                "ow_locked"
            } else {
                "dacl_mismatch"
            };
            Err(Outcome::Kept(reason, sid))
        };
        match run() {
            Ok(()) => Outcome::Absent,
            Err(out) => out,
        }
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
    fn flush_and_clear(&mut self, scope: OpDir, id: Sid, rf: File, extra: &[Option<&File>]) {
        if extra.iter().any(|&fd| fl_err(fd)) || fl(self.ops_fd).is_err() {
            self.note_kept(scope, None, "flush_failed", &fmt_sid(id));
            return;
        }
        let _ = self.clear_record(rf);
    }
    fn probe_root_source(
        &self,
        sfd: &File,
        name: &OsStr,
        rec: &DisposeRecord,
        hint_fid: i64,
    ) -> RootSourceState {
        use RootSourceState as R;
        let fb = || sid_or_nt(self.vol, sfd, name, hint_fid);
        let p = match probe_child(sfd, name) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return R::Absent,
            Err(_) => return R::KeepRecord("probe_failed", fb()),
        };
        let Ok(info) = w::file_identity(&p) else {
            return R::KeepRecord("identity_mismatch", fb());
        };
        let sid = info.stable_id().map_or_else(|_| fb(), fmt_sid);
        if info.is_reparse_point() {
            return R::KeepRecord("reparse_point", sid);
        }
        let Ok(actual) = info.stable_id() else {
            return R::KeepRecord("identity_mismatch", fb());
        };
        if actual != rec.id {
            return R::Absent;
        }
        if let Some(reason) = check_info(&info, rec.is_dir, Some(rec.id)) {
            return R::KeepRecord(reason, sid);
        }
        drop(p);
        let dir_acc = w::FILE_LIST_DIRECTORY | w::READ_CONTROL | w::SYNCHRONIZE;
        let (acc, kind) = if rec.is_dir {
            (dir_acc, Ck::Directory)
        } else {
            (RD, Ck::File)
        };
        let h = match open_existing(sfd, name, acc, w::SHARE_ALL, kind) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return R::Absent,
            Err(_) => return R::KeepRecord("probe_failed", sid),
        };
        let Ok(hi) = w::file_identity(&h) else {
            return R::KeepRecord("identity_mismatch", sid);
        };
        if hi.is_reparse_point() {
            return R::KeepRecord("reparse_point", sid);
        }
        match hi.stable_id() {
            Err(_) => return R::KeepRecord("identity_mismatch", sid),
            Ok(a) if a != rec.id => return R::Absent,
            Ok(_) => {}
        }
        if verify_private_handle(&h, rec.is_dir, true).is_ok() {
            R::RetainedM0(sid)
        } else if verify_ow_locked_security(&h, w::FILE_GENERIC_READ).is_ok() {
            R::KeepRecord("ow_locked", sid)
        } else {
            R::KeepRecord("dacl_mismatch", sid)
        }
    }
    fn note_retained_after_unlink(&mut self, scope: OpDir, sid: &str) {
        self.summary.retained_records += 1;
        tracing::warn!(
            dir_scope = scope.label(),
            reason = "flush_failed",
            stable_id = sid,
            "attachment intent record retained after target unlink"
        );
    }
    fn note_locked_session_matches(
        &mut self,
        id: Sid,
        dirs: SessionDirs<'_>,
        cands: &[(OpDir, OsString, i64)],
    ) -> bool {
        for (op_dir, name, fid) in cands {
            let Some(fd) = dirs.get(*op_dir) else {
                continue;
            };
            let sid = sid_or_nt(self.vol, fd, name, *fid);
            let mut fail = |e: io::Error| {
                tracing::warn!(dir_scope = op_dir.label(), kind = ?e.kind(), stable_id = %sid, "attachment session match probe failed");
                self.note_kept(*op_dir, name.to_str(), "probe_failed", &sid);
                false
            };
            let h = match open_existing(fd, name, RD, w::SHARE_ALL, Ck::File) {
                Ok(h) => h,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return fail(e),
            };
            match w::file_identity(&h).and_then(|i| i.stable_id()) {
                Ok(actual) if actual != id => continue,
                Ok(_) => {}
                Err(e) => return fail(e),
            }
            match verify_private_handle(&h, false, true) {
                Ok(()) => return true,
                Err(e) if !crate::win_fs::is_policy_mismatch(&e) => return fail(e),
                Err(_) => {}
            }
            let reason = match verify_ow_locked_security(&h, w::FILE_GENERIC_READ) {
                Ok(()) => "ow_locked",
                Err(e) if crate::win_fs::is_policy_mismatch(&e) => "dacl_mismatch",
                Err(e) => return fail(e),
            };
            self.note_kept(*op_dir, name.to_str(), reason, &fmt_sid(id));
            return true;
        }
        true
    }
    fn dispose_try_targets(
        &mut self,
        scope: OpDir,
        rec: &DisposeRecord,
        rec_file: File,
        stage_fd: Option<&File>,
        source_fd: Option<&File>,
    ) -> Option<File> {
        let targets = [
            (rec.stage_dir, stage_fd, rec.stage_name.as_str()),
            (rec.claim_dir, Some(self.ops_fd), rec.claim_name.as_str()),
        ];
        for (dir, fd_opt, name) in targets {
            let Some(fd) = fd_opt else {
                continue;
            };
            match self.dispose_target(fd, OsStr::new(name), rec.is_dir, rec.id) {
                Outcome::Handled => {
                    self.summary.disposed += 1;
                    if fl_err(source_fd) {
                        self.note_retained_after_unlink(scope, &fmt_sid(rec.id));
                        return None;
                    }
                    let _ = self.clear_record(rec_file);
                    return None;
                }
                Outcome::TargetUnlinkedFlushFailed(s) => {
                    self.summary.disposed += 1;
                    self.note_retained_after_unlink(scope, &s);
                    return None;
                }
                Outcome::Kept(r, s) => {
                    self.note_kept(dir, Some(name), r, &s);
                    return None;
                }
                Outcome::Absent => {}
            }
        }
        Some(rec_file)
    }
    fn reconcile_root_dispose(
        &mut self,
        rec: &DisposeRecord,
        rec_file: File,
        d2_fd: &File,
        d1_fd: &File,
        root_ids: &HashMap<String, i64>,
    ) {
        let Some(rec_file) =
            self.dispose_try_targets(OpDir::RootOps, rec, rec_file, Some(d2_fd), Some(d1_fd))
        else {
            return;
        };
        if let (Some(sd), Some(sn)) = (rec.source_dir, rec.source_name.as_deref()) {
            let hint_fid = root_ids.get(&sn.to_ascii_lowercase()).copied().unwrap_or(0);
            match self.probe_root_source(d1_fd, OsStr::new(sn), rec, hint_fid) {
                RootSourceState::Absent => {}
                RootSourceState::RetainedM0(sid) => {
                    self.note_kept(sd, Some(sn), "root_source_retained", &sid);
                }
                RootSourceState::KeepRecord(reason, sid) => {
                    self.note_kept(sd, Some(sn), reason, &sid);
                    return;
                }
            }
        }
        self.flush_and_clear(OpDir::RootOps, rec.id, rec_file, &[Some(d1_fd)]);
    }
    fn finish_restore_step(
        &mut self,
        out: Outcome,
        dir: OpDir,
        name: Option<&str>,
        rf: &mut Option<File>,
    ) -> bool {
        match out {
            Outcome::Handled => {
                self.summary.recovered += 1;
                if let Some(f) = rf.take() {
                    let _ = self.clear_record(f);
                }
                true
            }
            Outcome::TargetUnlinkedFlushFailed(s) => {
                self.note_retained_after_unlink(dir, &s);
                true
            }
            Outcome::Kept(r, s) => {
                self.note_kept(dir, name, r, &s);
                true
            }
            Outcome::Absent => false,
        }
    }
    fn reconcile_restore(&mut self, rec: &RestoreRecord, rec_file: File, dirs: SessionDirs<'_>) {
        let mut rf = Some(rec_file);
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
                let out = self.recover_stranded((fd, name), home, rec);
                if self.finish_restore_step(out, dir, Some(name), &mut rf) {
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
            let out = self.check_live_entry(dirs.get(dir), OsStr::new(name), rec.id);
            if self.finish_restore_step(out, dir, Some(name), &mut rf) {
                return;
            }
        }
        let stg = (rec.stage_dir != OpDir::SessionOps)
            .then(|| dirs.get(rec.stage_dir))
            .flatten();
        if let Some(f) = rf {
            self.flush_and_clear(OpDir::SessionOps, rec.id, f, &[stg]);
        }
    }
}
enum RootSourceState {
    Absent,
    RetainedM0(String),
    KeepRecord(&'static str, String),
}
impl AttachmentSweepSummary {
    fn refuse(&mut self, scope: &'static str, reason: &'static str, sid: &str) {
        self.refused_subtrees += 1;
        log_refused(scope, reason, sid);
    }
    fn refuse_err(&mut self, s: &'static str, r: &'static str, sid: &str, err: &io::Error) {
        self.refused_subtrees += 1;
        tracing::warn!(dir_scope = s, reason = r, kind = ?err.kind(), stable_id = sid, "attachment startup sweep refused subtree");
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
type SessionMatches = HashMap<Sid, Vec<(OpDir, OsString, i64)>>;
fn scan_session_matches(
    dirs: SessionDirs<'_>,
    vol: u64,
    wanted: &HashSet<Sid>,
) -> io::Result<SessionMatches> {
    let mut found = SessionMatches::new();
    let needs_full = wanted.iter().any(|s| s.1 > u128::from(u64::MAX));
    for (op_dir, fd_opt) in [(OpDir::Session, Some(dirs.d3)), (OpDir::Staged, dirs.d4)] {
        let Some(fd) = fd_opt else { continue };
        #[cfg(test)]
        if SESSION_MATCH_SCAN_COUNT.with(|c| c.replace(c.get().wrapping_add(1)) == usize::MAX) {
            return Err(io::Error::other("scan"));
        }
        for_each_dir_child_id(fd, |name, attrs, fid| {
            let cont = Ok(ControlFlow::Continue(()));
            if (attrs & w::FILE_ATTRIBUTE_DIRECTORY) != 0 {
                return cont;
            }
            let sid = if !needs_full && fid > 0 {
                (vol, u128::from(fid.cast_unsigned()))
            } else {
                match probe_child(fd, name) {
                    Ok(h) => w::file_identity(&h)?.stable_id()?,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return cont,
                    Err(e) => return Err(e),
                }
            };
            if wanted.contains(&sid) {
                found
                    .entry(sid)
                    .or_default()
                    .push((op_dir, name.to_os_string(), fid));
            }
            cont
        })?;
    }
    Ok(found)
}
fn sweep_root_ops(
    d1_fd: &File,
    d1_vol: u64,
    root_ids: &HashMap<String, i64>,
    summary: &mut AttachmentSweepSummary,
) -> (HashSet<(OpDir, String)>, bool) {
    let Ok(Some(d2_fd)) = summary.open_opt(d1_fd, OPERATIONS_DIR, "root_ops", (d1_vol, 0), None)
    else {
        return (HashSet::new(), false);
    };
    let d2_fid = nt_file_index(&d2_fd).unwrap_or(0);
    let Ok(vol) = w::file_identity(&d2_fd)
        .and_then(|i| i.stable_id())
        .map(|s| s.0)
    else {
        summary.refuse("root_ops", "sweep_io_error", &fmt_nt(d1_vol, d2_fid));
        return (HashSet::new(), false);
    };
    let mut ctx = SweepCtx::new(vol, &d2_fd, summary);
    let mut cursor: Option<OsString> = None;
    loop {
        let (records, has_more) = match ctx.collect_record_batch(cursor.as_deref()) {
            Ok(b) => b,
            Err(err) => {
                ctx.summary
                    .refuse_err("root_ops", "sweep_io_error", &fmt_nt(vol, d2_fid), &err);
                return (ctx.counted, true);
            }
        };
        cursor = records.last().map(|(n, _)| n.clone());
        for (name, id) in records {
            match ctx.open_record(&name, OpDir::RootOps, id) {
                Ok((rf, ParsedRecord::Dispose(r))) => {
                    ctx.reconcile_root_dispose(&r, rf, &d2_fd, d1_fd, root_ids);
                }
                Ok((_, ParsedRecord::Restore(_))) => {
                    ctx.note_kept(OpDir::RootOps, None, "invalid_record", &fmt_nt(vol, id));
                }
                Err((r, s)) => ctx.note_kept(OpDir::RootOps, None, r, &s),
            }
        }
        if !has_more || cursor.is_none() {
            break;
        }
    }
    if let Err(err) = ctx.scan_unrecorded(OpDir::RootOps, &d2_fd) {
        ctx.summary
            .refuse_err("root_ops", "scan_failed", &fmt_nt(vol, d2_fid), &err);
    }
    (ctx.counted, false)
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
        let dirs = SessionDirs {
            d3: &d3.fd,
            d4: d4.as_ref(),
            d5: d5_fd,
        };
        let mut cursor: Option<OsString> = None;
        loop {
            let (recs, has_more) = ctx.collect_record_batch(cursor.as_deref())?;
            cursor = recs.last().map(|(n, _)| n.clone());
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
            let mut absent_disposes = Vec::new();
            let mut restores = Vec::new();
            for (rf, rec) in parsed {
                match rec {
                    ParsedRecord::Dispose(r) => {
                        let sfd = dirs.get(r.stage_dir);
                        if let Some(rf) =
                            ctx.dispose_try_targets(OpDir::SessionOps, &r, rf, sfd, None)
                        {
                            absent_disposes.push((r, rf));
                        }
                    }
                    ParsedRecord::Restore(r) => restores.push((rf, r)),
                }
            }
            if !absent_disposes.is_empty() {
                let wanted: HashSet<Sid> = absent_disposes.iter().map(|(r, _)| r.id).collect();
                let matches = scan_session_matches(dirs, vol, &wanted).unwrap_or_else(|err| {
                    ctx.summary
                        .refuse_err("session", "match_scan_failed", &fmt_nt(vol, eid), &err);
                    absent_disposes.clear();
                    HashMap::new()
                });
                for (r, rf) in absent_disposes {
                    if let Some(cands) = matches.get(&r.id)
                        && !ctx.note_locked_session_matches(r.id, dirs, cands)
                    {
                        continue;
                    }
                    let stg = (r.stage_dir != OpDir::SessionOps)
                        .then(|| dirs.get(r.stage_dir))
                        .flatten();
                    ctx.flush_and_clear(OpDir::SessionOps, r.id, rf, &[stg]);
                }
            }
            for (rf, r) in restores {
                ctx.reconcile_restore(&r, rf, dirs);
            }
            if !has_more || cursor.is_none() {
                break;
            }
        }
    }
    for (dir, fd) in [
        (OpDir::Session, Some(&*d3.fd)),
        (OpDir::Staged, d4.as_ref()),
        (OpDir::SessionOps, d5.as_ref()),
    ] {
        if let Some(fd) = fd
            && let Err(err) = ctx.scan_unrecorded(dir, fd)
        {
            ctx.summary
                .refuse_err(dir.label(), "scan_failed", &fmt_nt(vol, eid), &err);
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
    let mut root_ids = HashMap::new();
    let mut root_leftovers = Vec::new();
    let mut sessions = Vec::new();
    for_each_dir_child_id(&d1_fd, |name, attrs, fid| {
        if name.eq_ignore_ascii_case(OPERATIONS_DIR) {
            return Ok(ControlFlow::Continue(()));
        }
        if is_leftover_name(name) {
            if let Some(s) = name.to_str() {
                root_ids.insert(s.to_ascii_lowercase(), fid);
            }
            root_leftovers.push((name.to_os_string(), fid));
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
    let (root_counted, root_has_more) = sweep_root_ops(&d1_fd, d1_vol, &root_ids, &mut sum);
    let reason = ["unrecorded_entry", "unverified_leftover"][usize::from(root_has_more)];
    if !root_leftovers.is_empty() {
        for (name, fid) in root_leftovers {
            let k = name.to_str().map(|s| (OpDir::Root, s.to_ascii_lowercase()));
            if !k.is_some_and(|p| root_counted.contains(&p)) {
                sum.kept_leftovers += 1;
                log_kept("root", reason, &sid_or_nt(d1_vol, &d1_fd, &name, fid));
            }
        }
    }
    for (sn, eid) in sessions {
        if let Err(err) = sweep_session_dir(&d1_fd, d1_vol, &sn, eid, &mut sum) {
            sum.refuse("session", "sweep_io_error", &fmt_nt(d1_vol, eid));
            tracing::warn!(
                dir_scope = "session",
                kind = ?err.kind(),
                stable_id = %fmt_nt(d1_vol, eid),
                "attachment startup sweep refused session directory on error"
            );
        }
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
        MoveCrashPoint as Cp, arm_before_publish_staged, arm_dacl_rollback_failure,
        arm_dir_enum_failure, arm_dir_enum_failure_after, arm_flush_dir_failure,
        arm_flush_dir_failure_with, arm_move_crash, arm_move_rollback_failure,
        clear_dir_enum_failure, clear_flush_dir_failure, clear_move_crash,
        clear_move_rollback_failure, create_private_child_dir, create_private_file_new_in,
        create_test_junction, is_simulated_crash, test_apply_sddl, test_sd_snapshot,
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
        OpRecordFile::write_restore(d5, id, h, s, g, t, CapMode::Start(1)).unwrap()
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
        for pt in POINTS {
            let env_p = Env::new().await;
            let (_, dir) = env_p.session();
            let _ = create_file(&dir, "keep.txt", b"sib");
            run_crash(0, pt, || {
                copy_file(File::open(&src).unwrap(), &dir, "fresh.txt")
            });
            let disp = usize::from(matches!(pt, Cp::M0 | Cp::M1 | Cp::M2));
            let copy_locked = usize::from(pt == Cp::M3);
            assert_eq!(tally(env_p.sweep(), &dir), (disp, 0, 1, copy_locked, 0));
            assert!(read_f(&dir, "keep.txt") == b"sib" && ex(&dir, "fresh.txt") == (disp == 0));
            let (_, d4) = env_p.session();
            let t4 = create_file(&d4, "s4.txt", b"s4");
            run_crash(0, pt, || {
                d4.with_claim_dispose(OsStr::new("s4.txt"), &t4, &d4, Claim::discard)
            });
            let in_ops = usize::from(matches!(pt, Cp::M2 | Cp::M3 | Cp::M4));
            let s4_locked = usize::from(pt == Cp::M1);
            assert_eq!(tally(env_p.sweep(), &d4), (in_ops, 0, 1, s4_locked, 0));
            assert_eq!(ex(&d4, "s4.txt"), in_ops == 0);
            let (rt, _) = env_p.root_ops();
            let (_, d5) = env_p.session();
            let t5 = create_file(&d5, "s5.txt", b"s5");
            let s5_id = id_f(&d5, "s5.txt");
            run_crash(0, pt, || {
                d5.claim_in(OsStr::new("s5.txt"), &t5, rt.clone(), |c| c.dispose(&t5))
            });
            let root_claims = || -> Vec<_> {
                fs::read_dir(&rt.path)
                    .unwrap()
                    .filter_map(Result::ok)
                    .filter(|e| e.file_name().to_string_lossy().starts_with(CLAIM_PREFIX))
                    .collect()
            };
            if in_ops == 1 {
                assert_eq!(tally(env_p.sweep(), &rt), (1, 0, 1, 0, 0));
                assert!(root_claims().is_empty());
            } else {
                let (clr, ops_rem) = if pt == Cp::M0 { (1, 0) } else { (0, 1) };
                assert_eq!(tally(env_p.sweep(), &rt), (0, 0, clr, 1, ops_rem));
                let kept = root_claims();
                assert_eq!(kept.len(), 1);
                assert_eq!(
                    (id_of(&kept[0].path()), fs::read(kept[0].path()).unwrap()),
                    (s5_id, b"s5".to_vec())
                );
            }
        }
    }
    #[tokio::test]
    async fn dispose_record_directory_handles_empty_nonempty_and_rollback() {
        for pt in [Cp::M0, Cp::M2] {
            let env = Env::new().await;
            let (root, _) = env.root_ops();
            let (_, se) = env.session();
            let ed = se.child(STAGED).unwrap();
            let etok = EntryToken::from_file(&ed.fd).unwrap();
            drop(ed);
            let disp = |c: &Claim| c.dispose(&etok);
            run_crash(0, pt, || {
                se.claim_in(OsStr::new(STAGED), &etok, root.clone(), disp)
            });
            let exp = if pt == Cp::M2 {
                (1, 0, 1, 0, 0)
            } else {
                (0, 0, 1, 1, 0)
            };
            assert_eq!(tally(env.sweep(), &root), exp);
        }
        let env = Env::new().await;
        let (root, d2) = env.root_ops();
        let stg_ne = new_stage_name();
        let ne = create_private_child_dir(&d2.fd, OsStr::new("ne_seed")).unwrap();
        drop(create_private_file_new_in(&ne, OsStr::new("inner.txt")).unwrap());
        let ne_id = w::file_identity(&ne).unwrap().stable_id().unwrap();
        drop(ne);
        fs::rename(d2.path.join("ne_seed"), d2.path.join(&stg_ne)).unwrap();
        test_apply_sddl(&d2.path.join(&stg_ne), "D:P(A;;FR;;;OW)", true);
        let rf = root_dispose(&d2, ne_id, true, CL, &stg_ne);
        let logs = crate::secrets::log_capture::logs();
        let (sb, text) = (env.sweep(), logs.text());
        assert!(sb.disposed == 0 && sb.kept_leftovers == 1 && text.contains("non_empty_dir"));
        assert_path_free(&text, env.base.path(), &[&stg_ne, "inner.txt"]);
        assert!(d2.path.join(&stg_ne).join("inner.txt").exists());
        rf.remove().unwrap();
        fs::remove_dir_all(d2.path.join(&stg_ne)).unwrap();
        // Empty-DACL non-empty dir in .operations is refused without changing its DACL.
        let stg_ep = new_stage_name();
        let ep = create_private_child_dir(&d2.fd, OsStr::new("ep_seed")).unwrap();
        drop(create_private_file_new_in(&ep, OsStr::new("inner.txt")).unwrap());
        let ep_id = w::file_identity(&ep).unwrap().stable_id().unwrap();
        drop(ep);
        fs::rename(d2.path.join("ep_seed"), d2.path.join(&stg_ep)).unwrap();
        test_apply_sddl(&d2.path.join(&stg_ep), "D:P", true);
        let rf_ep = root_dispose(&d2, ep_id, true, CL, &stg_ep);
        let sep = env.sweep();
        assert_eq!((sep.disposed, sep.kept_leftovers), (0, 1));
        let list_acc = w::FILE_LIST_DIRECTORY | w::SYNCHRONIZE;
        let list_err = open_existing(&d2.fd, OsStr::new(&stg_ep), list_acc, w::SHARE_ALL, Ck::Any)
            .unwrap_err()
            .kind();
        assert_eq!(list_err, io::ErrorKind::PermissionDenied);
        try_recover_empty_dacl_verified(&d2.fd, OsStr::new(&stg_ep), true, ep_id).unwrap();
        assert!(d2.path.join(&stg_ep).join("inner.txt").exists());
        rf_ep.remove().unwrap();
        fs::remove_dir_all(d2.path.join(&stg_ep)).unwrap();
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
    async fn run_rb_fail(inner: bool) {
        let env = Env::new().await;
        let (d, stg, _) = env.sess3();
        let tok = create_file(&stg, "rb.txt", b"rb");
        let orig_id = id_f(&stg, "rb.txt");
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
        let before = ops_count(&d);
        let s = env.sweep();
        assert_eq!(
            (s.recovered, s.kept_leftovers, ops_count(&d)),
            (0, 1, before)
        );
        if !inner {
            chk(&stg, "rb.txt", orig_id, b"rb");
        }
        assert!(!ex(&d, "rb.txt"));
    }
    #[tokio::test]
    async fn restore_record_crash_points_m0_through_m4_for_promote_and_undo() {
        for skip in [0usize, 1usize] {
            for pt in POINTS {
                let env = Env::new().await;
                let (dir, stg, _) = env.sess3();
                let body = format!("p-{skip}-{pt:?}");
                let tok = create_file(&stg, "up.txt", body.as_bytes());
                let orig_id = id_f(&stg, "up.txt");
                let mv = |e: &Claim| with_free_name("up.txt", |n| e.move_to(&dir, n.as_ref()));
                run_crash(skip, pt, || with_rst(&stg, &dir, "up.txt", &tok, mv));
                let s = env.sweep();
                if matches!(pt, Cp::M0 | Cp::M4) {
                    assert_eq!((s.kept_leftovers, ops_count(&dir)), (0, 0));
                    let pub_live = skip == 1 && pt == Cp::M4;
                    let (live, abs) = if pub_live { (&dir, &stg) } else { (&stg, &dir) };
                    let exp =
                        usize::from((skip == 0 && pt == Cp::M4) || (skip == 1 && pt == Cp::M0));
                    assert_priv(live, "up.txt", body.as_bytes());
                    assert_eq!(
                        (id_f(live, "up.txt"), ex(abs, "up.txt"), s.recovered),
                        (orig_id, false, exp)
                    );
                } else {
                    assert_eq!((s.recovered, s.kept_leftovers), (0, 1));
                    assert!(ops_count(&dir) >= 1);
                    if skip == 0 && pt == Cp::M1 {
                        chk(&stg, "up.txt", orig_id, body.as_bytes());
                        assert!(!ex(&dir, "up.txt"));
                    } else if skip == 1 && pt == Cp::M3 {
                        chk(&dir, "up.txt", orig_id, body.as_bytes());
                        assert!(!ex(&stg, "up.txt"));
                    } else {
                        assert!(!ex(&stg, "up.txt") && !ex(&dir, "up.txt"));
                    }
                }
            }
        }
        let abort = |_: &Claim| Err::<(), _>(io::Error::other("abort"));
        let env_c = Env::new().await;
        let (dc, sc, _) = env_c.sess3();
        let tc = create_file(&sc, "rb.txt", b"move-c");
        let id_c = id_f(&sc, "rb.txt");
        run_crash(1, Cp::M0, || with_rst(&sc, &dc, "rb.txt", &tc, abort));
        assert_eq!(tally(env_c.sweep(), &dc), (0, 1, 2, 0, 0));
        chk(&sc, "rb.txt", id_c, b"move-c");
        let env_c2 = Env::new().await;
        let (dc2, sc2, _) = env_c2.sess3();
        let tc2 = create_file(&sc2, "rb2.txt", b"move-c2");
        run_crash(1, Cp::M2, || with_rst(&sc2, &dc2, "rb2.txt", &tc2, abort));
        let sc2_res = env_c2.sweep();
        assert!(sc2_res.recovered == 0 && sc2_res.kept_leftovers == 1 && ops_count(&dc2) >= 1);
        assert!(!ex(&sc2, "rb2.txt"));
        for pt in [Cp::M0, Cp::M2, Cp::M3] {
            let env_u = Env::new().await;
            let (du, su_d, _) = env_u.sess3();
            let expected = create_file(&du, "sent.txt", b"undo");
            let id_u = id_f(&du, "sent.txt");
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
            let su = env_u.sweep();
            if pt == Cp::M0 {
                assert_eq!((su.recovered, su.kept_leftovers, ops_count(&du)), (1, 0, 0));
                chk(&du, "sent.txt", id_u, b"undo");
                assert!(!ex(&su_d, "orig.txt"));
            } else {
                assert!(su.recovered == 0 && su.kept_leftovers == 1 && ops_count(&du) >= 1);
                if pt == Cp::M3 {
                    chk(&su_d, "orig.txt", id_u, b"undo");
                    assert!(!ex(&du, "sent.txt"));
                } else {
                    assert!(!ex(&du, "sent.txt") && !ex(&su_d, "orig.txt"));
                }
            }
        }
        // Non-simulated post-M1 rollback failures keep op records on disk for startup sweep.
        run_rb_fail(false).await;
        run_rb_fail(true).await;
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
    async fn private_and_empty_dacl_recovery_and_flush_replays() {
        let env = Env::new().await;
        let (d2s, stg2, d5_2) = env.sess3();
        plant_move(&d5_2, CL, b"r2-body", false);
        let id2 = id_f(&d5_2, CL);
        let _r2 = seed_r(&d5_2, id2, "r2.txt", &new_stage_name(), false);
        assert_eq!(tally(env.sweep(), &d2s), (0, 1, 1, 0, 0));
        chk(&stg2, "r2.txt", id2, b"r2-body");
        let (d2e, stg2e, d5_2e) = env.sess3();
        plant_move(&d5_2e, CL, b"empty-stranded", false);
        let id2e = id_f(&d5_2e, CL);
        test_apply_sddl(&d5_2e.path.join(CL), "D:P", false);
        let _r2e = seed_r(&d5_2e, id2e, "empty-stranded.txt", &new_stage_name(), false);
        assert_eq!(tally(env.sweep(), &d2e), (0, 1, 1, 0, 0));
        chk(&stg2e, "empty-stranded.txt", id2e, b"empty-stranded");
        let (d3s, stg3, d5_3) = env.sess3();
        let id3 = mk_file(&stg3, "r3.txt", b"r3-body");
        let _r3 = seed_r(&d5_3, id3, "r3.txt", &new_stage_name(), true);
        assert_flush_replay(&env, &d3s);
        assert_eq!(id_f(&stg3, "r3.txt"), id3);
        let (d4e, stg4e, id4e, _) = ow_sddl(&env, "empty.txt", b"r4-empty", "D:P");
        assert_eq!(tally(env.sweep(), &d4e), (0, 1, 1, 0, 0));
        chk(&stg4e, "empty.txt", id4e, b"r4-empty");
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
        let (d_unk, _, d5_u) = env.sess3();
        let unk = ".fleet-op-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee.json";
        let mut f = create_private_op_record_in(&d5_u.fd, OsStr::new(unk)).unwrap();
        f.write_all(br#"{"v":1,"op":"replace"}"#).unwrap();
        f.sync_all().unwrap();
        drop(f);
        assert_eq!(tally(env.sweep(), &d_unk), (0, 0, 0, 1, 1));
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
            (
                rec,
                ops_count(&d_sh),
                ops_count(&d_hl),
                ops_count(&d_acl),
                ops_count(&d_rp),
            ),
            (0, 1, 1, 1, 1)
        );
        chk_sd(&stg_sh, "busy.txt", id_sh, &sd_sh);
        chk_sd(&stg_hl, "hl.txt", id_hl, &sd_hl);
        chk_sd(&stg_acl, "acl.txt", id_acl, &sd_acl);
        assert_eq!(id_of(&jpath), jid);
        fs::remove_dir(&jpath).unwrap();
    }
    #[tokio::test]
    async fn ow_locked_entries_fail_closed_without_mutation() {
        let env = Env::new().await;
        // 1. Live OW-locked entry in staged/.
        let (d_live, stg_live, id_live, sd_live) = ow_live(&env, "live-ow.txt", b"live-bytes");
        // 2. Stranded OW-locked claim entry in .operations/.
        let (d_cl, stg_cl, d5_cl) = env.sess3();
        plant_move(&d5_cl, CL, b"claim-bytes", true);
        let (id_cl, sd_cl) = (id_f(&d5_cl, CL), sd_of(&d5_cl, CL));
        let _rc = seed_r(&d5_cl, id_cl, "claim-ow.txt", &new_stage_name(), false);
        // 3. Stranded OW-locked move stage entry in session/.
        let (d_mv, stg_mv, d5_mv) = env.sess3();
        let stg_n = new_stage_name();
        plant_move(&d_mv, &stg_n, b"stage-bytes", true);
        let (id_mv, sd_mv) = (id_f(&d_mv, &stg_n), sd_of(&d_mv, &stg_n));
        let _rm = seed_r(&d5_mv, id_mv, "stage-ow.txt", &stg_n, true);
        for _ in 0..2 {
            let logs = crate::secrets::log_capture::logs();
            let (s, text) = (env.sweep(), logs.text());
            assert_eq!(
                (s.disposed, s.recovered, s.records_cleared, s.kept_leftovers),
                (0, 0, 0, 3)
            );
            assert!(text.contains("ow_locked") && text.contains("stable_id="));
            assert_path_free(
                &text,
                env.base.path(),
                &["live-ow.txt", "claim-ow.txt", &stg_n],
            );
            chk(&stg_live, "live-ow.txt", id_live, b"live-bytes");
            chk_sd(&stg_live, "live-ow.txt", id_live, &sd_live);
            assert!(!ex(&d_live, "live-ow.txt") && ops_count(&d_live) == 1);
            chk(&d5_cl, CL, id_cl, b"claim-bytes");
            chk_sd(&d5_cl, CL, id_cl, &sd_cl);
            assert!(!ex(&stg_cl, "claim-ow.txt") && !ex(&d_cl, "claim-ow.txt"));
            assert_eq!(ops_count(&d_cl), 2);
            chk(&d_mv, &stg_n, id_mv, b"stage-bytes");
            chk_sd(&d_mv, &stg_n, id_mv, &sd_mv);
            assert!(!ex(&stg_mv, "stage-ow.txt") && !ex(&d_mv, "stage-ow.txt"));
            assert_eq!(ops_count(&d_mv), 1);
            for d in [&d_live, &d_cl, &d_mv] {
                let ops = d.existing(OsStr::new(".operations")).unwrap();
                for e in fs::read_dir(&ops.path).unwrap() {
                    let n = e.unwrap().file_name().to_string_lossy().into_owned();
                    assert!(!n.starts_with(".fleet-stage-"));
                }
            }
        }
    }
    #[tokio::test]
    async fn collision_rollback_post_move_flush_and_staged_dispose_fail_closed() {
        // Mid-move publish collision with failed rollback keeps rec_b and stops retry.
        let env_col = Env::new().await;
        let (dir, stg, _) = env_col.sess3();
        let tok = create_file(&stg, "up.txt", b"orig");
        let race_dir = dir.clone();
        let attempts = std::cell::Cell::new(0usize);
        let err = with_rst(&stg, &dir, "up.txt", &tok, |e| {
            arm_before_publish_staged(move || {
                let _ = create_file(&race_dir, "up.txt", b"raced");
            });
            arm_dacl_rollback_failure();
            let r = with_free_name("up.txt", |n| {
                attempts.set(attempts.get() + 1);
                e.move_to(&dir, n.as_ref())
            });
            clear_move_rollback_failure();
            assert_eq!((attempts.get(), ops_count(&dir)), (1, 3));
            r
        })
        .unwrap_err();
        assert_ne!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(ops_count(&dir), 4);
        assert_eq!(read_f(&dir, "up.txt"), b"raced");
        assert!(!ex(&dir, "up-2.txt") && !ex(&stg, "up.txt"));
        // Normal publish collision with clean rollback retries to suffixed leaf.
        let env_ok = Env::new().await;
        let (d_ok, stg_ok, _) = env_ok.sess3();
        let tok_ok = create_file(&stg_ok, "up.txt", b"second");
        let _ = mk_file(&d_ok, "up.txt", b"first");
        let mv = |e: &Claim| with_free_name("up.txt", |n| e.move_to(&d_ok, n.as_ref()));
        let (chosen, ()) = with_rst(&stg_ok, &d_ok, "up.txt", &tok_ok, mv).unwrap();
        assert_eq!(
            (chosen.as_os_str(), ops_count(&d_ok)),
            (OsStr::new("up-2.txt"), 0)
        );
        assert_eq!(read_f(&d_ok, "up-2.txt"), b"second");
        // Post-rename dst and src_parent flush errors retain intent records for sweep.
        for skip in [1usize, 2usize] {
            let env_fl = Env::new().await;
            let (df, stgf, _) = env_fl.sess3();
            let tf = create_file(&stgf, "fl.txt", b"fl-body");
            let res = with_rst(&stgf, &df, "fl.txt", &tf, |e| {
                arm_flush_dir_failure(skip);
                let r = e.move_to(&df, OsStr::new("fl.txt"));
                clear_flush_dir_failure();
                r
            });
            assert!(res.is_err() && ops_count(&df) >= 2 && read_f(&df, "fl.txt") == b"fl-body");
            assert_eq!(tally(env_fl.sweep(), &df), (0, 0, 3, 0, 0));
        }
        // Session dispose records pointing to staged/ are rejected without deleting the file.
        let env_sd = Env::new().await;
        let (dsd, stg_sd, d5_sd) = env_sd.sess3();
        let stg_m = new_stage_name();
        plant_move(&stg_sd, &stg_m, b"staged-move", false);
        let sid_m = id_f(&stg_sd, &stg_m);
        let _rsd = sess_disp(&d5_sd, sid_m, OpDir::Staged, &stg_m);
        let logs = crate::secrets::log_capture::logs();
        let (s_sd, text) = (env_sd.sweep(), logs.text());
        assert_eq!(
            (s_sd.disposed, s_sd.records_cleared, ops_count(&dsd)),
            (0, 0, 1)
        );
        assert!(text.contains("invalid_record"));
        chk(&stg_sd, &stg_m, sid_m, b"staged-move");
    }
    #[tokio::test]
    async fn unsupported_flush_and_unconfirmed_record_unlink_are_reported() {
        let fl_sw = |e: &Env, skip, code| {
            arm_flush_dir_failure_with(skip, code);
            let s = e.sweep();
            clear_flush_dir_failure();
            s
        };
        let chk_ret = |e: &Env, d: &Directory, skip| {
            let s = fl_sw(e, skip, 5);
            assert!(s.disposed == 1 && s.records_cleared == 0 && s.retained_records == 1);
            assert!(s.kept_leftovers == 0 && ops_count(d) == 1);
            let s2 = e.sweep();
            assert!(s2.records_cleared == 1 && s2.retained_records == 0 && ops_count(d) == 0);
        };
        for code in [1, 50] {
            let env = Env::new().await;
            let ((d, _, _), u) = (env.sess3(), OsStr::new("u.txt"));
            let t = create_file(&d, "u.txt", b"keep");
            arm_flush_dir_failure_with(0, code);
            let e = d.with_claim_dispose(u, &t, &d, Claim::discard).unwrap_err();
            clear_flush_dir_failure();
            assert!(e.kind() == io::ErrorKind::Unsupported && read_f(&d, "u.txt") == b"keep");
        }
        // Unsupported flush retains the record; post-unlink flush counts unconfirmed_record_unlinks.
        let env = Env::new().await;
        let (d, _, d5) = env.sess3();
        let _r = sess_disp(&d5, (1, 42), OpDir::SessionOps, &new_stage_name());
        let (s1, c1) = (fl_sw(&env, 0, 1), ops_count(&d));
        let s2 = fl_sw(&env, 1, 5);
        assert!(s1.records_cleared == 0 && s1.unconfirmed_record_unlinks == 0 && c1 == 1);
        assert!(
            s2.records_cleared == 0 && s2.unconfirmed_record_unlinks == 1 && ops_count(&d) == 0
        );
        // Root target unlinked with failed parent flush counts retained_records separately.
        let ((rt, _), (_, ds)) = (env.root_ops(), env.session());
        let ts = create_file(&ds, "ret.txt", b"ret");
        run_crash(0, Cp::M2, || {
            ds.claim_in(OsStr::new("ret.txt"), &ts, rt.clone(), |c| c.dispose(&ts))
        });
        chk_ret(&env, &rt, 1);
        // Target dir flush failure after unlink returns explicit outcome and increments retained_records.
        let ((dtf, _, d5_tf), stg_tf) = (env.sess3(), new_stage_name());
        plant_move(&d5_tf, &stg_tf, b"tf", false);
        let (id_tf, mut sum_tf) = (id_f(&d5_tf, &stg_tf), AttachmentSweepSummary::default());
        let ctx_tf = SweepCtx::new(id_tf.0, &d5_tf.fd, &mut sum_tf);
        arm_flush_dir_failure(0);
        let out_tf = ctx_tf.dispose_target(&d5_tf.fd, OsStr::new(&stg_tf), false, id_tf);
        clear_flush_dir_failure();
        assert!(matches!(out_tf, Outcome::TargetUnlinkedFlushFailed(_)));
        let t_tf = create_file(&dtf, "tf2.txt", b"tf2");
        run_crash(0, Cp::M2, || {
            dtf.with_claim_dispose(OsStr::new("tf2.txt"), &t_tf, &dtf, Claim::discard)
        });
        chk_ret(&env, &dtf, 0);
        // Dir flush failure on intent record create removes the record and returns the flush error.
        let ((dwc, _, d5_wc), op) = (env.sess3(), OpDir::SessionOps);
        let (g, c) = ((op, new_stage_name()), (op, CL.into()));
        arm_flush_dir_failure(0);
        let wc = OpRecordFile::write_dispose(&d5_wc, (1, 77), false, None, g, c);
        clear_flush_dir_failure();
        assert!(wc.err().unwrap().raw_os_error() == Some(5) && ops_count(&dwc) == 0);
    }
    #[tokio::test]
    async fn bad_session_error_is_isolated_from_healthy_siblings() {
        let env = Env::new().await;
        let mut sessions = Vec::new();
        for _ in 0..2 {
            let (_, d) = env.session();
            let t = create_file(&d, "s.txt", b"body");
            run_crash(0, Cp::M2, || {
                d.with_claim_dispose(OsStr::new("s.txt"), &t, &d, Claim::discard)
            });
            sessions.push(d);
        }
        arm_dir_enum_failure(3);
        let s1 = env.sweep();
        clear_dir_enum_failure();
        let k3 = |s: AttachmentSweepSummary| (s.refused_subtrees, s.disposed, s.records_cleared);
        assert_eq!((k3(s1), k3(env.sweep())), ((1, 1, 1), (0, 1, 1)));
        assert!(sessions.iter().all(|d| ops_count(d) == 0));
        // Mid-scan enumeration error during absent-target session scan refuses session and keeps record.
        for (i, d) in sessions.iter().enumerate() {
            let d5 = d.existing(OsStr::new(".operations")).unwrap();
            let _ = (mk_file(d, "a.txt", b"a"), mk_file(d, "b.txt", b"b"));
            let n = new_stage_name();
            let _ = sess_disp(&d5, (1, 50 + i as u128), OpDir::SessionOps, &n);
        }
        arm_dir_enum_failure_after(4, 1);
        let sm1 = env.sweep();
        clear_dir_enum_failure();
        let rem = ops_count(&sessions[0]) + ops_count(&sessions[1]);
        assert_eq!((sm1.refused_subtrees, sm1.records_cleared, rem), (1, 1, 1));
        let sm2 = env.sweep();
        assert_eq!((sm2.refused_subtrees, sm2.records_cleared), (0, 1));
        assert!(sessions.iter().all(|d| ops_count(d) == 0));
    }
    #[tokio::test]
    async fn pending_record_cap_cursor_batches_and_batched_session_scan() {
        use std::sync::{Arc, Barrier};
        // Concurrent writers at cap - 1: mutex allows exactly one create and rejects the other.
        let env = Env::new().await;
        let (dir, _, d5) = env.sess3();
        for i in 1u128..=2 {
            let _ = sess_disp(&d5, (1, i), OpDir::SessionOps, &new_stage_name());
        }
        let (start, race) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
        let ks = std::thread::scope(|sc| {
            [0u128, 1]
                .map(|k| {
                    let (d5c, sb, rb) = (d5.clone(), Arc::clone(&start), Arc::clone(&race));
                    sc.spawn(move || {
                        OP_RECORD_LIMIT_OVERRIDE.with(|c| c.set(Some(3)));
                        let hk = Arc::new(move || {
                            if let Ok(g) = OP_RECORD_CREATE_LOCK.try_lock() {
                                drop(g);
                                rb.wait();
                            }
                        });
                        OP_RECORD_AFTER_COUNT_HOOK.with(|h| *h.borrow_mut() = Some(hk));
                        sb.wait();
                        let op = OpDir::SessionOps;
                        let (g, c) = ((op, new_stage_name()), (op, CL.into()));
                        let r = OpRecordFile::write_dispose(&d5c, (1, 90 + k), false, None, g, c);
                        OP_RECORD_AFTER_COUNT_HOOK.with(|h| *h.borrow_mut() = None);
                        OP_RECORD_LIMIT_OVERRIDE.with(|c| c.set(None));
                        r.err().map(|e| e.kind())
                    })
                })
                .map(|j| j.join().unwrap())
        });
        assert!(ks.contains(&None) && ks.contains(&Some(io::ErrorKind::ResourceBusy)));
        assert_eq!(ops_count(&dir), 3);
        // Cursor pagination clears a later record in the same pass even if batch 1 is all retained.
        let env_c = Env::new().await;
        let (dc, _, d5c) = env_c.sess3();
        for ch in ['1', '2'] {
            let n = format!(".fleet-op-0000000000000000000000000000000{ch}.json");
            let mut f = create_private_op_record_in(&d5c.fd, OsStr::new(&n)).unwrap();
            f.write_all(b"{bad").and_then(|()| f.sync_all()).unwrap();
        }
        let tail_r = sess_disp(&d5c, (1, 77), OpDir::SessionOps, &new_stage_name());
        let tail_n = ".fleet-op-ffffffffffffffffffffffffffffffff.json";
        fs::rename(d5c.path.join(&tail_r.name), d5c.path.join(tail_n)).unwrap();
        SWEEP_BATCH_LIMIT_OVERRIDE.with(|c| c.set(Some(2)));
        let sr = env_c.sweep();
        SWEEP_BATCH_LIMIT_OVERRIDE.with(|c| c.set(None));
        assert!(sr.records_cleared == 1 && sr.kept_leftovers == 2 && ops_count(&dc) == 2);
        // Multiple absent-target session dispose records scan session and staged once per batch.
        let env_b = Env::new().await;
        let (db, _, d5b) = env_b.sess3();
        let ow_id = mk_file(&db, "ow.txt", b"ow");
        lock_ow(&db, "ow.txt");
        let _ = sess_disp(&d5b, ow_id, OpDir::SessionOps, &new_stage_name());
        for i in 10u128..=12 {
            let _ = sess_disp(&d5b, (1, i), OpDir::SessionOps, &new_stage_name());
        }
        SESSION_MATCH_SCAN_COUNT.with(|c| c.set(0));
        let sb = env_b.sweep();
        let scans = SESSION_MATCH_SCAN_COUNT.with(std::cell::Cell::get);
        assert_eq!((scans, tally(sb, &db)), (2, (0, 0, 4, 1, 0)));
        // Vanished earlier candidate does not skip checking a later matching candidate.
        let (mut sum_m, d3, d5) = (AttachmentSweepSummary::default(), &db.fd, &d5b.fd);
        let sdirs = SessionDirs { d3, d4: None, d5 };
        let cands = ["gone.txt", "ow.txt"].map(|n| (OpDir::Session, OsString::from(n), 0));
        let mut ctx_m = SweepCtx::new(ow_id.0, d5, &mut sum_m);
        assert!(ctx_m.note_locked_session_matches(ow_id, sdirs, &cands));
        assert_eq!(sum_m.kept_leftovers, 1);
        let ((d, g, o), sn) = (env_b.sess3(), new_stage_name());
        plant_move(&o, &sn, b"k", false);
        let _ = sess_disp(&o, (1, 99), OpDir::SessionOps, &new_stage_name());
        let _ = seed_r(&o, id_f(&o, &sn), "a.txt", &sn, false);
        let s = SESSION_MATCH_SCAN_COUNT.with(|c| (c.replace(usize::MAX), env_b.sweep()).1);
        assert!(s.refused_subtrees == 1 && tally(s, &d) == (0, 1, 1, 0, 1) && ex(&g, "a.txt"));
    }
    #[tokio::test]
    async fn inconclusive_root_probe_keeps_record_and_logs_nonzero_file_index() {
        let env = Env::new().await;
        let (root, d2) = env.root_ops();
        plant_move(&root, CL, b"inc-body", false);
        let orig_id = id_f(&root, CL);
        test_apply_sddl(&root.path.join(CL), "D:P", false);
        let _rf = root_dispose(&d2, orig_id, false, CL, &new_stage_name());
        let logs = crate::secrets::log_capture::logs();
        let (s, text) = (env.sweep(), logs.text());
        assert_eq!(tally(s, &root), (0, 0, 0, 1, 1));
        assert!(text.contains("probe_failed") && text.contains("stable_id="));
        let expected_nt = format!("{:016x}:{:016x}", orig_id.0, orig_id.1);
        assert!(orig_id.1 != 0 && text.contains(&expected_nt));
        let bad_z = |l: &str| l.contains("probe_failed") && l.contains(":0000000000000000");
        assert!(!text.lines().any(bad_z));
        assert_path_free(&text, env.base.path(), &[CL]);
        try_recover_empty_dacl_verified(&root.fd, OsStr::new(CL), false, orig_id).unwrap();
        assert_eq!(read_f(&root, CL), b"inc-body");
        let hold =
            open_existing(&root.fd, OsStr::new(CL), w::FILE_GENERIC_READ, 0, Ck::File).unwrap();
        let sh = env.sweep();
        drop(hold);
        assert_eq!(tally(sh, &root), (0, 0, 0, 1, 1));
        assert_eq!(tally(env.sweep(), &root), (0, 0, 1, 1, 0));
        chk(&root, CL, orig_id, b"inc-body");
    }
    #[tokio::test]
    async fn record_hardening_probes_cap_128bit_flush_and_over_cap_sweeps() {
        let sd = |o: &Directory, id: Sid| sess_disp(o, id, OpDir::SessionOps, &new_stage_name());
        let sw = |e: &Env| {
            let l = crate::secrets::log_capture::logs();
            (e.sweep(), l.text())
        };
        let (env, env3) = (Env::new().await, Env::new().await);
        let (env5, env6) = (Env::new().await, Env::new().await);
        let (d1, _, o1) = env.sess3();
        let id1 = mk_file(&d1, "lk.txt", b"lk");
        let _ = sd(&o1, id1);
        let hold = open_existing(&d1.fd, OsStr::new("lk.txt"), RD, 0, Ck::File).unwrap();
        for n in [88u128, 89] {
            let _ = sd(&o1, (1, n));
            let (s, text) = sw(&env);
            assert_eq!(tally(s, &d1), (0, 0, 1, 1, 1));
            assert!(text.contains("probe_failed") && text.contains("kind="));
        }
        drop(hold);
        assert_eq!(tally(env.sweep(), &d1), (0, 0, 1, 0, 0));
        let (d2, stg2, o2) = env.sess3();
        let t2 = create_file(&stg2, "cap.txt", b"cap");
        let _ = (sd(&o2, (1, 1)), sd(&o2, (1, 2)));
        OP_RECORD_LIMIT_OVERRIDE.with(|c| c.set(Some(4)));
        let e2 = with_rst(&stg2, &d2, "cap.txt", &t2, |_| Ok(())).unwrap_err();
        assert!(e2.kind() == io::ErrorKind::ResourceBusy && read_f(&stg2, "cap.txt") == b"cap");
        for (nm, ok) in [("mv.txt", true), ("rb.txt", false)] {
            let (d, stg, o) = env.sess3();
            let t = create_file(&stg, nm, b"v");
            let _ = sd(&o, (1, 3));
            let r = with_rst(&stg, &d, nm, &t, |c| {
                let _ = (sd(&o, (1, 4)), sd(&o, (1, 5)));
                if ok {
                    c.move_to(&d, OsStr::new(nm))
                } else {
                    Err(io::Error::other("abort"))
                }
            });
            assert!(r.is_ok() == ok && read_f(if ok { &d } else { &stg }, nm) == b"v");
        }
        OP_RECORD_LIMIT_OVERRIDE.with(|c| c.set(None));
        let (d3, _, o3) = env3.sess3();
        let (id3, bad_id) = (mk_file(&d3, "ow.txt", b"ow"), mk_file(&d3, "bad.txt", b"x"));
        lock_ow(&d3, "ow.txt");
        test_apply_sddl(&d3.path.join("bad.txt"), "D:P", false);
        let _ = sd(&o3, (id3.0, (1u128 << 64) | id3.1));
        let (s3, t3) = sw(&env3);
        assert_eq!((s3.refused_subtrees, tally(s3, &d3)), (1, (0, 0, 0, 0, 1)));
        assert!(t3.contains("match_scan_failed") && t3.contains("kind="));
        try_recover_empty_dacl_verified(&d3.fd, OsStr::new("bad.txt"), false, bad_id).unwrap();
        fs::remove_file(d3.path.join("bad.txt")).unwrap();
        let _ = sd(&o3, (id3.0 ^ 1, id3.1));
        assert_eq!(env3.sweep().kept_leftovers, 0);
        let _ = sd(&o3, id3);
        assert_eq!(tally(env3.sweep(), &d3), (0, 0, 1, 1, 0));
        let (p4, t4) = (OsStr::new("pre.txt"), create_file(&d3, "pre.txt", b"pre"));
        for skip in [0usize, 1] {
            arm_flush_dir_failure_with(skip, 1);
            let r4 = d3.claim_in_dispose::<()>(p4, &t4, o3.clone(), |_| panic!());
            clear_flush_dir_failure();
            assert!(r4.unwrap_err().kind() == io::ErrorKind::Unsupported && ops_count(&d3) == 0);
            assert_eq!(read_f(&d3, "pre.txt"), b"pre");
        }
        let (rt5, o5) = env5.root_ops();
        plant_move(&rt5, CL, b"left", false);
        arm_dir_enum_failure(1);
        let (s5, t5) = sw(&env5);
        clear_dir_enum_failure();
        assert_eq!((s5.refused_subtrees, s5.kept_leftovers), (1, 1));
        assert!(t5.contains("unverified_leftover") && t5.contains("kind="));
        let v5 = w::file_identity(&o5.fd).unwrap().stable_id().unwrap().0;
        assert!(t5.contains(&fmt_nt(v5, nt_file_index(&o5.fd).unwrap())));
        let (d6, _, o6) = env6.sess3();
        let (op, h) = (OpDir::SessionOps, (OpDir::Staged, "x.txt".into()));
        for i in 1u128..=255 {
            let _ = sd(&o6, (1, i));
        }
        for i in 256u128..=258 {
            let (s, g, f) = ((op, CL.into()), (op, new_stage_name()), CapMode::FollowUp);
            OpRecordFile::write_restore(&o6, (1, i), h.clone(), s, g, h.clone(), f).unwrap();
        }
        assert_eq!(tally(env6.sweep(), &d6), (0, 0, 258, 0, 0));
        // Restore collision with failed rec_b.remove() dir flush stops with_free_name.
        let (d7, stg7, _) = env.sess3();
        let _ = mk_file(&d7, "dup.txt", b"old");
        let t7 = create_file(&stg7, "dup.txt", b"new");
        let mut tries = 0usize;
        let r7 = with_rst(&stg7, &d7, "dup.txt", &t7, |c| {
            arm_flush_dir_failure_with(3, 1);
            let res = super::super::with_free_name("dup.txt", |n| {
                tries += 1;
                c.move_to(&d7, n.as_ref())
            });
            clear_flush_dir_failure();
            assert_eq!((tries, ops_count(&d7)), (1, 2));
            res.map(|_| ())
        });
        assert!(
            r7.unwrap_err().kind() == io::ErrorKind::Other && !d7.path.join("dup-2.txt").exists()
        );
        assert_eq!(read_f(&stg7, "dup.txt"), b"new");
        // Non-policy PermissionDenied verify_private_handle error keeps dispose record.
        let env8 = Env::new().await;
        let (d8, _, o8) = env8.sess3();
        let _ = sd(&o8, mk_file(&d8, "vp.txt", b"vp"));
        crate::win_fs::arm_verify_private_failure(1);
        let (s8, t8) = sw(&env8);
        assert_eq!(tally(s8, &d8), (0, 0, 0, 1, 1));
        assert!(t8.contains("probe_failed") && t8.contains("PermissionDenied"));
        assert_eq!(tally(env8.sweep(), &d8), (0, 0, 1, 0, 0));
        let env9 = Env::new().await;
        let ((d9, _, o9), stg9) = (env9.sess3(), new_stage_name());
        plant_move(&d9, &stg9, b"ow", true);
        let _ = sess_disp(&o9, id_f(&d9, &stg9), OpDir::Session, &stg9);
        crate::win_fs::arm_verify_private_failure(1);
        let (s9, t9) = sw(&env9);
        assert_eq!(tally(s9, &d9), (0, 0, 0, 1, 1));
        assert!(t9.contains("probe_failed") && ex(&d9, &stg9));
        assert_eq!(tally(env9.sweep(), &d9), (1, 0, 1, 0, 0));
        plant_move(&o9, CL, b"ow2", true);
        let id9 = id_f(&o9, CL);
        let _ = sd(&o9, id9);
        let mut sum9 = AttachmentSweepSummary::default();
        let ctx9 = SweepCtx::new(id9.0, &o9.fd, &mut sum9);
        let err_ow = |_: &File| Err(io::Error::other("ow-probe"));
        let out9 = ctx9.dispose_target_with((&o9.fd, OsStr::new(CL)), (false, id9), err_ow);
        let r9 = match out9 {
            Outcome::Kept(r, _) => r,
            _ => "",
        };
        assert!(
            r9 == "probe_failed" && ex(&o9, CL) && ops_count(&d9) == 2,
            "{r9}"
        );
        assert_eq!(tally(env9.sweep(), &d9), (1, 0, 1, 0, 0));
    }
}
