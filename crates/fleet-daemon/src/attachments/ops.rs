//! Windows attachment move intent records and startup leftover sweep.

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::ops::ControlFlow;
use std::path::Path;

use fleet_core::SessionId;
use fleet_core::win_fs::{self as w, ChildDisposition as Cd, ChildKind as Ck};
use serde::{Deserialize, Serialize};

use super::STAGED;
use super::directory::Directory;
use crate::server::VaultSweepGuard;
use crate::win_fs::{
    ReplaceMode, StagedPrivateFile, create_private_op_record_in, flush_dir_if_supported,
    for_each_dir_child_id, is_move_stage_name, is_op_record_name, is_reserved_prefix,
    nt_file_index, open_existing_private_child_dir, try_recover_empty_dacl_verified,
    unlink_child_verified, verify_ow_locked_security, verify_private_handle,
};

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
    RootOps,
    Session,
    Staged,
    SessionOps,
}

impl OpDir {
    const fn label(self) -> &'static str {
        match self {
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
    pub(super) fn write_dispose(
        ops_dir: &Directory,
        id: w::StableFileId,
        is_dir: bool,
        (stage_dir, stage_name): (OpDir, String),
        (claim_dir, claim_name): (OpDir, String),
    ) -> io::Result<Self> {
        let rec = DisposeRecord {
            v: OP_VERSION,
            op: "dispose".to_owned(),
            id,
            is_dir,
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

    fn write_json<T: Serialize>(ops_dir: &Directory, record: &T) -> io::Result<Self> {
        let bytes = serde_json::to_vec(record)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if bytes.len() as u64 > MAX_OP_RECORD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "record too large",
            ));
        }
        let name = format!(".fleet-op-{:032x}.json", rand::random::<u128>());
        let mut file = create_private_op_record_in(&ops_dir.fd, OsStr::new(&name))?;
        if let Err(err) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
            let _ = w::delete_handle(&file);
            return Err(err);
        }
        let id = w::file_identity(&file)?.stable_id()?;
        drop(file);
        flush_dir_if_supported(&ops_dir.fd)?;
        Ok(Self {
            ops_dir: ops_dir.clone(),
            name,
            id,
        })
    }

    pub(super) fn remove(self) -> io::Result<()> {
        unlink_child_verified(&self.ops_dir.fd, OsStr::new(&self.name), false, self.id)?;
        let _ = flush_dir_if_supported(&self.ops_dir.fd);
        Ok(())
    }

    pub(super) fn remove_best_effort(self) {
        if let Err(err) = self.remove()
            && err.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(kind = ?err.kind(), "attachment intent record unlink did not complete");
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
    has_prefix_ci(OsStr::new(name), CLAIM_PREFIX.as_bytes()) && {
        let rest = &name[CLAIM_PREFIX.len()..];
        !rest.is_empty()
            && rest.len() <= 64
            && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    }
}

fn is_leftover_name(name: &OsStr) -> bool {
    has_prefix_ci(name, b".fleet-move-") || has_prefix_ci(name, b".claim-")
}

fn is_valid_live_leaf(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.bytes().any(|b| matches!(b, 0 | b'/' | b'\\' | b':'))
        && !is_reserved_user_name(OsStr::new(name))
}

fn validate_dispose(rec: &DisposeRecord, scope: OpDir) -> bool {
    rec.v == OP_VERSION
        && rec.op == "dispose"
        && rec.id.0 != 0
        && rec.id.1 != 0
        && is_move_stage_name(OsStr::new(&rec.stage_name))
        && is_claim_name(&rec.claim_name)
        && match scope {
            OpDir::RootOps => rec.stage_dir == OpDir::RootOps && rec.claim_dir == OpDir::RootOps,
            OpDir::SessionOps => {
                !rec.is_dir
                    && rec.claim_dir == OpDir::SessionOps
                    && matches!(rec.stage_dir, OpDir::SessionOps | OpDir::Session)
            }
            OpDir::Session | OpDir::Staged => false,
        }
}

fn validate_restore(rec: &RestoreRecord, scope: OpDir) -> bool {
    let in_sess = |d: OpDir| matches!(d, OpDir::Session | OpDir::Staged | OpDir::SessionOps);
    let leaf_ok = |d: OpDir, n: &str| {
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
        && in_sess(rec.stage_dir)
        && is_move_stage_name(OsStr::new(&rec.stage_name))
        && in_sess(rec.src_dir)
        && in_sess(rec.dst_dir)
        && (rec.src_dir == OpDir::SessionOps) != (rec.dst_dir == OpDir::SessionOps)
        && leaf_ok(rec.src_dir, &rec.src_name)
        && leaf_ok(rec.dst_dir, &rec.dst_name)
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
    let sp = (
        w::FILE_READ_ATTRIBUTES | w::SYNCHRONIZE,
        w::SHARE_ALL,
        Cd::OpenExisting,
        Ck::Any,
    );
    w::open_child_no_follow_raw(dir, name, sp)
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

fn copy_to_staged(mut src: &File, ops_dir: &File) -> io::Result<StagedPrivateFile> {
    let mut stg = StagedPrivateFile::create_temp_in(ops_dir)?;
    io::copy(&mut src, &mut stg)?;
    stg.sync_all()?;
    Ok(stg)
}

enum Outcome {
    Absent,
    Handled,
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
            OpDir::RootOps => None,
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

    fn clear_record(&mut self, rec_file: &File) {
        if w::delete_handle(rec_file).is_ok() {
            let _ = flush_dir_if_supported(self.ops_fd);
            self.summary.records_cleared += 1;
        }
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
        let fallback = || sid_or_nt(self.vol, self.ops_fd, name, enum_id);
        if !is_op_record_name(name) {
            return Err(("invalid_record", fallback()));
        }
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL | w::DELETE | w::SYNCHRONIZE;
        let Ok(file) = open_existing(self.ops_fd, name, acc, w::SHARE_NO_DELETE, Ck::File) else {
            return Err(("invalid_record", fallback()));
        };
        let Ok(info) = w::file_identity(&file) else {
            return Err(("invalid_record", fmt_nt(self.vol, enum_id)));
        };
        let sid = info
            .stable_id()
            .map_or_else(|_| fmt_nt(self.vol, enum_id), fmt_sid);
        if let Some(reason) = check_info(&info, false, None) {
            return Err((reason, sid));
        }
        if info.size > MAX_OP_RECORD_BYTES {
            return Err(("invalid_record", sid));
        }
        if verify_private_handle(&file, false, true).is_err() {
            return Err(("dacl_mismatch", sid));
        }
        let mut buf = Vec::new();
        if (&file)
            .take(MAX_OP_RECORD_BYTES + 1)
            .read_to_end(&mut buf)
            .is_err()
            || buf.len() as u64 > MAX_OP_RECORD_BYTES
        {
            return Err(("invalid_record", sid));
        }
        let Ok(peek) = serde_json::from_slice::<OpKindPeek>(&buf) else {
            return Err(("invalid_record", sid));
        };
        let parsed = match peek.op.as_str() {
            "dispose" => match serde_json::from_slice::<DisposeRecord>(&buf) {
                Ok(r) if validate_dispose(&r, scope) => ParsedRecord::Dispose(r),
                _ => return Err(("invalid_record", sid)),
            },
            "restore" => match serde_json::from_slice::<RestoreRecord>(&buf) {
                Ok(r) if validate_restore(&r, scope) => ParsedRecord::Restore(r),
                _ => return Err(("invalid_record", sid)),
            },
            _ => return Err(("invalid_record", sid)),
        };
        Ok((file, parsed))
    }

    fn open_target(
        &self,
        dir: &File,
        name: &OsStr,
        is_dir: bool,
        expected: w::StableFileId,
        acc: u32,
    ) -> Result<Option<(File, bool)>, (&'static str, String)> {
        let open = || open_existing(dir, name, acc, w::SHARE_NO_DELETE, Ck::Any);
        let h = match open() {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if let Ok(p) = probe_child(dir, name)
                    && let Ok(fi) = w::file_identity(&p)
                    && fi.is_reparse_point()
                {
                    let sid = fi.stable_id().map_or_else(|_| fmt_nt(self.vol, 0), fmt_sid);
                    return Err(("reparse_point", sid));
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
        Ok(Some((h, is_priv)))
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
        let (h, _) = match self.open_target(dir, name, is_dir, expected, acc) {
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
        let _ = flush_dir_if_supported(dir);
        Outcome::Handled
    }

    fn recover_stranded(
        &self,
        src_dir: &File,
        src_name: &OsStr,
        (home_dir, home_name): (Option<&File>, &OsStr),
        expected: w::StableFileId,
    ) -> Outcome {
        let acc = w::DELETE | w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
        let (h, is_priv) = match self.open_target(src_dir, src_name, false, expected, acc) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Absent,
            Err((r, s)) => return Outcome::Kept(r, s),
        };
        let sid = fmt_sid(expected);
        let Some(home_fd) = home_dir else {
            return Outcome::Kept("missing_home_dir", sid);
        };
        match probe_child(home_fd, home_name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Ok(_) | Err(_) => return Outcome::Kept("restore_conflict", sid),
        }
        if is_priv {
            if w::rename_handle_to(&h, home_fd, home_name, false).is_err() {
                return Outcome::Kept("restore_conflict", sid);
            }
        } else {
            let Ok(stg) = copy_to_staged(&h, self.ops_fd) else {
                return Outcome::Kept("recover_failed", sid);
            };
            if stg
                .publish_into_mode(home_fd, home_name, ReplaceMode::CreateOnly)
                .is_err()
            {
                return Outcome::Kept("restore_conflict", sid);
            }
            let _ = flush_dir_if_supported(home_fd);
            if w::delete_handle(&h).is_err() {
                return Outcome::Kept("recover_failed", sid);
            }
        }
        let _ = flush_dir_if_supported(home_fd);
        let _ = flush_dir_if_supported(src_dir);
        Outcome::Handled
    }

    fn unlock_live_ow(
        &self,
        dir: Option<&File>,
        name: &OsStr,
        expected: w::StableFileId,
    ) -> Outcome {
        let Some(dir_fd) = dir else {
            return Outcome::Absent;
        };
        let acc = w::FILE_GENERIC_READ | w::READ_CONTROL | w::SYNCHRONIZE;
        let h = match open_existing(dir_fd, name, acc, w::SHARE_ALL, Ck::Any) {
            Ok(h) => h,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Outcome::Absent,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if try_recover_empty_dacl_verified(dir_fd, name, false, expected).is_ok() {
                    let _ = flush_dir_if_supported(dir_fd);
                    return Outcome::Handled;
                }
                if probe_child(dir_fd, name)
                    .and_then(|p| w::file_identity(&p)?.stable_id())
                    .is_ok_and(|id| id != expected)
                {
                    return Outcome::Absent;
                }
                return Outcome::Kept("dacl_mismatch", sid_or_nt(self.vol, dir_fd, name, 0));
            }
            Err(_) => return Outcome::Absent,
        };
        let Ok(info) = w::file_identity(&h) else {
            return Outcome::Absent;
        };
        if info.is_dir() || info.stable_id().ok() != Some(expected) {
            return Outcome::Absent;
        }
        let sid = fmt_sid(expected);
        if let Some(reason) = check_info(&info, false, Some(expected)) {
            return Outcome::Kept(reason, sid);
        }
        if verify_private_handle(&h, false, true).is_ok() {
            return Outcome::Absent;
        }
        if verify_ow_locked_security(&h, w::FILE_GENERIC_READ).is_err() {
            return Outcome::Kept("dacl_mismatch", sid);
        }
        let Ok(stg) = copy_to_staged(&h, self.ops_fd) else {
            return Outcome::Kept("recover_failed", sid);
        };
        let same = w::file_identity(&h)
            .is_ok_and(|fi| fi.stable_id().ok() == Some(expected) && fi.links == 1);
        drop(h);
        if !same {
            return Outcome::Kept("identity_mismatch", sid);
        }
        if stg
            .publish_into_mode(dir_fd, name, ReplaceMode::OnlyId(expected))
            .is_err()
        {
            return Outcome::Kept("recover_failed", sid);
        }
        let _ = flush_dir_if_supported(dir_fd);
        Outcome::Handled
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

    fn reconcile_dispose(&mut self, rec: &DisposeRecord, rec_file: &File, stage_fd: &File) {
        let targets = [
            (rec.stage_dir, stage_fd, rec.stage_name.as_str()),
            (rec.claim_dir, self.ops_fd, rec.claim_name.as_str()),
        ];
        for (dir, fd, name) in targets {
            match self.dispose_target(fd, OsStr::new(name), rec.is_dir, rec.id) {
                Outcome::Handled => {
                    self.summary.disposed += 1;
                    self.clear_record(rec_file);
                    return;
                }
                Outcome::Kept(r, s) => {
                    self.note_kept(dir, Some(name), r, &s);
                    return;
                }
                Outcome::Absent => {}
            }
        }
        self.clear_record(rec_file);
    }

    fn reconcile_restore(&mut self, rec: &RestoreRecord, rec_file: &File, dirs: SessionDirs<'_>) {
        let home = (dirs.get(rec.home_dir), OsStr::new(&rec.home_name));
        let claim = if rec.src_dir == OpDir::SessionOps {
            &rec.src_name
        } else {
            &rec.dst_name
        };
        for (dir, name) in [
            (rec.stage_dir, rec.stage_name.as_str()),
            (OpDir::SessionOps, claim),
        ] {
            if let Some(fd) = dirs.get(dir) {
                match self.recover_stranded(fd, OsStr::new(name), home, rec.id) {
                    Outcome::Handled => {
                        self.summary.recovered += 1;
                        self.clear_record(rec_file);
                        return;
                    }
                    Outcome::Kept(r, s) => {
                        self.note_kept(dir, Some(name), r, &s);
                        return;
                    }
                    Outcome::Absent => {}
                }
            }
        }
        for (dir, name) in [
            (rec.src_dir, rec.src_name.as_str()),
            (rec.dst_dir, rec.dst_name.as_str()),
        ] {
            if dir == OpDir::SessionOps {
                continue;
            }
            match self.unlock_live_ow(dirs.get(dir), OsStr::new(name), rec.id) {
                Outcome::Handled => {
                    self.summary.recovered += 1;
                    self.clear_record(rec_file);
                    return;
                }
                Outcome::Kept(r, s) => {
                    self.note_kept(dir, None, r, &s);
                    return;
                }
                Outcome::Absent => {}
            }
        }
        self.clear_record(rec_file);
    }
}

fn open_opt_dir(
    parent: &File,
    name: &str,
    scope: &'static str,
    (vol, id): (u64, i64),
    allow_regular: Option<&Directory>,
    summary: &mut AttachmentSweepSummary,
) -> Result<Option<File>, ()> {
    match open_existing_private_child_dir(parent, OsStr::new(name)) {
        Ok(fd) => Ok(Some(fd)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e)
            if e.kind() == io::ErrorKind::NotADirectory
                && allow_regular.is_some_and(|d| d.entry(OsStr::new(name)).is_ok()) =>
        {
            Ok(None)
        }
        Err(_) => {
            summary.refused_subtrees += 1;
            log_refused(scope, "non_private_or_reparse", &fmt_nt(vol, id));
            Err(())
        }
    }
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
            summary.refused_subtrees += 1;
            log_refused(
                "session",
                "non_private_or_reparse",
                &fmt_nt(d1_vol, enum_id),
            );
            return Ok(());
        }
    };
    if nt_file_index(&d3_fd).ok() != Some(enum_id) {
        summary.refused_subtrees += 1;
        log_refused("session", "identity_mismatch", &fmt_nt(d1_vol, enum_id));
        return Ok(());
    }
    let vol = w::file_identity(&d3_fd)?.stable_id()?.0;
    let d3_dir = Directory::from_open_handle(d3_fd);
    let _staged_lock = match d3_dir.try_lock_staged_exclusive_if_present() {
        Ok(g) => g,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
            summary.skipped_sessions += 1;
            return Ok(());
        }
        Err(_) => {
            summary.refused_subtrees += 1;
            log_refused("session", "staged_lock_invalid", &fmt_nt(vol, enum_id));
            return Ok(());
        }
    };
    let Ok(d4_fd) = open_opt_dir(
        &d3_dir.fd,
        STAGED,
        "staged",
        (vol, enum_id),
        Some(&d3_dir),
        summary,
    ) else {
        return Ok(());
    };
    let Ok(d5_fd) = open_opt_dir(
        &d3_dir.fd,
        OPERATIONS_DIR,
        "session_ops",
        (vol, enum_id),
        None,
        summary,
    ) else {
        return Ok(());
    };
    let ops_ref = d5_fd.as_ref().unwrap_or(&d3_dir.fd);
    let mut ctx = SweepCtx {
        vol,
        ops_fd: ops_ref,
        counted: HashSet::new(),
        summary,
    };
    if let Some(d5) = &d5_fd {
        let Some(records) = ctx.collect_records(OpDir::SessionOps)? else {
            return Ok(());
        };
        let mut parsed = Vec::with_capacity(records.len());
        for (name, id) in records {
            match ctx.open_record(&name, OpDir::SessionOps, id) {
                Ok(v) => parsed.push(v),
                Err((r, s)) => ctx.note_kept(OpDir::SessionOps, None, r, &s),
            }
        }
        parsed.sort_by_key(|(_, p)| match p {
            ParsedRecord::Restore(r) if r.stage_dir != OpDir::SessionOps => 0u8,
            ParsedRecord::Dispose(_) => 1u8,
            ParsedRecord::Restore(_) => 2u8,
        });
        let dirs = SessionDirs {
            d3: &d3_dir.fd,
            d4: d4_fd.as_ref(),
            d5,
        };
        for (rec_file, rec) in parsed {
            match rec {
                ParsedRecord::Dispose(r) => {
                    let sfd = if r.stage_dir == OpDir::Session {
                        &d3_dir.fd
                    } else {
                        d5
                    };
                    ctx.reconcile_dispose(&r, &rec_file, sfd);
                }
                ParsedRecord::Restore(r) => ctx.reconcile_restore(&r, &rec_file, dirs),
            }
        }
    }
    for (dir, fd) in [
        (OpDir::Session, Some(&*d3_dir.fd)),
        (OpDir::Staged, d4_fd.as_ref()),
        (OpDir::SessionOps, d5_fd.as_ref()),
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
    let (root_parent, root_leaf) =
        w::open_parent_and_leaf_no_follow(&std::path::absolute(root_path)?)?;
    if w::file_identity(&home_fd)?.stable_id()? != guard.home_id()
        || w::file_identity(root_parent.dir())?.stable_id()? != guard.home_id()
        || !root_leaf
            .to_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("attachments"))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment startup sweep root did not match locked data root",
        ));
    }
    drop(root_parent);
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

    if let Ok(Some(d2_fd)) = open_opt_dir(
        &d1_fd,
        OPERATIONS_DIR,
        "root_ops",
        (d1_vol, 0),
        None,
        &mut summary,
    ) {
        let vol = w::file_identity(&d2_fd)?.stable_id()?.0;
        let mut ctx = SweepCtx {
            vol,
            ops_fd: &d2_fd,
            counted: HashSet::new(),
            summary: &mut summary,
        };
        if let Some(records) = ctx.collect_records(OpDir::RootOps)? {
            for (name, id) in records {
                match ctx.open_record(&name, OpDir::RootOps, id) {
                    Ok((rf, ParsedRecord::Dispose(r))) => ctx.reconcile_dispose(&r, &rf, &d2_fd),
                    Ok((_, ParsedRecord::Restore(_))) => {
                        ctx.note_kept(OpDir::RootOps, None, "invalid_record", &fmt_nt(vol, id));
                    }
                    Err((r, s)) => ctx.note_kept(OpDir::RootOps, None, r, &s),
                }
            }
            ctx.scan_unrecorded(OpDir::RootOps, &d2_fd)?;
        }
    }

    let mut sessions = Vec::new();
    for_each_dir_child_id(&d1_fd, |name, attrs, fid| {
        if name.eq_ignore_ascii_case(OPERATIONS_DIR) {
            return Ok(ControlFlow::Continue(()));
        }
        if is_leftover_name(name) {
            summary.kept_leftovers += 1;
            log_kept(
                "root",
                "unrecorded_entry",
                &sid_or_nt(d1_vol, &d1_fd, name, fid),
            );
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
        MoveCrashPoint as Cp, arm_move_crash, arm_move_rollback_failure, clear_move_crash,
        clear_move_rollback_failure, create_private_child_dir, create_private_file_new_in,
        create_test_junction, is_simulated_crash, test_apply_sddl,
    };

    const POINTS: [Cp; 5] = [Cp::M0, Cp::M1, Cp::M2, Cp::M3, Cp::M4];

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
    }

    fn run_crash<T>(skip: usize, pt: Cp, f: impl FnOnce() -> io::Result<T>) {
        arm_move_crash(skip, pt);
        let err = f().err().unwrap();
        clear_move_crash();
        assert!(is_simulated_crash(&err));
    }

    fn assert_path_free(logs: &str, home: &Path, extras: &[&str]) {
        assert!(!logs.contains(home.to_string_lossy().as_ref()));
        if let Some(leaf) = home.file_name().and_then(OsStr::to_str) {
            assert!(!logs.contains(leaf));
        }
        assert!(!logs.contains(":\\"));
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
        stage: &str,
    ) -> OpRecordFile {
        let claim = ".claim-00000000-0000-7000-8000-000000000099".to_owned();
        OpRecordFile::write_dispose(
            d2,
            id,
            is_dir,
            (OpDir::RootOps, stage.to_owned()),
            (OpDir::RootOps, claim),
        )
        .unwrap()
    }

    fn ops_count(dir: &Directory) -> usize {
        dir.existing(OsStr::new(".operations"))
            .unwrap()
            .count()
            .unwrap()
    }

    #[tokio::test]
    async fn unrecorded_move_and_claim_entries_are_kept_counted_and_logged_without_paths() {
        let env = Env::new().await;
        let d1 = Directory::prepare_root(env.base.path()).unwrap();
        let d2 = d1.child(".operations").unwrap();
        let (sid, d3) = env.session();
        let (d4, d5) = (d3.child(STAGED).unwrap(), d3.child(".operations").unwrap());
        let mut tracked = Vec::new();
        for (dir, name, body, ow) in [
            (
                &d1,
                ".fleet-move-11111111111111111111111111111111",
                b"d1".as_slice(),
                true,
            ),
            (
                &d2,
                ".fleet-move-33333333333333333333333333333333",
                b"d2",
                false,
            ),
            (
                &d3,
                ".fleet-move-44444444444444444444444444444444",
                b"d3",
                true,
            ),
            (
                &d4,
                ".fleet-move-55555555555555555555555555555555",
                b"d4",
                false,
            ),
            (
                &d5,
                ".fleet-move-66666666666666666666666666666666",
                b"d5",
                true,
            ),
        ] {
            plant_move(dir, name, body, ow);
            let p = dir.path.join(name);
            tracked.push((p.clone(), id_of(&p), Some(body)));
        }
        let d1_dir = ".fleet-move-22222222222222222222222222222222";
        drop(create_private_child_dir(&d1.fd, OsStr::new("seed_dir")).unwrap());
        fs::rename(d1.path.join("seed_dir"), d1.path.join(d1_dir)).unwrap();
        test_apply_sddl(&d1.path.join(d1_dir), "D:P(A;;FR;;;OW)", true);
        tracked.push((d1.path.join(d1_dir), id_of(&d1.path.join(d1_dir)), None));
        for (dir, name, body) in [
            (
                &d1,
                ".claim-00000000-0000-7000-8000-000000000001",
                b"c1".as_slice(),
            ),
            (&d5, ".claim-00000000-0000-7000-8000-000000000002", b"c5"),
        ] {
            create_private_file_new_in(&dir.fd, OsStr::new(name))
                .unwrap()
                .write_all(body)
                .unwrap();
            let p = dir.path.join(name);
            tracked.push((p.clone(), id_of(&p), Some(body)));
        }
        let logs = crate::secrets::log_capture::logs();
        let s = env.sweep();
        let text = logs.text();
        assert_eq!(
            (s.disposed, s.recovered, s.records_cleared, s.kept_leftovers),
            (0, 0, 0, 8)
        );
        assert!(text.contains("unrecorded_entry") && text.contains("stable_id="));
        assert_path_free(&text, env.base.path(), &[&sid.to_string(), d1_dir]);
        for (p, orig, body) in tracked {
            assert!(p.exists() && id_of(&p) == orig);
            if let Some(b) = body {
                assert_eq!(fs::read(&p).unwrap(), b);
            }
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
        assert_eq!(fs::read(norm.path.join(&leaf)).unwrap(), b"copied");
        assert_eq!(ops_count(&norm), 0);

        let root = Directory::prepare_root(env.base.path()).unwrap();
        for pt in POINTS {
            let (_, dir) = env.session();
            let _ = create_file(&dir, "keep.txt", b"sib");
            run_crash(0, pt, || {
                copy_file(File::open(&src).unwrap(), &dir, "fresh.txt")
            });
            let s1 = env.sweep();
            let disp = usize::from(matches!(pt, Cp::M0 | Cp::M1 | Cp::M2));
            assert_eq!(fs::read(dir.path.join("keep.txt")).unwrap(), b"sib");
            assert_eq!(
                (s1.disposed, s1.records_cleared, ops_count(&dir)),
                (disp, 1, 0)
            );
            assert_eq!(dir.path.join("fresh.txt").exists(), disp == 0);

            let (_, dir4) = env.session();
            let t4 = create_file(&dir4, "s4.txt", b"s4");
            run_crash(0, pt, || {
                dir4.with_claim_dispose(OsStr::new("s4.txt"), &t4, &dir4, Claim::discard)
            });
            let s4 = env.sweep();
            let in_ops = usize::from(matches!(pt, Cp::M2 | Cp::M3 | Cp::M4));
            assert_eq!(
                (s4.disposed, s4.records_cleared, ops_count(&dir4)),
                (in_ops, 1, 0)
            );
            assert_eq!(dir4.path.join("s4.txt").exists(), in_ops == 0);

            let (_, dir5) = env.session();
            let t5 = create_file(&dir5, "s5.txt", b"s5");
            run_crash(0, pt, || {
                dir5.claim_in(OsStr::new("s5.txt"), &t5, root.clone(), |c| c.dispose(&t5))
            });
            let s5 = env.sweep();
            assert_eq!(
                (s5.disposed, s5.records_cleared, ops_count(&root)),
                (in_ops, 1, 0)
            );
            assert!(in_ops == 1 || s5.kept_leftovers >= 1);
        }
    }

    #[tokio::test]
    async fn dispose_record_directory_handles_empty_nonempty_and_rollback() {
        let env = Env::new().await;
        let root = Directory::prepare_root(env.base.path()).unwrap();
        let d2 = root.child(".operations").unwrap();

        let (_, se) = env.session();
        let ed = se.child(STAGED).unwrap();
        let etok = EntryToken::from_file(&ed.fd).unwrap();
        drop(ed);
        run_crash(0, Cp::M2, || {
            se.claim_in(OsStr::new(STAGED), &etok, root.clone(), |c| {
                c.dispose(&etok)
            })
        });
        let sa = env.sweep();
        assert_eq!(
            (sa.disposed, sa.records_cleared, d2.count().unwrap()),
            (1, 1, 0)
        );

        let stage = new_stage_name();
        let ne = create_private_child_dir(&d2.fd, OsStr::new("ne_seed")).unwrap();
        drop(create_private_file_new_in(&ne, OsStr::new("inner.txt")).unwrap());
        let ne_id = w::file_identity(&ne).unwrap().stable_id().unwrap();
        drop(ne);
        fs::rename(d2.path.join("ne_seed"), d2.path.join(&stage)).unwrap();
        let rf = root_dispose(&d2, ne_id, true, &stage);
        let logs = crate::secrets::log_capture::logs();
        let sb = env.sweep();
        assert_eq!((sb.disposed, sb.kept_leftovers), (0, 1));
        assert!(logs.text().contains("non_empty_dir"));
        assert_path_free(&logs.text(), env.base.path(), &[&stage, "inner.txt"]);
        assert!(d2.path.join(&stage).join("inner.txt").exists());
        rf.remove().unwrap();
        fs::remove_dir_all(d2.path.join(&stage)).unwrap();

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
        assert_eq!(
            (err.kind(), d2.count().unwrap()),
            (io::ErrorKind::DirectoryNotEmpty, 0)
        );
        assert!(sne.path.join(STAGED).join("keep.txt").exists());
    }

    #[tokio::test]
    async fn restore_record_crash_points_m0_through_m4_for_promote_and_undo() {
        let env = Env::new().await;
        for skip in [0usize, 1usize] {
            for pt in POINTS {
                let (_, dir) = env.session();
                let stg = dir.child(STAGED).unwrap();
                let body = format!("p-{skip}-{pt:?}");
                let tok = create_file(&stg, "up.txt", body.as_bytes());
                run_crash(skip, pt, || {
                    stg.with_claim_restore(
                        OsStr::new("up.txt"),
                        &tok,
                        &dir,
                        OpDir::Staged,
                        OpDir::Session,
                        |e| with_free_name("up.txt", |n| e.move_to(&dir, n.as_ref())),
                    )
                });
                let s = env.sweep();
                assert_eq!((s.kept_leftovers, ops_count(&dir)), (0, 0));
                let pub_live = skip == 1 && matches!(pt, Cp::M3 | Cp::M4);
                let (live, absent) = if pub_live { (&dir, &stg) } else { (&stg, &dir) };
                let exp_rec = usize::from(if pub_live {
                    pt == Cp::M3
                } else {
                    !(skip == 0 && pt == Cp::M0)
                });
                verify_private_handle(&live.entry(OsStr::new("up.txt")).unwrap(), false, true)
                    .unwrap();
                assert_eq!(fs::read(live.path.join("up.txt")).unwrap(), body.as_bytes());
                assert!(!absent.path.join("up.txt").exists());
                assert_eq!(s.recovered, exp_rec);
            }
        }

        let (_, dc) = env.session();
        let sc_dir = dc.child(STAGED).unwrap();
        let tc = create_file(&sc_dir, "rb.txt", b"move-c");
        run_crash(1, Cp::M2, || {
            sc_dir.with_claim_restore(
                OsStr::new("rb.txt"),
                &tc,
                &dc,
                OpDir::Staged,
                OpDir::Session,
                |_| Err::<(), _>(io::Error::other("abort")),
            )
        });
        let sc = env.sweep();
        assert_eq!((sc.recovered, sc.kept_leftovers), (1, 0));
        assert_eq!(fs::read(sc_dir.path.join("rb.txt")).unwrap(), b"move-c");

        for pt in [Cp::M2, Cp::M3] {
            let (_, du) = env.session();
            let su_dir = du.child(STAGED).unwrap();
            let tu = create_file(&du, "sent.txt", b"undo");
            arm_move_crash(1, pt);
            let _ = Undo(vec![Step::Restore {
                dir: du.clone(),
                now: OsString::from("sent.txt"),
                staged: su_dir.clone(),
                was: OsString::from("orig.txt"),
                expected: tu,
            }])
            .apply();
            clear_move_crash();
            let su = env.sweep();
            assert_eq!((su.recovered, su.kept_leftovers), (1, 0));
            let p = if pt == Cp::M2 {
                du.path.join("sent.txt")
            } else {
                su_dir.path.join("orig.txt")
            };
            assert_eq!(fs::read(p).unwrap(), b"undo");
        }

        // Non-simulated post-M1 rollback failures keep op records on disk for startup recovery.
        let (_, da) = env.session();
        let stg_a = da.child(STAGED).unwrap();
        let tok_a = create_file(&stg_a, "rb-a.txt", b"rb-a");
        arm_move_rollback_failure();
        let err_a = stg_a
            .with_claim_restore(
                OsStr::new("rb-a.txt"),
                &tok_a,
                &da,
                OpDir::Staged,
                OpDir::Session,
                |e| e.move_to(&da, OsStr::new("rb-a.txt")),
            )
            .unwrap_err();
        clear_move_rollback_failure();
        assert!(!is_simulated_crash(&err_a) && ops_count(&da) == 1);
        let sa = env.sweep();
        assert_eq!((sa.recovered, sa.kept_leftovers, ops_count(&da)), (1, 0, 0));
        assert_eq!(fs::read(stg_a.path.join("rb-a.txt")).unwrap(), b"rb-a");

        let (_, db) = env.session();
        let stg_b = db.child(STAGED).unwrap();
        let tok_b = create_file(&stg_b, "rb-b.txt", b"rb-b");
        let err_b = stg_b
            .with_claim_restore(
                OsStr::new("rb-b.txt"),
                &tok_b,
                &db,
                OpDir::Staged,
                OpDir::Session,
                |e| {
                    arm_move_rollback_failure();
                    let res = e.move_to(&db, OsStr::new("rb-b.txt"));
                    clear_move_rollback_failure();
                    res
                },
            )
            .unwrap_err();
        assert!(!is_simulated_crash(&err_b) && ops_count(&db) >= 2);
        let sb = env.sweep();
        assert_eq!((sb.recovered, sb.kept_leftovers, ops_count(&db)), (1, 0, 0));
        assert_eq!(fs::read(stg_b.path.join("rb-b.txt")).unwrap(), b"rb-b");
    }

    #[tokio::test]
    async fn restore_record_conflict_keeps_both_files_counted_and_logged_without_paths() {
        let env = Env::new().await;
        let (_, dir) = env.session();
        let stg = dir.child(STAGED).unwrap();
        let tok = create_file(&stg, "c.txt", b"orig");
        run_crash(1, Cp::M2, || {
            stg.with_claim_restore(
                OsStr::new("c.txt"),
                &tok,
                &dir,
                OpDir::Staged,
                OpDir::Session,
                |e| e.move_to(&dir, OsStr::new("c.txt")),
            )
        });
        let _ = create_file(&stg, "c.txt", b"new");
        let new_id = id_of(&stg.path.join("c.txt"));
        let logs = crate::secrets::log_capture::logs();
        let s = env.sweep();
        let text = logs.text();
        assert_eq!((s.recovered, s.disposed, s.kept_leftovers), (0, 0, 1));
        assert!(text.contains("restore_conflict") && text.contains("stable_id="));
        assert_path_free(&text, env.base.path(), &["c.txt"]);
        assert_eq!(id_of(&stg.path.join("c.txt")), new_id);
        assert_eq!(fs::read(stg.path.join("c.txt")).unwrap(), b"new");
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
        let (sa, sb) = (new_stage_name(), new_stage_name());
        plant_move(&d2, &sa, b"swapped", false);
        let ra = id_of(&d2.path.join(&sa));
        let _rfa = root_dispose(&d2, (ra.0, ra.1 ^ 1), false, &sa);

        plant_move(&d2, &sb, b"linked", false);
        let peer = env.base.path().join("peer.txt");
        fs::hard_link(d2.path.join(&sb), &peer).unwrap();
        let _rfb = root_dispose(&d2, id_of(&d2.path.join(&sb)), false, &sb);

        for (name, body) in [
            (
                ".fleet-op-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.json",
                b"{bad".as_slice(),
            ),
            (
                ".fleet-op-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.json",
                br#"{"v":1,"op":"dispose","x":1}"#,
            ),
            (
                ".fleet-op-cccccccccccccccccccccccccccccccc.json",
                &vec![b' '; 5120],
            ),
        ] {
            let mut f = create_private_op_record_in(&d2.fd, OsStr::new(name)).unwrap();
            f.write_all(body).unwrap();
            f.sync_all().unwrap();
        }

        let (_, sj) = env.session();
        let ops_j = sj.path.join(".operations");
        create_test_junction(&ops_j, outside.path());
        let rec_j = d2
            .path
            .join(".fleet-op-dddddddddddddddddddddddddddddddd.json");
        create_test_junction(&rec_j, outside.path());
        let tgt = new_stage_name();
        let tgt_j = d2.path.join(&tgt);
        create_test_junction(&tgt_j, outside.path());
        let _rfj = root_dispose(&d2, id_of(&tgt_j), true, &tgt);

        let logs = crate::secrets::log_capture::logs();
        let s = env.sweep();
        let text = logs.text();
        assert_eq!(
            (
                s.disposed,
                s.records_cleared,
                s.refused_subtrees,
                s.kept_leftovers
            ),
            (0, 0, 1, 7)
        );
        assert!(
            text.contains("identity_mismatch")
                && text.contains("link_count")
                && text.contains("invalid_record")
                && text.contains("reparse_point")
        );
        assert_path_free(&text, env.base.path(), &[&sa, &sb, "canary.txt"]);
        assert_eq!(fs::read(d2.path.join(&sa)).unwrap(), b"swapped");
        assert_eq!(fs::read(d2.path.join(&sb)).unwrap(), b"linked");
        assert_eq!(fs::read(&peer).unwrap(), b"linked");
        assert_eq!(fs::read(&canary).unwrap(), b"keep-canary");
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
        let _ = create_file(&live, "alive.txt", b"alive");
        let _rf = root_dispose(
            &d2,
            id_of(&live.path.join("alive.txt")),
            false,
            &new_stage_name(),
        );

        assert_eq!(
            env.store
                .sweep_startup_leftovers(&other.lock)
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        let g = env.lock.vault_sweep_guard();
        let (v, f) = g.home_id();
        let err = env
            .store
            .sweep_startup_leftovers_with_guard(&g.with_home_id((v, f ^ 1)))
            .unwrap_err();
        assert_eq!(
            (err.kind(), d2.count().unwrap()),
            (io::ErrorKind::PermissionDenied, 1)
        );

        let sa = env.sweep();
        assert_eq!(
            (sa.disposed, sa.records_cleared, d2.count().unwrap()),
            (0, 1, 0)
        );
        assert_eq!(fs::read(live.path.join("alive.txt")).unwrap(), b"alive");

        let (_, busy) = env.session();
        let tok = create_file(&busy, "busy.txt", b"busy");
        run_crash(0, Cp::M2, || {
            busy.with_claim_dispose(OsStr::new("busy.txt"), &tok, &busy, Claim::discard)
        });
        let shared = busy.try_lock_staged_shared().unwrap();
        let sb = env.sweep();
        assert_eq!((sb.skipped_sessions, sb.disposed), (1, 0));
        assert!(ops_count(&busy) > 0);
        drop(shared);
        let sd = env.sweep();
        assert_eq!(
            (sd.skipped_sessions, sd.disposed, sd.records_cleared),
            (0, 1, 1)
        );
        assert_eq!(ops_count(&busy), 0);
        assert!(busy.path.join(".staged.lock").exists());
    }

    #[test]
    fn reserved_name_boundaries_block_internal_names_without_breaking_claim() {
        use std::os::windows::ffi::OsStringExt as _;
        assert!(is_reserved_prefix(OsStr::new(".fleet-op-x.json")));
        assert!(is_reserved_prefix(OsStr::new(".FLEET-OP-X.JSON")));
        assert!(!is_reserved_prefix(OsStr::new(".claim-x")));
        assert!(!is_reserved_prefix(OsStr::new(".operations")));
        let non_utf8_claim = OsString::from_wide(&[
            u16::from(b'.'),
            u16::from(b'c'),
            u16::from(b'l'),
            u16::from(b'a'),
            u16::from(b'i'),
            u16::from(b'm'),
            u16::from(b'-'),
            0xD800,
        ]);
        assert!(is_reserved_user_name(&non_utf8_claim));

        let base = tempfile::tempdir().unwrap();
        let sess = Directory::session(base.path(), SessionId::new()).unwrap();
        let staged = sess.child(STAGED).unwrap();
        let (claim, mut f) = Claim::create(&sess).unwrap();
        f.write_all(b"body").unwrap();
        drop(f);
        for bad in [
            ".fleet-op-x.json",
            ".FLEET-OP-X.JSON",
            ".claim-x",
            ".CLAIM-X",
            ".operations",
            ".OPERATIONS",
            ".staged.lock",
            ".fleet-stage-1",
            ".fleet-move-1",
            "con.txt",
        ] {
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
        staged
            .with_claim_restore(
                OsStr::new("ok.txt"),
                &tok,
                &sess,
                OpDir::Staged,
                OpDir::Session,
                |c| c.move_to(&sess, OsStr::new("ok.txt")),
            )
            .unwrap();
        assert_eq!(fs::read(sess.path.join("ok.txt")).unwrap(), b"ok");
        assert_eq!(ops_count(&sess), 0);
    }
}
