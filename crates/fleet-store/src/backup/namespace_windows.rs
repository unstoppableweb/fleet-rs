//! Windows NTFS private backup namespace with pinned handle-relative operations,
//! exclusive `namespace.lock`, and handle-bound NTFS ADS generation tokens.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Seek as _, Write as _};
use std::os::windows::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fleet_core::win_fs::{
    self, ChildDisposition, ChildKind, FileIdentity, PinnedParent, SHARE_ALL, SHARE_NO_DELETE,
    StableFileId,
};
use fleet_core::win_ipc_acl::{self, verify_private_handle};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Boundary, Identity, LiveFiles, MAX_BYTES, Registry, invalid, parent};
use crate::error::{Result, StoreError};

pub(super) const REMEDY: &str = "recognized interrupted bootstrap resumes when a backup copy is required; unpublished slots resume during bound recovery; if refusal persists, stop all store owners and keep BOTH the root binding and private backup namespace; use a compatible build and supported NTFS volume, or archive the pair together leaving both active names vacant; never remove only one member or overwrite backup data";

const JOURNAL_LIMIT: u64 = 4096;
const ROOT_LIMIT: u64 = MAX_BYTES + JOURNAL_LIMIT;
const GEN_STREAM: &str = "fleet-backup-generation";
const LOCK_NAME: &str = "namespace.lock";
const DOT_GEN: &str = ".generation";
const PROBE_ACC: u32 = win_fs::FILE_READ_ATTRIBUTES | win_fs::READ_CONTROL | win_fs::SYNCHRONIZE;
const RW_ACC: u32 = win_fs::FILE_READ_DATA | win_fs::FILE_WRITE_DATA | PROBE_ACC;
const ROOT_ACC: u32 = win_fs::FILE_READ_DATA | win_fs::FILE_APPEND_DATA | PROBE_ACC;
const DEL_ACC: u32 = win_fs::DELETE | PROBE_ACC;
const READ_CTRL: u32 = win_fs::FILE_GENERIC_READ | win_fs::READ_CONTROL;

#[cfg(test)]
#[derive(Clone, Copy, Eq, PartialEq)]
enum HighFileIdMode {
    Off,
    All,
    Except(StableFileId),
}

const OVERALL_WAIT_CAP: Duration = Duration::from_secs(2);
const STEP_WAIT_BUDGET: Duration = win_ipc_acl::SHARING_RETRY_BUDGET;
#[derive(Clone, Copy)]
struct WaitBudget(Duration, Option<Duration>);
thread_local! {
    static WAIT_BUDGET: Cell<Option<WaitBudget>> = const { Cell::new(None) };
}
struct BudgetScope(u8);
impl Drop for BudgetScope {
    fn drop(&mut self) {
        WAIT_BUDGET.with(|c| match (self.0, c.get()) {
            (1, _) => c.set(None),
            (2, Some(WaitBudget(o, _))) => c.set(Some(WaitBudget(o, None))),
            _ => {}
        });
    }
}
fn with_budget(overall: Option<Duration>, step: Option<Duration>) -> BudgetScope {
    WAIT_BUDGET.with(|c| match c.get() {
        None => {
            let cap = overall.unwrap_or(OVERALL_WAIT_CAP);
            c.set(Some(WaitBudget(cap, step.map(|s| s.min(cap)))));
            BudgetScope(1)
        }
        Some(WaitBudget(o, None)) if step.is_some() => {
            c.set(Some(WaitBudget(o, step.map(|s| s.min(o)))));
            BudgetScope(2)
        }
        Some(_) => BudgetScope(0),
    })
}
pub(super) fn with_migration_wait_budget<T>(f: impl FnOnce() -> T) -> T {
    let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
    f()
}
fn remaining_wait() -> Duration {
    WAIT_BUDGET.with(|c| match c.get() {
        Some(WaitBudget(o, s)) => s.map_or(o, |s| s.min(o)),
        None => STEP_WAIT_BUDGET,
    })
}
fn consume_wait(d: Duration) {
    WAIT_BUDGET.with(|c| {
        c.set(c.get().map(|WaitBudget(o, s)| {
            WaitBudget(o.saturating_sub(d), s.map(|x| x.saturating_sub(d)))
        }));
    });
}
fn spend_wait(delay_ms: &mut u64, pause: &mut impl FnMut(Duration)) -> bool {
    let rem = remaining_wait();
    if rem.is_zero() {
        return false;
    }
    // The initial yield_now() is not charged against the wait budget.
    if *delay_ms == 0 {
        std::thread::yield_now();
        *delay_ms = 1;
        return true;
    }
    let sleep_for = Duration::from_millis(*delay_ms).min(rem);
    let t0 = Instant::now();
    pause(sleep_for);
    consume_wait(t0.elapsed().max(sleep_for));
    *delay_ms = (*delay_ms * 2).min(25);
    !remaining_wait().is_zero()
}

#[cfg(test)]
thread_local! {
    static FORCE_NO_STREAMS: Cell<bool> = const { Cell::new(false) };
    static FORCE_NO_DIR_ADS: Cell<bool> = const { Cell::new(false) };
    static FORCE_REFS_VOLUME: Cell<bool> = const { Cell::new(false) };
    static FORCE_SYNC_DIR_ERR: Cell<Option<&'static str>> = const { Cell::new(None) };
    static FORCE_FILE_SYNC_ERR: Cell<Option<&'static str>> = const { Cell::new(None) };
    static FORCE_SYNC_DELAY_MS: Cell<u64> = const { Cell::new(0) };
    static FORCE_HIGH_FILE_ID: Cell<HighFileIdMode> = const { Cell::new(HighFileIdMode::Off) };
    static ZERO_SLEEP_RETRY: Cell<bool> = const { Cell::new(false) };
    static INJECT_TARGET: Cell<Option<&'static str>> = const { Cell::new(None) };
    static INJECT_OPEN_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static INJECT_ADS_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static INJECT_ADS_READ_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static INJECT_READ_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static INJECT_ANY_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static IN_POST_OPEN_RECHECK: Cell<bool> = const { Cell::new(false) };
    static POST_OPEN_RECHECK_HIT: Cell<bool> = const { Cell::new(false) };
    static INJECT_DELETE_ERR: Cell<(i32, usize)> = const { Cell::new((0, 0)) };
    static OP_ATTEMPTS: Cell<usize> = const { Cell::new(0) };
    static PRE_RETRY_PAUSE_MS: Cell<u64> = const { Cell::new(0) };
    static ON_DELETE_RETRY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static ON_OPEN_RETRY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static ON_DOTGEN_PUBLISH: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static ON_DOTGEN_REOPEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

fn try_mut_op(leaf: &OsStr, op: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    #[cfg(test)]
    {
        OP_ATTEMPTS.with(|c| c.set(c.get() + 1));
        take_injected_os_err(&INJECT_DELETE_ERR, Some(leaf))?;
    }
    let _ = leaf;
    op()
}

fn check_retry_budget(last_err: &mut Option<io::Error>, p: &Path, op: &'static str) -> Result<()> {
    #[cfg(test)]
    if last_err.is_some() {
        let ms = PRE_RETRY_PAUSE_MS.with(|c| c.replace(0));
        if ms > 0 {
            consume_wait(Duration::from_millis(ms));
        }
    }
    if let Some(prev) = last_err.take()
        && remaining_wait().is_zero()
    {
        return Err(error(p, op, prev));
    }
    Ok(())
}

#[cfg(test)]
fn take_injected_os_err(
    slot: &'static std::thread::LocalKey<Cell<(i32, usize)>>,
    leaf: Option<&OsStr>,
) -> io::Result<()> {
    if let Some(want) = INJECT_TARGET.with(Cell::get)
        && leaf != Some(OsStr::new(want))
    {
        return Ok(());
    }
    let code = slot.with(|c| {
        let (code, rem) = c.get();
        if rem > 0 {
            c.set((code, rem - 1));
            Some(code)
        } else {
            None
        }
    });
    match code {
        Some(c) => Err(io::Error::from_raw_os_error(c)),
        None => Ok(()),
    }
}

#[cfg(test)]
fn take_fault(slot: &'static std::thread::LocalKey<Cell<Option<&'static str>>>, op: &str) -> bool {
    slot.with(|c| {
        let hit = c.get().is_some_and(|w| w.is_empty() || w == op);
        if hit {
            c.set(None);
        }
        hit
    })
}
#[cfg(test)]
fn test_sync_delay() {
    let ms = FORCE_SYNC_DELAY_MS.with(Cell::get);
    if ms > 0 {
        std::thread::sleep(Duration::from_millis(ms));
    }
}
fn sync_file(file: &File, path: &Path, op: &'static str) -> Result<()> {
    #[cfg(test)]
    test_sync_delay();
    #[cfg(test)]
    if take_fault(&FORCE_FILE_SYNC_ERR, op) {
        return Err(error(path, op, io::Error::other("injected file sync err")));
    }
    file.sync_all().bctx(path, op)
}
pub(super) fn error(path: &Path, op: &'static str, reason: impl std::fmt::Display) -> StoreError {
    StoreError::Backup {
        path: path.to_owned(),
        operation: op,
        reason: reason.to_string(),
        remedy: REMEDY,
    }
}
fn fail<T>(path: &Path, op: &'static str, msg: &'static str) -> Result<T> {
    Err(error(path, op, msg))
}
trait BackupCtx<T> {
    fn bctx(self, path: &Path, op: &'static str) -> Result<T>;
}
impl<T, E: std::fmt::Display> BackupCtx<T> for std::result::Result<T, E> {
    fn bctx(self, path: &Path, op: &'static str) -> Result<T> {
        self.map_err(|e| error(path, op, e))
    }
}
pub(super) fn sync(file: &File) -> io::Result<()> {
    file.sync_all()
}
const OE: ChildDisposition = ChildDisposition::OpenExisting;
const MAX_SHARING_ATTEMPTS: usize = 16;

fn is_sharing_conflict(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(32 | 33))
}

fn pause_wait(d: Duration) {
    #[cfg(test)]
    if ZERO_SLEEP_RETRY.with(Cell::get) {
        return;
    }
    std::thread::sleep(d);
}

fn retry_sharing_with<T>(
    step_cap: Duration,
    max_attempts: usize,
    mut pause: impl FnMut(Duration),
    mut op: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let _step = with_budget(None, Some(step_cap));
    let (mut attempts, mut delay_ms) = (0usize, 0u64);
    loop {
        attempts += 1;
        match op() {
            Ok(v) => return Ok(v),
            Err(err) if is_sharing_conflict(&err) && attempts < max_attempts => {
                if !spend_wait(&mut delay_ms, &mut pause) {
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
}

fn retry_sharing_open<T>(op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    retry_sharing_with(STEP_WAIT_BUDGET, MAX_SHARING_ATTEMPTS, pause_wait, op)
}

fn open_file(dir: &File, name: impl AsRef<OsStr>, acc: u32, share: u32) -> io::Result<File> {
    let leaf = name.as_ref();
    retry_sharing_open(|| {
        #[cfg(test)]
        if let Err(err) = take_injected_os_err(&INJECT_OPEN_ERR, Some(leaf)) {
            if let Some(cb) = ON_OPEN_RETRY.with(|c| c.borrow_mut().take()) {
                cb();
            }
            return Err(err);
        }
        win_fs::open_child_no_follow(dir, leaf, acc, share, OE, ChildKind::File)
    })
}
fn open_dir(dir: &File, name: impl AsRef<OsStr>, share: u32) -> io::Result<File> {
    let (leaf, acc) = (name.as_ref(), win_fs::DIR_READ_ACCESS);
    retry_sharing_open(|| {
        win_fs::open_child_no_follow(dir, leaf, acc, share, OE, ChildKind::Directory)
    })
}
fn open_any(dir: &File, name: impl AsRef<OsStr>, acc: u32) -> io::Result<File> {
    let leaf = name.as_ref();
    retry_sharing_open(|| {
        #[cfg(test)]
        if IN_POST_OPEN_RECHECK.with(Cell::get) {
            POST_OPEN_RECHECK_HIT.with(|c| c.set(true));
            take_injected_os_err(&INJECT_ANY_ERR, Some(leaf))?;
        }
        win_fs::open_child_no_follow(dir, leaf, acc, SHARE_ALL, OE, ChildKind::Any)
    })
}
fn create_child(dir: &File, name: impl AsRef<OsStr>, acc: u32, share: u32) -> io::Result<File> {
    let leaf = name.as_ref();
    retry_sharing_open(|| win_ipc_acl::create_private_child_file_in(dir, leaf, acc, share))
}

const REFS_UNSUPPORTED: &str = "the backup folder is on ReFS; move the data folder to NTFS";

fn is_refs_volume(handle: &File) -> io::Result<bool> {
    #[cfg(test)]
    if FORCE_REFS_VOLUME.with(Cell::get) {
        return Ok(true);
    }
    win_fs::volume_is_refs(handle)
}

pub(super) fn refs_unsupported_err() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, REFS_UNSUPPORTED)
}

fn require_not_refs(handle: &File) -> io::Result<()> {
    if is_refs_volume(handle)? {
        return Err(refs_unsupported_err());
    }
    Ok(())
}

fn stable_id_of(file: &File) -> io::Result<StableFileId> {
    let stable = win_fs::file_identity(file)?.stable_id()?;
    #[cfg(test)]
    let stable = match FORCE_HIGH_FILE_ID.with(Cell::get) {
        HighFileIdMode::All => (stable.0, stable.1 | (1u128 << 64)),
        HighFileIdMode::Except(parent) if stable != parent => (stable.0, stable.1 | (1u128 << 64)),
        HighFileIdMode::Off | HighFileIdMode::Except(_) => stable,
    };
    Ok(stable)
}

fn id_from_stable(stable: win_fs::StableFileId) -> io::Result<Identity> {
    let inode = u64::try_from(stable.1)
        .map_err(|_| io::Error::new(io::ErrorKind::Unsupported, REFS_UNSUPPORTED))?;
    Ok(Identity {
        device: stable.0,
        inode,
        generation: None,
    })
}

fn handle_identity(file: &File) -> io::Result<(StableFileId, Identity)> {
    let stable = stable_id_of(file)?;
    Ok((stable, id_from_stable(stable)?))
}
fn require_named_streams(handle: &File) -> io::Result<()> {
    #[cfg(test)]
    let supported =
        !FORCE_NO_STREAMS.with(Cell::get) && win_fs::volume_supports_named_streams(handle)?;
    #[cfg(not(test))]
    let supported = win_fs::volume_supports_named_streams(handle)?;
    if !supported {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "volume lacks named streams",
        ));
    }
    Ok(())
}
fn encode_generation(token: Uuid) -> [u8; 17] {
    let mut b = [2u8; 17];
    b[1..].copy_from_slice(token.as_bytes());
    b
}
fn decode_generation(b: &[u8]) -> Option<Uuid> {
    (b.len() == 17 && b[0] == 2).then(|| Uuid::from_bytes(b[1..17].try_into().unwrap_or([0; 16])))
}
fn classify_generation(b: &[u8]) -> io::Result<DirGen> {
    if let Some(id) = decode_generation(b) {
        Ok(DirGen::Valid(id))
    } else if b.is_empty() || (b.len() < 17 && b[0] == 2) {
        Ok(DirGen::Incomplete(None))
    } else {
        Err(invalid("malformed ownership generation"))
    }
}
fn open_ads_once(handle: &File, is_dir: bool, acc: u32, create_new: bool) -> io::Result<File> {
    #[cfg(test)]
    if is_dir && FORCE_NO_DIR_ADS.with(Cell::get) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "dir streams unsupported",
        ));
    }
    #[cfg(test)]
    if !is_dir {
        take_injected_os_err(&INJECT_ADS_ERR, Some(OsStr::new("file-ads")))?;
    }
    let _ = is_dir;
    win_fs::open_handle_ads(handle, GEN_STREAM, acc, SHARE_ALL, create_new)
}
fn open_ads(handle: &File, is_dir: bool, acc: u32, create_new: bool) -> io::Result<File> {
    retry_sharing_open(|| open_ads_once(handle, is_dir, acc, create_new))
}
fn read_ads_bytes(handle: &File, is_dir: bool) -> io::Result<Option<Vec<u8>>> {
    retry_sharing_open(|| {
        let s = match open_ads_once(handle, is_dir, win_fs::FILE_READ_DATA, false) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut buf = Vec::with_capacity(18);
        s.take(18).read_to_end(&mut buf)?;
        #[cfg(test)]
        if !is_dir {
            take_injected_os_err(&INJECT_ADS_READ_ERR, Some(OsStr::new("file-ads")))?;
        }
        Ok(Some(buf))
    })
}
fn read_ads_generation(handle: &File, is_dir: bool) -> io::Result<Option<Uuid>> {
    Ok(read_ads_bytes(handle, is_dir)?.and_then(|b| decode_generation(&b)))
}
fn stamp_ads(handle: &File, is_dir: bool, token: Uuid, recover: bool) -> io::Result<()> {
    let acc = win_fs::FILE_WRITE_DATA | if recover { win_fs::FILE_READ_DATA } else { 0 };
    let mut s = open_ads(handle, is_dir, acc, !recover)?;
    if recover {
        if !matches!(
            classify_generation(&read_bounded_from_zero(&s, 18)?)?,
            DirGen::Incomplete(_)
        ) {
            return Err(invalid("existing generation is not incomplete"));
        }
        s.set_len(0)?;
        s.rewind()?;
    }
    s.write_all(&encode_generation(token))?;
    s.sync_all()
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DirGen {
    Missing,
    Valid(Uuid),
    Incomplete(Option<StableFileId>),
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DirGenMode {
    Ads,
    DotGeneration,
}

fn inspect_dir_generation(dir: &File, live: &LiveFiles) -> io::Result<(DirGen, DirGenMode)> {
    match read_ads_bytes(dir, true) {
        Ok(bytes) => {
            let acc = win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE;
            if !matches!(open_any(dir, DOT_GEN, acc), Err(ref e) if e.kind() == io::ErrorKind::NotFound)
            {
                return Err(invalid("unexpected .generation on ADS-capable volume"));
            }
            let state = match bytes {
                None => DirGen::Missing,
                Some(b) => classify_generation(&b)?,
            };
            Ok((state, DirGenMode::Ads))
        }
        Err(e) if e.kind() == io::ErrorKind::Unsupported => {
            let file = match open_file(dir, DOT_GEN, READ_CTRL, SHARE_ALL) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok((DirGen::Missing, DirGenMode::DotGeneration));
                }
                Err(e) => return Err(e),
            };
            verify_private_handle(&file, false)?;
            let (dot_stable, dot_id) = handle_identity(&file)?;
            if live.protects(dot_id)? {
                return Err(invalid(".generation aliases live file"));
            }
            let b = read_bounded_from_zero(&file, 18)?;
            let state = match classify_generation(&b)? {
                DirGen::Incomplete(_) => DirGen::Incomplete(Some(dot_stable)),
                other => other,
            };
            Ok((state, DirGenMode::DotGeneration))
        }
        Err(e) => Err(e),
    }
}

fn sync_lock(lock: &LockedNamespace, path: &Path, op: &'static str) -> Result<()> {
    #[cfg(test)]
    test_sync_delay();
    #[cfg(test)]
    if take_fault(&FORCE_SYNC_DIR_ERR, op) {
        return Err(error(path, op, io::Error::other("injected dir sync err")));
    }
    lock.file.sync_all().bctx(path, op)
}

fn sync_dir_generation(
    dir: &File,
    m: DirGenMode,
    exp: Uuid,
    p: &Path,
    lk: &LockedNamespace,
    live: &LiveFiles,
) -> Result<()> {
    let (h, sp, op) = match m {
        DirGenMode::Ads => {
            let acc = win_fs::FILE_READ_DATA | win_fs::FILE_WRITE_DATA;
            (
                open_ads(dir, true, acc, false).bctx(p, "reopen dir gen")?,
                p.to_path_buf(),
                "sync directory generation stream",
            )
        }
        DirGenMode::DotGeneration => {
            let (gp, acc) = (p.join(DOT_GEN), win_fs::FILE_WRITE_DATA | READ_CTRL);
            let (f, _, _, _) = open_verified_file(dir, p, OsStr::new(DOT_GEN), acc, live)?
                .ok_or_else(|| error(&gp, "reopen .generation", "missing"))?;
            (f, gp, "sync .generation")
        }
    };
    let b = read_bounded_from_zero(&h, 18).bctx(&sp, "read dir gen")?;
    if classify_generation(&b).bctx(&sp, "verify dir gen")? != DirGen::Valid(exp) {
        return fail(&sp, "verify dir gen", "generation changed");
    }
    sync_file(&h, &sp, op)?;
    sync_lock(lk, p, "sync directory generation")
}
type Hook<'a> = &'a mut dyn FnMut(Boundary, &Path) -> Result<()>;
fn stamp_dir_generation(
    dir: &File,
    m: DirGenMode,
    prior: DirGen,
    p: &Path,
    lock: &LockedNamespace,
    live: &LiveFiles,
    hook: Hook<'_>,
) -> Result<Identity> {
    let token = Uuid::now_v7();
    let mut id = id_from_stable(stable_id_of(dir).bctx(p, "ns id")?)?;
    match m {
        DirGenMode::Ads => stamp_ads(dir, true, token, matches!(prior, DirGen::Incomplete(_)))
            .bctx(p, "stamp dir generation")?,
        DirGenMode::DotGeneration => {
            let (gp, np) = (p.join(DOT_GEN), p.join("registry.next"));
            if let Some((old, _, _, _)) =
                open_verified_file(dir, p, OsStr::new("registry.next"), DEL_ACC, live)?
            {
                retry_sharing_open(|| {
                    try_mut_op(OsStr::new("registry.next"), || win_fs::delete_handle(&old))
                })
                .bctx(&np, "reclaim .generation scratch")?;
                drop(old);
            }
            let rw = win_fs::FILE_READ_DATA | win_fs::FILE_WRITE_DATA;
            let mut f = create_child(dir, "registry.next", rw, SHARE_ALL).bctx(&np, "stage gen")?;
            let staged_id = stable_id_of(&f).bctx(&np, "stat gen scratch")?;
            f.write_all(&encode_generation(token))
                .bctx(&np, "write gen scratch")?;
            sync_file(&f, &np, "sync gen scratch")?;
            drop(f);
            let (del_h, _, cur_id, _) =
                open_verified_file(dir, p, OsStr::new("registry.next"), DEL_ACC, live)?
                    .ok_or_else(|| error(&np, "reopen gen scratch", "missing"))?;
            if cur_id != staged_id {
                return fail(&np, "verify gen scratch", "scratch changed");
            }
            if let DirGen::Incomplete(expected_id) = prior {
                let Some(expected_id) = expected_id else {
                    return fail(&gp, "verify incomplete .generation", "missing id");
                };
                #[cfg(test)]
                if let Some(cb) = ON_DOTGEN_REOPEN.with(|c| c.borrow_mut().take()) {
                    cb();
                }
                let (dot, acc) = (OsStr::new(DOT_GEN), DEL_ACC | win_fs::FILE_READ_DATA);
                let Some((cur_f, _, cur_dot_id, _)) =
                    open_verified_file_with(dir, p, dot, acc, SHARE_NO_DELETE, live)?
                else {
                    return fail(&gp, "verify incomplete .generation", "missing");
                };
                if cur_dot_id != expected_id {
                    return fail(&gp, "verify incomplete .generation", ".generation changed");
                }
                let cur_b = read_bounded_from_zero(&cur_f, 18).bctx(&gp, "read .generation")?;
                let kind = classify_generation(&cur_b).bctx(&gp, "classify .generation")?;
                if !matches!(kind, DirGen::Incomplete(_)) {
                    return fail(&gp, "verify incomplete .generation", "not incomplete");
                }
                if stable_at(dir, DOT_GEN).bctx(&gp, "recheck .generation")? != Some(cur_dot_id) {
                    return fail(&gp, "recheck .generation", ".generation changed");
                }
                retry_sharing_open(|| try_mut_op(dot, || win_fs::delete_handle(&cur_f)))
                    .bctx(&gp, "remove incomplete .generation")?;
                drop(cur_f);
            }
            #[cfg(test)]
            if let Some(cb) = ON_DOTGEN_PUBLISH.with(|c| c.borrow_mut().take()) {
                cb();
            }
            retry_sharing_open(|| {
                try_mut_op(OsStr::new(DOT_GEN), || {
                    win_fs::rename_handle_to(&del_h, dir, OsStr::new(DOT_GEN), false)
                })
            })
            .bctx(&gp, "publish .generation")?;
            drop(del_h);
        }
    }
    sync_lock(lock, p, "sync directory generation")?;
    hook(Boundary::GenerationWritten, p)?;
    id.generation = Some(token);
    Ok(id)
}
fn candidate_identity(file: &File) -> io::Result<(StableFileId, Identity)> {
    let (stable, mut id) = handle_identity(file)?;
    id.generation = read_ads_generation(file, false)?;
    Ok((stable, id))
}
fn stamp_file(file: &File, path: &Path, hook: Hook<'_>) -> Result<Identity> {
    let token = Uuid::now_v7();
    stamp_ads(file, false, token, false).bctx(path, "stamp ownership generation")?;
    hook(Boundary::GenerationWritten, path)?;
    sync(file).bctx(path, "sync stamped file")?;
    let mut id = id_from_stable(stable_id_of(file).bctx(path, "read stamped id")?)?;
    id.generation = Some(token);
    Ok(id)
}
fn is_transient_win_io(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(5 | 32 | 33))
}

fn step_backoff(delay_ms: &mut u64) -> bool {
    spend_wait(delay_ms, &mut pause_wait)
}

/// Resolves a live database or sidecar path on local disk following symlinks/junctions
/// (matching Unix `fs::metadata`/`getxattr`) without disturbing SQLite locks.
fn open_live_follow(path: &Path) -> io::Result<Option<File>> {
    let _step = with_budget(None, Some(STEP_WAIT_BUDGET));
    let (mut opt, mut delay_ms) = (OpenOptions::new(), 0u64);
    opt.access_mode(win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE)
        .share_mode(SHARE_ALL)
        .custom_flags(0x0200_0000); // FILE_FLAG_BACKUP_SEMANTICS
    let file = loop {
        match opt.open(path) {
            Ok(f) => break f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) if is_transient_win_io(&e) && step_backoff(&mut delay_ms) => {}
            Err(e) => return Err(e),
        }
    };
    win_fs::ensure_handle_on_local_disk(&file)?;
    Ok(Some(file))
}

pub(super) type LiveId = StableFileId;

pub(super) fn path_live_id(path: &Path) -> io::Result<Option<LiveId>> {
    open_live_follow(path)?
        .map(|f| stable_id_of(&f))
        .transpose()
}

pub(super) fn probe_live_path(path: &Path) -> io::Result<Option<(LiveId, bool)>> {
    open_live_follow(path)?
        .map(|f| Ok((stable_id_of(&f)?, is_refs_volume(&f).unwrap_or(false))))
        .transpose()
}

pub(super) fn live_id_matches(live: LiveId, identity: Identity) -> bool {
    live.0 == identity.device && live.1 == u128::from(identity.inode)
}

pub(super) fn live_generation(path: &Path) -> io::Result<Option<Uuid>> {
    let Some(file) = open_live_follow(path)? else {
        return Ok(None);
    };
    if win_fs::file_identity(&file)?.is_dir() {
        return Ok(None);
    }
    read_ads_generation(&file, false)
}

fn read_bounded_from_zero(file: &File, limit: u64) -> io::Result<Vec<u8>> {
    retry_sharing_open(|| {
        let (mut out, mut chunk, mut offset) = (Vec::new(), [0u8; 8192], 0u64);
        while let n @ 1.. = file.seek_read(&mut chunk, offset)? {
            offset = offset.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
            if out.len().saturating_add(n) > usize::try_from(limit).unwrap_or(usize::MAX) {
                return Err(invalid("backup metadata exceeds size limit"));
            }
            out.extend_from_slice(&chunk[..n]);
        }
        #[cfg(test)]
        take_injected_os_err(&INJECT_READ_ERR, None)?;
        Ok(out)
    })
}

fn stable_at(dir: &File, n: impl AsRef<OsStr>) -> io::Result<Option<StableFileId>> {
    let acc = win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE;
    match open_any(dir, n, acc) {
        Ok(f) => Ok(Some(stable_id_of(&f)?)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
fn identity_at(dir: &File, n: impl AsRef<OsStr>) -> io::Result<Option<(StableFileId, Identity)>> {
    let Some(stable) = stable_at(dir, n)? else {
        return Ok(None);
    };
    Ok(Some((stable, id_from_stable(stable)?)))
}
fn live_at(dir: &File, name: impl AsRef<OsStr>, live: &LiveFiles) -> io::Result<bool> {
    stable_at(dir, name)?.map_or(Ok(false), |s| live.protects_stable(s))
}
fn exclude_live_at(dir: &File, name: impl AsRef<OsStr>, live: &LiveFiles) -> io::Result<()> {
    if live_at(dir, name, live)? {
        return Err(invalid("target aliases live database or sidecar"));
    }
    Ok(())
}

fn normalize_v1_provenance(first: &mut serde_json::Value) {
    let Some(entries) = first
        .get_mut("entries")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return;
    };
    for o in entries
        .iter_mut()
        .filter_map(serde_json::Value::as_object_mut)
    {
        o.entry("provenance").or_insert_with(|| "protected".into());
    }
}

fn validate_v1_prefix(bytes: &[u8]) -> io::Result<()> {
    let mut stream = serde_json::Deserializer::from_slice(bytes).into_iter::<serde_json::Value>();
    let mut first = stream.next().ok_or_else(|| invalid("empty v1 archive"))??;
    if first.get("format").and_then(serde_json::Value::as_u64) != Some(1) || stream.next().is_some()
    {
        return Err(invalid("v1 archive invalid or trailing"));
    }
    normalize_v1_provenance(&mut first);
    serde_json::from_value::<Registry>(first)
        .map_err(|_| invalid("bad v1 archive"))?
        .validate()
}

fn parse_root_binding(
    bytes: &[u8],
    has_root: bool,
    pdir: &File,
    dir_name: &OsStr,
    dir_path: &Path,
    rp: &Path,
) -> Result<(Option<Binding>, Option<Vec<u8>>)> {
    let (max, mut v1) = (usize::try_from(MAX_BYTES).unwrap_or(usize::MAX), None);
    let binding = if bytes.is_empty() {
        if has_root && stable_at(pdir, dir_name).bctx(dir_path, "dir")?.is_none() {
            return fail(rp, "parse root binding", "empty root without bootstrap dir");
        }
        None
    } else {
        let mut s = serde_json::Deserializer::from_slice(bytes).into_iter::<serde_json::Value>();
        let mut first = s
            .next()
            .ok_or_else(|| error(rp, "parse root", "empty"))?
            .bctx(rp, "root")?;
        let off = s.byte_offset();
        if first.get("format").and_then(serde_json::Value::as_u64) == Some(1) {
            normalize_v1_provenance(&mut first);
            serde_json::from_value::<Registry>(first)
                .bctx(rp, "v1")?
                .validate()
                .bctx(rp, "v1")?;
            if off > max {
                return fail(rp, "read v1 prefix", "oversized format1 registry");
            }
            match s.next() {
                None => {
                    if bytes.len() > max {
                        return fail(rp, "read v1 prefix", "oversized format1 registry");
                    }
                    v1 = Some(bytes.to_vec());
                    None
                }
                Some(val) => {
                    let m: Binding =
                        serde_json::from_value(val.bctx(rp, "marker")?).bctx(rp, "marker")?;
                    if s.next().is_some() {
                        return fail(rp, "parse marker", "expected one appended marker");
                    }
                    Some(m)
                }
            }
        } else {
            let m: Binding = serde_json::from_value(first).bctx(rp, "parse root binding")?;
            if s.next().is_some() {
                return fail(rp, "parse root binding", "unexpected trailing metadata");
            }
            Some(m)
        }
    };
    if binding
        .as_ref()
        .is_some_and(|b| b.format != 2 || b.namespace.generation.is_none())
    {
        return fail(rp, "validate format", "unsupported backup format");
    }
    Ok((binding, v1))
}

fn open_verified_file(
    dir: &File,
    path: &Path,
    name: &OsStr,
    acc: u32,
    live: &LiveFiles,
) -> Result<Option<(File, FileIdentity, StableFileId, Identity)>> {
    open_verified_file_with(dir, path, name, acc, SHARE_ALL, live)
}

fn open_verified_file_with(
    dir: &File,
    path: &Path,
    name: &OsStr,
    acc: u32,
    share: u32,
    live: &LiveFiles,
) -> Result<Option<(File, FileIdentity, StableFileId, Identity)>> {
    let _step = with_budget(None, Some(STEP_WAIT_BUDGET));
    let ep = path.join(name);
    exclude_live_at(dir, name, live).bctx(&ep, "exclude live file")?;
    let file = match open_file(dir, name, acc, share) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(error(&ep, "open managed file", e)),
    };
    verify_private_handle(&file, false).bctx(&ep, "validate managed file")?;
    let fid = win_fs::file_identity(&file).bctx(&ep, "read managed metadata")?;
    let stable = fid.stable_id().bctx(&ep, "read managed file id")?;
    let mut id = id_from_stable(stable)?;
    id.generation = read_ads_generation(&file, false).bctx(&ep, "read managed gen")?;
    #[cfg(test)]
    let recheck = tests::set_flag(&IN_POST_OPEN_RECHECK);
    let fresh = stable_at(dir, name).bctx(&ep, "recheck")?;
    #[cfg(test)]
    drop(recheck);
    if live.protects(id).bctx(&ep, "exclude live file")? || fresh != Some(stable) {
        return fail(&ep, "verify managed file", "path changed/live alias");
    }
    Ok(Some((file, fid, stable, id)))
}

fn read_private_bytes(
    dir: &File,
    path: &Path,
    name: &str,
    limit: u64,
    live: &LiveFiles,
) -> Result<Option<(Vec<u8>, Identity)>> {
    let fp = path.join(name);
    let Some((file, _, stable, id)) =
        open_verified_file(dir, path, OsStr::new(name), READ_CTRL, live)?
    else {
        return Ok(None);
    };
    if id.generation.is_none() {
        return fail(&fp, "read bootstrap gen", "missing ownership generation");
    }
    let bytes = read_bounded_from_zero(&file, limit).bctx(&fp, "read bootstrap file")?;
    let fresh = identity_at(dir, name).bctx(&fp, "recheck")?.map(|(s, _)| s);
    if live.protects(id).bctx(&fp, "live")? || fresh != Some(stable) {
        return fail(&fp, "verify read file", "path changed/live alias");
    }
    Ok(Some((bytes, id)))
}

fn read_pending_marker(dir: &File, path: &Path, live: &LiveFiles) -> Result<Option<Vec<u8>>> {
    let Some((bytes, _)) = read_private_bytes(dir, path, "binding.pending", JOURNAL_LIMIT, live)?
    else {
        return Ok(None);
    };
    let jp = path.join("binding.pending");
    let Some(json) = bytes.strip_prefix(b"\n") else {
        return fail(&jp, "parse binding journal", "missing leading newline");
    };
    let binding: Binding = serde_json::from_slice(json).bctx(&jp, "parse binding journal")?;
    let (dir_gen, _) = inspect_dir_generation(dir, live).bctx(path, "read journal dir gen")?;
    let mut dir_id = id_from_stable(stable_id_of(dir).bctx(path, "read journal dir id")?)?;
    dir_id.generation = match dir_gen {
        DirGen::Valid(token) => Some(token),
        DirGen::Missing | DirGen::Incomplete(_) => None,
    };
    if binding.format != 2 || !binding.namespace.same_generation(dir_id) {
        return fail(&jp, "validate binding journal", "namespace gen mismatch");
    }
    Ok(Some(bytes))
}

fn read_journal_v1(dir: &File, path: &Path, live: &LiveFiles) -> Result<Option<Vec<u8>>> {
    let v1 = read_private_bytes(dir, path, "legacy-v1.json", MAX_BYTES, live)?.map(|(b, _)| b);
    if let Some(prefix) = &v1 {
        validate_v1_prefix(prefix).bctx(&path.join("legacy-v1.json"), "validate v1 prefix")?;
    }
    Ok(v1)
}
fn require_empty_bootstrap_registry(dir: &File, path: &Path, live: &LiveFiles) -> Result<()> {
    let (reg, _) = read_private_bytes(dir, path, "registry.json", MAX_BYTES, live)?
        .ok_or_else(|| error(path, "validate binding plan", "missing bootstrap registry"))?;
    validate_empty_registry(&reg).bctx(path, "validate binding plan")
}
fn expected_root(v1: Option<&[u8]>, marker: &[u8]) -> Vec<u8> {
    let mut expected = v1.unwrap_or_default().to_vec();
    expected.extend_from_slice(marker);
    expected
}
fn validate_empty_registry(bytes: &[u8]) -> io::Result<()> {
    let r: Registry = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    let empty =
        r.entries.is_empty() && r.pin.is_none() && !r.prune_pending && r.prune_plan.is_none();
    if r.format != 2 || !empty {
        return Err(invalid("bootstrap registry is not empty format2"));
    }
    r.validate()
}
fn validate_unbound(
    dir: &File,
    path: &Path,
    m: DirGenMode,
    v1: Option<&[u8]>,
    l: &LiveFiles,
) -> Result<()> {
    const OK: &[&str] = &[
        "registry.json",
        "registry.next",
        "stage",
        "legacy-v1.json",
        "binding.pending",
        LOCK_NAME,
    ];
    let mut entries = Vec::new();
    win_fs::visit_dir_entries(dir, |name, attrs| {
        entries.push((name.clone(), attrs));
        true
    })
    .bctx(path, "read bootstrap dir")?;
    let bad = win_fs::FILE_ATTRIBUTE_DIRECTORY | win_fs::FILE_ATTRIBUTE_REPARSE_POINT;
    for (name, attrs) in entries {
        let ep = path.join(&name);
        if (attrs & bad) != 0 {
            return fail(&ep, "validate bootstrap entry", "unexpected dir or reparse");
        }
        let Some(ns) = name.to_str() else {
            return fail(&ep, "validate bootstrap entry", "non-UTF-8 entry");
        };
        if !(OK.contains(&ns) || (m == DirGenMode::DotGeneration && ns == DOT_GEN)) {
            return fail(&ep, "validate bootstrap entry", "unknown unbound entry");
        }
        let (file, fid, _, id) = open_verified_file(dir, path, &name, READ_CTRL, l)?
            .ok_or_else(|| error(&ep, "open bootstrap", "entry disappeared"))?;
        match ns {
            "binding.pending" => {
                read_pending_marker(dir, path, l)?
                    .ok_or_else(|| error(path, "validate journal", "journal disappeared"))?;
            }
            "registry.json" => {
                if id.generation.is_none() {
                    return fail(&ep, "read bootstrap registry gen", "missing generation");
                }
                let b = read_bounded_from_zero(&file, MAX_BYTES).bctx(&ep, "read registry")?;
                validate_empty_registry(&b).bctx(&ep, "validate bootstrap registry")?;
            }
            "legacy-v1.json" => {
                let b = read_bounded_from_zero(&file, MAX_BYTES).bctx(&ep, "read v1 archive")?;
                if v1 != Some(b.as_slice()) {
                    return fail(&ep, "validate v1 archive", "archive differs from root");
                }
            }
            "stage" if fid.size != 0 => return fail(&ep, "validate stage", "stage non-empty"),
            LOCK_NAME if fid.size != 0 => return fail(&ep, "validate lock", "lock non-empty"),
            _ => {}
        }
    }
    Ok(())
}

struct Pin<'a>(&'a PinnedParent, &'a Path, StableFileId, &'a OsStr);

fn verify_pins(pin: &Pin<'_>, dir: &File) -> io::Result<()> {
    retry_sharing_open(|| win_ipc_acl::verify_trusted_parent_dir(pin.0.dir()))?;
    if stable_id_of(&retry_sharing_open(|| {
        win_fs::open_dir_walk_no_follow(pin.1)
    })?)?
        != pin.2
    {
        return Err(invalid("parent directory replaced"));
    }
    let dir_stable = stable_id_of(dir)?;
    if dir_stable.0 != pin.2.0 {
        return Err(invalid("namespace directory on another volume"));
    }
    if stable_id_of(&open_dir(pin.0.dir(), pin.3, SHARE_ALL)?)? != dir_stable {
        return Err(invalid("namespace directory replaced"));
    }
    Ok(())
}

fn verify_ns_dir(dir: &File, path: &Path, pvol: u64) -> Result<(StableFileId, Identity)> {
    verify_private_handle(dir, true).bctx(path, "validate namespace")?;
    win_fs::ensure_handle_on_local_disk(dir).bctx(path, "check namespace disk")?;
    require_named_streams(dir).bctx(path, "check namespace named streams")?;
    let stable = stable_id_of(dir).bctx(path, "read ns id")?;
    if stable.0 != pvol {
        return fail(path, "validate namespace volume", "namespace on other vol");
    }
    Ok((stable, id_from_stable(stable)?))
}

fn probe_rootless(pin: &Pin<'_>, path: &Path, live: &LiveFiles) -> Result<()> {
    let dir = match open_dir(pin.0.dir(), pin.3, SHARE_NO_DELETE) {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(error(path, "pin rootless namespace", e)),
    };
    let _ = verify_ns_dir(&dir, path, pin.2.0)?;
    let _lock = LockedNamespace::acquire(&dir, false, live).bctx(path, "acquire rootless lock")?;
    verify_pins(pin, &dir).bctx(path, "verify pins")?;
    let (_, mode) = inspect_dir_generation(&dir, live).bctx(path, "inspect rootless gen")?;
    let v1 = if read_pending_marker(&dir, path, live)?.is_some() {
        let v1 = read_journal_v1(&dir, path, live)?;
        require_empty_bootstrap_registry(&dir, path, live)?;
        v1
    } else {
        None
    };
    validate_unbound(&dir, path, mode, v1.as_deref(), live)?;
    verify_pins(pin, &dir).bctx(path, "reverify pins")
}

#[derive(Debug)]
struct LockedNamespace {
    file: File,
    stable_id: StableFileId,
}

impl LockedNamespace {
    fn acquire(dir: &File, create_if_missing: bool, live: &LiveFiles) -> io::Result<Option<Self>> {
        let (mut tries, rw) = (0u8, win_fs::FILE_READ_DATA | win_fs::FILE_WRITE_DATA);
        let file = loop {
            match open_file(dir, LOCK_NAME, RW_ACC, SHARE_NO_DELETE) {
                Ok(f) => break f,
                Err(e) if e.kind() == io::ErrorKind::NotFound && !create_if_missing => {
                    return Ok(None);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    match create_child(dir, LOCK_NAME, rw, SHARE_NO_DELETE) {
                        Ok(f) => break f,
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && tries < 2 => {
                            tries += 1;
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => return Err(e),
            }
        };
        verify_private_handle(&file, false)?;
        let fid = win_fs::file_identity(&file)?;
        if fid.size != 0 {
            return Err(invalid("namespace lock contains data"));
        }
        let stable_id = fid.stable_id()?;
        if live.protects_stable(stable_id)? {
            return Err(invalid("namespace lock aliases live file"));
        }
        if !win_ipc_acl::try_lock_range(&file, 0, 1, true)? {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "backup lock held by another owner",
            ));
        }
        let locked = Self { file, stable_id };
        let check = open_file(dir, LOCK_NAME, PROBE_ACC, SHARE_ALL)?;
        verify_private_handle(&check, false)?;
        if win_fs::file_identity(&check)?.stable_id()? != locked.stable_id {
            return Err(invalid("namespace lock changed during acquisition"));
        }
        Ok(Some(locked))
    }
}

impl Drop for LockedNamespace {
    fn drop(&mut self) {
        let _ = win_ipc_acl::unlock_range(&self.file, 0, 1);
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    format: u32,
    namespace: Identity,
}

#[derive(Debug)]
pub(super) struct Namespace {
    pub(super) path: PathBuf,
    pub(super) root_path: PathBuf,
    parent_path: PathBuf,
    parent: PinnedParent,
    directory: File,
    lock: LockedNamespace,
    root: File,
    root_name: OsString,
    dir_name: OsString,
    parent_stable: StableFileId,
    dir_stable: StableFileId,
    root_stable: StableFileId,
    root_identity: Identity,
    directory_identity: Identity,
    dir_gen_mode: DirGenMode,
    root_bytes: Vec<u8>,
    pending_registry_sync: Cell<Option<Identity>>,
    registry_synced: Cell<Option<Identity>>,
}

impl Namespace {
    pub(super) fn require_not_refs(&self) -> io::Result<()> {
        require_not_refs(&self.directory)
    }

    pub(super) fn open(database: &Path, create: bool, live: &LiveFiles) -> Result<Option<Self>> {
        Self::open_with_hook(database, create, live, &mut |_, _| Ok(()))
    }

    pub(super) fn open_with_hook(
        database: &Path,
        create: bool,
        live: &LiveFiles,
        hook: Hook<'_>,
    ) -> Result<Option<Self>> {
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        let parent_path = retry_sharing_open(|| fs::canonicalize(parent(database)))
            .bctx(database, "resolve parent")?;
        let parent = retry_sharing_open(|| win_fs::open_dir_walk_pinned_no_follow(&parent_path))
            .bctx(database, "pin parent")?;
        win_fs::ensure_handle_on_local_disk(parent.dir()).bctx(&parent_path, "check local disk")?;
        retry_sharing_open(|| win_ipc_acl::verify_trusted_parent_dir(parent.dir()))
            .bctx(&parent_path, "verify parent")?;
        let parent_stable = stable_id_of(parent.dir()).bctx(&parent_path, "parent id")?;

        let base = database
            .file_name()
            .ok_or_else(|| error(database, "open", "missing basename"))?;
        let (mut root_name, mut dir_name) = (base.to_os_string(), base.to_os_string());
        root_name.push(".fleet-backups.json");
        dir_name.push(".fleet-backup-state");
        let (rp, path) = (parent_path.join(&root_name), parent_path.join(&dir_name));

        let pin = Pin(&parent, &parent_path, parent_stable, &dir_name);
        exclude_live_at(parent.dir(), &root_name, live).bctx(&rp, "exclude live root")?;
        let root = match open_file(parent.dir(), &root_name, ROOT_ACC, SHARE_NO_DELETE) {
            Ok(f) => Some(f),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(error(&rp, "open root binding", e)),
        };
        if root.is_none() && !create {
            probe_rootless(&pin, &path, live)?;
            return Ok(None);
        }

        let bytes = if let Some(root) = &root {
            verify_private_handle(root, false).bctx(&rp, "validate root binding")?;
            let root_stable = stable_id_of(root).bctx(&rp, "read root id")?;
            if root_stable.0 != parent_stable.0 {
                return fail(&rp, "validate root volume", "root on another volume");
            }
            id_from_stable(root_stable)?;
            read_bounded_from_zero(root, ROOT_LIMIT).bctx(&rp, "read root binding")?
        } else {
            Vec::new()
        };

        let (binding, mut v1, parse_error) =
            match parse_root_binding(&bytes, root.is_some(), parent.dir(), &dir_name, &path, &rp) {
                Ok((b, v1)) => (b, v1, None),
                Err(e) => (None, None, Some(e)),
            };
        let (bootstrap, no_err) = (binding.is_none(), parse_error.is_none());
        if create {
            require_not_refs(parent.dir())?;
        }
        let (directory, dir_stable, mut dir_base_id) = if bootstrap && create && no_err {
            require_named_streams(parent.dir()).bctx(&path, "check volume named streams")?;
            id_from_stable(parent_stable)?;
            match win_ipc_acl::create_private_child_dir_new(parent.dir(), &dir_name) {
                Ok(fresh) => {
                    let (ds, did) = match verify_ns_dir(&fresh, &path, parent_stable.0) {
                        Ok(v) => v,
                        Err(err) => {
                            let _ = win_fs::delete_handle(&fresh);
                            return Err(err);
                        }
                    };
                    let meta = match win_fs::reopen_dir_handle_no_follow(
                        &fresh,
                        win_fs::FILE_READ_ATTRIBUTES | win_fs::SYNCHRONIZE,
                        SHARE_ALL,
                    ) {
                        Ok(m) => m,
                        Err(e) => {
                            return Err(error(
                                &path,
                                "pin created namespace",
                                win_fs::delete_handle_on_error(&fresh, e),
                            ));
                        }
                    };
                    if stable_id_of(&meta).bctx(&path, "stat created namespace")? != ds {
                        let _ = win_fs::delete_handle(&fresh);
                        return fail(&path, "verify created namespace", "directory id changed");
                    }
                    drop(fresh);
                    let ro = open_dir(parent.dir(), &dir_name, SHARE_NO_DELETE)
                        .bctx(&path, "reopen created namespace")?;
                    if stable_id_of(&ro).bctx(&path, "stat reopened namespace")? != ds {
                        return fail(&path, "verify created namespace", "directory changed");
                    }
                    verify_private_handle(&ro, true).bctx(&path, "validate created namespace")?;
                    drop(meta);
                    (ro, ds, did)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let d = open_dir(parent.dir(), &dir_name, SHARE_NO_DELETE)
                        .bctx(&path, "pin namespace")?;
                    let (ds, did) = verify_ns_dir(&d, &path, parent_stable.0)?;
                    (d, ds, did)
                }
                Err(e) => return Err(error(&path, "create namespace", e)),
            }
        } else {
            let d = match open_dir(parent.dir(), &dir_name, SHARE_NO_DELETE) {
                Ok(d) => d,
                Err(e) if e.kind() == io::ErrorKind::NotFound && bootstrap && !create && no_err => {
                    return Ok(None);
                }
                Err(e) => return Err(error(&path, "pin namespace", e)),
            };
            let (ds, did) = verify_ns_dir(&d, &path, parent_stable.0)?;
            (d, ds, did)
        };

        let lock_opt = LockedNamespace::acquire(&directory, create, live)
            .bctx(&path, "acquire exclusive namespace ownership")?;
        if bootstrap {
            hook(Boundary::NamespaceCreated, &path)?;
        }
        verify_pins(&pin, &directory).bctx(&path, "pins")?;
        let (dir_gen, dir_gen_mode) =
            inspect_dir_generation(&directory, live).bctx(&path, "dir gen")?;

        let pending_marker = read_pending_marker(&directory, &path, live)?;
        if pending_marker.is_none()
            && let Some(e) = parse_error
        {
            return Err(e);
        }
        if let Some(marker) = &pending_marker {
            v1 = read_journal_v1(&directory, &path, live)?;
            let expected = expected_root(v1.as_deref(), marker);
            if !expected.starts_with(&bytes) || (!bootstrap && bytes != expected) {
                return fail(&rp, "match durable plan", "root differs from journal");
            }
        }
        if bootstrap {
            validate_unbound(&directory, &path, dir_gen_mode, v1.as_deref(), live)?;
            if pending_marker.is_some() {
                require_empty_bootstrap_registry(&directory, &path, live)?;
            }
            if !create {
                return Ok(None);
            }
        }
        let lock = lock_opt.ok_or_else(|| error(&path.join(LOCK_NAME), "lock", "missing"))?;

        let directory_identity = if bootstrap {
            match dir_gen {
                DirGen::Valid(token) => {
                    verify_pins(&pin, &directory).bctx(&path, "verify before syncing gen")?;
                    sync_dir_generation(&directory, dir_gen_mode, token, &path, &lock, live)?;
                    dir_base_id.generation = Some(token);
                    dir_base_id
                }
                DirGen::Missing | DirGen::Incomplete(_) => {
                    verify_pins(&pin, &directory).bctx(&path, "verify before stamping")?;
                    stamp_dir_generation(
                        &directory,
                        dir_gen_mode,
                        dir_gen,
                        &path,
                        &lock,
                        live,
                        hook,
                    )?
                }
            }
        } else {
            let DirGen::Valid(token) = dir_gen else {
                return fail(&path, "dir gen", "missing or incomplete generation");
            };
            sync_dir_generation(&directory, dir_gen_mode, token, &path, &lock, live)?;
            dir_base_id.generation = Some(token);
            dir_base_id
        };
        if bootstrap {
            hook(Boundary::NamespaceGenerationSynced, &path)?;
        }
        if let Some(b) = &binding
            && !b.namespace.same_generation(directory_identity)
        {
            return fail(&path, "bind namespace", "directory generation mismatch");
        }

        verify_pins(&pin, &directory).bctx(&path, "root")?;
        let root_reserved = root.is_none();
        let root = if let Some(r) = root {
            r
        } else {
            let ra = win_fs::FILE_READ_DATA | win_fs::FILE_APPEND_DATA;
            create_child(parent.dir(), &root_name, ra, SHARE_NO_DELETE)
                .bctx(&rp, "reserve root binding")?
        };
        let root_stable = stable_id_of(&root).bctx(&rp, "read root id")?;
        if root_stable.0 != parent_stable.0 {
            return fail(&rp, "validate root volume", "root on another volume");
        }
        let root_identity = id_from_stable(root_stable)?;

        let mut ns = Self {
            path,
            root_path: rp,
            parent_path,
            parent,
            directory,
            lock,
            root,
            root_name,
            dir_name,
            parent_stable,
            dir_stable,
            root_stable,
            root_identity,
            directory_identity,
            dir_gen_mode,
            root_bytes: bytes,
            pending_registry_sync: Cell::new(None),
            registry_synced: Cell::new(None),
        };
        if bootstrap {
            ns.finish_bootstrap(root_reserved, v1.as_deref(), pending_marker, live, hook)?;
        } else {
            sync_file(&ns.root, &ns.root_path, "sync root binding")?;
            ns.sync_dir("sync bound namespace")?;
        }
        ns.verify(live)?;
        Ok(Some(ns))
    }

    fn finish_bootstrap(
        &mut self,
        root_reserved: bool,
        v1: Option<&[u8]>,
        pending_marker: Option<Vec<u8>>,
        live: &LiveFiles,
        hook: Hook<'_>,
    ) -> Result<()> {
        self.verify(live)?;
        if root_reserved {
            hook(Boundary::EmptyRootReserved, &self.root_path)?;
        }
        self.recover_slots(&Registry::default(), live)?;
        if let Some(v1_bytes) = v1 {
            if identity_at(&self.directory, "legacy-v1.json")?.is_none() {
                self.publish_scratch("legacy-v1.json", v1_bytes, true, live, hook)?;
            }
            self.sync_bootstrap_file("legacy-v1.json", live)?;
        }
        if identity_at(&self.directory, "registry.json")?.is_none() {
            let init = serde_json::to_vec(&Registry::default()).bctx(&self.path, "encode reg")?;
            self.write_registry_with_hook(&init, None, live, hook)?;
        } else {
            let (reg_bytes, _) = self.read_registry(live)?;
            validate_empty_registry(&reg_bytes).bctx(&self.path, "validate bootstrap registry")?;
        }
        self.sync_bootstrap_file("registry.json", live)?;
        let marker = if let Some(m) = pending_marker {
            m
        } else {
            let mut m = vec![b'\n'];
            let b = Binding {
                format: 2,
                namespace: self.directory_identity,
            };
            m.extend(serde_json::to_vec(&b).bctx(&self.root_path, "encode plan")?);
            if u64::try_from(m.len()).unwrap_or(u64::MAX) > JOURNAL_LIMIT {
                return fail(
                    &self.path.join("binding.pending"),
                    "write plan",
                    "exceeds 4KiB",
                );
            }
            self.publish_scratch("binding.pending", &m, false, live, hook)?;
            m
        };
        self.sync_bootstrap_file("binding.pending", live)?;
        let expected = expected_root(v1, &marker);
        if !expected.starts_with(&self.root_bytes) {
            return fail(&self.root_path, "resume append", "root differs from plan");
        }
        self.verify(live)?;
        hook(Boundary::BeforeRootAppend, &self.root_path)?;
        self.verify(live)?;
        let tail = &expected[self.root_bytes.len()..];
        (&self.root)
            .write_all(tail)
            .bctx(&self.root_path, "append")?;
        hook(Boundary::AfterRootAppend, &self.root_path)?;
        sync_file(&self.root, &self.root_path, "sync binding")?;
        self.sync_dir("sync binding publication")?;
        self.root_bytes = expected;
        hook(Boundary::BindingSynced, &self.root_path)?;
        self.verify(live)
    }

    fn sync_dir(&self, op: &'static str) -> Result<()> {
        // Unprivileged Win32 rejects FlushFileBuffers on directory handles.
        // Flush the writable lock handle inside the namespace directory.
        sync_lock(&self.lock, &self.path, op)
    }

    pub(super) fn verify(&self, live: &LiveFiles) -> Result<()> {
        let (dir_p, rp) = (&self.path, &self.root_path);
        let lim = u64::try_from(self.root_bytes.len()).unwrap_or(0) + 1;
        if read_bounded_from_zero(&self.root, lim).bctx(rp, "verify root")? != self.root_bytes {
            return fail(rp, "verify root", "binding bytes changed");
        }
        verify_private_handle(&self.directory, true).bctx(dir_p, "verify private dir")?;
        verify_private_handle(&self.root, false).bctx(rp, "verify private root")?;
        win_fs::ensure_handle_on_local_disk(&self.directory).bctx(dir_p, "verify disk")?;
        let pin = Pin(
            &self.parent,
            &self.parent_path,
            self.parent_stable,
            &self.dir_name,
        );
        verify_pins(&pin, &self.directory).bctx(dir_p, "verify pins")?;
        let (fg, fm) = inspect_dir_generation(&self.directory, live).bctx(dir_p, "dir gen")?;
        let expected_gen = self.directory_identity.generation.map(DirGen::Valid);
        if fm != self.dir_gen_mode || Some(fg) != expected_gen {
            return fail(dir_p, "verify dir gen", "namespace generation changed");
        }
        exclude_live_at(self.parent.dir(), &self.root_name, live).bctx(rp, "live root")?;
        let rc = open_file(self.parent.dir(), &self.root_name, PROBE_ACC, SHARE_ALL)
            .bctx(rp, "verify root path")?;
        let rs = stable_id_of(&rc).bctx(rp, "stat root path")?;
        let root_live = live.protects(self.root_identity).bctx(rp, "exclude live")?;
        if rs != self.root_stable
            || rs.0 != self.parent_stable.0
            || self.dir_stable.0 != self.parent_stable.0
            || root_live
        {
            return fail(rp, "verify binding", "identity changed/live alias");
        }
        let lp = dir_p.join(LOCK_NAME);
        let lc = open_file(&self.directory, LOCK_NAME, PROBE_ACC, SHARE_ALL).bctx(&lp, "lock")?;
        let ls = win_fs::file_identity(&lc)
            .and_then(|f| f.stable_id())
            .bctx(&lp, "stat lock")?;
        if ls != self.lock.stable_id {
            return fail(&lp, "verify namespace lock", "namespace lock replaced");
        }
        Ok(())
    }

    pub(super) fn recover_slots(&self, registry: &Registry, live: &LiveFiles) -> Result<()> {
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        self.verify(live)?;
        sync_file(&self.root, &self.root_path, "sync recovered binding")?;
        self.sync_dir("sync recovered binding")?;
        if identity_at(&self.directory, "registry.json")
            .bctx(&self.path, "check registry")?
            .is_some()
        {
            self.ensure_registry_durable(live)?;
        }
        let mut slots = Vec::new();
        for name in ["registry.next", "stage"] {
            let sp = self.path.join(name);
            let Some((file, fid, stable, identity)) =
                open_verified_file(&self.directory, &self.path, OsStr::new(name), DEL_ACC, live)?
            else {
                continue;
            };
            if name == "stage" {
                let known = registry
                    .entries
                    .iter()
                    .any(|e| e.identity.same_generation(identity));
                if known {
                    continue;
                }
                if fid.size != 0 {
                    return fail(&sp, "recover stage", "unregistered stage contains data");
                }
            }
            slots.push((name, file, stable, identity));
        }
        for (name, file, stable, identity) in slots {
            let sp = self.path.join(name);
            self.verify(live)?;
            verify_private_handle(&file, false).bctx(&sp, "revalidate scratch")?;
            let (fs, fi) = candidate_identity(&file).bctx(&sp, "recheck scratch gen")?;
            if live_at(&self.directory, name, live)?
                || fs != stable
                || fi != identity
                || self.identity(OsStr::new(name), live)? != Some(identity)
            {
                return fail(&sp, "revalidate slot", "identity changed/live alias");
            }
            retry_sharing_open(|| try_mut_op(OsStr::new(name), || win_fs::delete_handle(&file)))
                .bctx(&sp, "reclaim unpublished slot")?;
            drop(file);
            self.sync_dir("sync reclaimed slot")?;
        }
        Ok(())
    }

    fn publish_scratch(
        &self,
        dst_name: &str,
        bytes: &[u8],
        v1_hooks: bool,
        live: &LiveFiles,
        hook: Hook<'_>,
    ) -> Result<()> {
        let (next, dst) = (self.path.join("registry.next"), self.path.join(dst_name));
        let (mut file, identity) = self.create_with_hook("registry.next", live, hook)?;
        if v1_hooks {
            hook(Boundary::LegacyArchiveReserved, &next)?;
        }
        file.write_all(bytes).bctx(&next, "write scratch")?;
        sync_file(&file, &next, "sync scratch")?;
        drop(file);
        hook(Boundary::BeforeMetadataRename, &dst)?;
        self.rename_with_hook("registry.next", dst_name, identity, live, hook)?;
        hook(Boundary::AfterMetadataRename, &dst)?;
        if v1_hooks {
            hook(Boundary::LegacyArchiveWritten, &dst)?;
        }
        Ok(())
    }

    fn sync_bootstrap_file(&self, name: &str, live: &LiveFiles) -> Result<()> {
        self.verify(live)?;
        let (fp, acc) = (self.path.join(name), win_fs::FILE_WRITE_DATA | PROBE_ACC);
        let (file, _, _, _) =
            open_verified_file(&self.directory, &self.path, OsStr::new(name), acc, live)?
                .ok_or_else(|| error(&fp, "open bootstrap", "missing"))?;
        sync_file(&file, &fp, "sync resumed bootstrap")?;
        self.sync_dir("sync bootstrap file")?;
        Ok(())
    }

    pub(super) fn create_with_hook(
        &self,
        n: &str,
        l: &LiveFiles,
        h: Hook<'_>,
    ) -> Result<(File, Identity)> {
        self.verify(l)?;
        let (sp, rw) = (
            self.path.join(n),
            win_fs::FILE_READ_DATA | win_fs::FILE_WRITE_DATA,
        );
        let file = create_child(&self.directory, n, rw, SHARE_ALL).bctx(&sp, "reserve slot")?;
        h(Boundary::SlotCreated, &sp)?;
        let id = stamp_file(&file, &sp, h)?;
        self.sync_dir("sync slot creation")?;
        h(Boundary::SlotGenerationSynced, &sp)?;
        if l.protects(id).bctx(&sp, "exclude live slot")?
            || self.identity(OsStr::new(n), l)? != Some(id)
        {
            return fail(&sp, "verify created slot", "identity changed/live alias");
        }
        Ok((file, id))
    }

    pub(super) fn identity(&self, name: &OsStr, live: &LiveFiles) -> Result<Option<Identity>> {
        let found = open_verified_file(&self.directory, &self.path, name, PROBE_ACC, live)?;
        Ok(found.map(|(_, _, _, id)| id))
    }

    fn open_reg(&self, l: &LiveFiles) -> Result<(File, StableFileId, Identity)> {
        let (rp, acc) = (
            self.path.join("registry.json"),
            win_fs::FILE_WRITE_DATA | READ_CTRL,
        );
        let found = open_verified_file(
            &self.directory,
            &self.path,
            OsStr::new("registry.json"),
            acc,
            l,
        )?;
        let (f, _, s, id) = found.ok_or_else(|| error(&rp, "open reg", "missing"))?;
        Ok((f, s, id))
    }
    fn load_synced_registry(&self, l: &LiveFiles, read: bool) -> Result<(Vec<u8>, Identity)> {
        let rp = self.path.join("registry.json");
        let (file, stable, id) = self.open_reg(l)?;
        if id.generation.is_none() {
            return fail(&rp, "read registry gen", "missing ownership generation");
        }
        let bytes = if read {
            read_bounded_from_zero(&file, MAX_BYTES).bctx(&rp, "read registry")?
        } else {
            Vec::new()
        };
        if self.registry_synced.get() != Some(id) {
            sync_file(&file, &rp, "sync loaded registry")?;
            self.sync_dir("sync loaded registry")?;
            self.registry_synced.set(Some(id));
        }
        let fresh = identity_at(&self.directory, "registry.json")
            .bctx(&rp, "recheck")?
            .map(|(s, _)| s);
        if l.protects(id).bctx(&rp, "live")? || fresh != Some(stable) {
            return fail(&rp, "verify read registry", "path changed/live alias");
        }
        Ok((bytes, id))
    }
    fn ensure_registry_durable(&self, live: &LiveFiles) -> Result<Identity> {
        Ok(self.load_synced_registry(live, false)?.1)
    }
    pub(super) fn read_registry(&self, live: &LiveFiles) -> Result<(Vec<u8>, Identity)> {
        self.load_synced_registry(live, true)
    }
    pub(super) fn write_registry(
        &self,
        b: &[u8],
        prev: Option<Identity>,
        l: &LiveFiles,
    ) -> Result<Identity> {
        self.write_registry_with_hook(b, prev, l, &mut |_, _| Ok(()))
    }

    pub(super) fn write_registry_with_hook(
        &self,
        bytes: &[u8],
        previous: Option<Identity>,
        live: &LiveFiles,
        hook: Hook<'_>,
    ) -> Result<Identity> {
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        let (rp, np) = (
            self.path.join("registry.json"),
            self.path.join("registry.next"),
        );
        self.verify(live)?;
        let cur = self.identity(OsStr::new("registry.json"), live)?;
        if cur != previous {
            if let Some(pending) = self.pending_registry_sync.get()
                && cur == Some(pending)
                && identity_at(&self.directory, "registry.next")
                    .bctx(&np, "check pending")?
                    .is_none()
            {
                let (file, _, disk_id) = self.open_reg(live)?;
                let disk_bytes = read_bounded_from_zero(&file, MAX_BYTES).bctx(&rp, "read reg")?;
                if disk_id == pending
                    && disk_bytes == bytes
                    && !live.protects(disk_id).bctx(&rp, "exclude live registry")?
                {
                    sync_file(&file, &rp, "sync registry publication")?;
                    self.sync_dir("sync registry publication")?;
                    if self.identity(OsStr::new("registry.json"), live)? != Some(pending) {
                        return fail(&rp, "revalidate published registry", "identity changed");
                    }
                    self.pending_registry_sync.set(None);
                    self.registry_synced.set(Some(pending));
                    return Ok(pending);
                }
            }
            return fail(&rp, "replace registry", "ownership changed/live alias");
        }
        if cur.is_some_and(|id| live.protects(id).unwrap_or(true)) {
            return fail(&rp, "replace registry", "ownership changed/live alias");
        }
        let (mut file, id) = self.create_with_hook("registry.next", live, hook)?;
        file.write_all(bytes).bctx(&np, "write registry")?;
        sync_file(&file, &np, "sync registry")?;
        drop(file);
        self.verify(live)?;
        if self.identity(OsStr::new("registry.next"), live)? != Some(id)
            || self.identity(OsStr::new("registry.json"), live)? != previous
        {
            return fail(&self.path, "publish registry", "ownership changed");
        }
        hook(Boundary::BeforeMetadataRename, &rp)?;
        let repl = previous.is_some();
        self.rename_checked("registry.next", "registry.json", id, repl, previous, live)?;
        self.pending_registry_sync.set(Some(id));
        self.registry_synced.set(None);
        hook(Boundary::AfterMetadataRename, &rp)?;
        self.sync_dir("sync registry publication")?;
        self.pending_registry_sync.set(None);
        self.registry_synced.set(Some(id));
        Ok(id)
    }

    pub(super) fn rename_with_hook(
        &self,
        from: &str,
        to: &str,
        id: Identity,
        live: &LiveFiles,
        hook: Hook<'_>,
    ) -> Result<()> {
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        self.verify(live)?;
        if live.protects(id).bctx(&self.path, "exclude live")? {
            return fail(&self.path.join(from), "publish backup", "changed/live");
        }
        match self.identity(OsStr::new(from), live)? {
            Some(found) if found == id => {
                hook(Boundary::BeforeNoReplaceRename, &self.path.join(to))?;
                self.rename_checked(from, to, id, false, None, live)?;
                self.sync_dir("sync backup publication")?;
                Ok(())
            }
            None => {
                let (tp, acc) = (self.path.join(to), win_fs::FILE_WRITE_DATA | PROBE_ACC);
                let Some((published, _, _, got)) =
                    open_verified_file(&self.directory, &self.path, OsStr::new(to), acc, live)?
                else {
                    return fail(&tp, "revalidate published backup", "published file missing");
                };
                if got != id || live.protects(got).bctx(&tp, "exclude live")? {
                    return fail(
                        &tp,
                        "revalidate published backup",
                        "published identity mismatch",
                    );
                }
                sync_file(&published, &tp, "sync published backup")?;
                self.sync_dir("sync backup publication")?;
                if self.identity(OsStr::new(to), live)? != Some(id) {
                    return fail(
                        &tp,
                        "revalidate published backup",
                        "published identity changed",
                    );
                }
                Ok(())
            }
            Some(_) => fail(&self.path.join(from), "publish backup", "changed/live"),
        }
    }

    fn rename_checked(
        &self,
        from: &str,
        to: &str,
        identity: Identity,
        replace: bool,
        expected_target: Option<Identity>,
        live: &LiveFiles,
    ) -> Result<()> {
        let (fp, tp) = (self.path.join(from), self.path.join(to));
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        let _step = with_budget(None, Some(STEP_WAIT_BUDGET));
        let (mut delay_ms, mut last_err) = (0u64, None);
        loop {
            self.verify(live)?;
            let Some((del_h, _, _, found)) =
                open_verified_file(&self.directory, &self.path, OsStr::new(from), DEL_ACC, live)?
            else {
                return fail(&fp, "revalidate publish", "source missing");
            };
            if found != identity || live.protects(identity)? {
                return fail(&fp, "revalidate publish", "identity changed");
            }
            if replace && self.identity(OsStr::new(to), live)? != expected_target {
                return fail(&tp, "revalidate target", "target identity changed");
            }
            check_retry_budget(&mut last_err, &tp, "atomic handle-relative rename")?;
            match try_mut_op(OsStr::new(from), || {
                win_fs::rename_handle_to(&del_h, &self.directory, OsStr::new(to), replace)
            }) {
                Ok(()) => return Ok(()),
                Err(e) if is_transient_win_io(&e) => {
                    drop(del_h);
                    if !step_backoff(&mut delay_ms) {
                        return Err(error(&tp, "atomic handle-relative rename", e));
                    }
                    last_err = Some(e);
                }
                Err(e) => return Err(error(&tp, "atomic handle-relative rename", e)),
            }
        }
    }

    pub(super) fn unlink(&self, name: &OsStr, id: Identity, live: &LiveFiles) -> Result<bool> {
        self.unlink_with_hook(name, id, live, &mut |_, _| Ok(()))
    }
    pub(super) fn unlink_with_hook(
        &self,
        n: &OsStr,
        id: Identity,
        l: &LiveFiles,
        h: Hook<'_>,
    ) -> Result<bool> {
        let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
        let _step = with_budget(None, Some(STEP_WAIT_BUDGET));
        let (mut delay_ms, mut hooked, mut last_err, mut pinned) = (0u64, false, None, None);
        loop {
            let done = self.unlink_once(n, id, l, h, (&mut hooked, &mut last_err, &mut pinned))?;
            if last_err.is_none() {
                return Ok(done);
            }
            if !step_backoff(&mut delay_ms) {
                let e = last_err
                    .take()
                    .unwrap_or_else(|| io::Error::other("timeout"));
                return Err(error(&self.path.join(n), "unlink owned file", e));
            }
        }
    }
    fn unlink_once(
        &self,
        n: &OsStr,
        id: Identity,
        l: &LiveFiles,
        h: Hook<'_>,
        (hooked, last_err, pinned): (&mut bool, &mut Option<io::Error>, &mut Option<StableFileId>),
    ) -> Result<bool> {
        let mut prev = last_err.take();
        let ep = self.path.join(n);
        self.verify(l)?;
        let Some(probed_stable) = stable_at(&self.directory, n)? else {
            return Ok(true);
        };
        if l.protects_stable(probed_stable)? {
            return Ok(false);
        }
        let expected_stable = *pinned.get_or_insert(probed_stable);
        if probed_stable != expected_stable {
            return Ok(false);
        }
        let (file, found_stable, found) =
            match open_verified_file(&self.directory, &self.path, n, DEL_ACC, l)? {
                None => return Ok(true),
                Some((fd, _, sid, got)) if sid == expected_stable && got.same_generation(id) => {
                    (fd, sid, got)
                }
                Some(_) => return Ok(false),
            };
        if !std::mem::replace(hooked, true) {
            h(Boundary::BeforeOwnedUnlink, &ep)?;
        }
        self.verify(l)?;
        if live_at(&self.directory, n, l)? {
            return Ok(false);
        }
        match self.identity(n, l)? {
            None => return Ok(true),
            Some(cur) if cur == found => {}
            Some(_) => return Ok(false),
        }
        verify_private_handle(&file, false).bctx(&ep, "revalidate unlink handle")?;
        if candidate_identity(&file).bctx(&ep, "recheck unlink gen")? != (found_stable, found) {
            return Ok(false);
        }
        self.ensure_registry_durable(l)?;
        check_retry_budget(&mut prev, &ep, "unlink owned file")?;
        match try_mut_op(n, || win_fs::delete_handle(&file)) {
            Ok(()) => {
                drop(file);
                h(Boundary::AfterOwnedUnlink, &ep)?;
                self.sync_dir("sync owned unlink")?;
                Ok(true)
            }
            Err(e) if is_sharing_conflict(&e) => {
                drop(file);
                #[cfg(test)]
                if let Some(cb) = ON_DELETE_RETRY.with(|c| c.borrow_mut().take()) {
                    cb();
                }
                *last_err = Some(e);
                Ok(false)
            }
            Err(e) => Err(error(&ep, "unlink owned file", e)),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "Windows NTFS backup namespace unit tests"
)]
mod tests {
    use super::*;
    use crate::backup::{
        Backups, Entry, FrozenBackup, Phase, Provenance, PrunePlan, namespace_path,
    };
    use rusqlite::{Connection, OpenFlags};

    pub(super) struct FlagGuard(&'static std::thread::LocalKey<std::cell::Cell<bool>>);
    impl Drop for FlagGuard {
        fn drop(&mut self) {
            self.0.with(|c| c.set(false));
        }
    }

    pub(super) fn set_flag(
        flag: &'static std::thread::LocalKey<std::cell::Cell<bool>>,
    ) -> FlagGuard {
        flag.with(|c| c.set(true));
        FlagGuard(flag)
    }
    fn init_db(dir: &Path) -> (PathBuf, LiveFiles) {
        let db = dir.join("fleet.db");
        fs::write(&db, b"sqlite-main").unwrap();
        (db.clone(), LiveFiles::capture(&db, None).unwrap())
    }
    fn stop_at(db: &Path, live: &LiveFiles, stop: Boundary) {
        let mut h = |b, _: &Path| {
            if b == stop {
                Err(io::Error::other("stop").into())
            } else {
                Ok(())
            }
        };
        assert!(
            Namespace::open_with_hook(db, true, live, &mut h).is_err(),
            "stop {stop:?}"
        );
    }
    fn open_gen(db: &Path, live: &LiveFiles) -> Option<Uuid> {
        Namespace::open(db, false, live)
            .unwrap()
            .unwrap()
            .directory_identity
            .generation
    }
    fn mk(ns: &Namespace, name: &str, live: &LiveFiles) -> (File, Identity) {
        ns.create_with_hook(name, live, &mut |_, _| Ok(())).unwrap()
    }
    fn mk_ns_dir(db: &Path) -> (PathBuf, File) {
        let ns_p = namespace_path(db);
        let (pdir, leaf) = win_fs::open_parent_and_leaf_no_follow(&ns_p).unwrap();
        let dl = Instant::now() + win_ipc_acl::SHARING_RETRY_BUDGET;
        let dh = win_ipc_acl::create_private_child_dir_pinned(pdir.dir(), &leaf, dl).unwrap();
        (ns_p, dh)
    }
    fn mv(ns: &Namespace, from: &str, to: &str, id: Identity, live: &LiveFiles) -> Result<()> {
        ns.rename_with_hook(from, to, id, live, &mut |_, _| Ok(()))
    }

    #[test]
    fn rootless_and_unbound_probes_never_mutate_state() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let (ns_path, rp) = (
            namespace_path(&db),
            db.with_file_name("fleet.db.fleet-backups.json"),
        );
        assert!(Namespace::open(&db, false, &live).unwrap().is_none());
        assert!(!ns_path.exists() && !rp.exists());

        drop(mk_ns_dir(&db).1);
        assert!(Namespace::open(&db, false, &live).unwrap().is_none());
        assert!(!ns_path.join(LOCK_NAME).exists() && !rp.exists());
        let nh = win_fs::open_dir_walk_no_follow(&ns_path).unwrap();
        assert_eq!(read_ads_generation(&nh, true).unwrap(), None);

        let stray = ns_path.join("foreign.txt");
        drop(win_ipc_acl::create_private_file_new(&stray).unwrap());
        assert!(Namespace::open(&db, false, &live).is_err());
        fs::remove_file(&stray).unwrap();

        let stage = ns_path.join("stage");
        let mut sf = win_ipc_acl::create_private_file_new(&stage).unwrap();
        sf.write_all(b"partial").unwrap();
        drop(sf);
        assert!(Namespace::open(&db, false, &live).is_err());
        fs::remove_file(&stage).unwrap();

        let dir2 = tempfile::tempdir().unwrap();
        let (db2, live2) = init_db(dir2.path());
        let bad_ns = namespace_path(&db2);
        fs::create_dir(&bad_ns).unwrap();
        assert!(Namespace::open(&db2, false, &live2).is_err());
        let bh = win_fs::open_dir_walk_no_follow(&bad_ns).unwrap();
        assert!(verify_private_handle(&bh, true).is_err());
    }

    #[test]
    fn bootstrap_crash_boundaries_resume_and_refuse_corrupt_prefix() {
        for stop in [
            Boundary::NamespaceCreated,
            Boundary::NamespaceGenerationSynced,
            Boundary::EmptyRootReserved,
            Boundary::BeforeMetadataRename,
            Boundary::BeforeRootAppend,
            Boundary::AfterRootAppend,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (db, live) = init_db(dir.path());
            stop_at(&db, &live, stop);
            let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
            let g = ns.directory_identity.generation;
            drop(ns);
            assert_eq!(open_gen(&db, &live), g);
        }

        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        stop_at(&db, &live, Boundary::BeforeRootAppend);
        let root_path = db.with_file_name("fleet.db.fleet-backups.json");
        let marker = fs::read(namespace_path(&db).join("binding.pending")).unwrap();
        OpenOptions::new()
            .write(true)
            .open(&root_path)
            .unwrap()
            .write_all(&marker[..10])
            .unwrap();
        assert!(Namespace::open(&db, false, &live).unwrap().is_none());
        assert_eq!(fs::read(&root_path).unwrap(), marker[..10]);
        drop(Namespace::open(&db, true, &live).unwrap().unwrap());
        assert_eq!(fs::read(&root_path).unwrap(), marker);

        let dir2 = tempfile::tempdir().unwrap();
        let (db2, live2) = init_db(dir2.path());
        stop_at(&db2, &live2, Boundary::BeforeRootAppend);
        let rp2 = db2.with_file_name("fleet.db.fleet-backups.json");
        OpenOptions::new()
            .write(true)
            .open(&rp2)
            .unwrap()
            .write_all(b"{corrupt")
            .unwrap();
        assert!(Namespace::open(&db2, true, &live2).is_err());
    }

    #[test]
    fn namespace_lock_enforces_mutual_exclusion_and_rejects_bad_lock() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
        let lock_path = ns.path.join(LOCK_NAME);
        let e = Namespace::open(&db, false, &live).unwrap_err().to_string();
        assert!(e.contains("another owner"));
        assert_eq!(
            fs::remove_file(&lock_path).unwrap_err().raw_os_error(),
            Some(32)
        );
        drop(ns);
        drop(Namespace::open(&db, false, &live).unwrap().unwrap());

        let alias = dir.path().join("lock.alias");
        fs::hard_link(&lock_path, &alias).unwrap();
        assert!(Namespace::open(&db, false, &live).is_err());
        fs::remove_file(&alias).unwrap();
        OpenOptions::new()
            .write(true)
            .open(&lock_path)
            .unwrap()
            .write_all(b"x")
            .unwrap();
        assert!(Namespace::open(&db, false, &live).is_err());

        fs::remove_file(&lock_path).unwrap();
        assert!(Namespace::open(&db, false, &live).is_err());
        assert!(!lock_path.exists());
    }

    #[test]
    fn ads_generation_authority_stray_fallback_and_unsupported_fs() {
        let e128 = id_from_stable((7, u128::from(u64::MAX) + 1)).unwrap_err();
        assert_eq!(e128.kind(), io::ErrorKind::Unsupported);

        let dir0 = tempfile::tempdir().unwrap();
        let (db0, live0) = init_db(dir0.path());
        let g0 = set_flag(&FORCE_NO_STREAMS);
        let e0 = Namespace::open(&db0, true, &live0).unwrap_err().to_string();
        assert!(e0.contains("named streams") && !namespace_path(&db0).exists());
        drop(g0);

        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
        let (mut f, id) = mk(&ns, "stage", &live);
        f.write_all(b"keep-me").unwrap();
        drop(f);
        let wrong = Identity {
            generation: Some(Uuid::now_v7()),
            ..id
        };
        assert!(!ns.unlink(OsStr::new("stage"), wrong, &live).unwrap());
        assert_eq!(fs::read(ns.path.join("stage")).unwrap(), b"keep-me");
        assert!(ns.unlink(OsStr::new("stage"), id, &live).unwrap());
        assert!(!ns.path.join("stage").exists());

        let stray_gen = ns.path.join(DOT_GEN);
        let gen_bytes = encode_generation(Uuid::now_v7());
        win_ipc_acl::create_private_file_new(&stray_gen)
            .unwrap()
            .write_all(&gen_bytes)
            .unwrap();
        assert!(ns.verify(&live).is_err());
        drop(ns);
        assert!(Namespace::open(&db, false, &live).is_err());
        fs::remove_file(&stray_gen).unwrap();
        drop(Namespace::open(&db, false, &live).unwrap().unwrap());

        let dir_fb = tempfile::tempdir().unwrap();
        let (db_fb, live_fb) = init_db(dir_fb.path());
        let _g_fb = set_flag(&FORCE_NO_DIR_ADS);
        let ns_fb = Namespace::open(&db_fb, true, &live_fb).unwrap().unwrap();
        assert_eq!(ns_fb.dir_gen_mode, DirGenMode::DotGeneration);
        assert!(ns_fb.path.join(DOT_GEN).is_file());
        let g = ns_fb.directory_identity.generation;
        drop(ns_fb);
        assert_eq!(open_gen(&db_fb, &live_fb), g);
    }

    #[test]
    fn reparse_hardlink_foreign_live_and_stage_sqlite_coexistence() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();

        let (stage_file, id) = mk(&ns, "stage", &live);
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(ns.path.join("stage"), flags).unwrap();
        conn.execute_batch("CREATE TABLE t(x INT); INSERT INTO t VALUES (1);")
            .unwrap();
        conn.close().unwrap();
        sync(&stage_file).unwrap();
        mv(&ns, "stage", ".bak-v1", id, &live).unwrap();
        drop(stage_file);
        assert!(ns.path.join(".bak-v1").is_file());

        let (s2, id2) = mk(&ns, "stage", &live);
        drop(s2);
        assert!(mv(&ns, "stage", ".bak-v1", id2, &live).is_err());
        assert!(ns.unlink(OsStr::new("stage"), id2, &live).unwrap());

        let alias = dir.path().join("bak.hl");
        fs::hard_link(ns.path.join(".bak-v1"), &alias).unwrap();
        assert!(ns.identity(OsStr::new(".bak-v1"), &live).is_err());
        assert!(ns.unlink(OsStr::new(".bak-v1"), id, &live).is_err());
        fs::remove_file(&alias).unwrap();
        assert!(
            live.protects_stable(path_live_id(&db).unwrap().unwrap())
                .unwrap()
        );

        let dir2 = tempfile::tempdir().unwrap();
        let (db2, live2) = init_db(dir2.path());
        let target = dir2.path().join("real-target");
        win_ipc_acl::ensure_private_dir(&target).unwrap();
        win_fs::create_ntfs_junction(&namespace_path(&db2), &target).unwrap();
        assert!(Namespace::open(&db2, false, &live2).is_err());
        assert!(Namespace::open(&db2, true, &live2).is_err());
        assert_eq!(live_generation(dir2.path()).unwrap(), None);
    }

    #[test]
    fn slot_recovery_reclaims_only_safe_unpublished_slots() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();

        let (mut rn, _) = mk(&ns, "registry.next", &live);
        rn.write_all(b"scratch").unwrap();
        drop(rn);
        drop(mk(&ns, "stage", &live).0);
        ns.recover_slots(&Registry::default(), &live).unwrap();
        assert!(!ns.path.join("registry.next").exists() && !ns.path.join("stage").exists());

        drop(mk(&ns, "registry.next", &live).0);
        let (mut st2, st2_id) = mk(&ns, "stage", &live);
        st2.write_all(b"non-empty").unwrap();
        drop(st2);
        assert!(ns.recover_slots(&Registry::default(), &live).is_err());
        assert!(ns.path.join("registry.next").exists() && ns.path.join("stage").exists());

        let entry = Entry {
            version: 1,
            stage: format!(".bak-v1.tmp-{}", Uuid::now_v7()),
            destination: ".bak-v1".into(),
            identity: st2_id,
            phase: Phase::Copying,
            provenance: Provenance::Unresolved,
            retry_cleanup_pending: false,
            cleanup_plan: None,
        };
        ns.recover_slots(
            &Registry {
                entries: vec![entry],
                ..Registry::default()
            },
            &live,
        )
        .unwrap();
        assert!(!ns.path.join("registry.next").exists() && ns.path.join("stage").exists());
    }

    #[test]
    fn incomplete_generation_recovers_only_when_unbound() {
        let prefix = encode_generation(Uuid::now_v7());
        for bytes in [&[][..], &prefix[..5]] {
            let dir = tempfile::tempdir().unwrap();
            let (db, live) = init_db(dir.path());
            let (_, dh) = mk_ns_dir(&db);
            open_ads(&dh, true, win_fs::FILE_WRITE_DATA, true)
                .unwrap()
                .write_all(bytes)
                .unwrap();
            drop(dh);
            let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
            let g = ns.directory_identity.generation;
            drop(ns);
            assert!(g.is_some() && open_gen(&db, &live) == g);

            let dir_fb = tempfile::tempdir().unwrap();
            let (db_fb, live_fb) = init_db(dir_fb.path());
            let (ns_p, dh_fb) = mk_ns_dir(&db_fb);
            drop(dh_fb);
            win_ipc_acl::create_private_file_new(&ns_p.join(DOT_GEN))
                .unwrap()
                .write_all(bytes)
                .unwrap();
            let g_fb = set_flag(&FORCE_NO_DIR_ADS);
            let ns = Namespace::open(&db_fb, true, &live_fb).unwrap().unwrap();
            let g = ns.directory_identity.generation;
            drop(ns);
            assert!(g.is_some() && open_gen(&db_fb, &live_fb) == g);
            drop(g_fb);
        }

        // Bound namespace with truncated ADS or .generation fails closed.
        let dir_b = tempfile::tempdir().unwrap();
        let (db_b, live_b) = init_db(dir_b.path());
        drop(Namespace::open(&db_b, true, &live_b).unwrap().unwrap());
        let dh = win_fs::open_dir_walk_no_follow(&namespace_path(&db_b)).unwrap();
        open_ads(&dh, true, win_fs::FILE_WRITE_DATA, false)
            .unwrap()
            .set_len(5)
            .unwrap();
        drop(dh);
        assert!(Namespace::open(&db_b, false, &live_b).is_err());
        assert!(Namespace::open(&db_b, true, &live_b).is_err());

        let dir_bf = tempfile::tempdir().unwrap();
        let (db_bf, live_bf) = init_db(dir_bf.path());
        let g_fb = set_flag(&FORCE_NO_DIR_ADS);
        drop(Namespace::open(&db_bf, true, &live_bf).unwrap().unwrap());
        let gp = namespace_path(&db_bf).join(DOT_GEN);
        OpenOptions::new()
            .write(true)
            .open(&gp)
            .unwrap()
            .set_len(5)
            .unwrap();
        assert!(Namespace::open(&db_bf, false, &live_bf).is_err());
        assert!(Namespace::open(&db_bf, true, &live_bf).is_err());
        drop(g_fb);

        // Non-v2 malformed ADS in unbound bootstrap still fails closed.
        let dir_bad = tempfile::tempdir().unwrap();
        let (db_bad, live_bad) = init_db(dir_bad.path());
        let (_, dh_bad) = mk_ns_dir(&db_bad);
        open_ads(&dh_bad, true, win_fs::FILE_WRITE_DATA, true)
            .unwrap()
            .write_all(b"corrupt")
            .unwrap();
        drop(dh_bad);
        assert!(Namespace::open(&db_bad, true, &live_bad).is_err());
    }

    #[test]
    fn sync_dir_error_propagates_and_retry_revalidates_published_state() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
        let ns_str = ns.path.to_string_lossy().into_owned();

        // Snapshot rename post-rename flush failure + valid retry.
        let (mut f1, id1) = mk(&ns, "stage", &live);
        f1.write_all(b"snap-1").unwrap();
        drop(f1);
        FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync backup publication")));
        let err = mv(&ns, "stage", ".bak-v1", id1, &live)
            .unwrap_err()
            .to_string();
        assert!(err.contains("sync backup publication") && err.contains(&ns_str));
        mv(&ns, "stage", ".bak-v1", id1, &live).unwrap();
        assert_eq!(fs::read(ns.path.join(".bak-v1")).unwrap(), b"snap-1");

        // Post-rename flush failure followed by tampered destination fails closed on retry.
        let (mut f2, id2) = mk(&ns, "stage", &live);
        f2.write_all(b"snap-2").unwrap();
        drop(f2);
        FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync backup publication")));
        assert!(mv(&ns, "stage", ".bak-v2", id2, &live).is_err());
        fs::remove_file(ns.path.join(".bak-v2")).unwrap();
        let (mut f3, id3) = mk(&ns, "stage", &live);
        f3.write_all(b"other").unwrap();
        drop(f3);
        mv(&ns, "stage", ".bak-v2", id3, &live).unwrap();
        assert!(mv(&ns, "stage", ".bak-v2", id2, &live).is_err());

        // Registry publication post-rename flush failure + valid retry + tampered retry refusal.
        let (orig_bytes, orig_reg_id) = ns.read_registry(&live).unwrap();
        let mut r1: Registry = serde_json::from_slice(&orig_bytes).unwrap();
        r1.prune_pending = true;
        let b1 = serde_json::to_vec(&r1).unwrap();
        let mut h = |b, _: &Path| {
            if b == Boundary::AfterMetadataRename {
                FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync registry publication")));
            }
            Ok(())
        };
        let rerr = ns
            .write_registry_with_hook(&b1, Some(orig_reg_id), &live, &mut h)
            .unwrap_err()
            .to_string();
        assert!(rerr.contains("sync registry publication") && rerr.contains(&ns_str));
        let id_r1 = ns.write_registry(&b1, Some(orig_reg_id), &live).unwrap();
        assert_eq!(ns.read_registry(&live).unwrap(), (b1, id_r1));

        r1.prune_pending = false;
        let b2 = serde_json::to_vec(&r1).unwrap();
        assert!(
            ns.write_registry_with_hook(&b2, Some(id_r1), &live, &mut h)
                .is_err()
        );
        OpenOptions::new()
            .write(true)
            .open(ns.path.join("registry.json"))
            .unwrap()
            .write_all(b" ")
            .unwrap();
        assert!(ns.write_registry(&b2, Some(id_r1), &live).is_err());
    }

    #[test]
    fn fresh_backups_open_flushes_loaded_registry_before_unlinking_victims() {
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
        let publish = |dst: &str, body: &[u8]| -> Identity {
            let (mut f, id) = mk(&ns, "stage", &live);
            f.write_all(body).unwrap();
            drop(f);
            mv(&ns, "stage", dst, id, &live).unwrap();
            id
        };
        let (id1, id2) = (
            publish(".bak-v1", b"victim-backup"),
            publish(".bak-v2", b"keep-backup"),
        );
        let mk_entry = |version: u32, dst: &str, identity: Identity| Entry {
            version,
            stage: format!("{dst}.tmp-{}", Uuid::now_v7()),
            destination: dst.into(),
            identity,
            phase: Phase::Complete,
            provenance: Provenance::Protected,
            retry_cleanup_pending: false,
            cleanup_plan: None,
        };
        let (e1, e2) = (mk_entry(1, ".bak-v1", id1), mk_entry(2, ".bak-v2", id2));
        let reg = Registry {
            pin: Some(".bak-v2".into()),
            prune_pending: true,
            prune_plan: Some(PrunePlan {
                keep: vec![FrozenBackup::of(&e2)],
                victims: vec![FrozenBackup::of(&e1)],
            }),
            entries: vec![e1, e2],
            ..Registry::default()
        };
        let (_, prev_id) = ns.read_registry(&live).unwrap();
        let reg_bytes = serde_json::to_vec(&reg).unwrap();
        let mut fail_sync = |b, _: &Path| {
            if b == Boundary::AfterMetadataRename {
                FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync registry publication")));
            }
            Ok(())
        };
        assert!(
            ns.write_registry_with_hook(&reg_bytes, Some(prev_id), &live, &mut fail_sync)
                .is_err()
        );
        let (victim_p, keep_p) = (ns.path.join(".bak-v1"), ns.path.join(".bak-v2"));
        drop(ns);

        // Fresh Backups open with registry file or lock flush failure leaves victims intact.
        for slot in [&FORCE_FILE_SYNC_ERR, &FORCE_SYNC_DIR_ERR] {
            slot.with(|c| c.set(Some("sync loaded registry")));
            assert!(Backups::open(&db, None).is_err());
            assert_eq!(fs::read(&victim_p).unwrap(), b"victim-backup");
        }
        // Clearing the fault flushes cleanly and completes recovery.
        let mut backups = Backups::open(&db, None).unwrap();
        backups.recover().unwrap();
        assert!(!victim_p.exists() && fs::read(&keep_p).unwrap() == b"keep-backup");
    }

    #[test]
    fn bootstrap_retry_flushes_existing_dir_generation_before_binding() {
        let token = Uuid::now_v7();
        let encoded = encode_generation(token);
        for fallback in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (db, live) = init_db(dir.path());
            let (ns_p, dh) = mk_ns_dir(&db);
            let rp = db.with_file_name("fleet.db.fleet-backups.json");
            let file_op = if fallback {
                drop(dh);
                win_ipc_acl::create_private_file_new(&ns_p.join(DOT_GEN))
                    .unwrap()
                    .write_all(&encoded)
                    .unwrap();
                "sync .generation"
            } else {
                open_ads(&dh, true, win_fs::FILE_WRITE_DATA, true)
                    .unwrap()
                    .write_all(&encoded)
                    .unwrap();
                drop(dh);
                "sync directory generation stream"
            };
            let _g = fallback.then(|| set_flag(&FORCE_NO_DIR_ADS));
            for (slot, op) in [
                (&FORCE_FILE_SYNC_ERR, file_op),
                (&FORCE_SYNC_DIR_ERR, "sync directory generation"),
            ] {
                slot.with(|c| c.set(Some(op)));
                assert!(Namespace::open(&db, true, &live).is_err());
                assert!(!rp.exists() && !ns_p.join("binding.pending").exists());
            }
            let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
            assert_eq!(ns.directory_identity.generation, Some(token));
            drop(ns);
            assert_eq!(open_gen(&db, &live), Some(token));
        }
    }

    #[test]
    fn refs_empty_first_start_reopen_and_non_empty_migration_refusal() {
        const STEPS: [crate::migrate::Step; 2] = [
            crate::migrate::Step {
                sql: "CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1);",
            },
            crate::migrate::Step {
                sql: "ALTER TABLE items ADD COLUMN note TEXT NOT NULL DEFAULT 'ok';",
            },
        ];
        struct HighGuard;
        impl Drop for HighGuard {
            fn drop(&mut self) {
                FORCE_HIGH_FILE_ID.with(|c| c.set(HighFileIdMode::Off));
            }
        }
        let set_high = |mode: HighFileIdMode| {
            FORCE_HIGH_FILE_ID.with(|c| c.set(mode));
            HighGuard
        };
        let assert_refs_err = |err: StoreError, dir: &Path, db: &Path| {
            let msg = err.to_string();
            assert!(
                matches!(&err, StoreError::Io(io_e) if io_e.kind() == io::ErrorKind::Unsupported),
                "expected Unsupported io error, got: {err:?}"
            );
            assert!(msg.contains(REFS_UNSUPPORTED), "unexpected msg: {msg}");
            assert!(
                !msg.contains(&dir.display().to_string()),
                "path leaked: {msg}"
            );
            assert!(!namespace_path(db).exists(), "orphan namespace dir left");
        };

        // 1. Brand-new empty DB first start and subsequent up-to-date reopen succeed on ReFS.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("fleet.db");
        {
            let _g = set_high(HighFileIdMode::All);
            let store = crate::Store::open(&db, crate::StoreConfig::default()).unwrap();
            drop(store);
            let reopened = crate::Store::open(&db, crate::StoreConfig::default()).unwrap();
            drop(reopened);
        }
        assert!(!namespace_path(&db).exists());
        assert!(!db.with_file_name("fleet.db.fleet-backups.json").exists());

        // 2. Live exclusion compares full 128-bit IDs without low-64 truncation.
        let db_live = dir.path().join("live128.db");
        fs::write(&db_live, b"db").unwrap();
        let raw = win_fs::file_identity(&File::open(&db_live).unwrap())
            .unwrap()
            .stable_id()
            .unwrap();
        {
            let _g = set_high(HighFileIdMode::All);
            let live = LiveFiles::capture(&db_live, None).unwrap();
            assert!(
                live.protects_stable((raw.0, raw.1 | (1u128 << 64)))
                    .unwrap()
            );
            assert!(
                !live
                    .protects_stable((raw.0, raw.1 | (2u128 << 64)))
                    .unwrap()
            );
            assert!(!live.protects_stable(raw).unwrap());
        }

        // 3. Non-empty older DB migration refuses cleanly with plain message and zero orphan dir
        //    both when parent ID > u64::MAX and when low-ID parent creates > u64::MAX child dir.
        let parent_dir = win_fs::open_dir_walk_no_follow(dir.path()).unwrap();
        let parent_raw = win_fs::file_identity(&parent_dir)
            .unwrap()
            .stable_id()
            .unwrap();
        drop(parent_dir);
        for (name, mode) in [
            ("migrate-all.db", HighFileIdMode::All),
            ("migrate-child.db", HighFileIdMode::Except(parent_raw)),
        ] {
            let mdb = dir.path().join(name);
            let mut conn = Connection::open(&mdb).unwrap();
            crate::migrate::run(&mut conn, &mdb, &STEPS[..1]).unwrap();
            let _g = set_high(mode);
            let err = crate::migrate::run(&mut conn, &mdb, &STEPS).unwrap_err();
            assert_refs_err(err, dir.path(), &mdb);
        }

        // 4. Existing bound root whose ID overflows 64 bits also yields path-free Unsupported.
        let bound_db = dir.path().join("migrate-bound.db");
        let mut conn = Connection::open(&bound_db).unwrap();
        crate::migrate::run(&mut conn, &bound_db, &STEPS[..1]).unwrap();
        {
            let mut b = Backups::open(&bound_db, Some(&conn)).unwrap();
            let _ = b.copy(&conn, 1).unwrap();
        }
        {
            let _g = set_high(HighFileIdMode::All);
            let err = crate::migrate::run(&mut conn, &bound_db, &STEPS).unwrap_err();
            let msg = err.to_string();
            assert!(
                matches!(&err, StoreError::Io(e) if e.kind() == io::ErrorKind::Unsupported),
                "expected Unsupported io error for existing binding, got: {err:?}"
            );
            assert!(msg.contains(REFS_UNSUPPORTED), "unexpected msg: {msg}");
            assert!(
                !msg.contains(&dir.path().display().to_string()),
                "path leaked: {msg}"
            );
        }
    }

    #[test]
    fn sharing_conflict_retry_recovers_short_conflicts_and_bounds_failures() {
        struct ErrGuard(&'static std::thread::LocalKey<Cell<(i32, usize)>>);
        impl Drop for ErrGuard {
            fn drop(&mut self) {
                self.0.with(|c| c.set((0, 0)));
            }
        }
        let zs = set_flag(&ZERO_SLEEP_RETRY);
        let dir = tempfile::tempdir().unwrap();
        let (db, live) = init_db(dir.path());
        let ns = Namespace::open(&db, true, &live).unwrap().unwrap();
        let (f, id) = mk(&ns, "stage", &live);
        drop(f);

        // 1. Short ERROR_SHARING_VIOLATION (32) and ERROR_LOCK_VIOLATION (33) recover on open.
        for code in [32, 33] {
            let _g = ErrGuard(&INJECT_OPEN_ERR);
            INJECT_OPEN_ERR.with(|c| c.set((code, 2)));
            assert_eq!(ns.identity(OsStr::new("stage"), &live).unwrap(), Some(id));
            assert_eq!(INJECT_OPEN_ERR.with(Cell::get).1, 0);
        }

        // 2. Persistent sharing conflict stops at bounded MAX_SHARING_ATTEMPTS cap.
        {
            let _cap = with_budget(Some(OVERALL_WAIT_CAP), Some(Duration::from_secs(1)));
            let _g = ErrGuard(&INJECT_OPEN_ERR);
            INJECT_OPEN_ERR.with(|c| c.set((32, MAX_SHARING_ATTEMPTS + 2)));
            assert!(ns.identity(OsStr::new("stage"), &live).is_err());
            assert_eq!(INJECT_OPEN_ERR.with(Cell::get).1, 2);
        }

        // 3. Access-denied (5) on managed open is never retried.
        {
            let _g = ErrGuard(&INJECT_OPEN_ERR);
            INJECT_OPEN_ERR.with(|c| c.set((5, 3)));
            assert!(ns.identity(OsStr::new("stage"), &live).is_err());
            assert_eq!(INJECT_OPEN_ERR.with(Cell::get).1, 2);
        }

        // 4. Zero budget stops after one attempt, and post-pause exhaustion stops before retry.
        let mut calls = 0usize;
        let expired_err = retry_sharing_with(
            Duration::ZERO,
            MAX_SHARING_ATTEMPTS,
            |_| {},
            || {
                calls += 1;
                Err::<(), _>(io::Error::from_raw_os_error(32))
            },
        )
        .unwrap_err();
        assert_eq!(expired_err.raw_os_error(), Some(32));
        assert_eq!(calls, 1);

        let mut post_calls = 0usize;
        let post_err = retry_sharing_with(
            Duration::from_millis(100),
            MAX_SHARING_ATTEMPTS,
            |_| std::thread::sleep(Duration::from_millis(120)),
            || {
                post_calls += 1;
                Err::<(), _>(io::Error::from_raw_os_error(32))
            },
        )
        .unwrap_err();
        assert_eq!(post_err.raw_os_error(), Some(32));
        assert_eq!(post_calls, 2);

        // 5. Active namespace lock contention returns WouldBlock immediately without retrying.
        let lock_err = LockedNamespace::acquire(&ns.directory, false, &live).unwrap_err();
        assert_eq!(lock_err.kind(), io::ErrorKind::WouldBlock);

        // 6. One shared wait budget governs open, ADS read, post-open recheck, and delete on "stage".
        for (slot, target, expected_op, need_recheck) in [
            (&INJECT_OPEN_ERR, "stage", "open managed file", false),
            (&INJECT_ADS_ERR, "file-ads", "read managed gen", false),
            (&INJECT_ANY_ERR, "stage", "recheck", true),
            (&INJECT_DELETE_ERR, "stage", "unlink owned file", false),
        ] {
            let _dl = with_budget(Some(Duration::ZERO), Some(Duration::ZERO));
            POST_OPEN_RECHECK_HIT.with(|c| c.set(false));
            INJECT_TARGET.with(|c| c.set(Some(target)));
            let _g = ErrGuard(slot);
            slot.with(|c| c.set((32, 1)));
            let err = ns.unlink(OsStr::new("stage"), id, &live).unwrap_err();
            INJECT_TARGET.with(|c| c.set(None));
            if need_recheck {
                assert!(POST_OPEN_RECHECK_HIT.with(Cell::get));
            }
            assert!(err.to_string().contains(expected_op), "unexpected: {err}");
            assert_eq!(slot.with(Cell::get).1, 0);
            assert!(ns.path.join("stage").exists());
        }

        // 6b. Transient sharing/lock error during ADS stream read retries open+read from byte 0.
        {
            let _g = ErrGuard(&INJECT_ADS_READ_ERR);
            INJECT_ADS_READ_ERR.with(|c| c.set((33, 2)));
            assert_eq!(ns.identity(OsStr::new("stage"), &live).unwrap(), Some(id));
            assert_eq!(INJECT_ADS_READ_ERR.with(Cell::get).1, 0);
        }

        // 6d. Short lock conflict during bounded stream reads retries in sync and ADS recovery.
        {
            let _g = ErrGuard(&INJECT_READ_ERR);
            let dir_gen = ns.directory_identity.generation.unwrap();
            INJECT_READ_ERR.with(|c| c.set((33, 2)));
            sync_dir_generation(
                &ns.directory,
                ns.dir_gen_mode,
                dir_gen,
                &ns.path,
                &ns.lock,
                &live,
            )
            .unwrap();
            assert_eq!(INJECT_READ_ERR.with(Cell::get).1, 0);

            let rec_p = ns.path.join("recover-stream");
            let rec_f = win_ipc_acl::create_private_file_new(&rec_p).unwrap();
            let mut s = open_ads(&rec_f, false, win_fs::FILE_WRITE_DATA, true).unwrap();
            s.write_all(&[2u8]).unwrap();
            drop(s);
            let tok = Uuid::now_v7();
            INJECT_READ_ERR.with(|c| c.set((33, 2)));
            stamp_ads(&rec_f, false, tok, true).unwrap();
            assert_eq!(INJECT_READ_ERR.with(Cell::get).1, 0);
            assert_eq!(read_ads_generation(&rec_f, false).unwrap(), Some(tok));
            drop(rec_f);
            fs::remove_file(&rec_p).unwrap();
        }

        // 6c-7a. Rename and unlink retries stop before mutating if re-checks exhaust the deadline.
        for is_rename in [true, false] {
            let _dl = with_budget(
                Some(Duration::from_millis(60)),
                Some(Duration::from_millis(60)),
            );
            let _g = ErrGuard(&INJECT_DELETE_ERR);
            OP_ATTEMPTS.with(|c| c.set(0));
            INJECT_DELETE_ERR.with(|c| c.set((32, 1)));
            PRE_RETRY_PAUSE_MS.with(|c| c.set(100));
            let err = if is_rename {
                ns.rename_checked("stage", "published", id, false, None, &live)
                    .unwrap_err()
            } else {
                ns.unlink(OsStr::new("stage"), id, &live).unwrap_err()
            };
            PRE_RETRY_PAUSE_MS.with(|c| c.set(0));
            assert!(err.to_string().contains("os error 32"), "unexpected: {err}");
            assert_eq!(OP_ATTEMPTS.with(Cell::get), 1);
            assert!(ns.path.join("stage").exists() && !ns.path.join("published").exists());
        }

        // 7b. Unlink retry re-runs pre-delete checks (sparing replaced file) and retries cleanly.
        {
            let (_g, sp) = (ErrGuard(&INJECT_DELETE_ERR), ns.path.join("stage"));
            INJECT_DELETE_ERR.with(|c| c.set((32, 1)));
            ON_DELETE_RETRY.with(|c| {
                *c.borrow_mut() = Some(Box::new(move || {
                    fs::remove_file(&sp).unwrap();
                    let f = win_ipc_acl::create_private_file_new(&sp).unwrap();
                    stamp_ads(&f, false, Uuid::now_v7(), false).unwrap();
                }));
            });
            assert!(!ns.unlink(OsStr::new("stage"), id, &live).unwrap());
            let new_id = ns.identity(OsStr::new("stage"), &live).unwrap().unwrap();
            assert_ne!(new_id.generation, id.generation);

            // Same-generation replacement during unlink retry is spared and returns Ok(false).
            let (sp2, alt) = (ns.path.join("stage"), ns.path.join("stage.alt"));
            let same_gen = new_id.generation.unwrap();
            INJECT_DELETE_ERR.with(|c| c.set((32, 1)));
            ON_DELETE_RETRY.with(|c| {
                *c.borrow_mut() = Some(Box::new(move || {
                    let f = win_ipc_acl::create_private_file_new(&alt).unwrap();
                    stamp_ads(&f, false, same_gen, false).unwrap();
                    drop(f);
                    fs::remove_file(&sp2).unwrap();
                    fs::rename(&alt, &sp2).unwrap();
                }));
            });
            assert!(!ns.unlink(OsStr::new("stage"), new_id, &live).unwrap());
            let after = ns.identity(OsStr::new("stage"), &live).unwrap().unwrap();
            assert_eq!(after.generation, new_id.generation);
            assert_ne!(after.inode, new_id.inode);

            // Same-generation replacement during open_file sharing retry is spared.
            let _og = ErrGuard(&INJECT_OPEN_ERR);
            let (sp3, alt3) = (ns.path.join("stage"), ns.path.join("stage.alt2"));
            INJECT_TARGET.with(|c| c.set(Some("stage")));
            INJECT_OPEN_ERR.with(|c| c.set((32, 1)));
            ON_OPEN_RETRY.with(|c| {
                *c.borrow_mut() = Some(Box::new(move || {
                    let f = win_ipc_acl::create_private_file_new(&alt3).unwrap();
                    stamp_ads(&f, false, same_gen, false).unwrap();
                    drop(f);
                    fs::remove_file(&sp3).unwrap();
                    fs::rename(&alt3, &sp3).unwrap();
                }));
            });
            assert!(!ns.unlink(OsStr::new("stage"), after, &live).unwrap());
            INJECT_TARGET.with(|c| c.set(None));
            let after = ns.identity(OsStr::new("stage"), &live).unwrap().unwrap();
            assert!(after.generation == new_id.generation && after.inode != new_id.inode);

            INJECT_DELETE_ERR.with(|c| c.set((32, 2)));
            assert!(ns.unlink(OsStr::new("stage"), after, &live).unwrap());
            assert!(INJECT_DELETE_ERR.with(Cell::get).1 == 0 && !ns.path.join("stage").exists());
        }

        // 8a-b. 2s wait-between-tries cap halts retries; slow flushes (> 2s) do not consume it.
        {
            let _overall = with_budget(Some(OVERALL_WAIT_CAP), None);
            let err32 = || Err::<(), _>(io::Error::from_raw_os_error(32));
            for _ in 0..8 {
                assert_eq!(
                    retry_sharing_open(err32).unwrap_err().raw_os_error(),
                    Some(32)
                );
            }
            let late = Cell::new(0usize);
            let hit = retry_sharing_open(|| {
                late.set(late.get() + 1);
                err32()
            });
            assert!(hit.is_err() && remaining_wait().is_zero() && late.get() == 1);
        }
        drop(zs);
        let dir2 = tempfile::tempdir().unwrap();
        let (db2, live2) = init_db(dir2.path());
        let (_g, t0) = (ErrGuard(&INJECT_OPEN_ERR), Instant::now());
        FORCE_SYNC_DELAY_MS.with(|c| c.set(350));
        let mut arm = |bound, _: &Path| {
            if t0.elapsed() >= OVERALL_WAIT_CAP || bound == Boundary::BindingSynced {
                FORCE_SYNC_DELAY_MS.with(|c| c.set(0));
            }
            if bound == Boundary::BindingSynced {
                INJECT_OPEN_ERR.with(|c| c.set((32, 2)));
            }
            Ok(())
        };
        let res = Namespace::open_with_hook(&db2, true, &live2, &mut arm);
        FORCE_SYNC_DELAY_MS.with(|c| c.set(0));
        assert!(res.unwrap().is_some() && t0.elapsed() > OVERALL_WAIT_CAP);
        assert_eq!(INJECT_OPEN_ERR.with(Cell::get).1, 0);

        // 9. Short sharing conflict on database parent folder during open succeeds on retry.
        {
            let sub = dir2.path().join("open-retry");
            fs::create_dir(&sub).unwrap();
            let (sub_db, sub_live) = init_db(&sub);
            let (tx, rx) = std::sync::mpsc::channel();
            let sub_hold = sub.clone();
            let holder = std::thread::spawn(move || {
                let h = OpenOptions::new()
                    .access_mode(win_fs::FILE_READ_DATA)
                    .share_mode(0)
                    .custom_flags(0x0200_0000)
                    .open(&sub_hold)
                    .unwrap();
                tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(40));
                drop(h);
            });
            rx.recv().unwrap();
            assert!(Namespace::open(&sub_db, true, &sub_live).unwrap().is_some());
            holder.join().unwrap();
        }
    }

    fn seed_reopen_db(dir: &Path) -> (PathBuf, Connection, PathBuf) {
        let db = dir.join("fleet.db");
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t (v TEXT NOT NULL);
             INSERT INTO t VALUES ('v1-row');",
        )
        .unwrap();
        let mut b = Backups::open(&db, Some(&conn)).unwrap();
        let prior = b.copy(&conn, 1).unwrap();
        drop(b);
        conn.execute("INSERT INTO t VALUES ('v2-row')", []).unwrap();
        (db, conn, prior)
    }

    fn read_rows(path: &Path) -> Vec<String> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let conn = Connection::open_with_flags(path, flags).unwrap();
        let mut stmt = conn.prepare("SELECT v FROM t ORDER BY v").unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(std::result::Result::unwrap)
            .collect()
    }

    fn has_stage_file(ns_dir: &Path) -> bool {
        fs::read_dir(ns_dir).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            let s = name.to_string_lossy();
            s == "stage" || s.contains(".tmp-")
        })
    }

    #[test]
    fn reopen_after_interrupted_publication_before_rename() {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn, prior) = seed_reopen_db(dir.path());
        let ns_dir = namespace_path(&db);
        {
            let mut b = Backups::open(&db, Some(&conn)).unwrap();
            let mut stop = |bound, p: &Path| {
                if bound == Boundary::BeforeNoReplaceRename
                    && p.file_name() == Some(OsStr::new(".bak-v2"))
                {
                    Err(io::Error::other("stop before rename").into())
                } else {
                    Ok(())
                }
            };
            assert!(b.copy_with_hook(&conn, 2, &mut stop).is_err());
        }
        assert!(has_stage_file(&ns_dir) && !ns_dir.join(".bak-v2").exists());
        let mut reopened = Backups::open(&db, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(read_rows(&prior), vec!["v1-row"]);
        assert!(!ns_dir.join(".bak-v2").exists() && !has_stage_file(&ns_dir));
        let fresh = reopened.copy(&conn, 2).unwrap();
        assert_eq!(read_rows(&fresh), vec!["v1-row", "v2-row"]);
    }

    #[test]
    fn reopen_after_interrupted_publication_post_rename_before_sync() {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn, prior) = seed_reopen_db(dir.path());
        let ns_dir = namespace_path(&db);
        {
            let mut b = Backups::open(&db, Some(&conn)).unwrap();
            let mut arm = |bound, p: &Path| {
                if bound == Boundary::BeforeNoReplaceRename
                    && p.file_name() == Some(OsStr::new(".bak-v2"))
                {
                    FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync backup publication")));
                }
                Ok(())
            };
            assert!(b.copy_with_hook(&conn, 2, &mut arm).is_err());
        }
        assert!(ns_dir.join(".bak-v2").exists());
        let mut reopened = Backups::open(&db, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(read_rows(&prior), vec!["v1-row"]);
        assert!(!ns_dir.join(".bak-v2").exists() && !has_stage_file(&ns_dir));
        let fresh = reopened.copy(&conn, 2).unwrap();
        assert_eq!(read_rows(&fresh), vec!["v1-row", "v2-row"]);
    }

    #[test]
    fn reopen_after_interrupted_publication_post_complete_rename_before_sync() {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn, prior) = seed_reopen_db(dir.path());
        let ns_dir = namespace_path(&db);
        let v2_bak = ns_dir.join(".bak-v2");
        {
            let mut b = Backups::open(&db, Some(&conn)).unwrap();
            let mut arm = |bound, _: &Path| {
                if bound == Boundary::PublicationSynced {
                    FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync registry publication")));
                }
                Ok(())
            };
            assert!(b.copy_with_hook(&conn, 2, &mut arm).is_err());
        }
        assert!(v2_bak.exists());

        // Re-arm one-shot flush fault on reopen: must fail closed leaving completed snapshot intact.
        FORCE_SYNC_DIR_ERR.with(|c| c.set(Some("sync loaded registry")));
        assert!(Backups::open(&db, Some(&conn)).is_err());
        assert_eq!(read_rows(&v2_bak), vec!["v1-row", "v2-row"]);

        let mut reopened = Backups::open(&db, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert_eq!(read_rows(&prior), vec!["v1-row"]);
        assert_eq!(read_rows(&v2_bak), vec!["v1-row", "v2-row"]);
        assert!(!has_stage_file(&ns_dir));
        let next = reopened.copy(&conn, 3).unwrap();
        assert_eq!(read_rows(&next), vec!["v1-row", "v2-row"]);
    }

    #[test]
    fn reopen_after_interrupted_publication_before_stage_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn, prior) = seed_reopen_db(dir.path());
        let ns_dir = namespace_path(&db);
        // Seed a failed migration snapshot for version 2 so retry cleanup has a real victim.
        let failed = {
            let mut b = Backups::open(&db, Some(&conn)).unwrap();
            let f = b.copy(&conn, 2).unwrap();
            b.failed_attempt(&f).unwrap();
            f
        };
        let mut replacement = PathBuf::new();
        {
            let mut b = Backups::open(&db, Some(&conn)).unwrap();
            let mut stop = |bound, p: &Path| {
                if bound == Boundary::CompleteRegistered {
                    replacement = p.to_path_buf();
                    Err(io::Error::other("stop before cleanup unlink").into())
                } else {
                    Ok(())
                }
            };
            assert!(b.copy_with_hook(&conn, 2, &mut stop).is_err());
        }
        assert!(failed.exists() && replacement.exists() && replacement != failed);
        // Materialize a matching leftover stage file for the completed entry so reopen
        // exercises the leftover-stage unlink path in Backups::recover.
        let reg: Registry =
            serde_json::from_slice(&fs::read(ns_dir.join("registry.json")).unwrap()).unwrap();
        let completed = reg
            .entries
            .iter()
            .find(|e| e.phase == Phase::Complete && ns_dir.join(&e.destination) == replacement)
            .unwrap();
        let leftover_stage = ns_dir.join(&completed.stage);
        let stage_f = win_ipc_acl::create_private_file_new(&leftover_stage).unwrap();
        stamp_ads(
            &stage_f,
            false,
            completed.identity.generation.unwrap(),
            false,
        )
        .unwrap();
        drop(stage_f);
        assert!(leftover_stage.exists());

        let mut reopened = Backups::open(&db, Some(&conn)).unwrap();
        reopened.recover().unwrap();
        assert!(!leftover_stage.exists() && !failed.exists());
        assert_eq!(read_rows(&prior), vec!["v1-row"]);
        assert_eq!(read_rows(&replacement), vec!["v1-row", "v2-row"]);
        assert!(!has_stage_file(&ns_dir));
        let next = reopened.copy(&conn, 3).unwrap();
        assert_eq!(read_rows(&next), vec!["v1-row", "v2-row"]);
    }

    #[test]
    fn dot_generation_recovery_retries_and_refs_checks() {
        use std::sync::{Arc, atomic::*};
        use tracing::{Event, Level, Metadata, Subscriber, field::*, span::*};
        struct WarnCount(Arc<AtomicUsize>);
        impl Visit for WarnCount {
            fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
                if f.name() == "message" && format!("{v:?}").contains("ReFS") {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        impl Subscriber for WarnCount {
            fn enabled(&self, m: &Metadata<'_>) -> bool {
                *m.level() == Level::WARN
            }
            fn new_span(&self, _: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _: &Id, _: &Record<'_>) {}
            fn record_follows_from(&self, _: &Id, _: &Id) {}
            fn event(&self, e: &Event<'_>) {
                if *e.metadata().level() == Level::WARN {
                    e.record(&mut WarnCount(Arc::clone(&self.0)));
                }
            }
            fn enter(&self, _: &Id) {}
            fn exit(&self, _: &Id) {}
        }
        let dir = tempfile::tempdir().unwrap();
        let wr_priv = |p: &Path, b: &[u8]| {
            let mut f = win_ipc_acl::create_private_file_new(p).unwrap();
            f.write_all(b).unwrap();
            f
        };
        let mk_inc = |tag: &str| {
            let sub = dir.path().join(tag);
            fs::create_dir(&sub).unwrap();
            let (db, live) = init_db(&sub);
            let (ns_p, _) = mk_ns_dir(&db);
            let gp = ns_p.join(DOT_GEN);
            drop(wr_priv(&gp, &[2u8]));
            (db, live, ns_p, gp)
        };
        let open_ok = |db: &Path, l: &LiveFiles| Namespace::open(db, true, l).unwrap().unwrap();
        let set_del = |t, c, n| {
            INJECT_TARGET.with(|x| x.set(t));
            INJECT_DELETE_ERR.with(|e| e.set((c, n)));
        };
        let is_refs_err = |e: &StoreError| {
            matches!(e, StoreError::Io(i) if i.kind() == io::ErrorKind::Unsupported)
                && e.to_string().contains(REFS_UNSUPPORTED)
        };
        macro_rules! cb {
            ($s:ident, $b:expr) => {
                $s.with(|c| *c.borrow_mut() = Some(Box::new($b)));
            };
        }
        let _zs = set_flag(&ZERO_SLEEP_RETRY);
        {
            let _fb = set_flag(&FORCE_NO_DIR_ADS);
            // 1. Swapping .generation before publish stops with AlreadyExists.
            let (db, live, _, gp) = mk_inc("d1");
            let (swapped, gp_h) = (encode_generation(Uuid::now_v7()), gp.clone());
            cb!(ON_DOTGEN_PUBLISH, move || drop(wr_priv(&gp_h, &swapped)));
            let err = Namespace::open(&db, true, &live).unwrap_err().to_string();
            assert!(err.contains("already exists") || err.contains("183"));
            assert_eq!(fs::read(&gp).unwrap(), swapped);
            // 2. Failed rename after delete leaves DirGen::Missing and next open repairs.
            let (db, live, _, gp) = mk_inc("d2");
            cb!(ON_DOTGEN_PUBLISH, move || set_del(Some(DOT_GEN), 5, 1));
            assert!(Namespace::open(&db, true, &live).is_err());
            set_del(None, 0, 0);
            assert!(!gp.exists() && open_ok(&db, &live).directory_identity.generation.is_some());
            assert!(gp.is_file());
            // 3. Sharing retries on scratch delete, .generation delete & publish, recover_slots.
            let (db, live, ns_p, _) = mk_inc("d3");
            drop(win_ipc_acl::create_private_file_new(&ns_p.join("registry.next")).unwrap());
            set_del(Some("registry.next"), 32, 2);
            cb!(ON_DOTGEN_PUBLISH, move || {
                assert_eq!(INJECT_DELETE_ERR.with(Cell::get).1, 0);
                set_del(Some(DOT_GEN), 32, 2);
            });
            let ns = open_ok(&db, &live);
            assert_eq!(INJECT_DELETE_ERR.with(Cell::get).1, 0);
            drop(mk(&ns, "stage", &live).0);
            set_del(Some("stage"), 32, 2);
            ns.recover_slots(&Registry::default(), &live).unwrap();
            assert!(INJECT_DELETE_ERR.with(Cell::get).1 == 0 && !ns.path.join("stage").exists());
            let (db, live, _, _) = mk_inc("d4");
            set_del(Some(DOT_GEN), 32, 2);
            assert!(open_ok(&db, &live).directory_identity.generation.is_some());
            assert_eq!(INJECT_DELETE_ERR.with(Cell::get).1, 0);
            set_del(None, 0, 0);
            // 4. Swapping .generation with another incomplete file before reopen refuses without delete.
            let (db, live, _, gp) = mk_inc("d5");
            let (gp_sw, sw_id) = (gp.clone(), std::rc::Rc::new(Cell::new(None)));
            let sw_c = std::rc::Rc::clone(&sw_id);
            cb!(ON_DOTGEN_REOPEN, move || {
                fs::remove_file(&gp_sw).unwrap();
                sw_c.set(Some(stable_id_of(&wr_priv(&gp_sw, &[2u8, 9u8])).unwrap()));
            });
            let err = Namespace::open(&db, true, &live).unwrap_err().to_string();
            assert!(err.contains(".generation changed") && fs::read(&gp).unwrap() == [2u8, 9u8]);
            let cur_id = stable_id_of(&File::open(&gp).unwrap()).unwrap();
            assert_eq!(cur_id, sw_id.get().unwrap());
        }
        // 5. FORCE_REFS_VOLUME refuses non-empty migrations (unbound & bound before recover), warns on empty.
        let st = |sql| crate::migrate::Step { sql };
        let steps = [
            st("CREATE TABLE t(x INT); INSERT INTO t VALUES (1);"),
            st("ALTER TABLE t ADD COLUMN y INT NOT NULL DEFAULT 0;"),
            st("ALTER TABLE t ADD COLUMN z INT NOT NULL DEFAULT 0;"),
        ];
        let mdb = dir.path().join("mig.db");
        let mut conn = Connection::open(&mdb).unwrap();
        let mig = |c: &mut Connection, n| crate::migrate::run(c, &mdb, &steps[..n]);
        mig(&mut conn, 1).unwrap();
        {
            let _rf = set_flag(&FORCE_REFS_VOLUME);
            assert!(is_refs_err(&mig(&mut conn, 2).unwrap_err()) && !namespace_path(&mdb).exists());
            let (empty_db, warns) = (dir.path().join("empty.db"), Arc::new(AtomicUsize::new(0)));
            tracing::subscriber::with_default(WarnCount(Arc::clone(&warns)), || {
                drop(crate::Store::open(&empty_db, crate::StoreConfig::default()).unwrap());
            });
            assert!(warns.load(Ordering::Relaxed) == 1 && !namespace_path(&empty_db).exists());
        }
        // Bind namespace on NTFS, seed leftover registry.next, then refuse ReFS before recover runs.
        mig(&mut conn, 2).unwrap();
        let leftover = namespace_path(&mdb).join("registry.next");
        drop(win_ipc_acl::create_private_file_new(&leftover).unwrap());
        {
            let _rf = set_flag(&FORCE_REFS_VOLUME);
            assert!(is_refs_err(&mig(&mut conn, 3).unwrap_err()) && leftover.exists());
        }
        // 6. open + recover + copy share one 2 s overall wait cap across migrate::run.
        INJECT_TARGET.with(|t| t.set(Some("registry.json")));
        INJECT_OPEN_ERR.with(|e| e.set((32, 1)));
        cb!(ON_OPEN_RETRY, move || {
            let cut = Duration::from_millis(1950);
            let sub = |WaitBudget(o, s)| WaitBudget(o.saturating_sub(cut), s);
            WAIT_BUDGET.with(|b| b.set(b.get().map(sub)));
            set_del(Some("stage"), 32, 8);
        });
        assert!(mig(&mut conn, 3).is_err());
        let rem_del = INJECT_DELETE_ERR.with(Cell::get).1;
        set_del(None, 0, 0);
        assert!(rem_del > 0 && !leftover.exists() && INJECT_OPEN_ERR.with(Cell::get).1 == 0);
    }
}
