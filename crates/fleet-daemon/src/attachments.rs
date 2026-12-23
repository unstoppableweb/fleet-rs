//! Files people attach to messages (ARCHITECTURE section 3, "Attachments").
//!
//! A client names files in `TurnInput::attachments`; [`Attachments::resolve`]
//! checks each one and copies it into the session's folder,
//! `$FLEET_HOME/attachments/<session>/`, before the turn reaches the harness,
//! so the agent reads a stable file fleet owns and never the person's own
//! (which may change or go away). Bytes without a path (a pasted screenshot)
//! are uploaded first with [`Attachments::stage`] into the session's
//! `staged/` folder; sending one moves it next to the others.
//!
//! What is refused, with the reason, before anything is sent: a relative
//! path, a folder or any other non-regular file (links are followed once, so
//! a link to a file attaches the file), a file over
//! [`MAX_FILE_BYTES`], more than [`MAX_PER_MESSAGE`] files or
//! [`MAX_MESSAGE_BYTES`] in one message, and anything else inside the data
//! root (fleet's database, tokens, other sessions' attachments). A client
//! cannot set an attachment's metadata itself.
//!
//! Lifetime: Canopy's, per session instead of per worktree. Sent files stay
//! as long as the session's transcript can show them; the folder goes when
//! the session or its worktree is gone ([`Attachments::sweep`], after a
//! worktree or project removal and at start). Uploads that were never sent
//! go when the session stops and after a day.
//!
//! Every filesystem step runs on tokio's blocking pool.

mod cleanup;
mod directory;
#[cfg(windows)]
mod ops;
mod staging;

pub(crate) use directory::Directory;
#[cfg(windows)]
pub use ops::AttachmentSweepSummary;
pub(crate) use staging::{DaemonCleanupTicket, StagedLockGuard, StopCommitGuard, UploadTicket};
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
#[cfg(any(unix, test))]
use std::io::Write as _;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::attachment::paths::SourceLocation;
use fleet_core::attachment::{
    Attachment, AttachmentRequest, MAX_FILE_BYTES, MAX_MESSAGE_BYTES, MAX_NAME_BYTES,
    MAX_PER_MESSAGE, SNIFF_BYTES, Size, classify, disk_name,
};
#[cfg(any(unix, test))]
use fleet_core::attachment::{MAX_STAGED_BYTES, MAX_STAGED_PER_SESSION};
use fleet_core::event::{ContentBlock, TurnInput};
use fleet_protocol::StagedAttachment;

use crate::config::Paths;
use crate::error::{ServiceError, ServiceResult};
use crate::worktrees::ledger::{KeyGuard, KeyedLocks};

/// The folder of uploads not sent yet, inside a session's folder.
const STAGED: &str = "staged";
/// How long an upload that was never sent is kept.
pub const STAGED_MAX_AGE: Duration = Duration::from_hours(24);
/// Most `-N` suffixes tried for a free name.
const MAX_SUFFIX: u32 = 999;

type ReferenceReceiver = (
    std::sync::Arc<crate::worktrees::WorktreeService>,
    ReferenceScope,
);

#[derive(Clone)]
pub(crate) struct ReferenceScope {
    kind: fleet_core::model::HarnessKind,
    owner: Option<fleet_core::WorktreeId>,
    cwd: PathBuf,
}

impl ReferenceScope {
    pub(crate) fn new(
        row: &fleet_core::model::Session,
        kind: fleet_core::model::HarnessKind,
    ) -> Self {
        Self {
            kind,
            owner: row.worktree_id.or(row.checkout),
            cwd: row.cwd.clone(),
        }
    }
}

#[cfg(feature = "test-support")]
type ClaimHook = fn(&Path, bool);

#[cfg(test)]
type StagePauseSlot = parking_lot::Mutex<
    Option<(
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    )>,
>;

#[cfg(test)]
fn pause_slot(slot: &StagePauseSlot) {
    let pair = slot.lock().take();
    if let Some((entered, release)) = pair {
        let _ = entered.send(());
        let _ = release.recv();
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
struct AccessProbes {
    session_dir: std::sync::atomic::AtomicUsize,
    caller_path: std::sync::atomic::AtomicUsize,
    stop_attempts: std::sync::atomic::AtomicUsize,
    cancel_undo_done:
        parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>>,
    stage_pre_lock_pause: StagePauseSlot,
    stage_post_write_pause: StagePauseSlot,
    scan_pause: StagePauseSlot,
    stage_finalize_fail: std::sync::atomic::AtomicBool,
}

/// The attachments store: one folder per session under the data root.
#[derive(Debug, Clone)]
pub struct Attachments {
    /// `$FLEET_HOME/attachments`.
    root: PathBuf,
    /// `$FLEET_HOME`, to refuse fleet's own files.
    home: PathBuf,
    creates: std::sync::Arc<KeyedLocks>,
    staging: Arc<staging::StagingCoordinator>,
    #[cfg(feature = "test-support")]
    claim_hook: Arc<parking_lot::RwLock<Option<ClaimHook>>>,
    #[cfg(test)]
    access_probes: Arc<AccessProbes>,
}

type SweepSnapshot = Vec<(SessionId, (KeyGuard, cleanup::Folder))>;

/// Input whose attachments were copied, and how to take the copies back if
/// the turn is refused after all.
#[derive(Debug)]
#[must_use = "a refused turn must undo its copies"]
pub struct Resolved {
    /// The input with each attachment appended as an attached block and the
    /// request list emptied.
    pub input: TurnInput,
    undo: Undo,
}

/// What [`Attachments::undo`] reverses.
///
/// On Windows, callers must drop bound file handles (`TurnInput` /
/// `PreparedAttachment`) before calling [`Attachments::undo`], because
/// verified file moves open the source exclusively.
#[derive(Debug, Default)]
#[must_use]
pub struct Undo(Vec<Step>);

/// Tracks initial-turn attachment copies until dispatch settles.
///
/// On Windows, callers must drop bound file handles before `finish` or
/// `Drop` runs [`Attachments::undo`].
pub(crate) struct InitialCopies {
    undo: Option<Undo>,
    dispatched: std::sync::atomic::AtomicBool,
}

impl InitialCopies {
    pub(crate) fn arm(undo: Undo) -> Option<std::sync::Arc<Self>> {
        (!undo.0.is_empty()).then(|| {
            std::sync::Arc::new(Self {
                undo: Some(undo),
                dispatched: false.into(),
            })
        })
    }

    pub(crate) fn dispatched(&self, possible: bool) {
        self.dispatched
            .store(possible, std::sync::atomic::Ordering::Release);
    }

    fn take_unsent(&mut self) -> Option<Undo> {
        (!*self.dispatched.get_mut())
            .then(|| self.undo.take())
            .flatten()
    }

    pub(crate) async fn finish(
        this: std::sync::Arc<Self>,
        store: &Attachments,
    ) -> ServiceResult<()> {
        if let Ok(mut last) = std::sync::Arc::try_unwrap(this)
            && let Some(undo) = last.take_unsent()
        {
            store.undo(undo).await?;
        }
        Ok(())
    }
}

impl Drop for InitialCopies {
    fn drop(&mut self) {
        if let Some(undo) = self.take_unsent() {
            tokio::task::spawn_blocking(move || undo.apply());
        }
    }
}

#[derive(Debug)]
enum Step {
    /// A copy made for the message.
    Remove(Directory, OsString, directory::EntryToken, Directory),
    /// An upload moved out of `staged/`: put it back or discard if cut off.
    Restore {
        dir: Directory,
        now: OsString,
        was: OsString,
        expected: directory::EntryToken,
        entry_id: directory::StagedEntryId,
        upload_epoch: u64,
        lease: staging::RestoreLease,
        store: Attachments,
    },
}

struct UndoOnDrop {
    undo: Option<Undo>,
    #[cfg(test)]
    probes: Option<Arc<AccessProbes>>,
}

impl UndoOnDrop {
    fn run(mut self) -> ServiceResult<()> {
        let res = match self.undo.take() {
            Some(undo) if !undo.0.is_empty() => undo.apply(),
            _ => Ok(()),
        };
        #[cfg(test)]
        self.notify_done();
        res
    }

    #[cfg(test)]
    fn notify_done(&mut self) {
        if let Some(probes) = self.probes.take()
            && let Some(tx) = probes.cancel_undo_done.lock().take()
        {
            let _ = tx.send(std::thread::current().id());
        }
    }
}

impl Drop for UndoOnDrop {
    fn drop(&mut self) {
        if let Some(undo) = self.undo.take()
            && !undo.0.is_empty()
        {
            let _ = undo.apply();
        }
        #[cfg(test)]
        self.notify_done();
    }
}

struct PendingResolve {
    inner: Option<(TurnInput, Vec<ContentBlock>, Undo)>,
    #[cfg(test)]
    probes: Arc<AccessProbes>,
}

impl Drop for PendingResolve {
    fn drop(&mut self) {
        if let Some((input, _blocks, undo)) = self.inner.take() {
            // Release bound file handles before rollback (required on Windows).
            drop(input);
            let guard = UndoOnDrop {
                undo: Some(undo),
                #[cfg(test)]
                probes: Some(Arc::clone(&self.probes)),
            };
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn_blocking(move || {
                    let _ = guard.run();
                });
            } else {
                let _ = guard.run();
            }
        }
    }
}

impl Resolved {
    /// The input and the undo handle.
    pub fn into_parts(self) -> (TurnInput, Undo) {
        (self.input, self.undo)
    }
}

impl Attachments {
    /// The store under `paths.attachments`.
    #[must_use]
    pub fn new(paths: &Paths) -> Self {
        Self {
            root: paths.attachments.clone(),
            home: paths.home.clone(),
            creates: std::sync::Arc::default(),
            staging: Arc::new(staging::StagingCoordinator::new()),
            #[cfg(feature = "test-support")]
            claim_hook: Arc::default(),
            #[cfg(test)]
            access_probes: Arc::default(),
        }
    }

    /// Cancels sleeping cleanup retries and rejects new detached cleanup tasks.
    pub fn begin_shutdown(&self) {
        self.staging.begin_shutdown();
    }

    /// Live count of in-flight inline and detached attachment cleanup tasks.
    #[must_use]
    pub fn active_cleanup_count(&self) -> usize {
        self.staging.active_cleanup_count()
    }

    pub(crate) fn admit_upload(&self, session: SessionId) -> UploadTicket {
        self.staging.admit_upload(session)
    }

    pub(crate) fn begin_stop_commit(&self, session: SessionId) -> StopCommitGuard {
        StopCommitGuard::new(self.clone(), session)
    }

    pub(crate) fn stop_ticket(&self, session: SessionId) -> DaemonCleanupTicket {
        DaemonCleanupTicket::new(self.clone(), self.staging.advance_stop_cutoff(session))
    }

    #[cfg(test)]
    pub(crate) fn hold_shared_lock_for_test(&self, session: SessionId) -> StagedLockGuard {
        let dir = Directory::session(&self.home, session).unwrap();
        let lock = dir.try_lock_staged_shared().unwrap();
        StagedLockGuard::adopt_shared(lock, Some((&self.staging, session)))
    }

    #[cfg(test)]
    pub(crate) async fn stage_for_test(
        &self,
        session: SessionId,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        self.stage_local(session, name, data).await
    }

    #[cfg(test)]
    pub(crate) async fn stage_with_ticket_for_test(
        &self,
        ticket: UploadTicket,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        self.stage_local_with_ticket(ticket, name, data).await
    }

    #[cfg(test)]
    fn note_session_dir_access(&self) {
        self.access_probes
            .session_dir
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    fn note_caller_path_probe(&self) {
        self.access_probes
            .caller_path
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    fn access_counts(&self) -> (usize, usize) {
        (
            self.access_probes
                .session_dir
                .load(std::sync::atomic::Ordering::SeqCst),
            self.access_probes
                .caller_path
                .load(std::sync::atomic::Ordering::SeqCst),
        )
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_claim_hook(&self, hook: fn(&Path, bool)) {
        *self.claim_hook.write() = Some(hook);
    }

    /// The folder of `session`'s attachments.
    #[must_use]
    pub fn session_dir(&self, session: SessionId) -> PathBuf {
        self.root.join(session.to_string())
    }

    /// Reconciles recorded move leftovers under proof that this process holds
    /// the daemon [`crate::server::InstanceLock`] for the matching data root.
    ///
    /// # Errors
    /// Fails closed when the locked data root does not match or the attachments
    /// root is non-private or contains a reparse point.
    #[cfg(windows)]
    pub fn sweep_startup_leftovers(
        &self,
        lock: &crate::server::InstanceLock,
    ) -> io::Result<AttachmentSweepSummary> {
        self.sweep_startup_leftovers_with_guard(&lock.vault_sweep_guard())
    }

    #[cfg(windows)]
    pub(crate) fn sweep_startup_leftovers_with_guard(
        &self,
        guard: &crate::server::VaultSweepGuard,
    ) -> io::Result<AttachmentSweepSummary> {
        ops::sweep_startup_leftovers_with_guard(&self.home, &self.root, guard)
    }

    pub(crate) async fn hold_create(&self, session: SessionId) -> KeyGuard {
        self.creates.lock(session.to_string()).await
    }

    /// Checks and copies what `input` attaches for `session` (see the module
    /// docs). Input without attachments or local references needs no file I/O.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` naming the file and the reason when one cannot be
    /// attached (nothing is left behind), or when `content` carries
    /// attachment metadata (only the daemon sets it); `Internal` when the
    /// session's folder cannot be written.
    pub async fn resolve(&self, session: SessionId, input: TurnInput) -> ServiceResult<Resolved> {
        self.resolve_with_privacy(session, input, false, None).await
    }

    pub(crate) async fn reference_blocks(
        &self,
        input: &TurnInput,
        receiver: Option<ReferenceReceiver>,
        compact: bool,
    ) -> ServiceResult<Vec<(usize, ContentBlock)>> {
        use fleet_core::model::HarnessKind;
        let kind = receiver
            .as_ref()
            .map_or(HarnessKind::Fake, |(_, scope)| scope.kind);
        let targets: Vec<_> = input
            .content
            .iter()
            .enumerate()
            .filter(|(index, block)| {
                is_local_reference(block)
                    && (!matches!(block, ContentBlock::Text { .. })
                        || (kind == HarnessKind::Claude
                            && input.meta.checks_text_references(*index)))
            })
            .map(|(index, block)| {
                (
                    index,
                    input.meta.authored_start(index).unwrap_or(0),
                    block.clone(),
                )
            })
            .collect();
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        if let Some((index, _)) = &receiver {
            index.wait_for_reference_index().await?;
        }
        let home = self.home.clone();
        #[cfg(test)]
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let bind = |target: PathBuf| -> ServiceResult<Option<PathBuf>> {
                let target = if target.is_absolute() {
                    target
                } else {
                    let (_, scope) = receiver
                        .as_ref()
                        .filter(|(_, scope)| scope.cwd.is_absolute())
                        .ok_or_else(refused_reference)?;
                    scope.cwd.join(target)
                };
                #[cfg(test)]
                this.note_caller_path_probe();
                check_target(&target, &home, |real| match &receiver {
                    Some((index, scope)) => index.reference_checkout(real, scope.owner, &scope.cwd),
                    None => Ok(None),
                })
            };
            let mut bound = Vec::new();
            for (index, body_start, mut block) in targets {
                match &mut block {
                    ContentBlock::Text { text } => {
                        let mut replacements = Vec::new();
                        let mut offset = body_start;
                        for span in text[body_start..].split_inclusive(char::is_whitespace) {
                            let word = span.trim_end();
                            let start = offset;
                            offset += span.len();
                            let name = if start == body_start
                                && let Some(name) =
                                    word.strip_prefix("file://").filter(|name| !name.is_empty())
                            {
                                name
                            } else if let Some(name) = word.strip_prefix('@').filter(|name| {
                                (name.starts_with(['/', '.']) && !name.contains(':'))
                                    || (!name.is_empty()
                                        && name.bytes().all(|byte| {
                                            byte.is_ascii_alphanumeric() || b"._-".contains(&byte)
                                        }))
                            }) {
                                name
                            } else {
                                continue;
                            };
                            if let Some(path) = bind(name.into())? {
                                let path = path.to_str().ok_or_else(refused_reference)?;
                                if compact && (path.chars().any(char::is_control) || path.trim_end() != path) {
                                    return Err(ServiceError::invalid("native compaction cannot represent the checked file location exactly; use a different file location"));
                                }
                                replacements.push((
                                    start..start + word.len(),
                                    if compact {
                                        path.to_owned()
                                    } else {
                                        format!("@{path}")
                                    },
                                ));
                            }
                        }
                        if replacements.is_empty() {
                            continue;
                        }
                        for (range, value) in replacements.into_iter().rev() {
                            text.replace_range(range, &value);
                        }
                    }
                    ContentBlock::Resource { uri, .. } => {
                        let path = bind(reference_path(
                            uri,
                            kind,
                            receiver.as_ref().map(|(_, scope)| scope.cwd.as_path()),
                        )?)?
                        .ok_or_else(refused_reference)?;
                        *uri = if matches!(kind, HarnessKind::Claude | HarnessKind::Codex) {
                            #[cfg(windows)]
                            if kind == HarnessKind::Claude {
                                let path_str = path.to_str().ok_or_else(refused_reference)?;
                                fleet_core::file_uri::try_path_to_literal_uri(path_str)
                                    .filter(|uri| uri.starts_with("file:///"))
                                    .ok_or_else(refused_reference)?
                            } else {
                                format!("file://{}", path.to_str().ok_or_else(refused_reference)?)
                            }
                            #[cfg(not(windows))]
                            {
                                format!("file://{}", path.to_str().ok_or_else(refused_reference)?)
                            }
                        } else {
                            url::Url::from_file_path(path)
                                .map_err(|()| refused_reference())?
                                .into()
                        };
                    }
                    ContentBlock::Image { .. } => continue,
                }
                bound.push((index, block));
            }
            Ok(bound)
        })
        .await
        .map_err(|_| ServiceError::internal("could not check file references"))?
    }

    pub(crate) async fn resolve_with_privacy(
        &self,
        session: SessionId,
        input: TurnInput,
        hide_diagnostics: bool,
        receiver: Option<ReferenceReceiver>,
    ) -> ServiceResult<Resolved> {
        #[cfg(windows)]
        if !input.attachments.is_empty() {
            return Err(ServiceError::unsupported(
                "attachment delivery is unavailable on this platform",
            ));
        }
        refuse_forged(&input)?;
        if input.attachments.is_empty() {
            self.reference_blocks(&input, receiver, false).await?;
            return Ok(Resolved {
                input,
                undo: Undo::default(),
            });
        }
        if !cfg!(unix) {
            return Err(ServiceError::unsupported(
                "attachment delivery is unavailable on this platform",
            ));
        }
        self.resolve_local(session, input, hide_diagnostics, receiver)
            .await
    }

    async fn resolve_local(
        &self,
        session: SessionId,
        input: TurnInput,
        hide_diagnostics: bool,
        receiver: Option<ReferenceReceiver>,
    ) -> ServiceResult<Resolved> {
        self.resolve_local_with(
            session,
            input,
            hide_diagnostics,
            receiver,
            bind_prepared_copy,
        )
        .await
    }

    async fn resolve_local_with<B>(
        &self,
        session: SessionId,
        mut input: TurnInput,
        hide_diagnostics: bool,
        receiver: Option<ReferenceReceiver>,
        mut bind: B,
    ) -> ServiceResult<Resolved>
    where
        B: FnMut(
                &Path,
                SessionId,
                &Path,
                Arc<File>,
                &mut fleet_core::handoff::InputMeta,
            ) -> io::Result<(u64, Vec<u8>)>
            + Send
            + 'static,
    {
        if input.attachments.len() > MAX_PER_MESSAGE {
            return Err(ServiceError::invalid(format!(
                "{} files attached; a message can carry at most {MAX_PER_MESSAGE}",
                input.attachments.len()
            )));
        }
        self.reference_blocks(&input, receiver.clone(), false)
            .await?;
        if let Some((index, _)) = &receiver {
            index.wait_for_reference_index().await?;
        }
        let requests = std::mem::take(&mut input.attachments);
        let this = self.clone();
        let mut pending = tokio::task::spawn_blocking(move || {
            let mut undo = Undo::default();
            if requests.is_empty() {
                return Ok(PendingResolve {
                    inner: Some((input, Vec::new(), undo)),
                    #[cfg(test)]
                    probes: Arc::clone(&this.access_probes),
                });
            }
            match this.copy_in_with(
                session,
                &requests,
                &mut input.meta,
                &mut undo,
                hide_diagnostics,
                receiver.as_ref(),
                &mut bind,
            ) {
                Ok(blocks) => Ok(PendingResolve {
                    inner: Some((input, blocks, undo)),
                    #[cfg(test)]
                    probes: Arc::clone(&this.access_probes),
                }),
                Err(e) => {
                    drop(input);
                    undo.apply()?;
                    Err(e)
                }
            }
        })
        .await
        .map_err(|error| {
            if hide_diagnostics {
                ServiceError::internal("could not prepare the attachments; retry")
            } else {
                ServiceError::internal(format!("attachment task: {error}"))
            }
        })??;
        let Some((mut input, blocks, undo)) = pending.inner.take() else {
            return Err(ServiceError::internal("attachment result unavailable"));
        };
        input.content.extend(blocks);
        Ok(Resolved { input, undo })
    }

    /// Reverses a [`Resolved`] whose turn was refused: copies are removed and
    /// uploads go back to `staged/`, so the person can send again.
    ///
    /// # Errors
    /// Reports a conflict if an entry could not be returned to its prior state.
    pub async fn undo(&self, undo: Undo) -> ServiceResult<()> {
        if undo.0.is_empty() {
            return Ok(());
        }
        let guard = UndoOnDrop {
            undo: Some(undo),
            #[cfg(test)]
            probes: None,
        };
        tokio::task::spawn_blocking(move || guard.run())
            .await
            .map_err(|_| ServiceError::internal("could not finish attachment rollback"))?
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal copy helper threads bind seam through batch loop"
    )]
    fn copy_in_with<B>(
        &self,
        session: SessionId,
        requests: &[AttachmentRequest],
        delivery: &mut fleet_core::handoff::InputMeta,
        undo: &mut Undo,
        hide_diagnostics: bool,
        receiver: Option<&ReferenceReceiver>,
        bind: &mut B,
    ) -> ServiceResult<Vec<ContentBlock>>
    where
        B: FnMut(
            &Path,
            SessionId,
            &Path,
            Arc<File>,
            &mut fleet_core::handoff::InputMeta,
        ) -> io::Result<(u64, Vec<u8>)>,
    {
        let io_failure = |action, error: &std::io::Error| {
            if let Some(reason) = filesystem_refusal(error) {
                reason
            } else if hide_diagnostics {
                ServiceError::internal(format!("could not {action}; retry"))
            } else {
                internal(action, error)
            }
        };
        #[cfg(test)]
        self.note_session_dir_access();
        let dir = Directory::session(&self.home, session)
            .map_err(|e| io_failure("open the attachments folder", &e))?;
        if dir.path.to_str().is_none_or(|d| d.contains(['\n', '\r'])) {
            // The path goes into prompts one per line.
            return Err(ServiceError::internal(
                "the data root's path cannot be given to an agent",
            ));
        }
        let staged = dir.path.join(STAGED);
        let home = fs::canonicalize(&self.home).unwrap_or_else(|_| self.home.clone());
        let mut total = 0u64;
        let mut blocks = Vec::with_capacity(requests.len());
        for request in requests {
            let shown = request.path.display();
            let read_failure = |error: std::io::Error| {
                if let Some(reason) = filesystem_refusal(&error) {
                    reason
                } else if error.kind() == io::ErrorKind::ResourceBusy
                    || (cfg!(windows) && error.raw_os_error() == Some(32))
                {
                    ServiceError::conflict(error.to_string())
                } else if error.kind() == io::ErrorKind::PermissionDenied {
                    ServiceError::invalid(
                        "cannot attach: files in fleet's data folder or a protected store cannot be attached",
                    )
                } else if hide_diagnostics {
                    ServiceError::invalid(
                        "an attachment could not be read; check its file and retry",
                    )
                } else {
                    ServiceError::invalid(format!("cannot attach {shown}: {error}"))
                }
            };
            if !request.path.is_absolute() {
                return Err(ServiceError::invalid(format!(
                    "cannot attach {shown}: the path must be absolute"
                )));
            }
            #[cfg(test)]
            self.note_caller_path_probe();
            let location = SourceLocation::resolve(&request.path)
                .map_err(|_| read_failure(io::ErrorKind::PermissionDenied.into()))?;
            if let Some((index, scope)) = receiver {
                index.reference_checkout(location.path(), scope.owner, &scope.cwd)?;
            }
            let admitted = location
                .admit_attachment(&home, session)
                .map_err(read_failure)?;
            let real = admitted.path().to_path_buf();
            let leaf = real.file_name();
            let staging = (real.parent() == Some(staged.as_path()))
                .then(|| dir.child(STAGED))
                .transpose()
                .map_err(read_failure)?;
            let owned = staging
                .as_ref()
                .or_else(|| (real.parent() == Some(&dir.path)).then_some(&dir));
            let source = match owned {
                Some(parent) => {
                    parent
                        .entry(leaf.ok_or_else(refused_reference)?)
                        .and_then(|file| {
                            admitted.verify_file(&file)?;
                            Ok(file)
                        })
                }
                None => admitted.open_regular(),
            }
            .map_err(|error| {
                if error.kind() == io::ErrorKind::IsADirectory {
                    ServiceError::invalid(format!(
                        "cannot attach {shown}: it is a folder; attach the files in it"
                    ))
                } else {
                    read_failure(error)
                }
            })?;
            drop(admitted);
            let meta = source.metadata().map_err(read_failure)?;
            if meta.len() > MAX_FILE_BYTES {
                return Err(ServiceError::invalid(format!(
                    "cannot attach {shown}: it is {}; a file can be at most {}",
                    Size(meta.len()),
                    Size(MAX_FILE_BYTES)
                )));
            }
            total += meta.len();
            if total > MAX_MESSAGE_BYTES {
                return Err(ServiceError::invalid(format!(
                    "the attached files add up to more than {}",
                    Size(MAX_MESSAGE_BYTES)
                )));
            }
            let file_name = real
                .file_name()
                .map_or_else(|| "attachment".into(), |n| n.to_string_lossy().into_owned());
            let (stored, file) = if let Some(staged) = staging {
                // An upload: move it beside the sent ones.
                let was = leaf.ok_or_else(refused_reference)?;
                #[cfg(feature = "test-support")]
                let staged = {
                    let mut staged = staged;
                    staged.claim_hook = *self.claim_hook.read();
                    staged
                };
                #[cfg(unix)]
                let (source, expected, entry_id) = {
                    let entry_id = directory::staged_entry_id(&source).map_err(read_failure)?;
                    let source = Arc::new(source);
                    let expected = directory::EntryToken::from_arc(&source);
                    (source, expected, entry_id)
                };
                #[cfg(not(unix))]
                let (expected, entry_id) = (
                    directory::EntryToken::from_file(&source).map_err(read_failure)?,
                    directory::staged_entry_id(&source).map_err(read_failure)?,
                );
                #[cfg(windows)]
                drop(source);
                #[cfg(not(any(unix, windows)))]
                let source = Arc::new(source);
                #[cfg(windows)]
                let (to, ()) = staged
                    .with_claim_restore(
                        was,
                        &expected,
                        &dir,
                        ops::OpDir::Staged,
                        ops::OpDir::Session,
                        |entry| {
                            with_free_name(&file_name, |name| entry.move_to(&dir, name.as_ref()))
                        },
                    )
                    .map_err(|error| match error.kind() {
                        io::ErrorKind::AlreadyExists => ServiceError::conflict(error.to_string()),
                        _ => read_failure(error),
                    })?;
                #[cfg(not(windows))]
                let (to, ()) = staged
                    .with_claim(was, &expected, &dir, |entry| {
                        with_free_name(&file_name, |name| entry.move_to(&dir, name.as_ref()))
                    })
                    .map_err(|error| match error.kind() {
                        io::ErrorKind::AlreadyExists => ServiceError::conflict(error.to_string()),
                        _ => read_failure(error),
                    })?;
                let (upload_epoch, lease) = self.staging.begin_restore_lease(session, entry_id);
                undo.0.push(Step::Restore {
                    dir: dir.clone(),
                    now: to.clone(),
                    was: was.into(),
                    expected,
                    entry_id,
                    upload_epoch,
                    lease,
                    store: self.clone(),
                });
                #[cfg(windows)]
                let source = {
                    let reopened = dir.entry(&to).map_err(read_failure)?;
                    if directory::staged_entry_id(&reopened).map_err(read_failure)? != entry_id {
                        return Err(read_failure(io::Error::new(
                            io::ErrorKind::ResourceBusy,
                            "attachment entry changed",
                        )));
                    }
                    Arc::new(reopened)
                };
                (dir.path.join(to), source)
            } else if real.parent() == Some(dir.path.as_path()) {
                // Already this session's (sent before): attach it again.
                (real, Arc::new(source))
            } else {
                let (to, file, expected, workspace) =
                    copy_file(source, &dir, &file_name).map_err(read_failure)?;
                undo.0
                    .push(Step::Remove(dir.clone(), to.clone(), expected, workspace));
                (dir.path.join(to), file)
            };
            let name = match &request.name {
                Some(name) => display_name(name)?,
                None => CompactString::from(file_name),
            };
            let (size, head) =
                bind(&home, session, &stored, file, delivery).map_err(read_failure)?;
            let (kind, mime) = classify(&name, &head);
            let path = stored
                .to_str()
                .ok_or_else(|| ServiceError::internal("attachment path is not UTF-8"))?;
            blocks.push(ContentBlock::attached(
                path,
                Attachment {
                    name,
                    kind,
                    mime: mime.into(),
                    size,
                },
            ));
        }
        Ok(blocks)
    }

    /// Stores uploaded bytes for a message to `session` (see
    /// `RequestBody::StageAttachment`).
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for an empty or oversized upload or a bad name,
    /// `Conflict` when the session already holds
    /// [`fleet_core::attachment::MAX_STAGED_PER_SESSION`] unsent uploads,
    /// `Internal` when the folder cannot be written.
    #[cfg_attr(
        not(unix),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "Unix stages uploads asynchronously in the attachment workspace"
        )
    )]
    pub async fn stage(
        &self,
        session: SessionId,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        #[cfg(not(unix))]
        {
            let _ = (session, name, data);
            Err(ServiceError::unsupported(
                "attachment staging is unavailable on this platform",
            ))
        }
        #[cfg(unix)]
        self.stage_local(session, name, data).await
    }

    #[cfg_attr(
        not(unix),
        expect(
            clippy::unused_async,
            clippy::unused_async_trait_impl,
            reason = "Unix stages uploads asynchronously in the attachment workspace"
        )
    )]
    pub(crate) async fn stage_admitted(
        &self,
        ticket: UploadTicket,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        #[cfg(not(unix))]
        {
            let _ = (ticket, name, data);
            Err(ServiceError::unsupported(
                "attachment staging is unavailable on this platform",
            ))
        }
        #[cfg(unix)]
        self.stage_local_with_ticket(ticket, name, data).await
    }

    #[cfg(any(unix, test))]
    async fn stage_local(
        &self,
        session: SessionId,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        let ticket = self.admit_upload(session);
        self.stage_local_with_ticket(ticket, name, data).await
    }

    #[cfg(any(unix, test))]
    async fn stage_local_with_ticket(
        &self,
        ticket: UploadTicket,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        let name = display_name(&name)?;
        if data.is_empty() {
            return Err(ServiceError::invalid("the upload is empty"));
        }
        if data.len() > MAX_STAGED_BYTES {
            return Err(ServiceError::invalid(format!(
                "the upload is {}; uploads can be at most {} (attach a file by path instead)",
                Size(data.len() as u64),
                Size(MAX_STAGED_BYTES as u64)
            )));
        }
        let session = ticket.session;
        let home = self.home.clone();
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            const STAGE_LOCK_BUDGET: Duration = Duration::from_secs(2);
            let upload_epoch = ticket.epoch;
            let _ticket = ticket;
            #[cfg(test)]
            pause_slot(&this.access_probes.stage_pre_lock_pause);
            #[cfg(test)]
            this.note_session_dir_access();
            let parent = Directory::session(&home, session)
                .map_err(|e| internal("create the uploads folder", &e))?;
            let st = &this.staging;
            let locked = st.lock_shared(&parent, (session, upload_epoch), STAGE_LOCK_BUDGET);
            let Some(shared) = locked.map_err(|error| {
                if error.kind() == io::ErrorKind::WouldBlock {
                    ServiceError::conflict("staged uploads are in use, try again")
                } else {
                    internal("lock the uploads folder", &error)
                }
            })?
            else {
                return Err(ServiceError::conflict(
                    "session stopped while staging attachment",
                ));
            };
            let dir = parent
                .child(STAGED)
                .map_err(|e| internal("create the uploads folder", &e))?;
            let waiting = dir
                .count()
                .map_err(|e| internal("list the uploads folder", &e))?;
            if waiting >= MAX_STAGED_PER_SESSION {
                return Err(ServiceError::conflict(format!(
                    "{waiting} uploads are waiting to be sent in this session; send or remove some first"
                )));
            }
            let (leaf, mut file) = with_free_name(&name, |name| dir.create(name))
                .map_err(|e| internal("store an upload", &e))?;
            if let Err(e) = file.write_all(&data).and_then(|()| file.sync_all()) {
                rollback_owned_file(&dir, &parent, &leaf, file)
                    .map_err(|_| rollback_conflict())?;
                return Err(internal("store an upload", &e));
            }
            let (entry_id, expected) = match finalize_staged_entry(&this, file) {
                Ok(pair) => pair,
                Err((file, e)) => {
                    rollback_owned_file(&dir, &parent, &leaf, file)
                        .map_err(|_| rollback_conflict())?;
                    return Err(internal("store an upload", &e));
                }
            };
            #[cfg(test)]
            pause_slot(&this.access_probes.stage_post_write_pause);
            if !this
                .staging
                .commit_or_abort_upload(session, entry_id, upload_epoch, &shared)
            {
                #[cfg(windows)]
                let discarded =
                    dir.with_claim_dispose(&leaf, &expected, &parent, directory::Claim::discard);
                #[cfg(not(windows))]
                let discarded =
                    dir.with_claim(&leaf, &expected, &parent, directory::Claim::discard);
                if discarded.is_err() {
                    this.staging.record_and_arm_stop_retry(
                        &this,
                        session,
                        entry_id,
                        upload_epoch,
                        &shared,
                    );
                }
                return Err(ServiceError::conflict(
                    "session stopped while staging attachment",
                ));
            }
            drop(shared);
            let (kind, mime) = classify(&name, &data[..data.len().min(SNIFF_BYTES)]);
            Ok(StagedAttachment {
                path: dir.path.join(leaf),
                attachment: Attachment {
                    name,
                    kind,
                    mime: mime.into(),
                    size: data.len() as u64,
                },
            })
        })
        .await
        .map_err(|e| ServiceError::internal(format!("attachment task: {e}")))?
    }

    /// Removes `session`'s uploads that were never sent (it stopped).
    pub async fn discard_staged(&self, session: SessionId) {
        let cutoff = self.staging.advance_stop_cutoff(session);
        self.discard_staged_up_to(session, cutoff).await;
    }

    async fn discard_staged_up_to(&self, session: SessionId, cutoff: staging::StopCutoff) {
        self.staging
            .discard_staged_up_to(self, session, cutoff, None)
            .await;
    }

    pub(crate) async fn discard_staged_batch(&self, tickets: Vec<DaemonCleanupTicket>) {
        self.staging.discard_staged_batch(self, tickets).await;
    }

    pub(crate) async fn staged_uploads(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
    ) -> ServiceResult<Option<StagedLockGuard>> {
        if matches!(&send, Some(files) if files.is_empty()) {
            return Ok(None);
        }
        if !cfg!(unix) && send.is_some() {
            return Err(ServiceError::unsupported(
                "attachment delivery is unavailable on this platform",
            ));
        }
        self.staged_uploads_local(session, send).await
    }

    async fn staged_uploads_local(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
    ) -> ServiceResult<Option<StagedLockGuard>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(files) = send {
                #[cfg(test)]
                store.note_session_dir_access();
                let dir = match store
                    .cleanup_root()
                    .and_then(|root| root.dir.existing(session.to_string().as_ref()))
                {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                    dir => dir?,
                };
                let staged = dir.path.join(STAGED);
                let mut uploads = Vec::new();
                for file in files {
                    #[cfg(test)]
                    store.note_caller_path_probe();
                    match file.path.canonicalize() {
                        Ok(path) if path.parent() == Some(staged.as_path()) => {
                            uploads.push((file.path, Some(path)));
                        }
                        Err(_)
                            if file.path.starts_with(&staged)
                                || SourceLocation::resolve(&file.path)
                                    .is_ok_and(|source| source.path().starts_with(&staged)) =>
                        {
                            uploads.push((file.path, None));
                        }
                        _ => {}
                    }
                }
                if uploads.is_empty() {
                    return Ok(None);
                }
                let lock = StagedLockGuard::adopt_shared(
                    dir.try_lock_staged_shared()?,
                    Some((&store.staging, session)),
                );
                if uploads.into_iter().any(|(path, resolved)| {
                    resolved.is_none() || path.canonicalize().ok() != resolved
                }) {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                return Ok(Some(lock));
            }
            #[cfg(test)]
            store.note_session_dir_access();
            let folder = match store
                .cleanup_root()
                .and_then(|root| root.folder_for_discard(session, Some((&store.staging, session))))
            {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                folder => folder?,
            };
            folder.empty_staged(|entry_id| store.staging.remove_entry(session, entry_id))?;
            Ok(None)
        })
        .await
        .map_err(|error| ServiceError::internal(format!("attachment task: {error}")))?
        .map_err(|error: io::Error| match error.kind() {
            io::ErrorKind::WouldBlock => ServiceError::conflict("staged uploads are in use"),
            io::ErrorKind::InvalidInput => ServiceError::invalid("staged upload gone").not_sent(),
            _ => internal("access staged uploads", &error),
        })
    }

    fn cleanup_root(&self) -> io::Result<Arc<cleanup::Root>> {
        let root = cleanup::Root::open(&self.home)?;
        #[cfg(feature = "test-support")]
        let root = {
            let mut root = root;
            root.dir.claim_hook = *self.claim_hook.read();
            root
        };
        Ok(Arc::new(root))
    }

    /// Pins listed folders not in use by a create until the sweep finishes.
    pub(crate) async fn sweep_snapshot(&self) -> SweepSnapshot {
        let store = self.clone();
        let creates = self.creates.clone();
        tokio::task::spawn_blocking(move || {
            let Ok(root) = store.cleanup_root() else {
                return Vec::new();
            };
            root.dir
                .entries()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|(name, ino)| {
                    let id: SessionId = name.to_str()?.parse().ok()?;
                    let key = id.to_string();
                    if name != key.as_str() {
                        return None;
                    }
                    let reservation = creates.try_lock(key)?;
                    let folder = root.folder(id).ok()?;
                    (directory::file_ino(&folder.dir.fd).ok() == Some(ino))
                        .then_some((id, (reservation, folder)))
                })
                .collect()
        })
        .await
        .unwrap_or_default()
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn sweep_for_test(
        &self,
        creating: Option<SessionId>,
        keep: impl Fn(SessionId) -> bool + Send + 'static,
    ) -> usize {
        let _reservation = match creating {
            Some(id) => Some(self.hold_create(id).await),
            None => None,
        };
        self.sweep(self.sweep_snapshot().await, keep).await
    }

    /// Removes the folders of sessions `keep` says are gone (the session row
    /// or its worktree no longer exists), and uploads older than
    /// [`STAGED_MAX_AGE`] everywhere. Returns how many folders went.
    ///
    /// `keep` is asked once per session folder, on a blocking thread.
    pub(crate) async fn sweep<F>(&self, folders: SweepSnapshot, keep: F) -> usize
    where
        F: Fn(SessionId) -> bool + Send + 'static,
    {
        let keep_mutex = parking_lot::Mutex::new(keep);
        let keep_shared: Arc<dyn Fn(SessionId) -> bool + Send + Sync> =
            Arc::new(move |id| (keep_mutex.lock())(id));
        let keep_for_blocking = Arc::clone(&keep_shared);
        let store = self.clone();
        let (removed, requeue) = tokio::task::spawn_blocking(move || {
            let cutoff = SystemTime::now().checked_sub(STAGED_MAX_AGE);
            let mut removed = 0usize;
            let mut requeue = Vec::new();
            for (id, (_reservation, folder)) in folders {
                if keep_for_blocking(id) {
                    if let Some(before) = cutoff {
                        cleanup_ok_session(
                            id,
                            folder.expire(before, Some((&store.staging, id)), |entry_id| {
                                store.staging.remove_entry(id, entry_id);
                            }),
                        );
                    }
                } else {
                    let expected_dir_id = directory::staged_entry_id(&folder.dir.fd).ok();
                    match folder.discard(Some((&store.staging, id))) {
                        Ok(cleanup::FolderDiscardOutcome::Removed) => removed += 1,
                        Ok(cleanup::FolderDiscardOutcome::Gone) => {}
                        Ok(
                            cleanup::FolderDiscardOutcome::RetryContended
                            | cleanup::FolderDiscardOutcome::RetryStagedChanged,
                        ) => {
                            if let Some(expected_dir_id) = expected_dir_id {
                                requeue.push((id, expected_dir_id));
                            }
                        }
                        Err(error) => {
                            tracing::warn!(
                                session = %id,
                                kind = ?error.kind(),
                                "could not remove attachments"
                            );
                        }
                    }
                }
            }
            (removed, requeue)
        })
        .await
        .unwrap_or_default();
        for (id, expected_dir_id) in requeue {
            self.staging.enqueue_orphan(
                self,
                id,
                staging::OrphanTarget {
                    expected_dir_id,
                    keep: Arc::clone(&keep_shared),
                },
            );
        }
        removed
    }
}

impl Undo {
    fn apply(self) -> ServiceResult<()> {
        let mut result = Ok(());
        for step in self.0.into_iter().rev() {
            let applied = match step {
                Step::Remove(dir, name, file, workspace) => {
                    #[cfg(windows)]
                    {
                        dir.claim_in_dispose(&name, &file, workspace, directory::Claim::discard)
                    }
                    #[cfg(not(windows))]
                    {
                        dir.claim_in(&name, &file, workspace, directory::Claim::discard)
                    }
                }
                Step::Restore {
                    dir,
                    now,
                    was,
                    expected,
                    entry_id,
                    upload_epoch,
                    mut lease,
                    store,
                } => store.staging.execute_restore(
                    &store,
                    &dir,
                    &now,
                    &was,
                    &expected,
                    entry_id,
                    upload_epoch,
                    &mut lease,
                ),
            };
            if let Err(error) = applied {
                tracing::warn!(kind = ?error.kind(), "attachment rollback did not finish");
                result = Err(rollback_conflict());
            }
        }
        result
    }
}

fn rollback_conflict() -> ServiceError {
    ServiceError::conflict("attachment rollback could not finish; check the files before retrying")
}

#[cfg(any(unix, test))]
fn rollback_owned_file(
    dir: &Directory,
    parent: &Directory,
    leaf: &OsString,
    file: File,
) -> io::Result<()> {
    let expected = directory::EntryToken::from_owned(file)?;
    #[cfg(windows)]
    {
        dir.with_claim_dispose(leaf, &expected, parent, directory::Claim::discard)
    }
    #[cfg(not(windows))]
    {
        dir.with_claim(leaf, &expected, parent, directory::Claim::discard)
    }
}

#[cfg(any(unix, test))]
fn finalize_staged_entry(
    store: &Attachments,
    file: File,
) -> Result<(directory::StagedEntryId, directory::EntryToken), (File, io::Error)> {
    #[cfg(test)]
    if store
        .access_probes
        .stage_finalize_fail
        .swap(false, std::sync::atomic::Ordering::AcqRel)
    {
        return Err((file, io::Error::other("injected entry finalize failure")));
    }
    let _ = store;
    let entry_id = match directory::staged_entry_id(&file) {
        Ok(entry_id) => entry_id,
        Err(error) => return Err((file, error)),
    };
    let expected = match directory::EntryToken::from_file(&file) {
        Ok(expected) => expected,
        Err(error) => return Err((file, error)),
    };
    drop(file);
    Ok((entry_id, expected))
}

/// Refuses input whose content already carries attachment metadata: only
/// the daemon sets it, so a client cannot point an adapter at any path it
/// likes as an "attachment".
fn refuse_forged(input: &TurnInput) -> ServiceResult<()> {
    let forged = input.content.iter().any(|b| {
        matches!(
            b,
            ContentBlock::Resource {
                attachment: Some(_),
                ..
            }
        )
    });
    if forged {
        return Err(ServiceError::invalid(
            "attachment metadata is set by the daemon; name the files in `attachments`",
        ));
    }
    Ok(())
}

fn local_reference(block: &ContentBlock, claude_text: bool) -> Option<&str> {
    if let ContentBlock::Text { text } = block {
        return if claude_text && text.starts_with("file://") {
            text.split_whitespace().next()
        } else {
            None
        };
    }
    let ContentBlock::Resource {
        uri,
        attachment: None,
    } = block
    else {
        return None;
    };
    let local = match url::Url::parse(uri) {
        Ok(url) => url.scheme() == "file",
        Err(url::ParseError::RelativeUrlWithoutBase) => true,
        Err(_) => uri
            .trim_start()
            .get(..5)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:")),
    };
    local.then_some(uri)
}

pub(crate) fn is_local_reference(block: &ContentBlock) -> bool {
    local_reference(block, true).is_some()
        || matches!(block, ContentBlock::Text { text } if text.contains('@') || text.contains("file://"))
}

fn refused_reference() -> ServiceError {
    ServiceError::invalid("local file reference is unresolved or in a protected store")
}

#[cfg(test)]
fn check_reference_for(
    uri: &str,
    fleet_home: &Path,
    kind: fleet_core::model::HarnessKind,
    checkout: impl FnOnce(&Path) -> ServiceResult<Option<PathBuf>>,
) -> ServiceResult<()> {
    let target = reference_path(uri, kind, None)?;
    if !target.is_absolute() {
        return Err(refused_reference());
    }
    check_target(&target, fleet_home, checkout)?
        .map(|_| ())
        .ok_or_else(refused_reference)
}

#[cfg(windows)]
fn windows_claude_relative_literal(trimmed: &str) -> Option<PathBuf> {
    if !trimmed
        .get(..7)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file://"))
    {
        return None;
    }
    let literal = &trimmed[7..];
    if literal.is_empty()
        || literal.contains(['\\', ':', '%', '?', '#'])
        || literal.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return None;
    }
    if literal == "." || literal.starts_with("./") {
        let path = Path::new(literal);
        if path.is_absolute()
            || !path.components().all(|component| match component {
                std::path::Component::CurDir => true,
                std::path::Component::Normal(seg) => seg
                    .to_str()
                    .is_some_and(|s| !fleet_core::file_uri::is_invalid_windows_component(s)),
                _ => false,
            })
        {
            return None;
        }
        return Some(path.to_path_buf());
    }
    if !literal.contains('/') && !fleet_core::file_uri::is_invalid_windows_component(literal) {
        return Some(PathBuf::from(literal));
    }
    None
}

#[cfg(windows)]
fn windows_claude_drive_uri(trimmed: &str) -> Option<PathBuf> {
    let rest = trimmed
        .get(..7)
        .filter(|s| s.eq_ignore_ascii_case("file://"))
        .map(|_| &trimmed[7..])?;
    let rest = if rest
        .get(..10)
        .is_some_and(|p| p.eq_ignore_ascii_case("localhost/"))
    {
        &rest[9..]
    } else {
        rest
    };
    let after_slash = rest.strip_prefix('/')?;
    if !fleet_core::file_uri::is_windows_drive_path(after_slash)
        || after_slash.contains(['\\', '?', '#'])
        || after_slash.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return None;
    }
    let hex = |b: u8| u8::try_from(char::from(b).to_digit(16)?).ok();
    let bytes = after_slash.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let val = (bytes.get(i + 1).copied().and_then(hex)? << 4)
                | bytes.get(i + 2).copied().and_then(hex)?;
            if val == 0 || matches!(val, b'/' | b'\\') {
                return None;
            }
            decoded.push(val);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(decoded).ok()?;
    if decoded.bytes().any(|b| b < 0x20 || b == 0x7f) || decoded[2..].contains('\\') {
        return None;
    }
    let tail = &decoded[3..];
    if !tail.is_empty()
        && tail
            .strip_suffix('/')
            .unwrap_or(tail)
            .split('/')
            .any(fleet_core::file_uri::is_invalid_windows_component)
    {
        return None;
    }
    Some(PathBuf::from(decoded.replace('/', r"\")))
}

fn reference_path(
    uri: &str,
    kind: fleet_core::model::HarnessKind,
    cwd: Option<&Path>,
) -> ServiceResult<PathBuf> {
    use fleet_core::model::HarnessKind::{Claude, Codex};
    if uri.trim().is_empty() || uri.eq_ignore_ascii_case("file://") {
        return Err(refused_reference());
    }
    #[cfg(windows)]
    if kind == Claude {
        let trimmed = uri.trim_start();
        if trimmed
            .get(..7)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file://"))
        {
            return windows_claude_relative_literal(trimmed)
                .or_else(|| windows_claude_drive_uri(trimmed))
                .ok_or_else(refused_reference);
        }
    }
    let target = if matches!(kind, Claude | Codex)
        && let Some(literal) = fleet_core::attachment::paths::literal_reference(uri)
    {
        PathBuf::from(literal)
    } else {
        let location = uri.trim_start();
        let relative = location
            .get(..5)
            .filter(|scheme| scheme.eq_ignore_ascii_case("file:"))
            .map_or(location, |_| &location[5..]);
        let url = if !relative.starts_with("//")
            && let Some(cwd) = cwd
        {
            url::Url::from_directory_path(cwd)
                .map_err(|()| refused_reference())?
                .join(relative)
        } else {
            url::Url::parse(location)
        };
        url.map_err(|_| refused_reference())?
            .to_file_path()
            .map_err(|()| refused_reference())?
    };
    Ok(target)
}

fn check_target(
    real: &Path,
    fleet_home: &Path,
    checkout: impl FnOnce(&Path) -> ServiceResult<Option<PathBuf>>,
) -> ServiceResult<Option<PathBuf>> {
    let location = fleet_core::attachment::paths::SourceLocation::resolve(real)
        .map_err(|_| refused_reference())?;
    let allowed = checkout(location.path())?;
    location
        .reference(fleet_home, allowed.as_deref())
        .map_err(|error| filesystem_refusal(&error).unwrap_or_else(refused_reference))
}

fn filesystem_refusal(error: &io::Error) -> Option<ServiceError> {
    error
        .get_ref()?
        .downcast_ref::<fleet_core::attachment::paths::RefusedFilesystem>()
        .map(|reason| ServiceError::invalid(reason.to_string()))
}

/// A name to show: trimmed, 1 to [`MAX_NAME_BYTES`] bytes, no control
/// characters.
fn display_name(name: &str) -> ServiceResult<CompactString> {
    let name = name.trim();
    if name.is_empty() || name.len() > MAX_NAME_BYTES || name.chars().any(char::is_control) {
        return Err(ServiceError::invalid(format!(
            "an attachment's name must be 1 to {MAX_NAME_BYTES} bytes without control characters"
        )));
    }
    #[cfg(windows)]
    if ops::is_reserved_user_name(OsStr::new(name)) {
        return Err(ServiceError::invalid("an attachment's name is reserved"));
    }
    Ok(name.into())
}

fn internal(what: &str, e: &io::Error) -> ServiceError {
    ServiceError::internal(format!("could not {what}: {e}"))
}

fn cleanup_ok_session(session: SessionId, result: io::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
            ) =>
        {
            false
        }
        Err(e) => {
            tracing::warn!(session = %session, kind = ?e.kind(), "could not remove attachments");
            false
        }
    }
}

#[cfg(test)]
fn cleanup_ok(result: io::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
            ) =>
        {
            false
        }
        Err(e) => {
            tracing::warn!(kind = ?e.kind(), "could not remove attachments");
            false
        }
    }
}

/// The `n`th candidate for `name`: `name` itself, then `stem-2.ext`, ...
fn candidate(name: &str, n: u32) -> String {
    if n < 2 {
        return name.to_owned();
    }
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => format!("{stem}-{n}.{ext}"),
        _ => format!("{name}-{n}"),
    }
}

fn with_free_name<T>(
    name: &str,
    mut reserve: impl FnMut(&str) -> io::Result<T>,
) -> io::Result<(OsString, T)> {
    let name = disk_name(name);
    for n in 1..=MAX_SUFFIX {
        let leaf = candidate(&name, n);
        #[cfg(windows)]
        if fleet_core::win_fs::is_reserved_device_name(&leaf) {
            continue;
        }
        match reserve(&leaf) {
            Ok(value) => return Ok((leaf.into(), value)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "too many files with that name",
    ))
}

fn bind_prepared_copy(
    home: &Path,
    session: SessionId,
    stored: &Path,
    file: Arc<File>,
    delivery: &mut fleet_core::handoff::InputMeta,
) -> io::Result<(u64, Vec<u8>)> {
    let copy =
        fleet_core::attachment::paths::PreparedAttachment::bind(home, session, stored, file)?;
    let prefix = copy.prefix(SNIFF_BYTES)?;
    delivery.add_copy(copy);
    Ok(prefix)
}

/// Copies the open source (already checked to be a regular file within the limit)
/// into `dir` under a safe free name. At most [`MAX_FILE_BYTES`] are copied:
/// a file that grew past it meanwhile is refused.
fn copy_file(
    source: File,
    dir: &Directory,
    name: &str,
) -> io::Result<(OsString, Arc<File>, directory::EntryToken, Directory)> {
    copy_file_with_reopen(source, dir, name, directory::Directory::entry)
}

fn copy_file_with_reopen(
    mut source: File,
    dir: &Directory,
    name: &str,
    reopen: impl FnOnce(&Directory, &OsStr) -> io::Result<File>,
) -> io::Result<(OsString, Arc<File>, directory::EntryToken, Directory)> {
    #[cfg(not(windows))]
    let _ = reopen;
    let (entry, mut dest) = directory::Claim::create(dir)?;
    let copied = io::copy(&mut (&mut source).take(MAX_FILE_BYTES + 1), &mut dest)
        .and_then(|n| dest.sync_all().map(|()| n));
    #[cfg(not(unix))]
    let expected = directory::EntryToken::from_file(&dest);
    #[cfg(windows)]
    drop(dest);
    let error = match copied {
        Ok(n) if n <= MAX_FILE_BYTES => {
            let moved =
                || with_free_name(name, |n| entry.move_to(dir, n.as_ref())).map(|(l, ())| l);
            #[cfg(not(unix))]
            let res = expected.and_then(|t| moved().map(|l| (l, t)));
            #[cfg(unix)]
            let res = moved().map(|l| {
                let d = Arc::new(dest);
                let t = directory::EntryToken::from_arc(&d);
                (l, d, t)
            });
            match res {
                #[cfg(unix)]
                Ok((leaf, dest, expected)) => {
                    return Ok((leaf, dest, expected, entry.into_workspace()));
                }
                #[cfg(not(unix))]
                Ok((leaf, expected)) => {
                    let workspace = entry.into_workspace();
                    #[cfg(windows)]
                    let dest = match reopen(dir, &leaf) {
                        Ok(reopened) => {
                            if !expected.matches(&reopened)? {
                                return Err(io::Error::new(
                                    io::ErrorKind::ResourceBusy,
                                    "attachment entry changed",
                                ));
                            }
                            Arc::new(reopened)
                        }
                        Err(err) => {
                            return match dir.claim_in_dispose(
                                &leaf,
                                &expected,
                                workspace,
                                directory::Claim::discard,
                            ) {
                                Ok(()) => Err(err),
                                Err(_) => Err(io::Error::new(
                                    io::ErrorKind::ResourceBusy,
                                    "attachment rollback could not finish",
                                )),
                            };
                        }
                    };
                    #[cfg(not(windows))]
                    let dest = Arc::new(dest);
                    return Ok((leaf, dest, expected, workspace));
                }
                Err(error) => error,
            }
        }
        Ok(_) => io::Error::other(format!(
            "it grew past {} while it was copied",
            Size(MAX_FILE_BYTES)
        )),
        Err(e) => e,
    };
    #[cfg(all(test, windows))]
    if crate::win_fs::is_simulated_crash(&error) {
        return Err(error);
    }
    entry.discard()?;
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discard_empties_staging_and_keeps_the_directory() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        for name in ["first", "second"] {
            store
                .stage_local(session, name.into(), vec![1])
                .await
                .unwrap();
        }
        let staged = store.session_dir(session).join(STAGED);
        store.staged_uploads(session, None).await.unwrap();
        assert!(staged.is_dir(), "discard removed the staging directory");
        assert_eq!(fs::read_dir(&staged).unwrap().count(), 0);
        store.staged_uploads(session, None).await.unwrap();
        let fresh = store
            .stage_local(session, "fresh".into(), vec![2])
            .await
            .unwrap();
        assert_eq!(fs::read(fresh.path).unwrap(), [2]);
    }

    #[tokio::test]
    async fn discard_preserves_a_sent_file_named_staged() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        let dir = Directory::session(base.path(), session).unwrap();
        let sent = dir.path.join(STAGED);
        dir.create(STAGED).unwrap().write_all(b"sent file").unwrap();
        drop(dir);
        store
            .staged_uploads(session, None)
            .await
            .expect("discard returned an error for a sent file named staged");
        assert_eq!(fs::read(sent).unwrap(), b"sent file");
    }

    #[tokio::test]
    async fn staged_paths_are_checked_under_the_send_lock() {
        use fleet_protocol::error::ErrorCode;

        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        let upload = store
            .stage_local(session, "note".into(), vec![1])
            .await
            .unwrap();
        let mut folder = store
            .cleanup_root()
            .unwrap()
            .folder_for_discard(session, None)
            .unwrap();
        folder.stop().unwrap();
        let files = || Some(vec![AttachmentRequest::new(&upload.path)]);
        let busy = store
            .staged_uploads_local(session, files())
            .await
            .unwrap_err();
        assert_eq!(busy.code, ErrorCode::Conflict);
        drop(folder);
        let missing = store
            .staged_uploads_local(session, files())
            .await
            .unwrap_err();
        assert_eq!(missing.code, ErrorCode::InvalidRequest);
        assert!(missing.not_sent);
        let (session_hits, path_hits) = store.access_counts();
        assert!(session_hits > 0 && path_hits > 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_session_attachment_requires_its_own_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(tmp.path()));
        let owner = SessionId::new();
        let other = store.session_dir(SessionId::new());
        fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(&other, store.session_dir(owner)).unwrap();
        let note = other.join("note");
        fs::write(&note, b"fixture").unwrap();
        let input = TurnInput::text("note").with_attachments(vec![AttachmentRequest::new(note)]);
        assert!(store.resolve(owner, input).await.is_err());
        assert!(store.stage(owner, "note".into(), vec![1]).await.is_err());
        assert!(!other.join(STAGED).exists());
    }

    #[tokio::test]
    async fn private_attachment_diagnostics_do_not_depend_on_metadata() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        let private = base.path().join("fixture-private");
        let send = || {
            store.resolve(
                session,
                TurnInput::text("note").with_attachments(vec![AttachmentRequest::new(&private)]),
            )
        };
        let missing = send().await.unwrap_err().message;
        fs::write(&private, b"sample").unwrap();
        let regular = send().await.unwrap_err().message;
        assert_eq!(regular, missing);
        assert!(!regular.contains("fixture-private"));
        fs::OpenOptions::new()
            .write(true)
            .open(&private)
            .unwrap()
            .set_len(MAX_FILE_BYTES + 1)
            .unwrap();
        assert_eq!(send().await.unwrap_err().message, regular);
        fs::rename(&private, base.path().join("large")).unwrap();
        fs::create_dir(&private).unwrap();
        assert_eq!(send().await.unwrap_err().message, regular);
    }

    #[test]
    fn attachment_cleanup_logs_only_the_error_kind() {
        let base = tempfile::tempdir().unwrap();
        let name = "private-cleanup-fixture";
        let path = base.path().join(name);
        fs::write(&path, b"sample").unwrap();
        let logs = crate::secrets::log_capture::logs();
        let parent = Directory::home(base.path()).unwrap();
        assert!(!cleanup_ok(parent.existing(name.as_ref()).map(|_| ())));
        let text = logs.text();
        assert!(text.contains("could not remove attachments"));
        assert!(!text.contains(name));
    }

    #[test]
    fn reference_interpretation_matches_the_adapter() {
        use fleet_core::model::HarnessKind::{Acp, Claude, Codex};
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("fleet");
        fs::create_dir(&home).unwrap();
        for name in ["note#appendix", "notes%20here"] {
            let literal = dir.path().join(name);
            fs::write(&literal, b"synthetic").unwrap();
            let uri = format!("file://{}", literal.display());
            #[cfg(windows)]
            {
                let claude_uri =
                    fleet_core::file_uri::try_path_to_literal_uri(literal.to_str().unwrap())
                        .unwrap();
                check_reference_for(&claude_uri, &home, Claude, |_| Ok(None)).unwrap();
                assert!(check_reference_for(&uri, &home, Claude, |_| Ok(None)).is_err());
                check_reference_for(&uri, &home, Codex, |_| Ok(None)).unwrap();
            }
            #[cfg(not(windows))]
            for kind in [Claude, Codex] {
                check_reference_for(&uri, &home, kind, |_| Ok(None)).unwrap();
            }
            assert!(check_reference_for(&uri, &home, Acp, |_| Ok(None)).is_err());
        }
        fs::write(dir.path().join("notes here"), b"synthetic").unwrap();
        let uri = format!("file://{}/notes%20here", dir.path().display());
        check_reference_for(&uri, &home, Acp, |_| Ok(None)).unwrap();
        let normalized = uri.replacen("file:", "fi\tle:", 1);
        assert_eq!(url::Url::parse(&normalized), url::Url::parse(&uri));
        assert!(is_local_reference(&ContentBlock::resource(&normalized)));
        check_reference_for(&normalized, &home, Acp, |_| Ok(None)).unwrap();
        assert!(!is_local_reference(&ContentBlock::resource(
            "https://example.org/note"
        )));
    }

    #[test]
    fn only_the_receiving_checkout_can_qualify_for_a_reference() {
        use fleet_core::model::HarnessKind::Codex;
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("fleet");
        let own = home.join("worktrees").join("project").join("checkout");
        fs::create_dir_all(&own).unwrap();
        let own = own.canonicalize().unwrap();
        let note = own.join("note");
        fs::write(&note, b"synthetic").unwrap();
        let uri = format!("file://{}", note.display());
        check_reference_for(&uri, &home, Codex, |_| Ok(Some(own.clone()))).unwrap();
        assert!(check_reference_for(&uri, &home, Codex, |_| Ok(None)).is_err());
        let private = home.join("run");
        fs::create_dir(&private).unwrap();
        let uri = format!("file://{}", private.display());
        assert!(check_reference_for(&uri, &home, Codex, |_| Ok(Some(own.clone()))).is_err());
    }

    #[tokio::test]
    async fn an_uncommitted_create_does_not_queue_unrelated_creates_behind_a_sweep() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let first = SessionId::new();
        let orphan = SessionId::new();
        let _first = store.hold_create(first).await;
        Directory::session(base.path(), first).unwrap();
        Directory::session(base.path(), orphan).unwrap();
        let snapshot = store.sweep_snapshot().await;
        assert_eq!(
            snapshot.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            [orphan]
        );
        let second = store.hold_create(SessionId::new());
        tokio::pin!(second);
        assert!(futures::poll!(&mut second).is_ready());
        assert_eq!(store.sweep(snapshot, |_| false).await, 1);
        assert!(store.session_dir(first).exists());
    }

    #[test]
    fn claude_text_reference_leaves_the_instruction_outside_the_path() {
        let block = ContentBlock::Text {
            text: "file:///fixture/notes.md summarize this".into(),
        };
        assert_eq!(
            local_reference(&block, true),
            Some("file:///fixture/notes.md")
        );
    }

    #[tokio::test]
    async fn orphan_pass_waits_for_uncommitted_initial_copies() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        let writing = store.hold_create(session).await;
        let folder = store.session_dir(session);
        let dir = Directory::session(base.path(), session).unwrap();
        dir.create("note").unwrap().write_all(b"fixture").unwrap();
        drop(dir);
        let copy = folder.join("note");
        let snapshot = store.sweep_snapshot().await;
        assert_eq!(store.sweep(snapshot, |_| false).await, 0);
        assert!(copy.exists());
        drop(writing);
        let snapshot = store.sweep_snapshot().await;
        assert_eq!(store.sweep(snapshot, |_| false).await, 1);
        assert!(!folder.exists());
    }

    #[test]
    fn free_names_never_replace_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let directory = Directory::session(dir.path(), SessionId::new()).unwrap();
        for expected in ["shot-1.png", "shot-1-2.png", "shot-1-3.png"] {
            let (name, _) = with_free_name("Shot 1.png", |name| directory.create(name)).unwrap();
            assert_eq!(name, expected);
        }
    }

    #[test]
    fn names_to_show_are_checked() {
        assert_eq!(display_name("  Shot.png ").unwrap(), "Shot.png");
        assert!(display_name("").is_err());
        assert!(display_name("a\nb").is_err());
        assert!(display_name(&"x".repeat(300)).is_err());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_resolve_staged_external_and_rollback() {
        let base = tempfile::tempdir().unwrap();
        let ext = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();

        let ext_file = ext.path().join("ext.txt");
        fs::write(&ext_file, b"external").unwrap();
        let dir = Directory::session(base.path(), session).unwrap();
        let src = File::open(&ext_file).unwrap();
        let (leaf, copied, tok, workspace) = copy_file(src, &dir, "ext.txt").unwrap();
        assert_eq!(leaf, "ext.txt");
        drop(copied);
        assert_eq!(fs::read(dir.path.join(&leaf)).unwrap(), b"external");
        Undo(vec![Step::Remove(
            dir.clone(),
            leaf.clone(),
            tok,
            workspace,
        )])
        .apply()
        .unwrap();
        assert!(!dir.path.join(&leaf).exists());
        drop(dir);

        let up = store
            .stage_local(session, "up.txt".into(), b"staged".to_vec())
            .await
            .unwrap();
        match store
            .resolve_local(
                session,
                TurnInput::text("s").with_attachments(vec![AttachmentRequest::new(&up.path)]),
                false,
                None,
            )
            .await
        {
            Ok(res) => {
                assert!(!up.path.exists());
                assert_eq!(
                    fs::read(store.session_dir(session).join("up.txt")).unwrap(),
                    b"staged"
                );
                let (input, undo) = res.into_parts();
                drop(input);
                store.undo(undo).await.unwrap();
                assert_eq!(fs::read(&up.path).unwrap(), b"staged");
            }
            Err(err) => {
                assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
                assert!(err.message.contains("unsupported"), "{}", err.message);
                assert_eq!(fs::read(&up.path).unwrap(), b"staged");
                assert!(!store.session_dir(session).join("up.txt").exists());
            }
        }

        match store
            .resolve_local(
                session,
                TurnInput::text("e").with_attachments(vec![AttachmentRequest::new(&ext_file)]),
                false,
                None,
            )
            .await
        {
            Ok(res) => {
                assert_eq!(
                    fs::read(store.session_dir(session).join("ext.txt")).unwrap(),
                    b"external"
                );
                let (input, undo) = res.into_parts();
                drop(input);
                store.undo(undo).await.unwrap();
                assert!(!store.session_dir(session).join("ext.txt").exists());
            }
            Err(err) => {
                assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
                assert!(
                    err.message.contains("unsupported") || err.message.contains("unavailable"),
                    "{}",
                    err.message
                );
                assert!(!store.session_dir(session).join("ext.txt").exists());
            }
        }

        let rb_sess = SessionId::new();
        let rb_up = store
            .stage_local(rb_sess, "rb-up.txt".into(), b"rb-up".to_vec())
            .await
            .unwrap();
        let id_of = |p: &Path| directory::file_ino(&File::open(p).unwrap()).unwrap();
        let orig_id = id_of(&rb_up.path);
        let ops = store.session_dir(rb_sess).join(".operations");
        assert!(!ops.exists());
        let missing = ext.path().join("missing.txt");
        let bound = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let bound_ref = Arc::clone(&bound);
        let err = store
            .resolve_local_with(
                rb_sess,
                TurnInput::text("r").with_attachments(vec![
                    AttachmentRequest::new(&rb_up.path),
                    AttachmentRequest::new(&missing),
                ]),
                false,
                None,
                move |_, _, stored, file, _| {
                    let size = file.metadata()?.len();
                    let mut head = Vec::new();
                    (&*file).take(SNIFF_BYTES as u64).read_to_end(&mut head)?;
                    bound_ref.lock().push(stored.to_path_buf());
                    Ok((size, head))
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::InvalidRequest);
        assert!(!err.message.contains("unsupported"), "{}", err.message);
        assert_eq!(
            *bound.lock(),
            vec![
                fs::canonicalize(store.session_dir(rb_sess))
                    .unwrap()
                    .join("rb-up.txt")
            ]
        );
        assert!(ops.is_dir() && fs::read_dir(&ops).unwrap().count() == 0);
        assert!(!store.session_dir(rb_sess).join("rb-up.txt").exists());
        assert_eq!(fs::read(&rb_up.path).unwrap(), b"rb-up");
        assert_eq!(id_of(&rb_up.path), orig_id);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_stage_request_returns_unsupported() {
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let err = store
            .stage(session, "up.txt".into(), b"s".to_vec())
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::Unsupported);
        assert!(!store.session_dir(session).exists());
    }

    #[tokio::test]
    async fn discard_does_not_remove_replaced_staging_directory() {
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        store
            .stage_local(session, "old.txt".into(), b"old".to_vec())
            .await
            .unwrap();
        let pinned = store.cleanup_root().unwrap().folder(session).unwrap();
        store.discard_staged(session).await;
        wait_idle(&store).await;
        let fresh = store
            .stage_local(session, "new.txt".into(), b"new".to_vec())
            .await
            .unwrap();
        assert_eq!(
            pinned.discard(None).unwrap(),
            cleanup::FolderDiscardOutcome::RetryStagedChanged
        );
        assert_eq!(fs::read(&fresh.path).unwrap(), b"new");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_sweep_removes_session_with_staged_upload() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        store
            .stage_local(session, "up.txt".into(), b"staged".to_vec())
            .await
            .unwrap();
        let snap = store.sweep_snapshot().await;
        assert_eq!(store.sweep(snap, |_| false).await, 1);
        assert!(!store.session_dir(session).exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_batch_rollback_reverts_first_promotion_after_second_fails() {
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let first = store
            .stage_local(session, "first.txt".into(), b"first".to_vec())
            .await
            .unwrap();
        let second = store
            .stage_local(session, "second.txt".into(), b"second".to_vec())
            .await
            .unwrap();
        let dir = Directory::session(base.path(), session).unwrap();
        let staged = dir.child(STAGED).unwrap();
        let f1 = staged.entry("first.txt".as_ref()).unwrap();
        let first_id = directory::staged_entry_id(&f1).unwrap();
        let first_tok = directory::EntryToken::from_file(&f1).unwrap();
        drop(f1);
        let (to, ()) = staged
            .with_claim("first.txt".as_ref(), &first_tok, &dir, |e| {
                with_free_name("first.txt", |n| e.move_to(&dir, n.as_ref()))
            })
            .unwrap();
        let (upload_epoch, lease) = store.staging.begin_restore_lease(session, first_id);
        let undo = Undo(vec![Step::Restore {
            dir: dir.clone(),
            now: to.clone(),
            was: "first.txt".into(),
            expected: first_tok,
            entry_id: first_id,
            upload_epoch,
            lease,
            store: store.clone(),
        }]);
        assert!(!first.path.exists());
        assert_eq!(fs::read(dir.path.join(&to)).unwrap(), b"first");
        let reader = staged.entry("second.txt".as_ref()).unwrap();
        let second_tok = directory::EntryToken::from_file(&reader).unwrap();
        assert!(
            staged
                .with_claim("second.txt".as_ref(), &second_tok, &dir, |e| {
                    e.move_to(&dir, "second.txt".as_ref())
                })
                .is_err()
        );
        drop((reader, staged, dir));
        store.undo(undo).await.unwrap();
        assert!(!store.session_dir(session).join(&to).exists());
        assert_eq!(fs::read(&first.path).unwrap(), b"first");
        assert_eq!(
            directory::file_ino(&File::open(&first.path).unwrap()).unwrap(),
            first_id
        );
        assert_eq!(fs::read(&second.path).unwrap(), b"second");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_public_attachment_requests_reject_unc_before_access() {
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let unc = AttachmentRequest::new(r"\\192.0.2.1\share\file.txt");
        let input = || TurnInput::text("u").with_attachments(vec![unc.clone()]);
        for attempt in 0..2 {
            if attempt == 1 {
                drop(Directory::session(base.path(), session).unwrap());
            }
            assert_eq!(
                store
                    .stage(session, "up.txt".into(), b"s".to_vec())
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::Unsupported
            );
            assert_eq!(
                store.resolve(session, input()).await.unwrap_err().code,
                fleet_protocol::ErrorCode::Unsupported
            );
            assert_eq!(
                store
                    .resolve_with_privacy(session, input(), true, None)
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::Unsupported
            );
            assert_eq!(
                store
                    .staged_uploads(session, Some(vec![unc.clone()]))
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::Unsupported
            );
            assert_eq!(store.access_counts(), (0, 0));
            if attempt == 0 {
                assert!(!store.session_dir(session).exists());
            }
        }
        #[cfg(windows)]
        {
            let mut forged_mixed = input();
            forged_mixed.content.push(ContentBlock::attached(
                "file:///C:/forged.txt",
                Attachment {
                    name: "forged.txt".into(),
                    kind: fleet_core::attachment::AttachmentKind::File,
                    mime: "text/plain".into(),
                    size: 1,
                },
            ));
            assert_eq!(
                store
                    .resolve_with_privacy(session, forged_mixed, false, None)
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::Unsupported
            );
        }
        assert!(
            store
                .resolve(session, TurnInput::text("plain"))
                .await
                .is_ok()
        );
        assert!(
            store
                .staged_uploads(session, Some(Vec::new()))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(store.access_counts(), (0, 0));
        let local_probe = base.path().join("probe.txt");
        assert!(
            store
                .staged_uploads_local(session, Some(vec![AttachmentRequest::new(&local_probe)]))
                .await
                .unwrap()
                .is_none()
        );
        let (session_hits, path_hits) = store.access_counts();
        assert!(session_hits > 0 && path_hits > 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancel_resolve_rolls_back_promoted_upload() {
        let exec_tid = std::thread::current().id();
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let up = store
            .stage_local(session, "cancel.txt".into(), b"payload".to_vec())
            .await
            .unwrap();
        let orig_id = directory::file_ino(&File::open(&up.path).unwrap()).unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        *store.access_probes.cancel_undo_done.lock() = Some(done_tx);

        let mut entered = Some(entered_tx);
        let input = TurnInput::text("c").with_attachments(vec![AttachmentRequest::new(&up.path)]);
        let store_task = store.clone();
        let handle = tokio::spawn(async move {
            let _ = store_task
                .resolve_local_with(session, input, false, None, move |_, _, _, file, _| {
                    let size = file.metadata()?.len();
                    let mut head = Vec::new();
                    (&*file).take(SNIFF_BYTES as u64).read_to_end(&mut head)?;
                    drop(file);
                    if let Some(tx) = entered.take() {
                        let _ = tx.send(());
                    }
                    let _ = release_rx.recv();
                    Ok((size, head))
                })
                .await;
        });

        entered_rx.await.unwrap();
        assert!(!up.path.exists());
        assert!(store.session_dir(session).join("cancel.txt").exists());
        handle.abort();
        let _ = handle.await;
        let _ = release_tx.send(());
        let rollback_tid = done_rx.await.unwrap();
        assert_ne!(
            rollback_tid, exec_tid,
            "in-flight cancel rollback ran on executor thread"
        );

        assert!(!store.session_dir(session).join("cancel.txt").exists());
        assert_eq!(fs::read(&up.path).unwrap(), b"payload");
        assert_eq!(
            directory::file_ino(&File::open(&up.path).unwrap()).unwrap(),
            orig_id
        );

        // Unread completed PendingResolve dropped on the Tokio executor thread also offloads rollback.
        let up2 = store
            .stage_local(session, "unread.txt".into(), b"unread-data".to_vec())
            .await
            .unwrap();
        let orig_id2 = directory::file_ino(&File::open(&up2.path).unwrap()).unwrap();
        let resolved = store
            .resolve_local(
                session,
                TurnInput::text("u").with_attachments(vec![AttachmentRequest::new(&up2.path)]),
                false,
                None,
            )
            .await
            .unwrap();
        assert!(!up2.path.exists());
        assert!(store.session_dir(session).join("unread.txt").exists());
        let (done_tx2, done_rx2) = tokio::sync::oneshot::channel();
        *store.access_probes.cancel_undo_done.lock() = Some(done_tx2);
        let (input2, undo2) = resolved.into_parts();
        let pending = PendingResolve {
            inner: Some((input2, Vec::new(), undo2)),
            probes: Arc::clone(&store.access_probes),
        };
        drop(pending);
        let unread_tid = done_rx2.await.unwrap();
        assert_ne!(
            unread_tid, exec_tid,
            "unread completed PendingResolve rollback ran on executor thread"
        );
        assert!(!store.session_dir(session).join("unread.txt").exists());
        assert_eq!(fs::read(&up2.path).unwrap(), b"unread-data");
        assert_eq!(
            directory::file_ino(&File::open(&up2.path).unwrap()).unwrap(),
            orig_id2
        );
    }

    #[test]
    fn cancel_resolve_rolls_back_when_runtime_is_shut_down() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handle = rt.handle().clone();
        let (base, ext, session) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            SessionId::new(),
        );
        let store = Attachments::new(&Paths::new(base.path()));
        let ext_path = ext.path().join("shut-ext.txt");
        fs::write(&ext_path, b"ext-body").unwrap();

        let (up, orig_id, input, undo) = rt.block_on(async {
            let up = store
                .stage_local(session, "shut-up.txt".into(), b"staged-body".to_vec())
                .await
                .unwrap();
            let orig_id = directory::file_ino(&File::open(&up.path).unwrap()).unwrap();
            let resolved = store
                .resolve_local(
                    session,
                    TurnInput::text("s").with_attachments(vec![
                        AttachmentRequest::new(&up.path),
                        AttachmentRequest::new(&ext_path),
                    ]),
                    false,
                    None,
                )
                .await
                .unwrap();
            let (input, undo) = resolved.into_parts();
            (up, orig_id, input, undo)
        });
        assert!(!up.path.exists());
        assert!(store.session_dir(session).join("shut-up.txt").exists());
        assert!(store.session_dir(session).join("shut-ext.txt").exists());

        rt.shutdown_timeout(std::time::Duration::ZERO);
        let _entered = handle.enter();
        let pending = PendingResolve {
            inner: Some((input, Vec::new(), undo)),
            probes: Arc::clone(&store.access_probes),
        };
        drop(pending);

        assert!(!store.session_dir(session).join("shut-up.txt").exists());
        assert!(!store.session_dir(session).join("shut-ext.txt").exists());
        assert_eq!(fs::read(&up.path).unwrap(), b"staged-body");
        assert_eq!(
            directory::file_ino(&File::open(&up.path).unwrap()).unwrap(),
            orig_id
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_copy_file_reopen_failure_discards_promoted_copy() {
        let (base, ext) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let dir = Directory::session(base.path(), SessionId::new()).unwrap();
        let src_path = ext.path().join("ext.txt");
        fs::write(&src_path, b"payload").unwrap();

        let err = copy_file_with_reopen(File::open(&src_path).unwrap(), &dir, "ext.txt", |_, _| {
            Err(io::Error::other("injected reopen error"))
        })
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(!dir.path.join("ext.txt").exists());
        assert_eq!(
            dir.existing(".operations".as_ref())
                .unwrap()
                .count()
                .unwrap(),
            0
        );

        let swap_err = copy_file_with_reopen(
            File::open(&src_path).unwrap(),
            &dir,
            "swap.txt",
            |d, leaf| {
                let target = d.path.join(leaf);
                fs::remove_file(&target)?;
                let mut rep = d.create("swap.txt")?;
                rep.write_all(b"replacement")?;
                rep.sync_all()?;
                drop(rep);
                d.entry(leaf)
            },
        )
        .unwrap_err();
        assert_eq!(swap_err.kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(fs::read(dir.path.join("swap.txt")).unwrap(), b"replacement");
    }

    #[cfg(windows)]
    #[test]
    fn windows_reserved_device_names_use_prefix_and_advance_on_collision() {
        let base = tempfile::tempdir().unwrap();
        let dir = Directory::session(base.path(), SessionId::new()).unwrap();
        for (input, first, second) in [
            ("con.txt", "file-con.txt", "file-con-2.txt"),
            ("nul", "file-nul", "file-nul-2"),
            ("aux.md", "file-aux.md", "file-aux-2.md"),
            ("com1.txt", "file-com1.txt", "file-com1-2.txt"),
        ] {
            let (leaf, _) = with_free_name(input, |name| dir.create(name)).unwrap();
            assert_eq!(leaf, OsStr::new(first));
            let (next, _) = with_free_name(input, |name| dir.create(name)).unwrap();
            assert_eq!(next, OsStr::new(second));
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_resolve_local_maps_sharing_violation_to_conflict() {
        use std::os::windows::fs::OpenOptionsExt as _;
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let staged = store
            .stage_local(session, "note.txt".into(), b"hello".to_vec())
            .await
            .unwrap();
        let _promoted = store
            .resolve_local(
                session,
                TurnInput::text("a").with_attachments(vec![AttachmentRequest::new(&staged.path)]),
                false,
                None,
            )
            .await
            .unwrap();
        let stored_path = store.session_dir(session).join("note.txt");
        let _reattached = store
            .resolve_local(
                session,
                TurnInput::text("b").with_attachments(vec![AttachmentRequest::new(&stored_path)]),
                false,
                None,
            )
            .await
            .unwrap();
        let _del = fs::OpenOptions::new()
            .access_mode(fleet_core::win_fs::DELETE)
            .share_mode(fleet_core::win_fs::SHARE_ALL)
            .open(&stored_path)
            .unwrap();
        let err = store
            .resolve_local(
                session,
                TurnInput::text("c").with_attachments(vec![AttachmentRequest::new(&stored_path)]),
                false,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::ErrorCode::Conflict, "{err:?}");
    }

    #[cfg(windows)]
    async fn test_claude_kernel(
        home: &Path,
    ) -> (Arc<crate::kernel::Kernel>, crate::server::InstanceLock) {
        let paths = Paths::new(home);
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..crate::config::DaemonConfig::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await
        .unwrap();
        (kernel, lock)
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_claude_bound_resource_renders_as_at_mention_with_client_composed() {
        use std::os::windows::process::CommandExt as _;

        use fleet_core::TurnId;
        use fleet_core::model::HarnessKind;
        use fleet_harness::{CloseMode, HarnessDriver as _, SessionSpec};
        use fleet_harness_claude::{ClaudeConfig, ClaudeDriver};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;

        let base = tempfile::tempdir().unwrap();
        let home = base.path().join("fleet");
        let work = base.path().join("work");
        fs::create_dir_all(&work).unwrap();
        let (kernel, lock) = test_claude_kernel(&home).await;

        let note = work.join("note#appendix.md");
        fs::write(&note, b"synthetic").unwrap();
        let expected_native =
            fleet_core::file_uri::strip_verbatim(&note.canonicalize().unwrap().to_string_lossy());
        let input_uri =
            fleet_core::file_uri::try_path_to_literal_uri(note.to_str().unwrap()).unwrap();
        let scope = ReferenceScope {
            kind: HarnessKind::Claude,
            owner: None,
            cwd: work.clone(),
        };
        let receiver = Some((Arc::clone(&kernel.worktrees), scope));

        let attachments = Attachments::new(&kernel.deps.paths);

        // Reject unverified backslash, UNC, and traversal URIs for Claude.
        for bad in [
            format!("file://{}", note.display()),
            "file://filesrv/share/note.md".to_owned(),
            "file:///C:/work/../other.md".to_owned(),
        ] {
            let bad_input = TurnInput::blocks(vec![ContentBlock::resource(bad.clone())]);
            assert!(
                attachments
                    .reference_blocks(&bad_input, receiver.clone(), false)
                    .await
                    .is_err(),
                "expected refusal for {bad}"
            );
        }

        let mut turn_input = TurnInput::blocks(vec![
            ContentBlock::Text {
                text: "/compact".into(),
            },
            ContentBlock::resource(&input_uri),
        ]);
        let bound = attachments
            .reference_blocks(&turn_input, receiver, false)
            .await
            .unwrap();
        assert_eq!(bound.len(), 1);
        let (idx, block) = bound.into_iter().next().unwrap();
        assert_eq!(idx, 1);
        let ContentBlock::Resource { ref uri, .. } = block else {
            panic!("expected bound resource block");
        };
        assert!(
            uri.starts_with("file:///"),
            "bound URI must be canonical: {uri}"
        );
        assert!(
            !uri.contains('\\'),
            "bound URI must not contain backslashes: {uri}"
        );
        turn_input.content[idx] = block;

        // Send the daemon-bound TurnInput through a real ClaudeSession and inspect
        // the exact NDJSON user frame written to Claude's stdin.
        let frame_path = base.path().join("user-frame.json");
        let fixture_src = base.path().join("claude_echo_fixture.rs");
        let fixture_exe = base.path().join("claude_echo_fixture.exe");
        fs::write(
            &fixture_src,
            r#"
use std::io::{BufRead as _, Write as _};

fn main() {
    let frame_path = std::path::PathBuf::from(__FRAME_PATH__);
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.expect("stdin line");
        if line.contains("\"subtype\":\"initialize\"") {
            let key = "\"request_id\":\"";
            let start = line.find(key).expect("request_id") + key.len();
            let end = line[start..].find('"').expect("closing quote") + start;
            let req_id = &line[start..end];
            writeln!(
                stdout,
                "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\",\"request_id\":\"{req_id}\",\"response\":{{\"claude_code_version\":\"2.1.248\"}}}}}}"
            )
            .expect("write init ok");
            stdout.flush().expect("flush");
        } else if line.contains("\"type\":\"user\"") {
            std::fs::write(&frame_path, &line).expect("write captured user frame");
            writeln!(
                stdout,
                "{{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"ok\",\"total_cost_usd\":0.0,\"usage\":{{\"input_tokens\":1,\"output_tokens\":1}}}}"
            )
            .expect("write result");
            stdout.flush().expect("flush");
        }
    }
}
"#
            .replace("__FRAME_PATH__", &format!("{frame_path:?}")),
        )
        .unwrap();
        let output = std::process::Command::new("rustc")
            .creation_flags(CREATE_NO_WINDOW)
            .args(["--edition=2024"])
            .arg(&fixture_src)
            .arg("-o")
            .arg(&fixture_exe)
            .output()
            .expect("compile claude echo fixture");
        assert!(
            output.status.success(),
            "rustc echo fixture failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let driver = ClaudeDriver::new(
            ClaudeConfig {
                binary: fixture_exe,
                runtime_dir: Some(home.join("run")),
                ..ClaudeConfig::default()
            },
            fleet_proc::Supervisor::new(),
        );
        let (sink, mut events) = fleet_harness::sink::channel(32);
        let spec = SessionSpec::new(SessionId::new(), HarnessKind::Claude, work);
        let session = driver.open(spec, sink).await.unwrap();
        session.start_turn(TurnId::new(), turn_input).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(ev) = events.recv().await {
                if matches!(
                    ev,
                    fleet_harness::HarnessEvent::Event(
                        fleet_core::event::EventKind::TurnEnded { .. }
                    )
                ) {
                    break;
                }
            }
        })
        .await
        .expect("turn completed");
        let _ = session.close(CloseMode::Stop).await;
        driver.shutdown().await;

        let wire: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&frame_path).unwrap()).unwrap();
        assert_eq!(
            wire.get("client_composed"),
            Some(&serde_json::Value::Bool(true)),
            "daemon-bound Windows resource must set client_composed: {wire}"
        );
        assert_eq!(
            wire["message"]["content"],
            serde_json::json!([
                {"type": "text", "text": "/compact"},
                {"type": "text", "text": format!("@{expected_native}")}
            ])
        );

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_claude_cwd_relative_file_uri_binds_to_canonical_drive_uri() {
        use fleet_core::model::HarnessKind;

        let base = tempfile::tempdir().unwrap();
        let home = base.path().join("fleet");
        let work = base.path().join("work");
        let sub = work.join("sub");
        fs::create_dir_all(&sub).unwrap();
        let (kernel, lock) = test_claude_kernel(&home).await;

        let notes = work.join("notes.md");
        let readme = work.join("README");
        let spaced = work.join("my file.txt");
        let cafe = work.join("caf\u{00e9}.txt");
        let nested = sub.join("notes.md");
        let protected = home.join("daemon-state.txt");
        fs::write(&notes, b"synthetic").unwrap();
        fs::write(&readme, b"synthetic").unwrap();
        fs::write(&spaced, b"synthetic").unwrap();
        fs::write(&cafe, b"synthetic").unwrap();
        fs::write(&nested, b"synthetic").unwrap();
        fs::write(&protected, b"synthetic").unwrap();

        let expected_work = fleet_core::file_uri::try_path_to_literal_uri(
            work.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let expected_notes = fleet_core::file_uri::try_path_to_literal_uri(
            notes.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let expected_readme = fleet_core::file_uri::try_path_to_literal_uri(
            readme.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let expected_spaced = fleet_core::file_uri::try_path_to_literal_uri(
            spaced.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let expected_cafe = fleet_core::file_uri::try_path_to_literal_uri(
            cafe.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let expected_nested = fleet_core::file_uri::try_path_to_literal_uri(
            nested.canonicalize().unwrap().to_str().unwrap(),
        )
        .unwrap();
        let trimmed_upper_drive = format!("  {}", expected_notes.replacen("file://", "FILE://", 1));
        let encoded_upper_spaced = format!("FILE://{}/my%20file.txt", &expected_work[7..]);
        let encoded_cafe = format!("{expected_work}/caf%C3%A9.txt");
        let encoded_localhost_spaced =
            format!("file://localhost{}/my%20file.txt", &expected_work[7..]);

        let attachments = Attachments::new(&kernel.deps.paths);
        let work_receiver = Some((
            Arc::clone(&kernel.worktrees),
            ReferenceScope {
                kind: HarnessKind::Claude,
                owner: None,
                cwd: work.clone(),
            },
        ));
        let sub_receiver = Some((
            Arc::clone(&kernel.worktrees),
            ReferenceScope {
                kind: HarnessKind::Claude,
                owner: None,
                cwd: sub.clone(),
            },
        ));
        let protected_receiver = Some((
            Arc::clone(&kernel.worktrees),
            ReferenceScope {
                kind: HarnessKind::Claude,
                owner: None,
                cwd: home.clone(),
            },
        ));

        for (raw, receiver, expected) in [
            ("file://notes.md", &work_receiver, &expected_notes),
            ("FILE://notes.md", &work_receiver, &expected_notes),
            ("  file://notes.md", &work_receiver, &expected_notes),
            ("FILE://README", &work_receiver, &expected_readme),
            ("  file://my file.txt", &work_receiver, &expected_spaced),
            ("file://./notes.md", &work_receiver, &expected_notes),
            ("FILE://./notes.md", &work_receiver, &expected_notes),
            ("file://./sub/notes.md", &work_receiver, &expected_nested),
            ("file://notes.md", &sub_receiver, &expected_nested),
            ("file://.", &work_receiver, &expected_work),
            ("file://./", &work_receiver, &expected_work),
            (
                trimmed_upper_drive.as_str(),
                &work_receiver,
                &expected_notes,
            ),
            (
                encoded_upper_spaced.as_str(),
                &work_receiver,
                &expected_spaced,
            ),
            (encoded_cafe.as_str(), &work_receiver, &expected_cafe),
            (
                encoded_localhost_spaced.as_str(),
                &work_receiver,
                &expected_spaced,
            ),
        ] {
            let input = TurnInput::blocks(vec![ContentBlock::resource(raw)]);
            let bound = attachments
                .reference_blocks(&input, receiver.clone(), false)
                .await
                .unwrap_or_else(|err| panic!("expected cwd-relative literal {raw} to bind: {err}"));
            assert_eq!(bound.len(), 1, "{raw}");
            let (idx, ContentBlock::Resource { uri, .. }) = &bound[0] else {
                panic!("expected bound resource block for {raw}");
            };
            assert_eq!(*idx, 0);
            assert_eq!(uri, expected, "{raw}");
            assert!(uri.starts_with("file:///"), "{uri}");
            assert!(!uri.contains('\\'), "{uri}");
        }

        for bad in [
            "file://CON",
            "file://CONIN$",
            "file://notes.md.",
            "file://notes.md ",
            "file://..",
            "file://../notes.md",
            "file://./sub/../notes.md",
            "file://notes.md:ads",
            "file://%2e%2e",
            "file://notes.md?x=1",
            "file://notes.md#frag",
            r"file://.\notes.md",
            r"file://./sub\notes.md",
            "file://missing.md",
            "file://./missing.md",
            "file://./pipe/x",
        ] {
            let input = TurnInput::blocks(vec![ContentBlock::resource(bad)]);
            assert!(
                attachments
                    .reference_blocks(&input, work_receiver.clone(), false)
                    .await
                    .is_err(),
                "expected refusal for {bad}"
            );
        }

        // Protected-store checks apply to bare and dot-prefixed cwd-relative literals.
        for protected_raw in ["file://daemon-state.txt", "file://./daemon-state.txt"] {
            let protected_input = TurnInput::blocks(vec![ContentBlock::resource(protected_raw)]);
            assert!(
                attachments
                    .reference_blocks(&protected_input, protected_receiver.clone(), false)
                    .await
                    .is_err(),
                "expected protected-store refusal for {protected_raw}"
            );
        }

        // Without a cwd receiver, cwd-relative literals are refused.
        for raw in ["file://notes.md", "file://./notes.md", "file://."] {
            let no_cwd = TurnInput::blocks(vec![ContentBlock::resource(raw)]);
            assert!(
                attachments
                    .reference_blocks(&no_cwd, None, false)
                    .await
                    .is_err(),
                "expected refusal without cwd for {raw}"
            );
        }

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_claude_unc_and_verbatim_file_uris_refused_with_zero_probes() {
        use fleet_core::model::HarnessKind;

        let base = tempfile::tempdir().unwrap();
        let home = base.path().join("fleet");
        let work = base.path().join("work");
        let sub = work.join("sub");
        fs::create_dir_all(&sub).unwrap();
        fs::write(sub.join("notes.md"), b"synthetic").unwrap();
        let (kernel, lock) = test_claude_kernel(&home).await;

        let attachments = Attachments::new(&kernel.deps.paths);
        let work_receiver = Some((
            Arc::clone(&kernel.worktrees),
            ReferenceScope {
                kind: HarnessKind::Claude,
                owner: None,
                cwd: work.clone(),
            },
        ));

        for bad in [
            "file://server/share/notes.md",
            "file://sub/notes.md",
            "file:////server/share/notes.md",
            r"file:///\\server\share\notes.md",
            r"file:///\\?\C:\work\notes.md",
            "file://CON",
            "file://notes.md.",
            "file://..",
            "file://../notes.md",
            "file://notes.md:ads",
            "file://%2e%2e",
            "file://notes.md?x=1",
            "file://notes.md#frag",
            "file:///C:/work/my%2",
            "file:///C:/work/my%ZZ",
            "file:///C:/work/my%00file.txt",
            "file:///C:/work/a%2Fb.txt",
            "file:///C:/work/a%5Cb.txt",
            "file:///C:/work/bad%FF.txt",
            "file:///C:/work/%2e%2e/other.txt",
            "file:///C:/work/notes.md%3Aads",
            "file:///C:/work/C%4FN",
        ] {
            let input = TurnInput::blocks(vec![ContentBlock::resource(bad)]);
            assert!(
                attachments
                    .reference_blocks(&input, work_receiver.clone(), false)
                    .await
                    .is_err(),
                "expected refusal for {bad}"
            );
            assert_eq!(
                attachments.access_counts(),
                (0, 0),
                "expected zero filesystem probes for {bad}"
            );
        }

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
    }

    fn test_store() -> (tempfile::TempDir, Attachments) {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        (base, store)
    }
    fn arm_pause(
        slot: &StagePauseSlot,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (rel, w) = std::sync::mpsc::channel();
        *slot.lock() = Some((tx, w));
        (rx, rel)
    }
    async fn wait_until(mut cond: impl FnMut() -> bool) {
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while !cond() {
            assert!(tokio::time::Instant::now() < dl);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
    async fn wait_idle(store: &Attachments) {
        wait_until(|| store.active_cleanup_count() == 0).await;
    }
    async fn stage_bytes(s: &Attachments, id: SessionId, name: &str, data: &[u8]) -> PathBuf {
        s.stage_local(id, name.into(), data.to_vec())
            .await
            .unwrap()
            .path
    }
    async fn new_staged(s: &Attachments, name: &str, data: &[u8]) -> (SessionId, PathBuf) {
        let id = SessionId::new();
        (id, stage_bytes(s, id, name, data).await)
    }
    fn counts(store: &Attachments) -> (usize, usize, usize) {
        let cfg = store.staging.config.read();
        let n = cfg
            .detached_spawns
            .load(std::sync::atomic::Ordering::Acquire);
        (
            store.active_cleanup_count(),
            n,
            store.staging.session_count(),
        )
    }
    fn stop_attempts(store: &Attachments) -> usize {
        store
            .access_probes
            .stop_attempts
            .load(std::sync::atomic::Ordering::SeqCst)
    }
    #[tokio::test]
    async fn stop_cleanup_and_detached_retry_keep_post_stop_uploads() {
        let (_base, store) = test_store();
        store.staging.config.write().inline_budget = Duration::ZERO;
        let (s1, old1) = new_staged(&store, "old.txt", b"old").await;
        let shared = store.hold_shared_lock_for_test(s1);
        store.discard_staged(s1).await;
        assert_eq!(counts(&store), (1, 1, 1));
        let fresh1 = stage_bytes(&store, s1, "new.txt", b"new").await;
        drop(shared);
        wait_idle(&store).await;
        let d1 = store.session_dir(s1).join(STAGED);
        assert!(!old1.exists() && fs::read(&fresh1).unwrap() == b"new" && d1.is_dir());
        assert_eq!(store.staging.session_count(), 0);
        store.staging.config.write().inline_budget = Duration::from_secs(5);
        let (s2, old2) = new_staged(&store, "old.txt", b"old").await;
        let cutoff = store.staging.advance_stop_cutoff(s2);
        let fresh2 = stage_bytes(&store, s2, "new.txt", b"new").await;
        store.discard_staged_up_to(s2, cutoff).await;
        let d2 = store.session_dir(s2).join(STAGED);
        assert!(!old2.exists() && fs::read(&fresh2).unwrap() == b"new" && d2.is_dir());
        assert!(store.active_cleanup_count() == 0 && store.staging.session_count() == 0);
    }
    #[tokio::test]
    async fn pre_stop_in_flight_upload_never_strands_after_stop() {
        use fleet_protocol::error::ErrorCode;
        let (_base, store) = test_store();
        let s1 = SessionId::new();
        let (rx1, rel1) = arm_pause(&store.access_probes.stage_pre_lock_pause);
        let st1 = store.clone();
        let t1 =
            tokio::spawn(async move { st1.stage_local(s1, "a.txt".into(), b"a".to_vec()).await });
        rx1.await.unwrap();
        store.discard_staged(s1).await;
        wait_idle(&store).await;
        rel1.send(()).unwrap();
        assert_eq!(t1.await.unwrap().unwrap_err().code, ErrorCode::Conflict);
        assert!(!store.session_dir(s1).join(STAGED).exists());
        let s2 = SessionId::new();
        let (rx2, rel2) = arm_pause(&store.access_probes.stage_post_write_pause);
        let st2 = store.clone();
        let t2 =
            tokio::spawn(async move { st2.stage_local(s2, "b.txt".into(), b"b".to_vec()).await });
        rx2.await.unwrap();
        let (before, st_stop) = (stop_attempts(&store), store.clone());
        let stop = tokio::spawn(async move { st_stop.discard_staged(s2).await });
        wait_until(|| stop_attempts(&store) > before).await;
        rel2.send(()).unwrap();
        assert_eq!(t2.await.unwrap().unwrap_err().code, ErrorCode::Conflict);
        stop.await.unwrap();
        wait_idle(&store).await;
        assert!(!store.session_dir(s2).join(STAGED).join("b.txt").exists());
        assert_eq!(store.staging.session_count(), 0);
    }

    #[tokio::test]
    async fn step_restore_discards_pre_stop_and_returns_post_stop_under_lock() {
        let (base, store) = test_store();
        let bind_stub = |_: &Path,
                         _: SessionId,
                         _: &Path,
                         f: Arc<File>,
                         _: &mut fleet_core::handoff::InputMeta| {
            let mut head = Vec::new();
            (&*f).take(SNIFF_BYTES as u64).read_to_end(&mut head)?;
            Ok((f.metadata()?.len(), head))
        };
        let resolve_one = |sid: SessionId, path: &Path| {
            let input = TurnInput::text("x").with_attachments(vec![AttachmentRequest::new(path)]);
            store.resolve_local_with(sid, input, false, None, bind_stub)
        };
        let (s1, old) = new_staged(&store, "old.txt", b"old").await;
        let (in1, undo1) = resolve_one(s1, &old).await.unwrap().into_parts();
        store.discard_staged(s1).await;
        wait_idle(&store).await;
        drop(in1);
        store.undo(undo1).await.unwrap();
        assert!(!store.session_dir(s1).join("old.txt").exists() && !old.exists());
        assert!(!store.session_dir(s1).join(STAGED).exists() && store.staging.session_count() == 0);
        let (s2, pre) = new_staged(&store, "pre.txt", b"pre").await;
        let cutoff = store.staging.advance_stop_cutoff(s2);
        let post = stage_bytes(&store, s2, "post.txt", b"post").await;
        let (in2, undo2) = resolve_one(s2, &post).await.unwrap().into_parts();
        store.discard_staged_up_to(s2, cutoff).await;
        wait_idle(&store).await;
        assert!(!pre.exists() && !store.session_dir(s2).join(STAGED).exists());
        let dir = Directory::session(base.path(), s2).unwrap();
        let excl = dir.try_lock_staged_exclusive().unwrap();
        let rel = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(15));
            drop((excl, dir));
        });
        drop(in2);
        store.undo(undo2).await.unwrap();
        rel.join().unwrap();
        assert!(
            !store.session_dir(s2).join("post.txt").exists() && fs::read(&post).unwrap() == b"post"
        );
        assert_eq!(store.staging.session_count(), 0);
    }

    #[tokio::test]
    async fn repeated_stops_and_orphan_coalesce_without_losing_cutoff_or_orphan() {
        let (base, store) = test_store();
        store.staging.config.write().inline_budget = Duration::ZERO;
        let (s1, f1) = new_staged(&store, "one.txt", b"1").await;
        let shared = store.hold_shared_lock_for_test(s1);
        store.discard_staged(s1).await;
        let f2 = stage_bytes(&store, s1, "two.txt", b"2").await;
        let (a, b) = (store.clone(), store.clone());
        tokio::join!(a.discard_staged(s1), b.discard_staged(s1));
        assert_eq!(counts(&store), (1, 1, 1));
        drop(shared);
        wait_idle(&store).await;
        assert!(!f1.exists() && !f2.exists() && store.staging.session_count() == 0);
        store.staging.config.write().inline_budget = Duration::from_secs(5);
        let (s2, _) = new_staged(&store, "orphan.txt", b"o").await;
        let dir_id =
            directory::staged_entry_id(&Directory::session(base.path(), s2).unwrap().fd).unwrap();
        let slot = Arc::new(StagePauseSlot::default());
        let ((rx, rel), slot_r) = (arm_pause(&slot), Arc::clone(&slot));
        store.staging.config.write().stop_hook = Some(Arc::new(move |sid, _| {
            if sid == s2
                && let Some((t, r)) = slot_r.lock().take()
            {
                let _ = t.send(());
                let _ = r.recv();
                return Some(Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "injected",
                )));
            }
            None
        }));
        let st_in = store.clone();
        let task = tokio::spawn(async move { st_in.discard_staged(s2).await });
        rx.await.unwrap();
        let target = staging::OrphanTarget {
            expected_dir_id: dir_id,
            keep: Arc::new(|_| false),
        };
        store.staging.enqueue_orphan(&store, s2, target);
        rel.send(()).unwrap();
        task.await.unwrap();
        wait_idle(&store).await;
        assert!(!store.session_dir(s2).exists() && store.staging.session_count() == 0);
    }

    #[tokio::test]
    async fn staging_map_prunes_and_warnings_omit_private_filenames() {
        let (_base, store) = test_store();
        {
            let mut c = store.staging.config.write();
            (
                c.inline_budget,
                c.detached_budget,
                c.max_detached_retries,
                c.max_queued_retries,
            ) = (Duration::ZERO, Duration::from_millis(15), 1, 0);
        }
        let secret = "private-retry-secret.txt";
        let (s1, _) = new_staged(&store, secret, b"secret").await;
        let (sh1, logs) = (
            store.hold_shared_lock_for_test(s1),
            crate::secrets::log_capture::logs(),
        );
        store.discard_staged(s1).await;
        wait_idle(&store).await;
        assert_eq!(store.staging.session_count(), 0);
        let snap = store.sweep_snapshot().await;
        assert_eq!(store.sweep(snap, |_| false).await, 0);
        wait_idle(&store).await;
        assert_eq!(store.staging.session_count(), 0);
        drop(sh1);
        let text = logs.text();
        assert!(
            text.contains(&s1.to_string()) && !text.contains(secret),
            "{text}"
        );
        assert!(
            text.contains("attachment cleanup retry timed out"),
            "{text}"
        );
        store.staging.config.write().detached_budget = Duration::from_secs(5);
        let ((s2, _), (s3, _)) = (
            new_staged(&store, "c2.txt", b"2").await,
            new_staged(&store, "c3.txt", b"3").await,
        );
        let (sh2, sh3) = (
            store.hold_shared_lock_for_test(s2),
            store.hold_shared_lock_for_test(s3),
        );
        store.discard_staged(s2).await;
        store.discard_staged(s3).await;
        assert_eq!(
            (store.active_cleanup_count(), store.staging.session_count()),
            (1, 1)
        );
        drop(sh2);
        wait_idle(&store).await;
        drop(sh3);
        assert_eq!(store.staging.session_count(), 0);
        let s4 = SessionId::new();
        store.staging.config.write().stop_hook = Some(Arc::new(move |sid, _| {
            (sid == s4).then(|| Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied")))
        }));
        store.discard_staged(s4).await;
        assert!(store.active_cleanup_count() == 0 && store.staging.session_count() == 0);
    }

    #[tokio::test]
    async fn detached_retries_respect_cleanup_slot_cap_and_hold_zero_idle_handles() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let (_base, store) = test_store();
        let cur = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let inline_phase = Arc::new(AtomicBool::new(true));
        let (c_h, m_h, s_h, ip_h) = (cur, max_seen.clone(), started.clone(), inline_phase.clone());
        {
            let mut cfg = store.staging.config.write();
            cfg.inline_budget = Duration::ZERO;
            cfg.cleanup_slots = Arc::new(tokio::sync::Semaphore::new(2));
            cfg.stop_hook = Some(Arc::new(move |_, _| {
                if ip_h.load(Ordering::Acquire) {
                    return Some(Err(io::Error::from(io::ErrorKind::WouldBlock)));
                }
                let active = c_h.fetch_add(1, Ordering::AcqRel) + 1;
                m_h.fetch_max(active, Ordering::AcqRel);
                s_h.fetch_add(1, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(5));
                c_h.fetch_sub(1, Ordering::AcqRel);
                None
            }));
        }
        let (mut sessions, mut locks) = (Vec::new(), Vec::new());
        for _ in 0..12 {
            let (sid, _) = new_staged(&store, "cap.txt", b"x").await;
            locks.push(store.hold_shared_lock_for_test(sid));
            store.discard_staged(sid).await;
            sessions.push(sid);
        }
        assert_eq!(store.active_cleanup_count(), 12);
        inline_phase.store(false, Ordering::Release);
        drop(locks);
        wait_idle(&store).await;
        assert!(started.load(Ordering::Acquire) >= 12 && max_seen.load(Ordering::Acquire) <= 2);
        assert!(
            sessions
                .iter()
                .all(|&s| !store.session_dir(s).join(STAGED).exists())
        );
        assert_eq!(store.staging.session_count(), 0);
    }

    #[tokio::test]
    async fn orphan_sweep_and_zero_budget_shutdown_control_detached_lifecycle() {
        let (base, store) = test_store();
        let (o1, _) = new_staged(&store, "note.txt", b"n").await;
        let shared = store.hold_shared_lock_for_test(o1);
        let snap1 = store.sweep_snapshot().await;
        assert_eq!(store.sweep(snap1, |_| false).await, 0);
        assert_eq!(store.active_cleanup_count(), 1);
        drop(shared);
        wait_idle(&store).await;
        assert!(!store.session_dir(o1).exists());
        let o2 = SessionId::new();
        drop(Directory::session(base.path(), o2).unwrap());
        let snap2 = store.sweep_snapshot().await;
        stage_bytes(&store, o2, "late.txt", b"late").await;
        assert_eq!(store.sweep(snap2, |_| false).await, 0);
        wait_idle(&store).await;
        assert!(!store.session_dir(o2).exists() && store.staging.session_count() == 0);
        store.staging.config.write().inline_budget = Duration::ZERO;
        let base_spawns = counts(&store).1;
        let (s1, f1) = new_staged(&store, "sync.txt", b"s").await;
        store.discard_staged(s1).await;
        assert!(
            !f1.exists() && stop_attempts(&store) == 1 && counts(&store) == (0, base_spawns, 0)
        );
        let (s2, f2) = new_staged(&store, "cont.txt", b"c").await;
        let sh2 = store.hold_shared_lock_for_test(s2);
        store.discard_staged(s2).await;
        assert!(stop_attempts(&store) >= 2 && counts(&store) == (1, base_spawns + 1, 1));
        drop(sh2);
        wait_idle(&store).await;
        assert!(!f2.exists() && store.staging.session_count() == 0);
        let (s3, _) = new_staged(&store, "sleep.txt", b"z").await;
        let sh3 = store.hold_shared_lock_for_test(s3);
        store.discard_staged(s3).await;
        assert_eq!(counts(&store), (1, base_spawns + 2, 1));
        let started = std::time::Instant::now();
        store.begin_shutdown();
        wait_idle(&store).await;
        assert!(started.elapsed() < Duration::from_secs(1) && store.staging.session_count() == 0);
        drop(sh3);
        let (s4, _) = new_staged(&store, "after.txt", b"a").await;
        let sh4 = store.hold_shared_lock_for_test(s4);
        store.discard_staged(s4).await;
        assert_eq!(counts(&store), (0, base_spawns + 2, 0));
        drop(sh4);
    }

    #[tokio::test]
    async fn scan_cancel_concurrent_stage_ticket_drop_and_shared_batch_budget() {
        let (_base, store) = test_store();
        let (s1, pre1) = new_staged(&store, "pre.txt", b"pre").await;
        let cutoff1 = store.staging.advance_stop_cutoff(s1);
        let ((rx1, rel1), st1) = (arm_pause(&store.access_probes.scan_pause), store.clone());
        let scan1 = tokio::spawn(async move { st1.discard_staged_up_to(s1, cutoff1).await });
        rx1.await.unwrap();
        let post1 = stage_bytes(&store, s1, "post.txt", b"post").await;
        rel1.send(()).unwrap();
        scan1.await.unwrap();
        wait_idle(&store).await;
        assert!(!pre1.exists() && fs::read(&post1).unwrap() == b"post");
        assert_eq!(store.staging.session_count(), 0);
        store.staging.config.write().inline_budget = Duration::from_secs(5);
        let (s2, old2) = new_staged(&store, "old.txt", b"old").await;
        let ((rx2, rel2), st2) = (arm_pause(&store.access_probes.scan_pause), store.clone());
        let inline2 = tokio::spawn(async move { st2.discard_staged(s2).await });
        rx2.await.unwrap();
        inline2.abort();
        let _ = inline2.await;
        wait_until(|| !old2.exists() && store.active_cleanup_count() == 1).await;
        assert_eq!(store.staging.session_count(), 1);
        let fresh2 = stage_bytes(&store, s2, "fresh.txt", b"fresh").await;
        let d2 = Directory::session(&store.home, s2).unwrap();
        let st2_dir = d2.child(STAGED).unwrap();
        let extra2 = st2_dir.path.join("untracked.txt");
        drop((st2_dir.create("untracked.txt").unwrap(), st2_dir, d2));
        rel2.send(()).unwrap();
        wait_idle(&store).await;
        assert!(fs::read(&fresh2).unwrap() == b"fresh" && extra2.exists());
        assert_eq!(store.staging.session_count(), 0);
        let (s3, f3) = new_staged(&store, "drop.txt", b"d").await;
        let sh3 = store.hold_shared_lock_for_test(s3);
        drop(store.stop_ticket(s3));
        assert_eq!(store.active_cleanup_count(), 1);
        drop(sh3);
        wait_idle(&store).await;
        assert!(!f3.exists() && store.staging.session_count() == 0);
        store.staging.config.write().inline_budget = Duration::from_millis(60);
        let (mut locks, mut files, mut tickets) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..4 {
            let (sid, f) = new_staged(&store, "b.txt", b"b").await;
            files.push(f);
            locks.push(store.hold_shared_lock_for_test(sid));
            tickets.push(store.stop_ticket(sid));
        }
        let t0 = std::time::Instant::now();
        store.discard_staged_batch(tickets).await;
        assert!(t0.elapsed() < Duration::from_millis(200));
        wait_until(|| store.active_cleanup_count() == 4).await;
        drop(locks);
        wait_idle(&store).await;
        assert!(files.iter().all(|p| !p.exists()) && store.staging.session_count() == 0);
    }

    #[test]
    fn detached_spawn_on_shutting_down_runtime_does_not_deadlock() {
        let (_base, store) = test_store();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let s = SessionId::new();
        let ticket = rt.block_on(async {
            stage_bytes(&store, s, "shut.txt", b"s").await;
            store.stop_ticket(s)
        });
        rt.shutdown_timeout(Duration::from_millis(50));
        let ((tx, rx), st_check) = (std::sync::mpsc::channel(), store.clone());
        std::thread::spawn(move || {
            drop(ticket);
            let _ = tx.send((
                st_check.active_cleanup_count(),
                st_check.staging.session_count(),
            ));
        });
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(2))
                .expect("no deadlock"),
            (0, 0)
        );
    }

    #[tokio::test]
    async fn inline_deadline_detached_queue_and_stage_finalize_rollback() {
        let (_base, store) = test_store();
        // 1. Shared inline deadline bounds a slow blocking scan join; post-stop upload waits.
        store.staging.config.write().inline_budget = Duration::from_millis(15);
        let (s1, f1) = new_staged(&store, "slow.txt", b"s").await;
        let (rx1, rel1) = arm_pause(&store.access_probes.scan_pause);
        let ticket1 = store.stop_ticket(s1);
        let (st1, c1) = (store.clone(), store.clone());
        let batch = tokio::spawn(async move { st1.discard_staged_batch(vec![ticket1]).await });
        rx1.await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), batch)
            .await
            .expect("inline deadline must bound blocking scan join")
            .unwrap();
        assert!(store.active_cleanup_count() >= 1);
        rel1.send(()).unwrap();
        wait_idle(&store).await;
        assert!(!f1.exists() && store.staging.session_count() == 0);
        let d1 = Directory::session(&store.home, s1).unwrap();
        let (excl1, st) = (d1.try_lock_staged_exclusive().unwrap(), &store.staging);
        let err1 = st.lock_shared(&d1, (s1, u64::MAX), Duration::from_millis(25));
        assert_eq!(err1.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        let hits = store.access_counts().0;
        let up1 = tokio::spawn(async move { stage_bytes(&c1, s1, "post.txt", b"post").await });
        wait_until(|| store.access_counts().0 > hits).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        drop((excl1, d1));
        assert_eq!(fs::read(up1.await.unwrap()).unwrap(), b"post");

        // 2. Full detached pool queues first cleanup attempt and drains it on completion.
        {
            let mut c = store.staging.config.write();
            (
                c.inline_budget,
                c.max_detached_retries,
                c.max_queued_retries,
            ) = (Duration::ZERO, 1, 8);
        }
        let ((s2, f2), (s3, f3)) = (
            new_staged(&store, "q1.txt", b"1").await,
            new_staged(&store, "q2.txt", b"2").await,
        );
        let sh2 = store.hold_shared_lock_for_test(s2);
        store.discard_staged(s2).await;
        drop(store.stop_ticket(s3));
        assert!(f3.exists() && store.active_cleanup_count() == 2);
        drop(sh2);
        wait_idle(&store).await;
        assert!(!f2.exists() && !f3.exists() && store.staging.session_count() == 0);

        // 3. Stage finalize failure rolls back the staged file cleanly.
        let s4 = SessionId::new();
        store
            .access_probes
            .stage_finalize_fail
            .store(true, std::sync::atomic::Ordering::Release);
        let err = store
            .stage_local(s4, "fail.txt".into(), b"data".to_vec())
            .await
            .unwrap_err();
        assert_eq!(err.code, fleet_protocol::error::ErrorCode::Internal);
        assert_eq!(
            fs::read_dir(store.session_dir(s4).join(STAGED))
                .unwrap()
                .count(),
            0
        );

        // 4. begin_shutdown drains queued detached entries without leaking state.
        let ((s5, _), (s6, _)) = (
            new_staged(&store, "q5.txt", b"5").await,
            new_staged(&store, "q6.txt", b"6").await,
        );
        let sh5 = store.hold_shared_lock_for_test(s5);
        store.discard_staged(s5).await;
        drop(store.stop_ticket(s6));
        assert_eq!(store.active_cleanup_count(), 2);
        store.begin_shutdown();
        wait_idle(&store).await;
        assert_eq!(store.staging.session_count(), 0);
        drop(sh5);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_stop_cleanup_keeps_operations_records_and_move_leftovers() {
        let (_base, store) = test_store();
        let (sid, pre) = new_staged(&store, "pre.txt", b"pre").await;
        let sess = Directory::session(&store.home, sid).unwrap();
        let ops_dir = sess.child(".operations").unwrap();
        let op_rec = ops_dir.path.join(".fleet-op-test.json");
        let op_claim = ops_dir.path.join(".claim-test");
        fs::write(&op_rec, b"{\"kind\":\"dispose\"}").unwrap();
        fs::write(&op_claim, b"claim").unwrap();
        let staged_dir = sess.child(STAGED).unwrap();
        let move_leftover = staged_dir.path.join(".fleet-move-test");
        fs::write(&move_leftover, b"leftover").unwrap();
        drop((ops_dir, staged_dir, sess));

        store.discard_staged(sid).await;
        assert!(!pre.exists());
        assert_eq!(fs::read(&op_rec).unwrap(), b"{\"kind\":\"dispose\"}");
        assert_eq!(fs::read(&op_claim).unwrap(), b"claim");
        assert_eq!(fs::read(&move_leftover).unwrap(), b"leftover");
        assert!(store.session_dir(sid).join(STAGED).is_dir());
        assert!(store.active_cleanup_count() == 0 && store.staging.session_count() == 0);
    }
}
