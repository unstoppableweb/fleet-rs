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
//! worktree or project removal, at start and each hour). Uploads that were
//! never sent are removed after a day.
//!
//! Every filesystem step runs on tokio's blocking pool.

mod cleanup;
mod directory;
#[cfg(windows)]
mod ops;

pub(crate) use directory::Directory;
#[cfg(windows)]
pub use ops::AttachmentSweepSummary;
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::fs::{self, File};
use std::io::Write as _;
use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_core::attachment::paths::{SourceLocation, same_path};
use fleet_core::attachment::{
    Attachment, AttachmentRequest, MAX_FILE_BYTES, MAX_MESSAGE_BYTES, MAX_NAME_BYTES,
    MAX_PER_MESSAGE, SNIFF_BYTES, Size, classify, disk_name,
};
use fleet_core::attachment::{MAX_STAGED_BYTES, MAX_STAGED_PER_SESSION};
use fleet_core::event::{ContentBlock, TurnInput};
use fleet_core::file_lock::FileLock;
use fleet_protocol::StagedAttachment;

use crate::config::Paths;
use crate::error::{ServiceError, ServiceResult};
use crate::worktrees::ledger::{KeyGuard, KeyedLocks};

/// The folder of uploads not sent yet, inside a session's folder.
const STAGED: &str = "staged";
/// How long an upload that was never sent is kept.
pub const STAGED_MAX_AGE: Duration = Duration::from_hours(24);
/// Folders that a pass holds open together. Each takes up to two open files, and macOS can limit
/// Fleet to 10,240 in all.
const SWEEP_GROUP: usize = 64;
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
#[derive(Debug, Default)]
struct AccessProbes {
    session_dir: std::sync::atomic::AtomicUsize,
    caller_path: std::sync::atomic::AtomicUsize,
    cancel_undo_done:
        parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<std::thread::ThreadId>>>,
}

/// The attachments store: one folder per session under the data root.
#[derive(Debug, Clone)]
pub struct Attachments {
    /// `$FLEET_HOME/attachments`.
    root: PathBuf,
    /// `$FLEET_HOME`, to refuse fleet's own files.
    home: PathBuf,
    creates: std::sync::Arc<KeyedLocks>,
    /// One upload at a time for each session, or two of them pass the limit together.
    uploads: Arc<KeyedLocks>,
    pub(crate) sweep_requested: Arc<tokio::sync::Notify>,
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
    /// An upload moved out of `staged/`: put it back.
    Restore {
        dir: Directory,
        now: OsString,
        staged: Directory,
        was: OsString,
        expected: directory::EntryToken,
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
            uploads: Arc::default(),
            sweep_requested: Arc::default(),
            #[cfg(feature = "test-support")]
            claim_hook: Arc::default(),
            #[cfg(test)]
            access_probes: Arc::default(),
        }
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
                                    || is_windows_mention_path(name)
                            }) {
                                name
                            } else {
                                continue;
                            };
                            if let Some(path) = bind(name.into())? {
                                let path = path.to_str().ok_or_else(refused_reference)?;
                                #[cfg(windows)]
                                let path = fleet_core::file_uri::strip_verbatim(path);
                                #[cfg(windows)]
                                let path = path.as_str();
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
        refuse_forged(&input)?;
        if input.attachments.is_empty() {
            self.reference_blocks(&input, receiver, false).await?;
            return Ok(Resolved {
                input,
                undo: Undo::default(),
            });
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
        #[cfg(windows)]
        reject_unc_requests(&input.attachments)?;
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
        let stored_only = *delivery.stored_only();
        let mut total = 0u64;
        let mut blocks = Vec::with_capacity(requests.len());
        for request in requests {
            let shown = request.path.display();
            let read_failure = |error: std::io::Error| {
                if stored_only {
                    ServiceError::invalid(crate::reach::FILES_REFUSED)
                } else if let Some(reason) = filesystem_refusal(&error) {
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
            let stored = [&dir.path, &staged]
                .iter()
                .any(|d| same_parent(&request.path, d));
            if stored_only && !stored {
                return Err(read_failure(io::ErrorKind::PermissionDenied.into()));
            }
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
            let staging = same_parent(&real, &staged)
                .then(|| dir.child(STAGED))
                .transpose()
                .map_err(read_failure)?;
            let owned = staging
                .as_ref()
                .or_else(|| same_parent(&real, &dir.path).then_some(&dir));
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
                #[cfg(windows)]
                if let Some(e) = error.get_ref()
                    && e.is::<directory::OwLocked>()
                {
                    if stored_only || hide_diagnostics {
                        return read_failure(io::ErrorKind::NotFound.into());
                    }
                    let raw = leaf.map_or("attachment".into(), OsStr::to_string_lossy);
                    let name = if staging.is_some() { plain_name(&raw) } else { &raw };
                    let req = request.name.as_deref().and_then(|n| display_name(n).ok());
                    let name = req.as_deref().filter(|n| !n.contains(['/', '\\'])).unwrap_or(name);
                    return ServiceError::invalid(format!(
                        "{name}: Fleet can't send this upload, because an earlier crash left it read-only. Attach the original file again."
                    ))
                    .not_sent();
                }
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
            let file_name = match staging {
                Some(_) => plain_name(&file_name).to_owned(),
                None => file_name,
            };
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
                let (source, expected) = {
                    let source = Arc::new(source);
                    let expected = directory::EntryToken::from_arc(&source);
                    (source, expected)
                };
                #[cfg(not(unix))]
                let expected = directory::EntryToken::from_file(&source).map_err(read_failure)?;
                #[cfg(windows)]
                let expected_id = directory::file_ino(&source).map_err(read_failure)?;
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
                undo.0.push(Step::Restore {
                    dir: dir.clone(),
                    now: to.clone(),
                    staged,
                    was: was.into(),
                    expected,
                });
                #[cfg(windows)]
                let source = {
                    let reopened = dir.entry(&to).map_err(read_failure)?;
                    if directory::file_ino(&reopened).map_err(read_failure)? != expected_id {
                        return Err(read_failure(io::Error::new(
                            io::ErrorKind::ResourceBusy,
                            "attachment entry changed",
                        )));
                    }
                    Arc::new(reopened)
                };
                (dir.path.join(to), source)
            } else if same_parent(&real, &dir.path) {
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
    pub async fn stage(
        &self,
        session: SessionId,
        name: String,
        data: Vec<u8>,
    ) -> ServiceResult<StagedAttachment> {
        self.stage_local(session, name, data).await
    }

    async fn stage_local(
        &self,
        session: SessionId,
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
        let home = self.home.clone();
        let turn = self.uploads.lock(session.to_string()).await;
        #[cfg(test)]
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let _turn = turn;
            #[cfg(test)]
            this.note_session_dir_access();
            let parent = Directory::session(&home, session).map_err(|e| internal("create the uploads folder", &e))?;
            let _shared = parent.try_lock_staged_shared().map_err(|error| {
                if error.kind() == io::ErrorKind::WouldBlock {
                    ServiceError::conflict("staged uploads are in use")
                } else {
                    internal("lock the uploads folder", &error)
                }
            })?;
            let dir = parent.child(STAGED).map_err(|e| internal("create the uploads folder", &e))?;
            let waiting = dir.count().map_err(|e| internal("list the uploads folder", &e))?;
            if waiting >= MAX_STAGED_PER_SESSION {
                return Err(ServiceError::conflict(format!(
                    "{waiting} uploads are waiting to be sent in this session; send or remove some first"
                )));
            }
            // Never used again: an old reference must not find a later upload.
            // The `_` marks the unique part: `disk_name` never writes one.
            let unique = format!("{}-{}", uuid::Uuid::now_v7().simple(), disk_name(&name));
            let leaf = OsString::from(disk_name(&unique).replacen('-', "_", 1));
            let mut file = dir.create(&leaf.to_string_lossy())
                .map_err(|e| internal("store an upload", &e))?;
            if let Err(e) = file.write_all(&data).and_then(|()| file.sync_all()) {
                let expected =
                    directory::EntryToken::from_file(&file).map_err(|_| rollback_conflict())?;
                drop(file);
                #[cfg(windows)]
                dir.with_claim_dispose(&leaf, &expected, &parent, directory::Claim::discard)
                    .map_err(|_| rollback_conflict())?;
                #[cfg(not(windows))]
                dir.with_claim(&leaf, &expected, &parent, directory::Claim::discard)
                    .map_err(|_| rollback_conflict())?;
                return Err(internal("store an upload", &e));
            }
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

    pub(crate) async fn staged_uploads(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
    ) -> ServiceResult<Option<FileLock<Arc<File>>>> {
        self.staged_uploads_for(session, send, false).await
    }

    pub(crate) async fn staged_uploads_for(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
        hide_details: bool,
    ) -> ServiceResult<Option<FileLock<Arc<File>>>> {
        if matches!(&send, Some(files) if files.is_empty()) {
            return Ok(None);
        }
        self.staged_uploads_local_for(session, send, hide_details, resolve_staged)
            .await
    }

    #[cfg(test)]
    async fn staged_uploads_local(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
    ) -> ServiceResult<Option<FileLock<Arc<File>>>> {
        self.staged_uploads_local_for(session, send, false, resolve_staged)
            .await
    }

    async fn staged_uploads_local_for(
        &self,
        session: SessionId,
        send: Option<Vec<AttachmentRequest>>,
        hide_details: bool,
        resolve: impl Fn(&Path) -> io::Result<Option<PathBuf>> + Send + 'static,
    ) -> ServiceResult<Option<FileLock<Arc<File>>>> {
        #[cfg(windows)]
        reject_unc_requests(send.as_deref().unwrap_or(&[]))?;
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
                    match resolve(&file.path).or_else(|e| {
                        if !hide_details {
                            return Err(e);
                        }
                        tracing::debug!(error = %e, "could not check staged upload");
                        Ok(None)
                    })? {
                        Some(path) if same_parent(&path, &staged) => {
                            uploads.push((file, Some(path)));
                        }
                        None if same_parent(&file.path, &staged) => {
                            uploads.push((file, None));
                        }
                        _ => {}
                    }
                }
                if uploads.is_empty() {
                    return Ok(None);
                }
                let lock = dir.try_lock_staged_shared()?;
                if hide_details {
                    return Ok(Some(lock));
                }
                let mut err = None;
                if let Some((file, _)) = uploads.iter().find(|(file, res)| {
                    res.as_deref().is_none_or(|e| {
                        let p = resolve(&file.path).map_err(|e| err = Some(e)).ok();
                        !p.flatten().is_some_and(|p| same_path(&p, e))
                    })
                }) {
                    err.map_or(Ok(()), Err)?;
                    let leaf = file.path.file_name().unwrap_or_default().to_string_lossy();
                    let name = file.name.as_deref().unwrap_or_else(|| plain_name(&leaf));
                    let gone = format!("staged upload gone: {name}");
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, gone));
                }
                return Ok(Some(lock));
            }
            #[cfg(test)]
            store.note_session_dir_access();
            let folder = match store
                .cleanup_root()
                .and_then(|root| root.folder_for_discard(session))
            {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                folder => folder?,
            };
            folder.empty_staged()?;
            Ok(None)
        })
        .await
        .map_err(|error| ServiceError::internal(format!("attachment task: {error}")))?
        .map_err(|error: io::Error| match error.kind() {
            io::ErrorKind::WouldBlock => ServiceError::conflict("staged uploads are in use"),
            io::ErrorKind::InvalidInput => ServiceError::invalid(error.to_string()).not_sent(),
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

    /// Pins listed folders not in use by a create until they are swept. Also says why others
    /// could not be opened.
    async fn sweep_snapshot(
        &self,
        group: Vec<(OsString, directory::EntryId)>,
    ) -> (SweepSnapshot, Vec<io::ErrorKind>) {
        let store = self.clone();
        let creates = self.creates.clone();
        tokio::task::spawn_blocking(move || {
            let mut failed = Vec::new();
            let root = match store.cleanup_root() {
                Ok(root) => root,
                Err(e) => return (Vec::new(), vec![e.kind(); group.len()]),
            };
            let pinned = group
                .into_iter()
                .filter_map(|(name, ino)| {
                    let id: SessionId = name.to_str()?.parse().ok()?;
                    let key = id.to_string();
                    if name != key.as_str() {
                        return None;
                    }
                    let reservation = creates.try_lock(key)?;
                    let folder = root.folder(id).map_err(|e| failed.push(e.kind())).ok()?;
                    (directory::file_ino(&folder.dir.fd).ok() == Some(ino))
                        .then_some((id, (reservation, folder)))
                })
                .collect();
            (pinned, failed)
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
        let gone = |id: &SessionId| !keep(*id);
        self.sweep(|ids| std::future::ready(Some(ids.into_iter().filter(gone).collect())))
            .await
    }

    /// Removes the folders of the sessions that `gone` answers (the session row
    /// or its worktree no longer exists), and uploads older than
    /// [`STAGED_MAX_AGE`] everywhere. Returns how many folders went.
    pub(crate) async fn sweep<F>(&self, gone: impl Fn(Vec<SessionId>) -> F) -> usize
    where
        F: Future<Output = Option<HashSet<SessionId>>>,
    {
        let store = self.clone();
        let list = move || store.cleanup_root()?.dir.entries();
        let listed = tokio::task::spawn_blocking(list).await;
        let listed = listed.unwrap_or_else(|_| Ok(Vec::new()));
        let mut failed = Vec::from_iter(listed.as_ref().err().map(io::Error::kind));
        let mut removed = 0;
        for group in listed.unwrap_or_default().chunks(SWEEP_GROUP) {
            // First pinned, then compared: a session can be created in between.
            let (folders, unopened) = self.sweep_snapshot(group.to_vec()).await;
            failed.extend(unopened);
            let ids = folders.iter().map(|(id, _)| *id).collect();
            let Some(gone) = gone(ids).await else { break };
            removed += Self::sweep_group(folders, gone).await;
        }
        failed.retain(|kind| *kind != io::ErrorKind::NotFound);
        if let Some(kind) = failed.first() {
            let folders = failed.len();
            tracing::warn!(folders, ?kind, "could not open attachment folders");
        }
        removed
    }

    async fn sweep_group(folders: SweepSnapshot, gone: HashSet<SessionId>) -> usize {
        tokio::task::spawn_blocking(move || {
            let cutoff = SystemTime::now().checked_sub(STAGED_MAX_AGE);
            let mut removed = 0;
            for (id, (_reservation, folder)) in folders {
                if !gone.contains(&id) {
                    if let Some(before) = cutoff {
                        cleanup_ok(folder.expire(before));
                    }
                } else if cleanup_ok(folder.discard()) {
                    removed += 1;
                }
            }
            removed
        })
        .await
        .unwrap_or(0)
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
                    staged,
                    was,
                    expected,
                } => {
                    #[cfg(windows)]
                    {
                        dir.with_claim_restore(
                            &now,
                            &expected,
                            &dir,
                            ops::OpDir::Session,
                            ops::OpDir::Staged,
                            |entry| entry.move_to(&staged, &was),
                        )
                    }
                    #[cfg(not(windows))]
                    {
                        dir.with_claim(&now, &expected, &dir, |entry| entry.move_to(&staged, &was))
                    }
                }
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

fn same_parent(p: &Path, d: &Path) -> bool {
    p.parent().is_some_and(|x| same_path(x, d))
}
fn resolve_staged(p: &Path) -> io::Result<Option<PathBuf>> {
    use io::ErrorKind::{InvalidFilename, NotADirectory, NotFound, PermissionDenied};
    #[cfg(windows)]
    let r = SourceLocation::resolve(p).map(SourceLocation::existing_path);
    #[cfg(not(windows))]
    let r = p.canonicalize().map(Some);
    let ok = [NotFound, PermissionDenied, NotADirectory, InvalidFilename];
    r.or_else(|e| ok.contains(&e.kind()).then_some(None).ok_or(e))
}
#[cfg(windows)]
fn reject_unc_requests(items: &[AttachmentRequest]) -> ServiceResult<()> {
    use fleet_core::{attachment::paths as p, file_uri::is_invalid_windows_component as bad};
    let err = |m| ServiceError::invalid(m).not_sent();
    for i in items {
        p::reject_unc_or_device(&i.path).map_err(|e| err(e.to_string()))?;
        let inv = |c| matches!(c, std::path::Component::Normal(s) if bad(&s.to_string_lossy()));
        if i.path.components().any(inv) {
            return Err(err("invalid Windows path component".into()));
        }
    }
    Ok(())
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

#[cfg(windows)]
fn is_windows_mention_path(name: &str) -> bool {
    if name.starts_with(r"\\") {
        return true;
    }
    // Plain text stays literal under `client_composed` (crates/fleet-harness-claude/src/session.rs
    // :729, 734, held by composition_preserves_text_and_disables_native_expansion_for_at_tokens:748).
    let b = name.as_bytes();
    let drv = b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':';
    let rest = if drv { &name[2..] } else { name };
    let bad = |c: char| c.is_control() || matches!(c, '"' | '<' | '>' | '|' | '*' | '?');
    let dot = |p: &str| p.ends_with('.') && p != "." && p != "..";
    if name.ends_with('.') || name.chars().any(bad) || rest.split(['\\', '/']).any(dot) {
        return false;
    }
    (drv || name.contains('\\')) && !rest.contains(':')
}

#[cfg(not(windows))]
fn is_windows_mention_path(_name: &str) -> bool {
    false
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

/// A staged file's name without the unique part [`Attachments::stage`] adds.
fn plain_name(leaf: &str) -> &str {
    leaf.split_once('_')
        .filter(|(id, _)| uuid::Uuid::try_parse(id).is_ok())
        .map_or(leaf, |(_, name)| name)
}

fn internal(what: &str, e: &io::Error) -> ServiceError {
    ServiceError::internal(format!("could not {what}: {e}"))
}

fn cleanup_ok(result: io::Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(e) if e.kind() == io::ErrorKind::NotFound && e.get_ref().is_none() => false,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock && e.get_ref().is_none() => false,
        Err(e) => {
            let kind = e.kind();
            let skipped = e.downcast::<cleanup::Skipped>().ok().map(|count| count.0);
            tracing::warn!(?kind, skipped, "could not remove attachments");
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
        let folder = store
            .cleanup_root()
            .unwrap()
            .folder_for_discard(session)
            .unwrap();
        folder.expire(SystemTime::now() + STAGED_MAX_AGE).unwrap();
        let files = || Some(vec![AttachmentRequest::new(&upload.path)]);
        let busy = store
            .staged_uploads_local(session, files())
            .await
            .unwrap_err();
        assert_eq!(busy.code, ErrorCode::Conflict);
        drop(folder);
        let again = store.stage_local(session, "note".into(), vec![2]).await;
        assert_ne!(again.unwrap().path, upload.path);
        let missing = store
            .staged_uploads_local(session, files())
            .await
            .unwrap_err();
        assert_eq!(missing.code, ErrorCode::InvalidRequest);
        assert!(missing.not_sent);
        assert_eq!(missing.message, "staged upload gone: note");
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
        let gone = |ids: Vec<SessionId>| {
            assert_eq!(ids, [orphan]);
            let second = store.hold_create(SessionId::new());
            assert!(futures::FutureExt::now_or_never(second).is_some());
            all_gone(ids)
        };
        assert_eq!(store.sweep(gone).await, 1);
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

    async fn all_gone(ids: Vec<SessionId>) -> Option<HashSet<SessionId>> {
        Some(ids.into_iter().collect())
    }

    #[tokio::test]
    async fn a_pass_opens_one_group_of_folders_at_a_time() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        for _ in 0..=SWEEP_GROUP {
            Directory::session(base.path(), SessionId::new()).unwrap();
        }
        // This one cannot be opened as a folder.
        fs::write(store.session_dir(SessionId::new()), b"").unwrap();
        let logs = crate::secrets::log_capture::logs();
        let groups = parking_lot::Mutex::new(Vec::new());
        let gone = |ids: Vec<SessionId>| {
            groups.lock().push(ids.len());
            all_gone(ids)
        };
        assert_eq!(store.sweep(gone).await, SWEEP_GROUP + 1);
        let groups = groups.into_inner();
        assert_eq!(groups.len(), 2, "{groups:?}");
        assert!(groups.iter().all(|open| *open <= SWEEP_GROUP), "{groups:?}");
        let text = logs.text();
        assert_eq!(text.matches("could not open attachment folders").count(), 1);
        assert!(text.contains("folders=1"), "{text}");
    }

    /// The second one waits, then it reads the words of the limit.
    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn two_uploads_do_not_pass_the_limit_together() {
        let base = tempfile::tempdir().unwrap();
        let store = Attachments::new(&Paths::new(base.path()));
        let session = SessionId::new();
        let upload = || store.stage_local(session, "note".into(), vec![1]);
        for _ in 1..MAX_STAGED_PER_SESSION {
            upload().await.unwrap();
        }
        let turn = store.uploads.lock(session.to_string()).await;
        let both = async { tokio::join!(upload(), upload()) };
        tokio::pin!(both);
        while !store.uploads.contended(&session.to_string()) {
            assert!(futures::poll!(&mut both).is_pending(), "no upload waits");
            tokio::task::yield_now().await;
        }
        drop(turn);
        let (one, two) = both.await;
        let refused = one.err().xor(two.err()).expect("one of them is refused");
        assert_eq!(
            refused.message,
            "32 uploads are waiting to be sent in this session; send or remove some first"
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
        assert_eq!(store.sweep(all_gone).await, 0);
        assert!(copy.exists());
        drop(writing);
        assert_eq!(store.sweep(all_gone).await, 1);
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
        let old_upload = "00000000000000000000000000000000-report.txt";
        assert_eq!(plain_name(old_upload), old_upload);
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
    async fn windows_stage_request_stores_resolves_and_discards() {
        let (base, session) = (tempfile::tempdir().unwrap(), SessionId::new());
        let store = Attachments::new(&Paths::new(base.path()));
        let up = store
            .stage(session, "up.txt".into(), b"s".to_vec())
            .await
            .unwrap();
        let in_stg = up.path.parent().and_then(Path::file_name) == Some(OsStr::new(STAGED));
        let req = TurnInput::text("m").with_attachments(vec![AttachmentRequest::new(&up.path)]);
        let _ = store.resolve(session, req).await.unwrap();
        let got = fs::read(store.session_dir(session).join("up.txt")).unwrap();
        let ex = store.stage(session, "x.txt".into(), b"x".into()).await;
        store.staged_uploads(session, None).await.unwrap();
        assert!(in_stg && !up.path.exists() && !ex.unwrap().path.exists() && got == b"s");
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
        fs::rename(pinned.dir.path.join(STAGED), base.path().join("old")).unwrap();
        let fresh = store
            .stage_local(session, "new.txt".into(), b"new".to_vec())
            .await
            .unwrap();
        assert!(pinned.discard().is_err());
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
        assert_eq!(store.sweep(all_gone).await, 1);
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
        let [one, two] = [&first, &second].map(|it| it.path.file_name().unwrap());
        let dir = Directory::session(base.path(), session).unwrap();
        let staged = dir.child(STAGED).unwrap();
        let f1 = staged.entry(one).unwrap();
        let first_id = directory::file_ino(&f1).unwrap();
        let first_tok = directory::EntryToken::from_file(&f1).unwrap();
        drop(f1);
        let (to, ()) = staged
            .with_claim(one, &first_tok, &dir, |e| {
                with_free_name("first.txt", |n| e.move_to(&dir, n.as_ref()))
            })
            .unwrap();
        let undo = Undo(vec![Step::Restore {
            dir: dir.clone(),
            now: to.clone(),
            staged: staged.clone(),
            was: one.into(),
            expected: first_tok,
        }]);
        assert!(!first.path.exists());
        assert_eq!(fs::read(dir.path.join(&to)).unwrap(), b"first");
        let reader = staged.entry(two).unwrap();
        let second_tok = directory::EntryToken::from_file(&reader).unwrap();
        assert!(
            staged
                .with_claim(two, &second_tok, &dir, |e| {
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
                store.resolve(session, input()).await.unwrap_err().code,
                fleet_protocol::ErrorCode::InvalidRequest
            );
            assert_eq!(
                store
                    .resolve_with_privacy(session, input(), true, None)
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::InvalidRequest
            );
            assert_eq!(
                store
                    .staged_uploads(session, Some(vec![unc.clone()]))
                    .await
                    .unwrap_err()
                    .code,
                fleet_protocol::ErrorCode::InvalidRequest
            );
            assert_eq!(store.access_counts(), (0, 0));
            if attempt == 0 {
                assert!(!store.session_dir(session).exists());
            }
        }
        let inv = fleet_protocol::ErrorCode::InvalidRequest;
        let bad = [
            r"\\192.0.2.1\share\file.txt",
            r"C:\work\NUL:",
            r"C:\work\a.txt:stream",
        ];
        for raw in bad {
            let r = AttachmentRequest::new(raw);
            let i = TurnInput::text("u").with_attachments(vec![r.clone()]);
            let e1 = store.resolve_with_privacy(session, i, true, None).await;
            let e2 = store.staged_uploads(session, Some(vec![r])).await;
            let (e1, e2) = (e1.unwrap_err(), e2.unwrap_err());
            assert_eq!((e1.code, e2.code), (inv, inv));
            assert!(e1.not_sent && e2.not_sent && store.access_counts() == (0, 0));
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
                fleet_protocol::ErrorCode::InvalidRequest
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
        let up = store.stage(session, "u.txt".into(), b"s".into()).await;
        assert_eq!(fs::read(up.unwrap().path).unwrap(), b"s");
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
            crate::DriverRegistry::new().with(Arc::new(fleet_harness::fake::FakeDriver::new(
                fleet_harness::fake::FakeConfig::default(),
            ))),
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

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_ow_locked_upload_refuses_cleanly_preserves_siblings_and_stays_on_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = crate::config::Paths::new(tmp.path());
        let lock = crate::server::InstanceLock::acquire(&paths).await.unwrap();
        let (store, sid) = (Attachments::new(&paths), SessionId::new());
        let st = |n: &str, b: &[u8]| store.stage_local(sid, n.into(), b.to_vec());
        let (n1, r1) = (
            st("normal.txt", b"ok").await.unwrap(),
            st("report.pdf", b"pdf").await.unwrap(),
        );
        crate::win_fs::test_apply_sddl(&r1.path, "D:P(A;;FR;;;OW)", false);
        let go = |ps: &[&Path]| {
            let atts: Vec<_> = ps.iter().map(AttachmentRequest::new).collect();
            store.resolve_local(
                sid,
                TurnInput::text("hi").with_attachments(atts),
                false,
                None,
            )
        };
        let err = go(&[&n1.path, &r1.path]).await.unwrap_err();
        let want = "report.pdf: Fleet can't send this upload, because an earlier crash left it read-only. Attach the original file again.";
        assert_eq!(
            (err.code, err.not_sent, err.message.as_str()),
            (fleet_protocol::ErrorCode::InvalidRequest, true, want)
        );
        let nr = AttachmentRequest::new(&r1.path).named("Q4.pdf");
        let ni = TurnInput::text("n").with_attachments(vec![nr]);
        let ne = store.resolve_local(sid, ni, false, None).await.unwrap_err();
        assert_eq!((ne.code, ne.not_sent), (err.code, true));
        assert_eq!(ne.message, want.replace("report.pdf", "Q4.pdf"));
        let miss = r1.path.with_file_name("missing.pdf");
        for (so, hd) in [(true, false), (false, true)] {
            let mk = |p: &Path| {
                let mut i = TurnInput::text("r").with_attachments(vec![AttachmentRequest::new(p)]);
                *i.meta.stored_only() = so;
                store.resolve_local(sid, i, hd, None)
            };
            let a = mk(&r1.path).await.unwrap_err();
            let b = mk(&miss).await.unwrap_err();
            let exp = if so {
                crate::reach::FILES_REFUSED
            } else {
                "an attachment could not be read; check its file and retry"
            };
            assert_eq!((a.code, a.message.as_str()), (err.code, exp));
            assert_eq!(
                (a.code, a.not_sent, a.message),
                (b.code, b.not_sent, b.message)
            );
            let stg = |p: &Path| {
                let req = Some(vec![AttachmentRequest::new(p)]);
                store.staged_uploads_local_for(sid, req, true, resolve_staged)
            };
            assert!(stg(&miss).await.unwrap().is_some() && stg(&r1.path).await.unwrap().is_some());
        }
        assert!(n1.path.exists() && r1.path.exists());
        let r2 = st("report.pdf", b"fresh").await.unwrap();
        assert!(go(&[&r2.path]).await.is_ok() && go(&[&n1.path]).await.is_ok());
        let root = Arc::new(cleanup::Root::open(&paths.home).unwrap());
        let f = root.folder(sid).unwrap();
        let ex = f
            .expire(SystemTime::now() + Duration::from_secs(60))
            .unwrap_err();
        assert_eq!(ex.kind(), io::ErrorKind::PermissionDenied);
        assert!(store.staged_uploads_local(sid, None).await.is_err());
        store.sweep_startup_leftovers(&lock).unwrap();
        assert!(r1.path.exists());
        let dc = root.folder_for_discard(sid).unwrap().discard().unwrap_err();
        assert!(dc.kind() == io::ErrorKind::PermissionDenied && r1.path.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_staged_junction_no_follow_and_daemon_inline_image_lookup() {
        use crate::win_fs::{create_test_junction, tests::create_raw_ntfs_junction as mkj};
        use fleet_harness::attachments::read_inline_image as read_img;
        let (base, tmp) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (store, sid) = (Attachments::new(&Paths::new(base.path())), SessionId::new());
        let st = |n: &str, d: &[u8]| store.stage_local(sid, n.into(), d.to_vec());
        let png = st("shot.png", b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR");
        let (png, txt) = (png.await.unwrap(), st("note.txt", b"hi").await.unwrap());
        let (ju, js) = (tmp.path().join("ju"), tmp.path().join("js"));
        let sj = txt.path.with_file_name("sj");
        let (nt, unc) = (r"\??\UNC\192.0.2.1\nonexistent", r"\\192.0.2.1\nonexistent");
        mkj(&ju, nt, unc).unwrap();
        mkj(&sj, nt, unc).unwrap();
        create_test_junction(&js, txt.path.parent().unwrap());
        let stg = |p: &Path| store.staged_uploads_local(sid, Some(vec![AttachmentRequest::new(p)]));
        let rlv = |ps: &[&Path]| {
            let a: Vec<_> = ps.iter().map(AttachmentRequest::new).collect();
            store.resolve_local(sid, TurnInput::text("m").with_attachments(a), false, None)
        };
        let (juf, inv) = (ju.join("a.txt"), fleet_protocol::ErrorCode::InvalidRequest);
        assert!(stg(&juf).await.unwrap().is_none());
        assert_eq!(rlv(&[&juf]).await.unwrap_err().code, inv);
        assert_eq!(stg(&sj).await.unwrap_err().code, inv);
        let _ = fs::remove_dir(&sj);
        let via = js.join(txt.path.file_name().unwrap());
        assert!(stg(&via).await.unwrap().is_none());
        assert_eq!(rlv(&[&via]).await.unwrap_err().code, inv);
        let raw = txt.path.to_string_lossy();
        let plain = PathBuf::from(fleet_core::file_uri::strip_verbatim(&raw));
        assert!(plain != txt.path && stg(&plain).await.unwrap().is_some());
        let (inp, _u) = rlv(&[&png.path, &txt.path]).await.unwrap().into_parts();
        let mut it = inp.content.iter().filter_map(ContentBlock::as_attachment);
        let ((p0, m0), (p1, m1)) = (it.next().unwrap(), it.next().unwrap());
        let stored = inp.meta.stored_copy(sid, Path::new(p0.as_ref()));
        assert!(it.next().is_none() && !p0.starts_with(r"\\?\") && stored.is_some());
        let img = read_img(sid, &inp, &p0, m0, true).await.unwrap().unwrap();
        assert!(img.mime == "image/png" && img.data == "iVBORw0KGgoAAAANSUhEUg==");
        let no_img = read_img(sid, &inp, &p1, m1, true).await.unwrap();
        assert!(no_img.is_none());
    }

    #[tokio::test]
    async fn staged_uploads_for_stored_only_parity() {
        let tmp = tempfile::tempdir().unwrap();
        let (store, sid) = (Attachments::new(&Paths::new(tmp.path())), SessionId::new());
        let st = store.stage_local(sid, "live.txt".into(), b"hi".to_vec());
        let live = st.await.unwrap();
        let miss = live.path.with_file_name("gone.txt");
        let stg = |p: &Path, so| {
            let req = Some(vec![AttachmentRequest::new(p)]);
            store.staged_uploads_local_for(sid, req, so, resolve_staged)
        };
        let shape = |e: ServiceError| (e.code, e.not_sent, e.message);
        let inv = fleet_protocol::ErrorCode::InvalidRequest;
        let gone = stg(&miss, false).await.unwrap_err();
        let want_gone = (inv, true, "staged upload gone: gone.txt".to_owned());
        assert_eq!(shape(gone), want_gone);
        assert!(stg(&miss, true).await.unwrap().is_some());
        let mut inp = TurnInput::text("m").with_attachments(vec![AttachmentRequest::new(&miss)]);
        *inp.meta.stored_only() = true;
        let res = store.resolve_with_privacy(sid, inp, false, None).await;
        let res = res.map_err(ServiceError::not_sent).unwrap_err();
        let want = (inv, true, crate::reach::FILES_REFUSED.to_owned());
        assert_eq!(shape(res), want);
        {
            let f = Some(vec![AttachmentRequest::new(&miss)]);
            let pe = store.staged_uploads_for(sid, f, true).await;
            assert!(pe.unwrap().is_some());
        }
        let hd = TurnInput::text("m").with_attachments(vec![AttachmentRequest::new(&miss)]);
        let hd = store.resolve_local(sid, hd, true, None).await;
        let msg = "an attachment could not be read; check its file and retry";
        assert_eq!(hd.unwrap_err().message, msg);
        assert!(stg(&live.path, true).await.unwrap().is_some());
        let out = tmp.path().join("outside.txt");
        let to = |p: &Path| {
            let req = Some(vec![AttachmentRequest::new(p)]);
            let res = |_: &Path| Err(io::Error::new(io::ErrorKind::TimedOut, "staged probe"));
            store.staged_uploads_local_for(sid, req, true, res)
        };
        assert!(to(&live.path).await.unwrap().is_some() && to(&out).await.unwrap().is_none());
        let root = store.cleanup_root().unwrap();
        let sess = root.dir.existing(sid.to_string().as_ref()).unwrap();
        let excl = sess.try_lock_staged_exclusive().unwrap();
        let busy = (
            fleet_protocol::ErrorCode::Conflict,
            false,
            "staged uploads are in use".to_owned(),
        );
        for err in [
            stg(&miss, true).await.unwrap_err(),
            stg(&live.path, true).await.unwrap_err(),
            to(&live.path).await.unwrap_err(),
        ] {
            assert_eq!(shape(err), busy);
        }
        assert!(stg(&out, true).await.unwrap().is_none() && to(&out).await.unwrap().is_none());
        drop(excl);
        let k = io::ErrorKind::TimedOut;
        for seq in [vec![Some(k)], vec![None, Some(k)]] {
            let q = std::sync::Mutex::new(std::collections::VecDeque::from(seq));
            let res = move |p: &Path| match q.lock().unwrap().pop_front().flatten() {
                Some(kind) => Err(io::Error::new(kind, "staged probe")),
                None => resolve_staged(p),
            };
            let req = Some(vec![AttachmentRequest::new(&live.path)]);
            let e = store.staged_uploads_local_for(sid, req, false, res).await;
            let e = e.unwrap_err();
            assert_eq!(e.code, fleet_protocol::ErrorCode::Internal);
            assert!(!e.message.contains("staged upload gone"));
        }
        store.staged_uploads(sid, None).await.unwrap();
        assert!(!live.path.exists());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_kernel_attachments_end_to_end() {
        use crate::ctx::{Caller, RequestCtx};
        use crate::win_fs::{create_test_junction, tests::create_raw_ntfs_junction as mkj};
        use fleet_core::event::ItemBody;
        use fleet_protocol::request::{CreateSession, RequestBody as RB, SendOptions};
        use fleet_protocol::{error::ErrorCode as EC, response::ResponseBody as Res};

        let tmp = tempfile::tempdir().unwrap();
        let att = |p: &Path| AttachmentRequest::new(p);
        let d = tmp.path();
        let (home, work, ext) = (d.join("h"), d.join("w"), d.join("e"));
        let (local, out) = (work.join("note.txt"), ext.join("out.txt"));
        for (dir, f) in [(&work, &local), (&ext, &out)] {
            fs::create_dir_all(dir).unwrap();
            fs::write(f, b"ok").unwrap();
        }
        let (ju, je) = (work.join("lu"), work.join("le"));
        mkj(&ju, r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r").unwrap();
        create_test_junction(&je, &ext);
        let (k, _lock) = test_claude_kernel(&home).await;
        let ctx = RequestCtx::internal();
        let mut r: CreateSession = serde_json::from_str(r#"{"harness":{"kind":"fake"}}"#).unwrap();
        r.cwd = Some(work.clone());
        r.permission_mode = Some(fleet_core::model::PermissionMode::Plan);
        let snd = |session, fs: Vec<_>| RB::SendTurn {
            session,
            input: TurnInput::text("m").with_attachments(fs),
            options: SendOptions::default(),
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            source_label: None,
        };
        let stg = |session, n: &str| RB::StageAttachment {
            session,
            name: n.into(),
            data: b"up".into(),
        };
        let got = |r| match r {
            Res::AttachmentStaged(a) => a,
            o => panic!("{o:?}"),
        };
        let s1 = k.sessions.create(&ctx, r.clone()).await.unwrap().id;
        let up = got(k.handle(&ctx, stg(s1, "up.txt")).await.unwrap());
        let rq = snd(s1, vec![att(&up.path), att(&local), att(&out)]);
        k.handle(&ctx, rq).await.unwrap();
        while k.sessions.stats().turns_ended < 1 || k.sessions.stats().counters.running > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let dir = |s: SessionId| home.join("attachments").join(s.to_string());
        let has = |p: &Path, n| p.join(n).is_file();
        assert!(!up.path.exists() && has(&dir(s1), "up.txt") && has(&dir(s1), "note.txt"));
        assert!(has(&dir(s1), "out.txt"));
        let pg = fleet_protocol::page::PageRequest::default();
        let pg = k.sessions.transcript(s1, pg).await.unwrap();
        let mut names = Vec::new();
        for i in &pg.items {
            if let ItemBody::Message { content, .. } = &i.body {
                for b in content {
                    names.extend(b.as_attachment().map(|(_, a)| &*a.name));
                }
            }
        }
        assert_eq!(names, ["up.txt", "note.txt", "out.txt"]);
        for (raw, tok) in [
            (r"\\192.0.2.1\s\a.txt".into(), Some("192.0.2.1")),
            (r"\\?\UNC\192.0.2.1\s\a.txt".into(), Some("192.0.2.1")),
            (work.join("NUL.txt"), Some("NUL")),
            (work.join("CON"), Some("CON")),
            (ju.join("a.txt"), None),
            (je.join("out.txt"), None),
        ] {
            let rq = snd(s1, vec![att(&local), att(&raw)]);
            let e = k.handle(&ctx, rq).await.unwrap_err();
            assert_eq!((e.code, e.not_sent), (EC::InvalidRequest, true), "{raw:?}");
            assert!(tok.is_none_or(|t| !e.message.contains(t)), "{raw:?}: {e}");
        }
        let sc = RB::ScheduleSend {
            session: s1,
            input: TurnInput::text("t").with_attachments(vec![att(&local)]),
            options: SendOptions::default(),
            due_at: fleet_core::Timestamp(fleet_core::Timestamp::now().0 + 60_000),
            every_s: None,
        };
        assert_eq!(k.handle(&ctx, sc).await.unwrap_err().code, EC::Unsupported);
        let lk = got(k.handle(&ctx, stg(s1, "locked.pdf")).await.unwrap());
        crate::win_fs::test_apply_sddl(&lk.path, "D:P(A;;FR;;;OW)", false);
        let rq = snd(s1, vec![att(&local), att(&lk.path)]);
        let le = k.handle(&ctx, rq).await.unwrap_err();
        let want = "locked.pdf: Fleet can't send this upload, because an earlier crash left it read-only. Attach the original file again.";
        assert!(le.code == EC::InvalidRequest && le.not_sent && le.message == want);
        let mut rc = RequestCtx::internal();
        rc.caller = Caller::Unverified {
            conflicting_session_evidence: false,
        };
        let re = k.handle(&rc, snd(s1, vec![att(&local)])).await.unwrap_err();
        let refused = crate::reach::FILES_REFUSED;
        assert!(re.code == EC::InvalidRequest && re.not_sent && re.message == refused);
        assert!(!has(&dir(s1), "note-2.txt"));
        r.harness.agent = Some("fake:chunks=8,interval_ms=1500".into());
        let s2 = k.sessions.create(&ctx, r).await.unwrap().id;
        k.handle(&ctx, snd(s2, vec![])).await.unwrap();
        let bu = got(k.handle(&ctx, stg(s2, "busy.txt")).await.unwrap());
        let pair = vec![att(&local), att(&bu.path)];
        let e1 = k.handle(&ctx, snd(s2, pair.clone())).await.unwrap_err();
        let st = RB::Steer {
            session: s2,
            input: TurnInput::text("s").with_attachments(pair),
            source_label: None,
        };
        let e2 = k.handle(&ctx, st).await.unwrap_err();
        assert!(e1.code == EC::Conflict && e2.code == EC::Unsupported && bu.path.exists());
        assert!(!has(&dir(s2), "note.txt") && !has(&dir(s2), "busy.txt"));
        let disc = RB::DiscardStagedUploads { session: s2 };
        assert!(k.handle(&ctx, disc).await.unwrap() == Res::Ok && !bu.path.exists());
        k.deps.shutdown.cancel();
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_text_mentions_check_paths_and_keep_normal_text() {
        use fleet_core::file_uri::strip_verbatim;
        use fleet_core::model::HarnessKind::Claude;
        use fleet_protocol::ErrorCode::InvalidRequest;

        let base = tempfile::tempdir().unwrap();
        let (home, work) = (base.path().join("fleet"), base.path().join("work"));
        let (sub, home_sub) = (work.join("sub"), home.join("sub"));
        fs::create_dir_all(&sub).unwrap();
        let (kernel, _lock) = test_claude_kernel(&home).await;
        fs::create_dir_all(&home_sub).unwrap();
        let (guarded, guarded_sub) = (home.join("state.txt"), home_sub.join("state.txt"));
        let (note, nested) = (work.join("note.txt"), sub.join("nested.txt"));
        for file in [&guarded, &guarded_sub, &note, &nested] {
            fs::write(file, b"synthetic").unwrap();
        }
        let guarded_raw = strip_verbatim(&guarded.canonicalize().unwrap().to_string_lossy());
        let note_raw = strip_verbatim(&note.canonicalize().unwrap().to_string_lossy());
        let nested_raw = strip_verbatim(&nested.canonicalize().unwrap().to_string_lossy());
        let drive = &guarded_raw[..1];
        let attachments = Attachments::new(&kernel.deps.paths);
        let mk_rx = |cwd: &Path| {
            let scope = ReferenceScope {
                kind: Claude,
                owner: None,
                cwd: cwd.to_path_buf(),
            };
            Some((Arc::clone(&kernel.worktrees), scope))
        };
        let (work_rx, guarded_rx) = (mk_rx(&work), mk_rx(&home));
        let refs = |rx: &Option<ReferenceReceiver>, text: String| {
            let (store, rx) = (attachments.clone(), rx.clone());
            async move {
                store
                    .reference_blocks(&TurnInput::text(text), rx, false)
                    .await
            }
        };
        let (upper, lower) = (guarded_raw.to_uppercase(), guarded_raw.to_lowercase());

        for (rx, token) in [
            (&work_rx, format!("@{upper}")),
            (&work_rx, format!("@{lower}")),
            (&work_rx, format!("@{}", upper.replace('\\', "/"))),
            (&work_rx, format!("@{}", lower.replace('\\', "/"))),
            (&work_rx, format!("@{drive}:state.txt")),
            (&work_rx, format!(r"@{drive}:..\fleet\state.txt")),
            (&work_rx, format!(r"@\\?\{guarded_raw}")),
            (&work_rx, format!("@{}", &guarded_raw[2..])),
            (&work_rx, r"@\\192.0.2.1\share\file.txt".into()),
            (&work_rx, r"@\\.\NUL".into()),
            (&guarded_rx, r"@sub\state.txt".into()),
        ] {
            let started = std::time::Instant::now();
            let err = refs(rx, format!("read {token}")).await.unwrap_err();
            assert_eq!(err.code, InvalidRequest, "{token}");
            assert!(started.elapsed() < Duration::from_secs(2), "{token}");
        }

        for (token, expected) in [
            (format!("@{note_raw}"), note_raw.as_str()),
            (
                format!("@{}", note_raw.replace('\\', "/")),
                note_raw.as_str(),
            ),
            (r"@sub\nested.txt".into(), nested_raw.as_str()),
        ] {
            let bound = refs(&work_rx, format!("see {token}")).await.unwrap();
            let [(0, ContentBlock::Text { text: out })] = bound.as_slice() else {
                panic!("expected one bound text block for {token}: {bound:?}");
            };
            assert!(!out.contains(r"\\?\"), "{token}: {out}");
            assert_eq!(out, &format!("see @{expected}"), "{token}");
        }

        for text in [
            "hi @alice",
            "mail user@example.com",
            "visit @https://example.com/a",
            r"acct @DOMAIN\user",
            "drive @C:",
            r"line @C:\x\main.rs:42",
            r"ping @CORP\alice.",
            r#"ps @"C:\a""#,
            r"re @\d+\s*",
            r"re @\w+?",
            r"@('.\bin','.\obj')",
            r"@{Path='.\a.txt'}",
            r#"@"a\b"@"#,
            r"@'a\b'@",
            r#"@"C:\x\y""#,
        ] {
            let bound = refs(&work_rx, text.into()).await.unwrap();
            assert!(bound.is_empty(), "{text}: {bound:?}");
        }
        kernel.deps.shutdown.cancel();
    }
}
