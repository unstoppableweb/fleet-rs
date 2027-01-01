//! `compact_session`: compact a session's conversation in place.
//!
//! The harness summarizes the conversation and the session keeps its id,
//! worktree, delegates, board delivery and pending approvals. Codex requires
//! an idle thread and submits a thread operation outside the actor queue.
//! Other harnesses dispatch compaction as a turn, queued behind a running
//! turn if necessary.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};
use std::time::Duration;

use fleet_core::event::{Item, ItemBody, Notice, Provenance, Severity};
use fleet_core::model::{HarnessKind, SessionState};
use fleet_core::{ItemId, ProjectId, SessionId, TurnId};
use fleet_harness::compaction::{ThreadCompactionGap, ThreadCompactionRelease};
use fleet_protocol::response::{CompactThreadResult, CompactThreadStatus, ResponseBody};
use fleet_store::WriteCmd;
use fleet_store::kv::transcript_gap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::actor::{CallError, Command, CompactCmd};
use super::create::harness_name;
use super::env::Env;
use super::index::{Live, Slot};
use super::tabs::hidden_conflict;
use crate::error::{ServiceError, ServiceResult};
use crate::reach::SendGuard;

#[derive(Debug, Default)]
pub(super) struct CompactionReleases {
    tasks: TaskTracker,
    draining: CancellationToken,
    repairs: parking_lot::Mutex<VecDeque<RepairConfirmation>>,
}

pub(super) struct CompactionMarker {
    pub(super) key: String,
    pub(super) submitted: bool,
}

#[derive(Debug)]
struct RepairConfirmation {
    session: SessionId,
    marker: String,
    nonce: uuid::Uuid,
    until: std::time::Instant,
}

/// How long shutdown waits for confirmed compaction work.
pub(super) const DRAIN_WAIT: Duration = Duration::from_secs(5);

impl CompactionReleases {
    pub(super) async fn drain(&self) {
        self.draining.cancel();
        self.tasks.close();
        if tokio::time::timeout(DRAIN_WAIT, self.tasks.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                pending = self.tasks.len(),
                "confirmed compaction work did not drain before store shutdown"
            );
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ReleaseWork {
    markers: Vec<String>,
    history: Option<ReleaseHistory>,
}

/// The actor's unwritten transcript items handed to a compaction release, with
/// its recent turn prompts (see `ReleaseHistory::prompts`).
pub(super) struct ReleasePending {
    pub(super) items: Vec<Item>,
    pub(super) prompts: Vec<(TurnId, ItemId)>,
}

#[derive(Serialize, Deserialize)]
struct ReleaseHistory {
    session: SessionId,
    project: Option<ProjectId>,
    items: Vec<Item>,
    #[serde(default)]
    transcript_gap: bool,
    /// The actor's recent turn prompts: an item among them is written with
    /// the naming of its turn (`WriteCmd::UpsertTurnPrompt`). Absent in
    /// records from before it existed.
    #[serde(default)]
    prompts: Vec<(TurnId, ItemId)>,
    /// Turns to name by a proof that came in the compaction tail (a marked
    /// echo's reported item): written as `WriteCmd::NameTurn` after the
    /// items. Absent in records from before it existed.
    #[serde(default)]
    names: Vec<(TurnId, ItemId)>,
}

/// Longest `instructions` a compaction takes, in characters.
pub(super) const MAX_COMPACT_INSTRUCTIONS: usize = 2_000;

pub(crate) const TRANSCRIPT_GAP_NOTICE: &str =
    "Fleet's transcript for this session is incomplete; some earlier items may be missing.";

pub(super) fn transcript_gap_write(id: SessionId) -> WriteCmd {
    WriteCmd::PutKv {
        key: fleet_store::kv::transcript_gap_key(id),
        value: vec![1],
    }
}

fn transcript_gap_commands(id: SessionId) -> [WriteCmd; 2] {
    let mut digest = Sha256::new();
    digest.update(b"fleet/codex-transcript-gap");
    digest.update(id.as_bytes());
    let mut item_id = [0; 16];
    item_id.copy_from_slice(&digest.finalize()[..16]);
    [
        transcript_gap_write(id),
        WriteCmd::InsertItem {
            session: id,
            item: Item {
                created_at: None,
                source: None,
                id: ItemId::from_uuid(uuid::Uuid::from_bytes(item_id)),
                turn: None,
                body: ItemBody::Notice(Notice {
                    severity: Severity::Warning,
                    code: fleet_harness::compaction::CODEX_TRANSCRIPT_GAP.into(),
                    message: TRANSCRIPT_GAP_NOTICE.into(),
                    limit: None,
                    compaction: None,
                }),
                native_id: None,
                parent: None,
                order: None,
                hosted_message_id: None,
            },
        },
    ]
}

/// What `compact_session` asks for.
pub struct CompactRequest {
    /// What the summary should keep, for a harness that takes it.
    pub instructions: Option<String>,
    /// Compact even with a pending approval, question or proposed plan.
    pub confirm: bool,
    /// Who asked: the compaction turn's provenance.
    pub provenance: Provenance,
    /// An agent's reach, checked again right before the compaction starts.
    pub guard: Option<SendGuard>,
}

impl std::fmt::Debug for CompactRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactRequest")
            .field("instructions", &self.instructions)
            .field("confirm", &self.confirm)
            .field("provenance", &self.provenance)
            .field("guard", &self.guard.is_some())
            .finish()
    }
}

impl Env {
    pub(super) async fn refresh_transcript_gap(
        &self,
        id: SessionId,
        project: Option<ProjectId>,
        handle: &dyn fleet_harness::HarnessSession,
    ) {
        let refresh = async {
            if !self
                .store()
                .read(move |conn| transcript_gap(conn, id))
                .await?
            {
                return Ok::<(), ServiceError>(());
            }
            let candidates = handle
                .refresh_transcript()
                .await
                .map_err(|error| CallError::from(error).into_service(id))?;
            if !candidates.is_empty() && self.backfill_transcript(id, candidates).await? {
                self.bus().invalidate_transcript(id, project);
            }
            Ok(())
        };
        if !tokio::time::timeout(MARKER_IO, refresh)
            .await
            .is_ok_and(|result| result.is_ok())
        {
            tracing::debug!(session = %id, "could not refresh transcript gap from native history");
        }
    }

    async fn backfill_transcript(
        &self,
        id: SessionId,
        candidates: Vec<Item>,
    ) -> fleet_store::Result<bool> {
        let missing = self
            .store()
            .read(move |conn| {
                if fleet_store::sessions::get(conn, id)?.is_none_or(|row| {
                    row.handoff
                        .is_some_and(|handoff| !handoff.earlier.is_empty())
                }) {
                    return Ok(Vec::new());
                }
                let mut seen = std::collections::HashSet::new();
                let mut page = fleet_store::Page::first(500);
                // Rows, not pages: a page of large items is short.
                let mut read = 0;
                while read < 16 * 500 {
                    page.limit = 500_u32.min(16 * 500 - read);
                    let paged = fleet_store::items::page(conn, id, &page)?;
                    read += u32::try_from(paged.rows.len()).unwrap_or(page.limit);
                    seen.extend(paged.rows.into_iter().filter_map(|row| row.item.native_id));
                    page.after = paged.next;
                    if page.after.is_none() {
                        return Ok(candidates
                            .into_iter()
                            .filter(|item| {
                                item.native_id
                                    .as_ref()
                                    .is_some_and(|native| seen.insert(native.clone()))
                            })
                            .collect::<Vec<_>>());
                    }
                }
                Ok(Vec::new())
            })
            .await?;
        if missing.is_empty() {
            return Ok(false);
        }
        let writes = missing
            .into_iter()
            .map(|mut item| {
                item.source = None;
                fleet_core::session_credential::item(&mut item);
                WriteCmd::InsertItem { session: id, item }
            })
            .collect();
        self.store().write(WriteCmd::Batch(writes)).await?;
        Ok(true)
    }

    pub(super) async fn repair_compaction_marker(
        self: &Arc<Self>,
        ctx: &crate::ctx::RequestCtx,
        id: SessionId,
        apply: Option<String>,
    ) -> ServiceResult<ResponseBody> {
        if !matches!(ctx.caller, crate::ctx::Caller::Person) {
            return Err(ServiceError::new(
                fleet_protocol::error::ErrorCode::Unauthorized,
                "only the person may repair a compaction marker",
            ));
        }
        let _exclusive = self.source_uses.admit_thread_compaction(id)?;
        let _slot = self.claim(id).map_err(|_| {
            ServiceError::conflict("park the exact session before repairing its compaction marker")
        })?;
        let session = self
            .store()
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        if session.harness.kind != HarnessKind::Codex {
            return Err(ServiceError::conflict(
                "the exact session is not a Codex session",
            ));
        }
        if session.state != SessionState::Parked {
            return Err(ServiceError::conflict(
                "park the exact session before repairing its compaction marker",
            ));
        }
        let now = std::time::Instant::now();
        if let Some(nonce) = apply {
            let nonce = uuid::Uuid::parse_str(&nonce)
                .map_err(|_| ServiceError::invalid("invalid dry-run confirmation"))?;
            let confirmation = {
                let mut repairs = self.compaction_releases.repairs.lock();
                repairs.retain(|repair| repair.until > now);
                repairs
                    .iter()
                    .position(|repair| repair.session == id && repair.nonce == nonce)
                    .and_then(|index| repairs.remove(index))
            };
            let Some(confirmation) = confirmation else {
                return Err(ServiceError::conflict(
                    "no unused dry-run confirmation for this session",
                ));
            };
            let audit = serde_json::to_vec(&serde_json::json!({
                "session": id,
                "marker": confirmation.marker,
                "principal": ctx.caller.view(),
                "connection": ctx.conn,
                "at": fleet_core::Timestamp::now(),
            }))
            .map_err(fleet_store::StoreError::from)?;
            self.store()
                .write(WriteCmd::Batch(
                    [
                        WriteCmd::RequireKvValue(confirmation.marker.clone(), Vec::new()),
                        WriteCmd::PutKv {
                            key: format!("codex-compaction-repair:{nonce}"),
                            value: audit,
                        },
                        WriteCmd::DeleteKv(confirmation.marker),
                    ]
                    .into_iter()
                    .chain(transcript_gap_commands(id))
                    .collect(),
                ))
                .await?;
            self.bus().invalidate_transcript(id, session.project_id);
            return Ok(ResponseBody::Ok);
        }
        let prefix = compaction_prefix(id);
        let marker = self
            .store()
            .read(move |conn| {
                Ok(fleet_store::kv::entries_with_prefix(conn, &prefix)?
                    .into_iter()
                    .find_map(|(key, value)| value.is_empty().then_some(key)))
            })
            .await?
            .ok_or_else(|| {
                ServiceError::conflict("no stranded compaction marker for this session")
            })?;
        let nonce = uuid::Uuid::now_v7();
        let mut repairs = self.compaction_releases.repairs.lock();
        repairs.retain(|repair| repair.until > now && repair.session != id);
        if repairs.len() >= 64 {
            repairs.pop_front();
        }
        repairs.push_back(RepairConfirmation {
            session: id,
            marker,
            nonce,
            until: now + Duration::from_secs(300),
        });
        Ok(ResponseBody::CompactionMarkerRepair {
            session: id,
            confirmation: nonce.to_string(),
        })
    }

    pub(super) async fn record_transcript_gap(
        self: &Arc<Self>,
        id: SessionId,
        project: Option<ProjectId>,
    ) {
        let command = move || WriteCmd::Batch(transcript_gap_commands(id).into());
        if tokio::time::timeout(MARKER_IO, self.store().write(command()))
            .await
            .is_ok_and(|result| result.is_ok())
        {
            self.bus().invalidate_transcript(id, project);
        } else {
            let env = Arc::clone(self);
            self.compaction_releases.tasks.spawn(async move {
                if retry_store(|| async { env.store().write(command()).await.map(|_| true) }).await
                {
                    env.bus().invalidate_transcript(id, project);
                } else {
                    tracing::warn!(session = %id, "transcript gap was not durably recorded");
                }
            });
        }
    }

    pub(super) async fn recover_compaction_markers(self: &Arc<Self>) -> ServiceResult<()> {
        let (markers, staged) = self
            .store()
            .read(|conn| {
                let mut markers =
                    fleet_store::kv::keys_with_value(conn, MARKER_PREFIX, RELEASED_MARKER)?;
                markers.extend(fleet_store::kv::keys_with_value(
                    conn,
                    MARKER_PREFIX,
                    NO_SUBMIT_MARKER,
                )?);
                let staged = fleet_store::kv::entries_with_prefix(conn, RELEASE_QUEUE_PREFIX)?;
                Ok((markers, staged))
            })
            .await?;
        if !markers.is_empty() {
            let store = self.store().clone();
            if !try_delete_proven_markers(&store, &markers).await {
                self.finish_marker_cleanup(markers);
            }
        }
        for (key, value) in staged {
            if let Ok(work) = serde_json::from_slice::<ReleaseWork>(&value) {
                let env = Arc::clone(self);
                self.compaction_releases
                    .tasks
                    .spawn(async move { env.finish_release(work, Some(key), None).await });
            } else {
                tracing::warn!("could not decode staged compaction release work");
            }
        }
        Ok(())
    }

    pub(super) async fn release_compaction_markers(
        self: &Arc<Self>,
        id: SessionId,
        project: Option<ProjectId>,
        markers: Vec<String>,
        pending: ReleasePending,
        mut proof: tokio::sync::watch::Receiver<Option<ThreadCompactionRelease>>,
        mut gap: Option<ThreadCompactionGap>,
    ) {
        let ReleasePending {
            items: pending_items,
            prompts,
        } = pending;
        let drained = proof.borrow().clone();
        if let Some(items) = drained {
            self.start_release(
                ReleaseWork::closed(id, project, markers, pending_items, prompts, &items),
                None,
            )
            .await;
            return;
        }
        let env = Arc::clone(self);
        self.compaction_releases.tasks.spawn(async move {
            let items = loop {
                tokio::select! {
                    biased;
                    items = async { proof.wait_for(Option::is_some).await.ok().and_then(|value| value.clone()) } => break items,
                    Some(()) = async { gap.as_mut()?.await; Some(()) } => {
                        gap = None;
                        env.record_transcript_gap(id, project).await;
                    }
                    () = env.compaction_releases.draining.cancelled() => break None,
                }
            };
            if let Some(items) = items {
                env.finish_release(ReleaseWork::closed(id, project, markers, pending_items, prompts, &items), None, None).await;
            } else if !env.compaction_releases.draining.is_cancelled() {
                env.record_transcript_gap(id, project).await;
            }
        });
    }

    async fn refuse_compaction_marker(self: &Arc<Self>, live: &Arc<Live>, marker: String) {
        self.start_release(
            ReleaseWork {
                markers: vec![marker],
                history: None,
            },
            Some(Arc::downgrade(live)),
        )
        .await;
    }

    async fn start_release(self: &Arc<Self>, work: ReleaseWork, refused: Option<Weak<Live>>) {
        let _active = self.compaction_releases.tasks.token();
        if tokio::time::timeout(MARKER_IO, self.write_release(&work, None))
            .await
            .is_ok_and(|result| result.is_ok_and(|committed| committed))
        {
            self.on_release_committed(&work, refused.as_ref());
            if !try_delete_proven_markers(self.store(), &work.markers).await {
                self.finish_marker_cleanup(work.markers);
            }
            return;
        }
        let env = Arc::clone(self);
        self.compaction_releases
            .tasks
            .spawn(async move { env.finish_release(work, None, refused).await });
    }

    fn finish_marker_cleanup(&self, markers: Vec<String>) {
        let store = self.store().clone();
        let draining = self.compaction_releases.draining.clone();
        self.compaction_releases.tasks.spawn(async move {
            tokio::select! {
                () = draining.cancelled() => {},
                () = delete_proven_markers(&store, &markers) => {},
            }
        });
    }

    async fn finish_release(
        &self,
        work: ReleaseWork,
        staged: Option<String>,
        refused: Option<Weak<Live>>,
    ) {
        let committed = tokio::select! {
            biased;
            () = self.compaction_releases.draining.cancelled() => false,
            committed = retry_store(|| self.write_release(&work, staged.as_deref())) => committed,
        };
        if committed {
            self.on_release_committed(&work, refused.as_ref());
            tokio::select! {
                () = self.compaction_releases.draining.cancelled() => {},
                () = delete_proven_markers(self.store(), &work.markers) => {},
            }
        } else if staged.is_none() && !retry_store(|| self.stage_release(&work)).await {
            tracing::warn!("could not persist confirmed compaction release work during shutdown");
        }
    }

    fn on_release_committed(&self, work: &ReleaseWork, refused: Option<&Weak<Live>>) {
        if let Some(live) = refused.and_then(Weak::upgrade) {
            let mut markers = live.compaction_markers.lock();
            markers.retain(|entry| !work.markers.contains(&entry.key));
            live.handle
                .set_thread_compaction_marker(!markers.is_empty());
        }
        if let Some(history) = &work.history
            && (!history.items.is_empty() || history.transcript_gap)
        {
            self.bus()
                .invalidate_transcript(history.session, history.project);
        }
    }

    async fn stage_release(&self, work: &ReleaseWork) -> fleet_store::Result<bool> {
        let Some(first) = work.markers.first() else {
            return Ok(true);
        };
        self.store()
            .write(WriteCmd::PutKv {
                key: format!("{RELEASE_QUEUE_PREFIX}{first}"),
                value: serde_json::to_vec(work)?,
            })
            .await
            .map(|_| true)
    }

    async fn write_release(
        &self,
        work: &ReleaseWork,
        staged: Option<&str>,
    ) -> fleet_store::Result<bool> {
        let fenced = if work.history.is_some() || staged.is_some() {
            let keys = work.markers.clone();
            let markers = self
                .store()
                .read(move |conn| {
                    let mut outstanding = Vec::new();
                    for key in keys {
                        if let Some(value) = fleet_store::kv::get(conn, &key)?
                            && value.is_empty()
                        {
                            outstanding.push(key);
                        }
                    }
                    Ok(outstanding)
                })
                .await?;
            if markers.is_empty() {
                if let Some(key) = staged {
                    self.store()
                        .write(WriteCmd::DeleteKv(key.to_owned()))
                        .await?;
                }
                return Ok(true);
            }
            Some(markers)
        } else {
            None
        };
        if let Some(history) = &work.history
            && !history_settled(self.store(), history.session).await?
        {
            return Ok(false);
        }
        let command = work.command(staged, fenced.as_deref());
        self.store().write(command).await?;
        Ok(true)
    }

    /// Compacts `id` (see the module docs).
    pub(super) async fn compact_session(
        self: &Arc<Self>,
        id: SessionId,
        request: CompactRequest,
        observe: bool,
        own_session: bool,
        ctx: &crate::ctx::RequestCtx,
    ) -> ServiceResult<ResponseBody> {
        self.check_open()?;
        let CompactRequest {
            instructions,
            confirm,
            provenance,
            guard,
        } = request;
        let origin = crate::ctx::OpenOrigin::from_turn(&ctx.caller, &provenance);
        let instructions = instructions.filter(|text| !text.trim().is_empty());
        if instructions
            .as_ref()
            .is_some_and(|text| text.chars().count() > MAX_COMPACT_INSTRUCTIONS)
        {
            return Err(ServiceError::invalid(format!(
                "compaction instructions are limited to {MAX_COMPACT_INSTRUCTIONS} characters"
            )));
        }
        let row = self.get_session(id).await?;
        self.source_uses.check_priority(id)?;
        if let Some(error) = super::choice::blocked(self, &row, self.index.live(id).is_some()) {
            return Err(error);
        }
        if row.parent.is_some() {
            return Err(ServiceError::conflict(
                "a delegate cannot be compacted: its parent's delegation would take the compaction for the delegate's answer; only top-level sessions are compacted",
            ));
        }
        // A closed tab first, whatever its state: reopening the tab is the
        // way back, and `resume` refuses a closed tab (test plan C6).
        if row.hidden {
            return Err(hidden_conflict(id));
        }
        let caps = self
            .driver_for(row.harness.kind)?
            .capabilities(row.harness.agent.as_deref());
        if !caps.compact {
            return Err(ServiceError::unsupported(format!(
                "the {} harness cannot compact a session",
                harness_name(&row.harness)
            ))
            .with_unsupported_feature("compact"));
        }
        if instructions.is_some() && !caps.compact_instructions {
            return Err(ServiceError::unsupported(format!(
                "the {} harness takes no compaction instructions; compact without them",
                harness_name(&row.harness)
            ))
            .with_unsupported_feature("compact_instructions"));
        }
        let live = match self.index.get(id) {
            Some(Slot::Live(live)) => live,
            Some(Slot::Opening(_)) => {
                return Err(ServiceError::conflict(format!(
                    "session {id} is starting or resuming; compact it once it is open"
                )));
            }
            None => return Err(not_open(id, &row.state)),
        };
        let credentials = &self.deps.credentials;
        let epoch = guard
            .as_ref()
            .map(|_| credentials.authority_epoch(credentials.authority_generation()));
        if let Some(guard) = &guard {
            guard().await?;
        }
        if row.harness.kind == HarnessKind::Codex {
            if !ctx.compact_thread_reply {
                return Err(ServiceError::unsupported(
                    "this client does not support Codex thread compaction receipts",
                ));
            }
            if !live.idle_without_input() {
                return Err(ServiceError::conflict(
                    "Codex compaction requires an idle session with no pending input",
                ));
            }
            if !confirm
                && (live.row.lock().pending_plan.is_some() || !live.approvals.lock().is_empty())
            {
                return Err(ServiceError::conflict(
                    "a pending approval, question or proposed plan requires confirmation",
                ));
            }
            let operation = uuid::Uuid::now_v7();
            let marker = format!("{}{operation}", compaction_prefix(id));
            let _preflight = self.compaction_releases.tasks.token();
            let shutdown = &self.compaction_releases.draining;
            if shutdown.is_cancelled() {
                return Err(ServiceError::unavailable("the daemon is shutting down"));
            }
            let installation = self.source_uses.admit_thread_compaction(id)?;
            {
                let mut markers = live.compaction_markers.lock();
                markers.push(CompactionMarker {
                    key: marker.clone(),
                    submitted: false,
                });
                live.handle.set_thread_compaction_marker(true);
            }
            #[cfg(feature = "test-support")]
            self.compaction_marker_write_pause.pause(id).await;
            let budget = Duration::from_secs(4);
            let Ok(written) = tokio::time::timeout(
                budget,
                self.store().write(WriteCmd::PutKv {
                    key: marker.clone(),
                    value: Vec::new(),
                }),
            )
            .await
            else {
                self.refuse_compaction_marker(&live, marker).await;
                return Err(ServiceError::conflict(
                    "timed out protecting the Codex history",
                ));
            };
            if let Err(error) = written {
                self.refuse_compaction_marker(&live, marker).await;
                return Err(error.into());
            }
            drop(installation);
            #[cfg(feature = "test-support")]
            tokio::select! {
                () = shutdown.cancelled() => {},
                () = self.compaction_preflight_pause.pause(id) => {},
            }
            let check_live = Arc::clone(&live);
            let source_uses = self.source_uses.clone();
            let enqueued = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let transfer = Arc::clone(&enqueued);
            let submission_marker = marker.clone();
            let request = live.handle.compact_thread_cancellable(
                observe,
                &ctx.cancel,
                Box::new(move |enqueue| {
                    check_live.with_no_pending_send(|| {
                        if (confirm
                            || (check_live.row.lock().pending_plan.is_none()
                                && check_live.approvals.lock().is_empty()))
                            && epoch
                                .as_ref()
                                .is_none_or(fleet_harness::AuthorityEpoch::is_current)
                        {
                            source_uses.enqueue_thread_compaction(id, || {
                                let mut markers = check_live.compaction_markers.lock();
                                let entry = markers
                                    .iter_mut()
                                    .find(|entry| entry.key == submission_marker)
                                    .ok_or(fleet_harness::HarnessError::Busy)?;
                                enqueue()?;
                                entry.submitted = true;
                                transfer.store(true, std::sync::atomic::Ordering::Release);
                                Ok(())
                            })
                        } else {
                            Err(fleet_harness::HarnessError::Busy)
                        }
                    })
                }),
            );
            let result = tokio::select! {
                biased;
                () = shutdown.cancelled() => {
                    if !enqueued.load(std::sync::atomic::Ordering::Acquire) {
                        self.refuse_compaction_marker(&live, marker).await;
                    }
                    return Err(ServiceError::unavailable("the daemon is shutting down"));
                }
                result = request => result,
            };
            let result = match result {
                Ok(result) => result,
                Err(refusal) => {
                    self.refuse_compaction_marker(&live, marker).await;
                    return Err(CallError::from(refusal).into_service(id));
                }
            };
            return Ok(ResponseBody::CompactThread(CompactThreadResult {
                session: id,
                operation: operation.to_string(),
                status: thread_compaction_status(observe, result.submitted),
                observed: result.observed,
                observation: result
                    .observed
                    .then(|| "Compaction observed; trigger unknown".into()),
                warning: "Codex can interrupt a turn that races the idle check.".into(),
            }));
        }
        let turn = TurnId::new();
        live.call(|reply| {
            Command::Compact(Box::new(CompactCmd {
                turn,
                instructions,
                provenance,
                origin,
                confirm,
                guard,
                reply,
            }))
        })
        .await
        .map(|queued| ResponseBody::CompactStarted { turn, queued, own_session })
        .map_err(|error| match error {
            CallError::Gone => ServiceError::conflict(format!(
                "session {id} closed before the compaction was accepted; reopen it and compact again"
            )),
            other => other.into_service(id),
        })
    }

    pub(super) async fn check_compaction_markers(&self, id: SessionId) -> ServiceResult<()> {
        let prefix = compaction_prefix(id);
        let marked = tokio::time::timeout(
            Duration::from_secs(4),
            self.store()
                .read(move |conn| fleet_store::kv::has_prefix(conn, &prefix)),
        )
        .await
        .map_err(|_| ServiceError::conflict("could not check Codex fork protection"))??;
        if marked {
            return Err(ServiceError::conflict(format!(
                "session {id} has an unreconciled Codex history change"
            )));
        }
        Ok(())
    }
}

fn thread_compaction_status(observe: bool, acknowledged: bool) -> CompactThreadStatus {
    if acknowledged && !observe {
        CompactThreadStatus::Submitted
    } else {
        CompactThreadStatus::Unknown
    }
}

impl ReleaseWork {
    fn closed(
        session: SessionId,
        project: Option<ProjectId>,
        markers: Vec<String>,
        mut items: Vec<Item>,
        mut prompts: Vec<(TurnId, ItemId)>,
        tail: &ThreadCompactionRelease,
    ) -> Self {
        items.extend(tail.items.iter().cloned().map(|mut item| {
            item.source = None;
            fleet_core::session_credential::item(&mut item);
            item
        }));
        // A proof in the tail: the reported item is its marked echo's prompt.
        let mut names = Vec::new();
        for (echo, item) in tail.settled.iter() {
            let Some(item) = item else { continue };
            if let Some(&(turn, _)) = prompts.iter().find(|(_, id)| id == echo) {
                names.push((turn, *item));
            }
        }
        prompts.extend(names.iter().copied());
        Self {
            markers,
            history: Some(ReleaseHistory {
                session,
                project,
                items,
                transcript_gap: tail.transcript_gap,
                prompts,
                names,
            }),
        }
    }

    fn command(&self, staged: Option<&str>, fenced: Option<&[String]>) -> WriteCmd {
        let guards = fenced
            .into_iter()
            .flatten()
            .map(|key| WriteCmd::RequireKvValue(key.clone(), Vec::new()));
        let history = self.history.iter().flat_map(|history| {
            history.items.iter().map(|item| {
                let prompt = item
                    .turn
                    .is_some_and(|turn| history.prompts.contains(&(turn, item.id)));
                if prompt {
                    WriteCmd::UpsertTurnPrompt {
                        session: history.session,
                        item: item.clone(),
                    }
                } else {
                    WriteCmd::UpsertItem {
                        session: history.session,
                        item: item.clone(),
                    }
                }
            })
        });
        // After the items: a late proof names its turn by an item stored now
        // or before.
        let names = self.history.iter().flat_map(|history| {
            history
                .names
                .iter()
                .map(|&(turn, item)| WriteCmd::NameTurn {
                    session: history.session,
                    turn,
                    item,
                })
        });
        let gap = self
            .history
            .iter()
            .filter(|history| history.transcript_gap)
            .flat_map(|history| transcript_gap_commands(history.session));
        let proof = if self.history.is_some() {
            RELEASED_MARKER
        } else {
            NO_SUBMIT_MARKER
        };
        let receipts = fenced
            .unwrap_or(&self.markers)
            .iter()
            .map(|key| WriteCmd::ReplaceKvValue {
                key: key.clone(),
                expected: Vec::new(),
                value: proof.to_vec(),
            });
        let clear_work = staged.map(|key| WriteCmd::DeleteKv(key.to_owned()));
        WriteCmd::Batch(
            guards
                .chain(history)
                .chain(names)
                .chain(gap)
                .chain(receipts)
                .chain(clear_work)
                .collect(),
        )
    }
}

async fn history_settled(store: &fleet_store::Store, id: SessionId) -> fleet_store::Result<bool> {
    store
        .read(move |conn| Ok(!fleet_store::forks::history_pending(conn, id)?))
        .await
}

async fn delete_proven_markers(store: &fleet_store::Store, markers: &[String]) {
    retry_store(|| async {
        let delete = WriteCmd::Batch(markers.iter().cloned().map(WriteCmd::DeleteKv).collect());
        store.write(delete).await.map(|_| true)
    })
    .await;
}

async fn try_delete_proven_markers(store: &fleet_store::Store, markers: &[String]) -> bool {
    let delete = WriteCmd::Batch(markers.iter().cloned().map(WriteCmd::DeleteKv).collect());
    tokio::time::timeout(Duration::from_secs(4), store.write(delete))
        .await
        .is_ok_and(|result| result.is_ok())
}

async fn retry_store<Attempt>(mut attempt: impl FnMut() -> Attempt) -> bool
where
    Attempt: std::future::Future<Output = fleet_store::Result<bool>>,
{
    loop {
        match tokio::time::timeout(Duration::from_secs(4), attempt()).await {
            Ok(Ok(true)) => return true,
            Ok(Err(fleet_store::StoreError::Closed)) => return false,
            Ok(Ok(false) | Err(_)) | Err(_) => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

const MARKER_PREFIX: &str = "codex-compaction:";
const RELEASE_QUEUE_PREFIX: &str = "codex-compaction-release:";
const MARKER_IO: Duration = Duration::from_secs(4);
const RELEASED_MARKER: &[u8] = b"history-fenced";
const NO_SUBMIT_MARKER: &[u8] = b"not-submitted";

fn compaction_prefix(id: SessionId) -> String {
    format!("{MARKER_PREFIX}{id}:")
}

/// Why a session with no live harness is not compacted.
fn not_open(id: SessionId, state: &SessionState) -> ServiceError {
    let why = match state {
        SessionState::Parked => "is parked; send it a message (or `fleet session resume`) first",
        SessionState::Stopped => "is stopped; resume it (`fleet session resume`) first",
        SessionState::Failed { .. } => "failed; a failed session cannot be compacted",
        SessionState::Starting => "is starting; compact it once it is open",
        SessionState::Idle
        | SessionState::Running { .. }
        | SessionState::AwaitingApproval { .. } => "is closing; compact it once it is open again",
    };
    ServiceError::conflict(format!("session {id} {why}"))
}

#[cfg(test)]
mod tests {
    use fleet_store::{Store, StoreConfig};

    fn user_item(turn: fleet_core::TurnId) -> fleet_core::event::Item {
        fleet_core::event::Item {
            id: fleet_core::ItemId::new(),
            turn: Some(turn),
            body: fleet_core::event::ItemBody::Message {
                role: fleet_core::event::Role::User,
                content: Vec::new(),
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    /// Gate item 1: a compaction release keeps the prompt mark of the items
    /// it writes, also across its stored (serialized) work, so a released
    /// prompt names its turn.
    #[test]
    fn a_compaction_release_writes_a_marked_prompt_as_a_prompt() {
        let session = fleet_core::SessionId::new();
        let turn = fleet_core::TurnId::new();
        let (prompt, mut other) = (user_item(turn), user_item(turn));
        let fleet_core::event::ItemBody::Message { content, .. } = &mut other.body else {
            unreachable!()
        };
        let foreign = fleet_core::SessionId::new();
        for text in [format!("{foreign}.abcd"), "1".repeat(60)] {
            content.push(fleet_core::event::ContentBlock::Text { text });
        }
        let work = super::ReleaseWork::closed(
            session,
            None,
            Vec::new(),
            vec![prompt.clone()],
            vec![(turn, prompt.id)],
            &super::ThreadCompactionRelease {
                items: std::sync::Arc::from([other.clone()]),
                transcript_gap: false,
                settled: std::sync::Arc::from([]),
            },
        );
        let stored = serde_json::to_string(&work).unwrap();
        assert!(stored.contains(&format!("{foreign}.[redacted]")));
        assert!(!stored.contains(&"1".repeat(60)));
        let work: super::ReleaseWork = serde_json::from_str(&stored).unwrap();
        let super::WriteCmd::Batch(cmds) = work.command(None, None) else {
            panic!("a release is one batch");
        };
        let (mut prompts, mut plain) = (Vec::new(), Vec::new());
        for cmd in cmds {
            match cmd {
                super::WriteCmd::UpsertTurnPrompt { item, .. } => prompts.push(item.id),
                super::WriteCmd::UpsertItem { item, .. } => plain.push(item.id),
                _ => {}
            }
        }
        assert_eq!(prompts, vec![prompt.id], "the release lost the prompt mark");
        assert_eq!(plain, vec![other.id]);
    }

    #[tokio::test]
    async fn late_no_submit_receipt_does_not_reinstall_a_repaired_marker() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
        let marker = "synthetic-compaction-marker";
        let work = super::ReleaseWork {
            markers: vec![marker.into()],
            history: None,
        };
        store.write(work.command(None, None)).await.unwrap();
        assert_eq!(
            store
                .read(move |conn| fleet_store::kv::get(conn, marker))
                .await
                .unwrap(),
            None
        );
        store
            .write(super::WriteCmd::PutKv {
                key: marker.into(),
                value: Vec::new(),
            })
            .await
            .unwrap();
        store.write(work.command(None, None)).await.unwrap();
        assert_eq!(
            store
                .read(move |conn| fleet_store::kv::get(conn, marker))
                .await
                .unwrap()
                .as_deref(),
            Some(super::NO_SUBMIT_MARKER)
        );
        store.close().await.unwrap();
    }

    #[test]
    fn acknowledged_compaction_has_unknown_status_when_waiting_for_observation() {
        use fleet_protocol::response::CompactThreadStatus;

        assert_eq!(
            super::thread_compaction_status(true, true),
            CompactThreadStatus::Unknown
        );
        assert_eq!(
            super::thread_compaction_status(false, true),
            CompactThreadStatus::Submitted
        );
    }

    #[tokio::test(start_paused = true)]
    async fn confirmed_compaction_release_retries_failed_history_read() {
        let mut reads = 0;
        assert!(
            super::retry_store(|| {
                reads += 1;
                std::future::ready(if reads == 1 {
                    Err(fleet_store::StoreError::ReadTask(
                        "synthetic read failure".into(),
                    ))
                } else {
                    Ok(true)
                })
            })
            .await
        );
        assert_eq!(reads, 2);
    }

    /// A kernel with one stored session whose turn has started, for release
    /// witnesses on the real path (`Env::finish_release`).
    async fn release_rig() -> (
        tempfile::TempDir,
        std::sync::Arc<crate::Kernel>,
        fleet_core::SessionId,
        fleet_core::TurnId,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open(
            crate::Paths::new(dir.path().join("home")),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let row = crate::sessions::tabs::tests::row();
        let (session, turn) = (row.id, fleet_core::TurnId::new());
        let store = kernel.sessions.env.store();
        store
            .write(super::WriteCmd::UpsertSession(row))
            .await
            .unwrap();
        store
            .write(super::WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                session,
                turn,
                started_at: fleet_core::Timestamp(1),
                ended_at: None,
                outcome: None,
                token_usage: None,
                native_end: None,
            }))
            .await
            .unwrap();
        (dir, kernel, session, turn)
    }

    async fn named(
        kernel: &crate::Kernel,
        session: fleet_core::SessionId,
        turn: fleet_core::TurnId,
    ) -> Option<fleet_core::ItemId> {
        kernel
            .sessions
            .env
            .store()
            .read(move |conn| fleet_store::turns::user_item(conn, session, turn))
            .await
            .unwrap()
    }

    /// On the real path: a release names a turn by
    /// a marked prompt among its items, and by a proof that came in the
    /// compaction tail, also for an item stored before the release.
    #[tokio::test]
    async fn a_release_names_turns_by_marks_and_by_tail_proofs() {
        let (_dir, kernel, session, turn) = release_rig().await;
        let env = &kernel.sessions.env;
        // The tail's user item was stored already, as a plain item.
        let echo = fleet_core::ItemId::new();
        let stored = user_item(turn);
        env.store()
            .write(super::WriteCmd::UpsertItem {
                session,
                item: stored.clone(),
            })
            .await
            .unwrap();
        // An outstanding compaction marker, as a real compaction leaves.
        let marker = format!("{}synthetic", super::compaction_prefix(session));
        env.store()
            .write(super::WriteCmd::PutKv {
                key: marker.clone(),
                value: Vec::new(),
            })
            .await
            .unwrap();
        env.finish_release(
            super::ReleaseWork::closed(
                session,
                None,
                vec![marker],
                Vec::new(),
                vec![(turn, echo)],
                &super::ThreadCompactionRelease {
                    items: std::sync::Arc::from([]),
                    transcript_gap: false,
                    settled: std::sync::Arc::from([(echo, Some(stored.id))]),
                },
            ),
            None,
            None,
        )
        .await;
        let result = named(&kernel, session, turn).await;
        kernel.shutdown().await;
        assert_eq!(
            result,
            Some(stored.id),
            "the tail proof did not name the turn"
        );
    }

    /// Gate item 1 on the real path: a marked prompt among a release's items
    /// is written as the turn's prompt and names it.
    #[tokio::test]
    async fn a_release_writes_a_marked_prompt_that_names_its_turn() {
        let (_dir, kernel, session, turn) = release_rig().await;
        let env = &kernel.sessions.env;
        let marker = format!("{}synthetic", super::compaction_prefix(session));
        env.store()
            .write(super::WriteCmd::PutKv {
                key: marker.clone(),
                value: Vec::new(),
            })
            .await
            .unwrap();
        let prompt = user_item(turn);
        env.finish_release(
            super::ReleaseWork::closed(
                session,
                None,
                vec![marker],
                vec![prompt.clone()],
                vec![(turn, prompt.id)],
                &super::ThreadCompactionRelease {
                    items: std::sync::Arc::from([]),
                    transcript_gap: false,
                    settled: std::sync::Arc::from([]),
                },
            ),
            None,
            None,
        )
        .await;
        let result = named(&kernel, session, turn).await;
        kernel.shutdown().await;
        assert_eq!(result, Some(prompt.id), "the released prompt lost its mark");
    }

    /// A release staged by an older build (no prompts, no names) still loads.
    #[test]
    fn an_older_stored_release_decodes_without_the_new_fields() {
        let session = fleet_core::SessionId::new();
        let old = serde_json::json!({
            "markers": ["synthetic-marker"],
            "history": {
                "session": session,
                "project": null,
                "items": [],
                "transcript_gap": false
            }
        });
        let work: super::ReleaseWork = serde_json::from_value(old).unwrap();
        let history = work.history.expect("the history is kept");
        assert!(history.prompts.is_empty() && history.names.is_empty());
    }

    #[tokio::test]
    async fn retry_after_a_committed_release_still_invalidates_subscribers() {
        use fleet_protocol::event::{EventBody, SubscriptionFilter};

        let dir = tempfile::tempdir().unwrap();
        let kernel = crate::Kernel::open(
            crate::Paths::new(dir.path().join("home")),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        let env = &kernel.sessions.env;
        let session = fleet_core::SessionId::new();
        let marker = format!("{}synthetic", super::compaction_prefix(session));
        let mut events = kernel
            .bus()
            .subscribe(
                SubscriptionFilter {
                    sessions: vec![session],
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        env.store()
            .write(super::WriteCmd::PutKv {
                key: marker.clone(),
                value: super::RELEASED_MARKER.to_vec(),
            })
            .await
            .unwrap();
        env.finish_release(
            super::ReleaseWork::closed(
                session,
                None,
                vec![marker],
                Vec::new(),
                Vec::new(),
                &super::ThreadCompactionRelease {
                    items: std::sync::Arc::from([]),
                    transcript_gap: true,
                    settled: std::sync::Arc::from([]),
                },
            ),
            None,
            None,
        )
        .await;
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), events.next()).await;
        kernel.shutdown().await;
        assert!(
            matches!(result, Ok(Some(crate::bus::Delivery::Event(event))) if matches!(&*event.body,
            EventBody::SnapshotRequired { reason: fleet_protocol::SnapshotReason::HistoryReconciled }))
        );
    }
}
