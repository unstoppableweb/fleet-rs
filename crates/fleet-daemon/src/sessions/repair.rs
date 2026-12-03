//! Local confirmation and bounded history reconciliation after dispatch repair.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use fleet_core::event::ItemBody;
use fleet_core::model::Session;
use fleet_core::{RequestId, SessionId, TurnId};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::EventBody;
use fleet_protocol::response::{DispatchRepairOutcome, DispatchRepairResult, ResponseBody};
use fleet_store::dispatch_repair::{self, Revision};
use fleet_store::forks::{CommitFence, ForkAuthority};
use fleet_store::{Store, StoreError, WriteCmd, items};
use parking_lot::Mutex;
use tokio::time::{Instant, timeout, timeout_at};

use super::{SessionManager, env::Env, source_use::SourceHold};
use crate::ctx::{Caller, LocalRepair, RequestCtx};
use crate::error::{ServiceError, ServiceResult};

const READ_LIMIT: Duration = Duration::from_secs(5);
const WRITER_LIMIT: Duration = Duration::from_secs(5);
const MAX_HISTORY_ITEMS: u32 = 4096;
const PREVIEW_LIMIT: Duration = Duration::from_secs(120);

#[derive(Debug)]
pub(crate) struct Attempt {
    id: RequestId,
    challenge: RequestId,
    revision: Revision,
    uid: u32,
    expires: Instant,
    serial: Arc<Mutex<()>>,
    submitted: AtomicBool,
}

impl Attempt {
    fn pending(&self, now: impl FnOnce() -> Instant) -> bool {
        if now() < self.expires {
            return true;
        }
        let _serial = self.serial.lock();
        self.submitted.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default)]
pub(super) struct Attempts(Mutex<HashMap<RequestId, Weak<Attempt>>>);

impl Attempts {
    fn add(&self, attempt: &Arc<Attempt>) {
        let mut attempts = self.0.lock();
        attempts.retain(|_, attempt| attempt.strong_count() != 0);
        attempts.insert(attempt.id, Arc::downgrade(attempt));
    }

    fn pending(&self, id: RequestId, session: SessionId, turn: TurnId, uid: u32) -> bool {
        let attempt = self.0.lock().get(&id).and_then(Weak::upgrade);
        attempt.is_some_and(|attempt| {
            attempt.revision.session == session
                && attempt.revision.turn == turn
                && attempt.uid == uid
                && attempt.pending(Instant::now)
        })
    }
}

#[cfg(test)]
#[path = "repair_tests.rs"]
mod tests;

fn local(ctx: &RequestCtx) -> ServiceResult<&LocalRepair> {
    ctx.local_repair
        .as_deref()
        .filter(|_| matches!(ctx.caller, Caller::Person) && !ctx.cancel.is_cancelled())
        .ok_or_else(|| ServiceError::new(ErrorCode::Unauthorized, "use the local Fleet CLI"))
}

fn ineligible() -> ServiceError {
    ServiceError::conflict("the session does not have that permanently blocked checkpoint")
}

impl SessionManager {
    pub(crate) async fn preview_dispatch_repair(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
    ) -> ServiceResult<ResponseBody> {
        let local = local(ctx)?;
        self.env.check_open()?;
        let _claim = self.env.claim(session).map_err(|_| ineligible())?;
        let pending = self.env.source_uses.repair_pending(session);
        let (revision, retryable) = timeout(
            READ_LIMIT,
            self.env.store().read(move |conn| {
                let candidate =
                    dispatch_repair::candidate(conn, session, |turn| pending.contains(&turn))?;
                let retryable = if candidate.is_none() {
                    dispatch_repair::retryable(conn, session)?
                } else {
                    None
                };
                Ok((candidate, retryable))
            }),
        )
        .await
        .map_err(|_| ServiceError::unavailable("reading the checkpoint timed out"))??;
        let _serial = local.serial.lock();
        if ctx.cancel.is_cancelled() {
            return Err(ineligible());
        }
        let Some(revision) = revision else {
            *local.preview.lock() = None;
            return Err(retryable.map_or_else(ineligible, |turn| ServiceError::conflict(format!(
                "session {session}, turn {turn}: checkpoint recovery is pending; not yet eligible for repair"
            ))));
        };
        let attempt = Arc::new(Attempt {
            id: RequestId::new(),
            challenge: RequestId::new(),
            revision,
            uid: local.uid,
            expires: Instant::now() + PREVIEW_LIMIT,
            serial: Arc::clone(&local.serial),
            submitted: AtomicBool::new(false),
        });
        self.env.repair_attempts.add(&attempt);
        *local.preview.lock() = Some(Arc::clone(&attempt));
        Ok(ResponseBody::DispatchRepairPreview {
            session,
            turn: revision.turn,
            challenge: attempt.challenge,
            attempt: attempt.id,
        })
    }

    pub(crate) async fn repair_dispatch(
        &self,
        ctx: &RequestCtx,
        challenge: RequestId,
        session: &str,
        turn: &str,
    ) -> ServiceResult<DispatchRepairResult> {
        let local = local(ctx)?;
        let attempt = take_confirmation(local, challenge, session, turn)?;
        self.env.check_open()?;
        let cancel = ctx.cancel.clone();
        let env = Arc::clone(&self.env);
        tokio::spawn(async move { env.commit_dispatch_repair(attempt, cancel).await })
            .await
            .map_err(|_| {
                ServiceError::unavailable("repair outcome unknown; check its attempt ID")
            })?
    }

    pub(crate) async fn dispatch_repair_outcome(
        &self,
        ctx: &RequestCtx,
        session: SessionId,
        turn: TurnId,
        attempt: RequestId,
    ) -> ServiceResult<DispatchRepairOutcome> {
        let uid = local(ctx)?.uid;
        let pending = self
            .env
            .repair_attempts
            .pending(attempt, session, turn, uid);
        let (receipt, exists) = timeout(
            READ_LIMIT,
            self.env.store().read(move |conn| {
                let receipt = dispatch_repair::exact_receipt(conn, session, turn, attempt, uid)?;
                Ok((
                    receipt,
                    fleet_store::sessions::get(conn, session)?.is_some(),
                ))
            }),
        )
        .await
        .map_err(|_| ServiceError::unavailable("repair outcome lookup timed out"))??;
        if let Some(receipt) = receipt {
            return Ok(DispatchRepairOutcome::Committed(receipt_result(
                session, receipt,
            )));
        }
        if pending {
            return Ok(DispatchRepairOutcome::Pending);
        }
        if !exists {
            return Err(ServiceError::unavailable(
                "repair outcome unavailable: source no longer exists",
            ));
        }
        Ok(DispatchRepairOutcome::NotCommitted)
    }

    pub(crate) async fn fresh_fork(
        &self,
        ctx: &RequestCtx,
        id: SessionId,
    ) -> ServiceResult<Session> {
        local(ctx)?;
        self.env.fork_fresh_history(ctx, id).await
    }
}

impl Env {
    async fn commit_dispatch_repair(
        self: &Arc<Self>,
        attempt: Arc<Attempt>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> ServiceResult<DispatchRepairResult> {
        let revision = attempt.revision;
        let _claim = self.claim(revision.session).map_err(|_| ineligible())?;
        let hold = timeout(WRITER_LIMIT, self.source_uses.repair(revision.session))
            .await
            .map_err(|_| ineligible())??;
        timeout(
            WRITER_LIMIT,
            self.store().write(WriteCmd::Batch(Vec::new())),
        )
        .await
        .map_err(|_| ineligible())??;
        if self
            .source_uses
            .repair_turn_pending(revision.session, revision.turn)
        {
            return Err(ineligible());
        }
        let may_park = !self.source_uses.history_uncertain(revision.session)
            && self
                .source_uses
                .dispatch_blocks(revision.session)
                .iter()
                .all(|(turn, _)| *turn == revision.turn);
        let deadline = (Instant::now() + WRITER_LIMIT).min(attempt.expires);
        let fence = Arc::new(CommitFence::new(deadline));
        #[cfg(test)]
        if let Some(pause) = self.repair_claim_pause.lock().take() {
            fence.set_pause(pause);
        }
        if !hold.arm_repair_commit(&fence) {
            return Err(ineligible());
        }
        let committed = bounded_write(
            self.store().write_dispatch_repair(
                revision,
                attempt.id,
                attempt.uid,
                may_park,
                Arc::clone(&fence),
                ForkAuthority::new(Arc::clone(&attempt.serial), move || !cancel.is_cancelled()),
            ),
            fence,
            deadline,
        )
        .await
        .map_err(|error| match error {
            StoreError::GuardRefused => ineligible(),
            StoreError::Refused(_) => {
                ServiceError::unavailable("repair decision not confirmed; check its attempt ID")
            }
            other => other.into(),
        })?;
        self.source_uses
            .clear_dispatch_block(revision.session, revision.turn);
        let dispatch_repair::Commit {
            source,
            receipt,
            source_changed,
        } = *committed;
        let mut receipt = receipt_result(source.id, receipt);
        if source_changed {
            self.bus()
                .publish(EventBody::SessionUpserted(source.clone()));
        }
        receipt.fenced = !self
            .reconcile_repair_history(&source, &hold, Some(revision))
            .await;
        Ok(receipt)
    }
}

fn take_confirmation(
    local: &LocalRepair,
    challenge: RequestId,
    session: &str,
    turn: &str,
) -> ServiceResult<Arc<Attempt>> {
    let _serial = local.serial.lock();
    let attempt = local.preview.lock().take().ok_or_else(ineligible)?;
    let revision = attempt.revision;
    if attempt.challenge != challenge
        || Instant::now() >= attempt.expires
        || revision.session.to_string() != session
        || revision.turn.to_string() != turn
    {
        return Err(ineligible());
    }
    attempt.submitted.store(true, Ordering::Release);
    Ok(attempt)
}

pub(super) fn receipt_result(
    session: SessionId,
    receipt: dispatch_repair::Receipt,
) -> DispatchRepairResult {
    DispatchRepairResult {
        session,
        turn: receipt.turn,
        at: receipt.at,
        state: receipt.state,
        parked: receipt.parked,
        fenced: receipt.fenced,
    }
}

impl Env {
    #[cfg(test)]
    pub(super) async fn repair_receipt(
        &self,
        session: SessionId,
    ) -> ServiceResult<Option<DispatchRepairResult>> {
        Ok(timeout(
            READ_LIMIT,
            self.store()
                .read(move |conn| dispatch_repair::receipt(conn, session)),
        )
        .await
        .map_err(|_| ServiceError::unavailable("reading the repair receipt timed out"))??
        .map(|receipt| receipt_result(session, receipt)))
    }

    pub(super) async fn reconcile_repair_history(
        &self,
        source: &Session,
        hold: &SourceHold,
        selected: Option<Revision>,
    ) -> bool {
        if source.state.is_live() || source.native.id.is_none() {
            return false;
        }
        let Ok(driver) = self.driver_for(source.harness.kind) else {
            return false;
        };
        let session = source.id;
        if self.source_uses.history_uncertain(session) {
            return false;
        }
        let Ok(Ok(mut revisions)) = timeout(
            READ_LIMIT,
            self.store().read(move |conn| {
                if fleet_store::forks::pending_dispatch(conn, session)?.is_some() {
                    return Ok(Vec::new());
                }
                dispatch_repair::fences(conn, session)
            }),
        )
        .await
        else {
            return false;
        };
        let remaining = revisions.len();
        if let Some(selected) = selected {
            revisions.retain(|revision| *revision == selected);
        }
        if revisions.is_empty() {
            return false;
        }
        let expected = u64::try_from(remaining).unwrap_or(u64::MAX);
        let agreement = matching_history(
            self.store(),
            session,
            driver.read_quiet_history(source, MAX_HISTORY_ITEMS),
            READ_LIMIT,
        )
        .await;
        if !agreement {
            return false;
        }
        let deadline = Instant::now() + WRITER_LIMIT;
        let fence = Arc::new(CommitFence::new(deadline));
        if !hold.arm_repair_commit(&fence) {
            return false;
        }
        let result = bounded_write(
            self.store().write_fork(
                WriteCmd::Batch(
                    revisions
                        .into_iter()
                        .map(WriteCmd::ClearDispatchRepairFence)
                        .collect(),
                ),
                Arc::clone(&fence),
                None,
            ),
            fence,
            deadline,
        )
        .await;
        match result {
            Ok(result) => result.rows == expected,
            Err(error) => {
                tracing::debug!(%session, %error, "dispatch repair history remains fenced");
                false
            }
        }
    }
}

async fn matching_history(
    store: &Store,
    session: SessionId,
    native: impl Future<Output = Option<Vec<ItemBody>>>,
    limit: Duration,
) -> bool {
    timeout(limit, async {
        let Some(native) = native
            .await
            .filter(|history| history.len() <= MAX_HISTORY_ITEMS as usize)
        else {
            return false;
        };
        store
            .read(move |conn| {
                let mut page = fleet_store::Page {
                    after: None,
                    limit: 128,
                };
                let mut expected = native.into_iter();
                let mut examined = 0u32;
                loop {
                    let items = items::page(conn, session, &page)?;
                    for row in items.rows {
                        examined += 1;
                        if examined > MAX_HISTORY_ITEMS {
                            return Ok(false);
                        }
                        if let body @ (ItemBody::Message { .. }
                        | ItemBody::Reasoning { .. }
                        | ItemBody::ToolCall(_)
                        | ItemBody::Plan { .. }) = row.item.body
                            && expected.next() != Some(body)
                        {
                            return Ok(false);
                        }
                    }
                    if items.next.is_none() {
                        return Ok(expected.next().is_none());
                    }
                    page.after = items.next;
                }
            })
            .await
            .unwrap_or(false)
    })
    .await
    .unwrap_or(false)
}

async fn bounded_write<T>(
    write: impl Future<Output = fleet_store::Result<T>>,
    fence: Arc<CommitFence>,
    deadline: Instant,
) -> fleet_store::Result<T> {
    tokio::pin!(write);
    match timeout_at(deadline, &mut write).await {
        Ok(result) => result,
        Err(_) if !fence.abort() && !fence.aborted() => write.await,
        Err(_) => Err(StoreError::Refused(
            "dispatch repair writer decision timed out".into(),
        )),
    }
}
