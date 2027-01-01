//! Controlling delegates and messaging peers: `fleet_delegate_message`,
//! `fleet_delegate_stop`, `fleet_send_message`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::event::{Provenance, TurnInput};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationStatus, DelegationWait, PermissionMode, Session,
    SessionState,
};
use fleet_core::session_credential::cut_end;
use fleet_core::{Change, SessionId};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::request::StopScope;
use fleet_store::WriteCmd;
use fleet_store::broker_delivery::{
    GenerationId, GenerationState, Write, generation, held_followups,
};
use parking_lot::MutexGuard;
use serde_json::{Value, json};
use uuid::Uuid;

use super::Inner;
use super::args::{
    IfBusy, MessageArgs, MessageOp, ScopeArg, SendArgs, StopArgs, parse_id, prompt_text, setting,
};
use super::error::ToolError;
use super::notice::mail_input;
use super::settle::Outcome;
use super::spawn::launch_ctx;
use super::state::{Caps, Job, Mail, ResumeJob, Run, State, StopIntent};
use crate::error::{ServiceError, ServiceResult, UnsentCause};
use crate::sessions::Activity;

#[cfg(test)]
pub(super) static FAIL_DISCARD_HELD: std::sync::LazyLock<crate::test_gate::FailOnce> =
    std::sync::LazyLock::new(crate::test_gate::FailOnce::default);

async fn fail_held(store: fleet_store::Store, followups: Vec<Uuid>) {
    let fail = |id| WriteCmd::BrokerDelivery(Box::new(Write::FailHeldFollowup(id)));
    let batch = WriteCmd::Batch(followups.into_iter().map(fail).collect());
    if let Err(error) = store.write(batch).await {
        tracing::warn!(%error, "Could not record the unsent follow-up.");
    }
}

/// The refusal of a message to a stopped delegate.
const STOPPED_DELEGATE: &str =
    "that delegate was stopped and cannot take messages; start a new one with fleet_delegate";
const ENDING_RUN: &str = "Not sent: this run is ending. Send it again when its result is there.";

/// The model and effort a delegate will run after a message changed them.
struct Applied {
    previous: Option<crate::sessions::ModelEffort>,
    model: Option<CompactString>,
    effort: Option<CompactString>,
}

/// The word of a stop when the run is still open.
const RUN_OPEN: &str = "\
Only about `delegate`: its session has ended, but Fleet could not end its run yet, which can keep its slot. \
Do not stop it again or wait for it. Its program can still run: look at its files before you start a new \
delegate. If it still runs in `fleet_delegates` after 20 minutes, ask the person to `fleet session stop` it.";

/// The end of each text about a stop in a start, so that all of them name the same test: `status` is
/// about the run, `session_state` about the session. A delegate without a session never got its task.
pub(super) const CAN_RUN: &str = "\
Until fleet_delegates shows status and session_state (if any) of each delegate named here and below it (`under`) \
as stopped, a program can still run: use a new worktree, check the files of the old one, or ask a person.";

/// How a follow-up reached the delegate.
enum Delivery {
    /// Merged into the task (or follow-up) that is already waiting for a
    /// slot.
    MergedIntoQueued { position: Option<usize> },
    /// Waits for the current run to end, then becomes the next generation.
    BehindRun,
    /// A turn will start (now, or when a slot frees).
    Start { position: Option<usize> },
    /// Injected into the running turn.
    Steer,
}

impl State {
    pub(super) fn check_followup(&self, child: SessionId) -> ServiceResult<()> {
        if self.runs.get(&child).is_some_and(|run| !run.admits(None)) {
            return Err(ServiceError::conflict(super::error::DELEGATE_RETRY_WAIT).not_sent());
        }
        Ok(())
    }
}

/// A call of `fleet_delegate_stop` that holds its note. A caller can leave while the stop runs.
struct StopCall<'a>(&'a Arc<Inner>, SessionId, Arc<()>);

impl<'a> StopCall<'a> {
    fn new(inner: &'a Arc<Inner>, child: SessionId, silent: bool) -> Self {
        let mut st = inner.state.lock();
        let calls = (st.intents.get(&child)).and_then(|note| note.calls.clone());
        let calls = calls.unwrap_or_default();
        st.note_intent(child, "stopped_by_parent", silent);
        if let Some(note) = st.intents.get_mut(&child) {
            note.calls = Some(Arc::clone(&calls));
        }
        Self(inner, child, calls)
    }
}

impl Drop for StopCall<'_> {
    fn drop(&mut self) {
        self.2 = Arc::default(); // Before the question: this call holds the note no more.
        self.0.stop_over(self.1);
    }
}

impl Inner {
    // ---- fleet_delegate_message ------------------------------------------------

    pub(super) async fn tool_message(
        self: &Arc<Self>,
        caller: SessionId,
        args: MessageArgs,
    ) -> Result<Value, ToolError> {
        self.message(caller, args, None).await
    }

    async fn followup_snapshot(
        &self,
        child: SessionId,
    ) -> Result<(MutexGuard<'_, State>, Option<Delegation>), ToolError> {
        let mut snapshot = None;
        for _ in 0..4 {
            let epoch = {
                let st = self.state.lock();
                let run = st.runs.get(&child);
                if run.is_some_and(Run::expiry_active) {
                    return Err(ToolError::conflict("Retry this delegate later.").retryable());
                }
                if self.delivery.get().is_none() || run.is_some() {
                    return Ok((st, None));
                }
                if let Some((epoch, record)) = snapshot.take()
                    && epoch == st.settlement_epoch
                {
                    return Ok((st, Some(record)));
                }
                st.settlement_epoch
            };
            let record = tokio::time::timeout(Duration::from_secs(5), async {
                self.persist.flush().await;
                self.deps
                    .store
                    .read(move |conn| {
                        let Some(record) = fleet_store::delegations::get(conn, child)? else {
                            return Ok(None);
                        };
                        match generation(conn, GenerationId::from(&record))? {
                            Some(row) if row.state == GenerationState::Settled => {
                                Ok(Some(row.record))
                            }
                            Some(row) if row.state == GenerationState::Active => Ok(None),
                            _ => Ok(Some(record)),
                        }
                    })
                    .await
            })
            .await
            .map_err(|_| {
                ToolError::unavailable("reading the settled delegation reached its deadline")
            })??
            .ok_or_else(|| ToolError::conflict("the delegation has no confirmed settlement"))?;
            snapshot = Some((epoch, record));
        }
        Err(ToolError::unavailable("the delegation changed during follow-up admission").retryable())
    }

    pub(super) async fn message(
        self: &Arc<Self>,
        caller: SessionId,
        args: MessageArgs,
        mut restart: Option<super::state::RestartContinuation>,
    ) -> Result<Value, ToolError> {
        let me = if restart.is_some() {
            self.sessions.get(caller).await.map_err(ToolError::from)?
        } else {
            self.caller(caller).await?
        };
        // The harness processes the call came from, captured now: every later
        // reach check (after the awaits below, and at delivery) uses these,
        // so stopping the calling session cannot raise what it may do.
        let processes = self.sessions.harness_identities(caller);
        let limits = self.limits();
        let caps = Caps::of(&limits);
        let text = prompt_text(&args.message, "message", caps.prompt)?;
        let child: SessionId = parse_id(&args.delegate, "delegate")?;
        let rec = self.descendant(&me, child).await?;
        let op = args.operation.unwrap_or_default();
        let if_busy = args.if_busy.unwrap_or_default();

        // A delegate that is waiting in the queue has no session yet.
        let row = self
            .sessions
            .get_optional(child)
            .await
            .map_err(|_| ToolError::read_unavailable("the delegate's session state"))?;
        #[cfg(test)]
        self.gates.message.pause(child).await;
        if restart.is_none() {
            self.check_message_reach(caller, &processes, child).await?;
            // A new run would make recovery refuse the continuation.
            let has_run = self.state.lock().runs.contains_key(&child);
            if let Some(refusal) = self.sessions.restart_refusal(child).filter(|_| !has_run) {
                return Err(ToolError::from(refusal).retryable());
            }
        }
        if let Some(row) = &row {
            crate::sessions::check_wait_expiry(&self.deps.store, child).await?;
            match &row.state {
                SessionState::Stopped => {
                    return Err(ToolError::conflict(STOPPED_DELEGATE));
                }
                SessionState::Failed { reason } => {
                    return Err(ToolError::conflict(format!(
                        "that delegate's session failed ({reason}); start a new one with fleet_delegate"
                    )));
                }
                _ => {}
            }
        }
        // A new model or effort is checked and stored before the message is
        // accepted, so the turn that message starts (now, or when a slot
        // frees) runs with it.
        let settings = match (
            setting(args.model.as_deref()),
            setting(args.reasoning_effort.as_deref()),
        ) {
            (None, None) => None,
            (model, effort) => {
                // The reach check runs again right before the settings (or the
                // queued plan) are written, after model discovery's awaits:
                // a refusal changes nothing.
                let guard = restart.is_none().then(|| {
                    let inner = Arc::clone(self);
                    let processes = processes.clone();
                    let guard: crate::reach::SendGuard = Arc::new(move || {
                        let inner = Arc::clone(&inner);
                        let processes = processes.clone();
                        Box::pin(async move {
                            inner.check_message_reach(caller, &processes, child).await?;
                            inner.state.lock().check_followup(child)
                        })
                    });
                    guard
                });
                Some(
                    self.retune(&rec, row.as_ref(), model, effort, guard)
                        .await?,
                )
            }
        };
        // Again after the awaits above (`retune` can wait on model discovery):
        // a caller narrowed meanwhile queues, launches and steers nothing. A
        // model or effort change racing that narrowing may already be stored;
        // it grants no autonomy.
        let mut authority = if restart.is_none() {
            let floor = self
                .check_message_reach(caller, &processes, child)
                .await
                .map_err(ToolError::from)?;
            Some(crate::reach::QueuedAuthority {
                floor,
                processes: processes.clone(),
                senders: vec![(caller, text[..cut_end(&text, 80)].to_owned())],
                followups: Vec::new(),
            })
        } else {
            None
        };
        let can_steer = row.as_ref().is_some_and(|r| {
            self.drivers
                .get(r.harness.kind)
                .is_some_and(|d| d.capabilities(r.harness.agent.as_deref()).steer_mid_turn)
        });
        self.ensure_tree(rec.root).await?;
        let followup_id = if let Some(authority) = &mut authority
            && self.delivery.get().is_some()
        {
            let id = uuid::Uuid::now_v7();
            self.deps
                .store
                .write(WriteCmd::BrokerDelivery(Box::new(Write::HoldFollowup {
                    id,
                    sender: caller,
                    target: child,
                })))
                .await?;
            authority.followups.push(id);
            Some(id)
        } else {
            None
        };

        let queued: Result<_, ToolError> = async {
            let (mut st, current) = self.followup_snapshot(child).await?;
            st.check_followup(child)?;
            if restart.is_none() {
                self.check_caller_live(caller)?;
            }
            let rec = current.as_ref().unwrap_or(&rec);
            if restart.is_some() && st.runs.contains_key(&child) {
                return Err(ToolError::conflict(
                    "delegate already has a run; interruption was already resumed",
                ));
            }
            // Read again under the lock: the awaits above may have spanned a
            // limits change (`Inner::limits`).
            let limits = self.limits();
            let caps = Caps::of(&limits);
            let cap = limits.tree_concurrency_cap();
            let busy = st
                .trees
                .get(&rec.root)
                .is_some_and(|t| t.running >= cap || !t.queue.is_empty());
            // A turn that the agent started itself counts as a turn of the run.
            let row = self.sessions.live_row(child);
            let own_turn = row.is_some_and(|row| row.state.is_busy());
            let snapshot = st.runs.get(&child).map(|r| {
                let ending = r.settling || r.pending_end.is_some();
                // A start with its slot works, too, before its worker says so.
                let works = own_turn
                    || r.reservation.is_some()
                    || r.queued_followup.is_some() && if_busy == IfBusy::Reject;
                (
                    r.rec.generation,
                    r.rec.status,
                    match r.rec.phase {
                        DelegationPhase::Idle if works && !ending => DelegationPhase::Running,
                        phase => phase,
                    },
                    // A message does not go before one that is held.
                    r.settling || r.pending_end.is_none() && r.queued_followup.is_some(),
                    r.reservation.is_some(),
                )
            });
            let mut pin = None;
            let mut launched = Vec::new();
            let (delivery, generation, status, phase) = if let Some((
                generation,
                status,
                phase,
                waits_behind,
                holds_slot,
            )) = snapshot
            {
                let delivery = match phase {
                    // Admitted by its tree and waiting for a live session:
                    // its turn is about to start, so the message waits
                    // behind it like behind any run.
                    DelegationPhase::Queued if holds_slot => {
                        if if_busy == IfBusy::Reject {
                            return Err(ToolError::conflict(
                                "that delegate is waiting for a live session to start its turn; retry later, or omit if_busy to queue the message behind that turn",
                            ));
                        }
                        st.hold_followup(child, caller, &text, caps, authority.clone())?;
                        Delivery::BehindRun
                    }
                    DelegationPhase::Queued => {
                        if !st.join_queued(
                            rec.root,
                            child,
                            caller,
                            &text,
                            caps,
                            authority.clone(),
                        )? {
                            // Admitted between the check and now.
                            return Err(ToolError::conflict(
                                "that delegate just started; send the message again",
                            )
                            .retryable());
                        }
                        Delivery::MergedIntoQueued {
                            position: st.queue_position(rec.root, child),
                        }
                    }
                    DelegationPhase::Starting | DelegationPhase::Running => {
                        if op == MessageOp::Steer && can_steer {
                            Delivery::Steer
                        } else if if_busy == IfBusy::Reject {
                            return Err(ToolError::conflict(
                                "that delegate is working; retry later, or omit if_busy to queue the message behind its current run",
                            ));
                        } else {
                            st.hold_followup(child, caller, &text, caps, authority.clone())?;
                            Delivery::BehindRun
                        }
                    }
                    DelegationPhase::Idle if waits_behind => {
                        st.hold_followup(child, caller, &text, caps, authority.clone())?;
                        Delivery::BehindRun
                    }
                    DelegationPhase::Idle if st.runs[&child].pending_end.is_some() => {
                        return Err(ToolError::conflict(ENDING_RUN).retryable());
                    }
                    // Waiting for its own delegates: continue the run.
                    DelegationPhase::Idle => {
                        // A follow-up or notice turn is already in line: join
                        // it (the delegate has one job at most, and a second
                        // message must not be lost behind the first).
                        if st.join_queued(
                            rec.root,
                            child,
                            caller,
                            &text,
                            caps,
                            authority.clone(),
                        )? {
                            Delivery::MergedIntoQueued {
                                position: st.queue_position(rec.root, child),
                            }
                        } else {
                            if busy && if_busy == IfBusy::Reject {
                                return Err(capacity_error(cap));
                            }
                            check_queue_room(&st, rec.root, caps)?;
                            if busy && !st.bytes_fit(text.len(), caps.budget) {
                                return Err(State::budget_error());
                            }
                            st.push_job(
                                rec.root,
                                Job::Resume(Box::new(ResumeJob {
                                    retry: None,
                                    restart: restart.take(),
                                    child,
                                    from: caller,
                                    text: text.clone(),
                                    authority: authority.clone(),
                                })),
                                false,
                            );
                            launched = self.pump(&mut st, rec.root, cap);
                            self.publish_waits(&mut st);
                            Delivery::Start {
                                position: st.queue_position(rec.root, child),
                            }
                        }
                    }
                };
                (delivery, generation, status, phase)
            } else {
                // Its session ended after the row above was read (a person
                // stopped it): the end was recorded under this lock, so it
                // is refused here, or it comes after the run below exists
                // and settles it.
                if st.ended_recently(child) {
                    return Err(ToolError::conflict(STOPPED_DELEGATE));
                }
                let held_by_turn = st.uncharged_turns.contains_key(&child);
                if held_by_turn && if_busy == IfBusy::Reject {
                    return Err(ToolError::conflict(
                        "receiver_busy: wait for the person's exact turn to end",
                    )
                    .retryable());
                }
                // Settled: the message starts the next generation.
                if busy && if_busy == IfBusy::Reject {
                    return Err(capacity_error(cap));
                }
                check_queue_room(&st, rec.root, caps)?;
                if (busy || held_by_turn) && !st.bytes_fit(text.len(), caps.budget) {
                    return Err(State::budget_error());
                }
                let mut next = rec.clone();
                next.generation += 1;
                next.status = DelegationStatus::Queued;
                next.phase = DelegationPhase::Queued;
                next.reason = None;
                next.waiting_on = None;
                next.updated_at = fleet_core::Timestamp::now();
                let (generation, status, phase) = (next.generation, next.status, next.phase);
                st.insert_run(Run::new(next));
                st.bind_notice_generation(child, generation);
                pin = Some(rec.parent);
                st.push_job(
                    rec.root,
                    Job::Resume(Box::new(ResumeJob {
                        retry: None,
                        restart: restart.take(),
                        child,
                        from: caller,
                        text: text.clone(),
                        authority: authority.clone(),
                    })),
                    false,
                );
                launched = self.pump(&mut st, rec.root, cap);
                // Recorded once, waiting on its tree or not.
                st.waits_changed.retain(|id| *id != child);
                if let Some(run) = st.runs.get(&child) {
                    self.persist.upsert(run.rec.clone());
                }
                self.publish_waits(&mut st);
                (
                    Delivery::Start {
                        position: st.queue_position(rec.root, child),
                    },
                    generation,
                    status,
                    phase,
                )
            };
            Ok((delivery, generation, status, phase, launched, pin))
        }.await;
        let (delivery, generation, status, phase, launched, pin) = match queued {
            Ok(queued) => queued,
            Err(error) => {
                let cleanup = self.discard_held_followup(child, followup_id).await;
                if error.code == "delegate_retry_wait"
                    && let Some(applied) = settings
                    && let Some(previous_settings) = applied.previous
                    && let Err(restore_err) = self
                        .sessions
                        .restore_followup_settings(
                            child,
                            previous_settings,
                            (applied.model, applied.effort),
                        )
                        .await
                {
                    tracing::warn!(%child, %restore_err, "could not restore follow-up settings");
                }
                if error.code == "delegate_retry_wait" && cleanup.is_err() {
                    tracing::warn!(%child, "could not discard held follow-up");
                    return Err(error);
                }
                cleanup?;
                return Err(error);
            }
        };
        if let Some(parent) = pin {
            self.repin(parent);
        }
        self.launch(launched);

        let mut out = json!({
            "ok": true,
            "delegate": child,
            "generation": generation,
        });
        if let Some(id) = followup_id.filter(|_| !matches!(delivery, Delivery::Steer)) {
            out["followup_id"] = json!(id);
        }
        if let Some(applied) = settings {
            if let Some(model) = applied.model {
                out["model"] = json!(model);
            }
            if let Some(effort) = applied.effort {
                out["reasoning_effort"] = json!(effort);
            }
        }
        match delivery {
            Delivery::Steer => {
                self.discard_held_followup(child, followup_id).await?;
                // The actor checks reach once more right before the harness
                // takes the steer (see `check_message_reach`).
                let guard = (restart.is_none()).then(|| {
                    let inner = Arc::clone(self);
                    let processes = processes.clone();
                    let guard: crate::reach::SendGuard = Arc::new(move || {
                        let inner = Arc::clone(&inner);
                        let processes = processes.clone();
                        Box::pin(async move {
                            inner
                                .check_message_reach(caller, &processes, child)
                                .await
                                .map(|_| ())
                        })
                    });
                    guard
                });
                self.sessions
                    .steer_guarded(
                        child,
                        TurnInput::text(text)
                            .from_origin(fleet_core::handoff::InputOrigin::Requester)
                            .with_source(fleet_core::source::SentSource::of(
                                fleet_core::source::MessageSource::Parent { from: Some(caller) },
                            )),
                        Provenance::Agent { from: caller },
                        guard,
                    )
                    .await
                    .map_err(ToolError::from)?;
                out["delivery"] = json!("steered");
                out["status"] = json!(status.as_str());
                out["phase"] = json!(phase.as_str());
            }
            Delivery::MergedIntoQueued { position } => {
                out["delivery"] = json!("merged_into_queued_task");
                out["status"] = json!("queued");
                out["phase"] = json!("queued");
                out["waiting_on"] = json!(DelegationWait::TreeConcurrency.limit());
                if let Some(p) = position {
                    out["queue_position"] = json!(p);
                }
            }
            Delivery::BehindRun => {
                out["delivery"] = json!("queued_behind_current_run");
                out["note"] = json!(
                    "it starts after the turn that runs now, in this run if it is still open, else in the next run (generation); you will get a completion notice for each run"
                );
                out["status"] = json!(status.as_str());
                out["phase"] = json!(phase.as_str());
            }
            Delivery::Start { position } => {
                // As for a new delegate: the run is in the store before the answer.
                let _ = tokio::time::timeout(Duration::from_secs(5), self.persist.flush()).await;
                out["status"] = json!(if position.is_some() {
                    "queued"
                } else {
                    "running"
                });
                out["phase"] = json!(if position.is_some() {
                    "queued"
                } else {
                    "starting"
                });
                match position {
                    Some(p) => {
                        out["delivery"] = json!("queued_for_slot");
                        out["waiting_on"] = json!(DelegationWait::TreeConcurrency.limit());
                        out["queue_position"] = json!(p);
                    }
                    None => out["delivery"] = json!("starting"),
                }
            }
        }
        Ok(out)
    }

    /// A stop of `child` takes the messages that wait behind its run and in
    /// the queue of its tree, so that nothing starts a run with them later,
    /// and tells the senders. Whether one waited in the queue.
    pub(super) fn drop_waiting_messages(
        self: &Arc<Self>,
        st: &mut State,
        child: SessionId,
    ) -> bool {
        if let Some((_, _, Some(authority))) = st.take_followup(child) {
            self.report_unsent(st, child, &authority.followups);
            self.tell_lost(st, child, &authority.senders);
        }
        let queued = st.take_queued_message(child);
        if let Some(job) = &queued {
            self.report_unsent(st, child, job.followups());
            self.tell_lost(st, child, job.senders());
        }
        queued.is_some()
    }

    /// The agent of each sender reads that `child` did not get its text. No harness has the text.
    /// An agent whose stop runs has it in the answer of that call.
    pub(super) fn tell_lost(
        self: &Arc<Self>,
        st: &State,
        child: SessionId,
        senders: &[(SessionId, String)],
    ) {
        let stops = (st.stop_answers.get(&child)).filter(|(answer, _)| answer.strong_count() > 0);
        for (sender, words) in senders {
            if stops.is_none_or(|(_, callers)| !callers.contains(sender)) {
                let (inner, sender) = (Arc::clone(self), *sender);
                let (open, close) = [(" (", ")"), ("", "")][usize::from(words.is_empty())];
                let line = format!("Follow-up to {child}{open}{words}{close} was not sent.");
                tokio::spawn(async move { inner.told(sender, line, true) });
            }
        }
    }

    /// Tells the senders of `followups` that `child` does not get them, and
    /// names them in the answer of a `fleet_delegate_stop` that runs.
    pub(super) fn report_unsent(&self, st: &State, child: SessionId, followups: &[Uuid]) {
        if followups.is_empty() {
            return;
        }
        if let Some(answer) = (st.stop_answers.get(&child)).and_then(|a| a.0.upgrade()) {
            answer.lock().extend(followups);
        }
        tokio::spawn(fail_held(self.deps.store.clone(), followups.to_vec()));
    }

    /// Tells the senders of `followups` that a failed start did not take them,
    /// and names the still-held ones in any running `fleet_delegate_stop` answer.
    pub(super) fn fail_unsent(self: &Arc<Self>, child: SessionId, followups: &[Uuid]) {
        if let Some(&until) = followups.iter().max()
            && !self.closing()
        {
            tokio::spawn(Arc::clone(self).report_held(child, until, Some(followups.to_vec())));
        }
    }

    /// The same for the messages that came until now and are on their way to
    /// the harness: neither the run nor the queue has them.
    pub(super) fn tell_held(self: &Arc<Self>, child: SessionId) {
        tokio::spawn(Arc::clone(self).report_held(child, Uuid::now_v7(), None));
    }

    async fn report_held(self: Arc<Self>, child: SessionId, until: Uuid, only: Option<Vec<Uuid>>) {
        // At a shutdown the next start tells the senders.
        if self.closing() {
            return;
        }
        let store = self.deps.store.clone();
        let held = store.read(move |conn| held_followups(conn, child, until));
        let mut held = held.await.unwrap_or_else(|error| {
            tracing::warn!(%child, %error, "Could not read the unsent follow-ups.");
            Vec::new()
        });
        if let Some(only) = &only {
            held.retain(|id| only.contains(id));
        }
        if held.is_empty() {
            return;
        }
        // Before the write: a stop that reads the store after it finds none.
        let answer = (self.state.lock().stop_answers.get(&child)).and_then(|a| a.0.upgrade());
        if let Some(answer) = answer {
            answer.lock().extend(&held);
        }
        fail_held(store, held).await;
    }

    async fn discard_held_followup(
        &self,
        child: SessionId,
        id: Option<uuid::Uuid>,
    ) -> Result<(), ToolError> {
        #[cfg(not(test))]
        let _ = child;
        #[cfg(test)]
        if FAIL_DISCARD_HELD.take(child) {
            return Err(ToolError::conflict("held follow-up cleanup failed"));
        }
        if let Some(id) = id {
            self.deps
                .store
                .write(WriteCmd::BrokerDelivery(Box::new(
                    Write::DiscardHeldFollowup(id),
                )))
                .await?;
        }
        Ok(())
    }

    /// Applies the `model` / `reasoning_effort` of a `fleet_delegate_message`
    /// to the delegate (`None` = unchanged) and returns what it will run.
    ///
    /// A delegate with a session goes through `update_session_settings`: the
    /// row changes now and the harness is told right before its next turn. One
    /// still waiting for its first slot has no session, so its queued launch
    /// plan is changed instead.
    /// Whether `caller` may message its delegate `child`: the delegate may
    /// run with no more autonomy than the caller has (`Reach::session_authority`,
    /// ARCHITECTURE section 9). A delegate without a session yet is judged by
    /// its planned mode; one with neither cannot be verified and is refused.
    /// `Unauthorized`, which the tools report as `policy_blocked`.
    async fn check_message_reach(
        &self,
        caller: SessionId,
        processes: &crate::reach::HarnessProcesses,
        child: SessionId,
    ) -> ServiceResult<PermissionMode> {
        let row = self.sessions.get_optional(child).await.map_err(|_| {
            ServiceError::unavailable("could not read the delegate's permission mode")
        })?;
        let target_mode = row.as_ref().map(|row| row.permission_mode).or_else(|| {
            self.state
                .lock()
                .runs
                .get(&child)
                .and_then(|run| run.planned_mode)
        });
        let Some(target_mode) = target_mode else {
            return Err(ServiceError::new(
                ErrorCode::Unauthorized,
                format!(
                    "cannot verify the permission mode of delegate {child} (it has no session and no launch plan), so you cannot message it; \
                     check it with fleet_delegates, start a new delegate with fleet_delegate, or ask the person"
                ),
            ));
        };
        let theirs = self.sessions.autonomy(child, target_mode).ceiling;
        let mine = self
            .reach
            .session_authority_from(caller, processes)
            .await
            .floor
            .unwrap_or(PermissionMode::Plan);
        if theirs.within(mine) {
            Ok(mine)
        } else {
            Err(ServiceError::new(
                ErrorCode::Unauthorized,
                format!(
                    "delegate {child} runs with more autonomy ({theirs:?}) than you ({mine:?}), so you cannot message it; \
                     ask the person to reduce its permission mode, or to raise yours"
                ),
            ))
        }
    }

    /// The guard of a peer message from `caller` to `to`: the recipient may
    /// run with no more autonomy than the caller's processes (captured when
    /// the call arrived) allow, checked again at delivery.
    fn peer_guard(
        self: &Arc<Self>,
        caller: SessionId,
        processes: crate::reach::HarnessProcesses,
        to: SessionId,
    ) -> crate::reach::SendGuard {
        let inner = Arc::clone(self);
        Arc::new(move || {
            let inner = Arc::clone(&inner);
            let processes = processes.clone();
            Box::pin(async move {
                let row = inner.sessions.get(to).await?;
                // A peer message never resumes a parked delegate.
                if row.parent.is_some() && row.state == SessionState::Parked {
                    return Err(ServiceError::conflict("the session is parked").not_sent());
                }
                let theirs = inner.sessions.autonomy(to, row.permission_mode).ceiling;
                let mine = inner
                    .reach
                    .session_authority_from(caller, &processes)
                    .await
                    .floor
                    .unwrap_or(PermissionMode::Plan);
                inner.check_caller_live(caller)?;
                if theirs.within(mine) {
                    inner.state.lock().check_followup(to)
                } else {
                    Err(ServiceError::new(
                        ErrorCode::Unauthorized,
                        format!(
                            "session {to} runs with more autonomy ({theirs:?}) than you ({mine:?}), so your message was not delivered; \
                             report results to your parent by finishing your task (it is notified), not with a message"
                        ),
                    )
                    .not_sent())
                }
            })
        })
    }

    /// Re-evaluated by the send path, last in the target's actor.
    pub(super) fn queued_guard(
        self: &Arc<Self>,
        from: SessionId,
        to: SessionId,
        authority: crate::reach::QueuedAuthority,
    ) -> crate::reach::SendGuard {
        let inner = Arc::clone(self);
        Arc::new(move || {
            let inner = Arc::clone(&inner);
            let authority = authority.clone();
            Box::pin(async move {
                let checked = inner.reach.queued_sender_floor(from, &authority).await;
                let row = inner.sessions.get(to).await?;
                let ceiling = inner.sessions.autonomy(to, row.permission_mode).ceiling;
                if ceiling.within(checked.unwrap_or(PermissionMode::Plan)) {
                    return Ok(());
                }
                tracing::warn!(target: "fleet::audit", sender = %from, target_session = %to, ?checked, ?ceiling, "refused queued message outside sender reach");
                let why = checked.map_or_else(
                    || "was refused: Fleet could not check the sender or its process".to_owned(),
                    |floor| format!("exceeds sender authority ({floor:?} < {ceiling:?})"),
                );
                Err(ServiceError::new(
                    ErrorCode::Unauthorized,
                    format!("queued message to {to} {why}"),
                ))
            })
        })
    }

    async fn retune(
        &self,
        rec: &Delegation,
        row: Option<&Session>,
        model: Option<CompactString>,
        effort: Option<CompactString>,
        guard: Option<crate::reach::SendGuard>,
    ) -> Result<Applied, ToolError> {
        let Some(row) = row else {
            return self.retune_queued(rec, model, effort, guard).await;
        };
        // A new model must accept the effort the delegate keeps.
        if let (Some(model), None, Some(kept)) = (&model, &effort, &row.reasoning_effort) {
            self.sessions
                .validate_reasoning_effort(&row.harness, row.endpoint, Some(model), kept)
                .await
                .map_err(|e| {
                    ToolError::invalid(format!(
                        "the delegate's current reasoning effort `{kept}` does not fit model `{model}` ({}); also pass a `reasoning_effort` it accepts",
                        e.message
                    ))
                })?;
        }
        #[cfg(test)]
        if model.is_some() && effort.is_none() {
            self.gates.retune_checked.pause(row.id).await;
        }
        // A delegating agent never changes a delegate's autonomy.
        let model = model.map_or(Change::Keep, Change::Set);
        let effort = effort.map_or(Change::Keep, Change::Set);
        let (updated, previous) = self
            .sessions
            .update_settings_guarded(row, model, effort, guard)
            .await?;
        Ok(Applied {
            previous,
            model: updated.model,
            effort: updated.reasoning_effort,
        })
    }

    /// [`retune`](Self::retune) for a delegate whose spawn is still queued.
    async fn retune_queued(
        &self,
        rec: &Delegation,
        model: Option<CompactString>,
        effort: Option<CompactString>,
        guard: Option<crate::reach::SendGuard>,
    ) -> Result<Applied, ToolError> {
        let starting = || {
            ToolError::conflict(
                "that delegate is starting right now; its model and effort can be changed once it is running",
            )
            .retryable()
        };
        let (
            harness,
            endpoint,
            no_endpoint,
            route_choice,
            mut planned_model,
            mut planned_effort,
            revision,
        ) = {
            let mut st = self.state.lock();
            let plan = st.queued_plan(rec.root, rec.child).ok_or_else(starting)?;
            plan.check_prompt_merge()?;
            (
                plan.harness.clone(),
                plan.endpoint,
                plan.no_endpoint,
                plan.route_choice,
                plan.model.clone(),
                plan.reasoning_effort.clone(),
                plan.settings_revision,
            )
        };
        if model.is_some()
            && !self
                .drivers
                .get(harness.kind)
                .is_some_and(|d| d.capabilities(harness.agent.as_deref()).model_select)
        {
            return Err(ToolError::new(
                "capability_unavailable",
                "that delegate's agent cannot choose a model",
            ));
        }
        let switched_to_native = !no_endpoint
            && crate::endpoints::is_antigravity(&harness)
            && self
                .sessions
                .native_sign_in_in_lineage(&self.sessions.get(rec.parent).await?)
                .await?;
        if switched_to_native {
            route_choice.drop_proxy_settings(&mut planned_model, &mut planned_effort);
        }
        let model_after = model.clone().or(planned_model);
        let effort_after = effort.clone().or(planned_effort);
        if let Some(kept) = &effort_after {
            let native = no_endpoint || switched_to_native;
            let endpoint = if native {
                None
            } else {
                self.effort_endpoint(&harness, endpoint, false).await?
            };
            self.sessions
                .validate_reasoning_effort(&harness, endpoint, model_after.as_deref(), kept)
                .await
                .map_err(ToolError::from)?;
        }
        // After the awaits above, until no floor was lowered while the check
        // ran, and with none before the plan is written.
        if let Some(guard) = &guard {
            self.reach
                .settled_check(|| guard())
                .await
                .map_err(ToolError::from)?;
        }
        let mut st = self.state.lock();
        let plan = st.queued_plan(rec.root, rec.child).ok_or_else(starting)?;
        if plan.settings_revision != revision {
            return Err(ToolError::conflict(
                "the delegate's queued settings changed during validation; retry the edit",
            )
            .retryable());
        }
        if model.is_some() {
            plan.model = model;
            plan.route_choice.proxy_model_inherited = false;
        }
        if effort.is_some() {
            plan.reasoning_effort = effort;
            plan.route_choice.proxy_effort_inherited = false;
        }
        plan.settings_revision += 1;
        Ok(Applied {
            previous: None,
            model: model_after,
            effort: effort_after,
        })
    }

    // ---- fleet_delegate_stop ---------------------------------------------------

    /// Takes the note of a `fleet_delegate_stop` away when no call holds it and the session goes
    /// on, and asks for what the note held back.
    pub(super) fn stop_over(self: &Arc<Self>, child: SessionId) {
        let mut st = self.state.lock();
        let left = |note: &StopIntent| note.calls.as_ref().map(Arc::strong_count) == Some(1);
        // The end of the session still reads the note.
        let ends =
            st.ends.contains_key(&child) || self.sessions.activity(child) == Activity::Settling;
        if ends || !st.intents.get(&child).is_some_and(left) {
            return;
        }
        st.intents.remove(&child);
        self.reconcile_parent_wait_locked(&mut st, child);
        drop(st);
        self.resume_held(child);
    }

    /// Whether the run of `child` is still open 2 s after the end of its session. An orderly end needs
    /// a few writes. A run that a restart could not end has only its slot here.
    async fn run_stays_open(&self, child: SessionId) -> bool {
        let open = || {
            let st = self.state.lock();
            st.runs.contains_key(&child) || st.recovered_charges.contains_key(&child)
        };
        let ended = async {
            while open() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let late = tokio::time::timeout(Duration::from_secs(2), ended);
        late.await.is_err()
    }

    pub(super) async fn tool_stop(
        self: &Arc<Self>,
        caller: SessionId,
        args: StopArgs,
    ) -> Result<Value, ToolError> {
        let me = self.caller(caller).await?;
        let child: SessionId = parse_id(&args.delegate, "delegate")?;
        let rec = self.descendant(&me, child).await?;
        let scope = args.scope.unwrap_or_default();
        let silent = rec.parent == me.id;

        // Work still waiting in its tree's queue is simply cancelled. A spawn
        // that left it and is being launched (waiting for a live session, or
        // its session being created) is cancelled where it is, under the
        // lock, while it is registered: the launch settles it
        // `stopped_by_parent` (no session yet) or stops the session that came
        // up, with this scope (`run_spawn`). Its session is not stopped from
        // here: it may still be opening, which a plain stop refuses.
        let unsent;
        let asked = Uuid::now_v7();
        let (was_queued, starting) = {
            let st = &mut *self.state.lock();
            st.stop_answers
                .retain(|_, (answer, _)| answer.strong_count() > 0);
            let (answer, callers) = st.stop_answers.entry(child).or_default();
            unsent = answer.upgrade().unwrap_or_default();
            *answer = Arc::downgrade(&unsent);
            callers.push(me.id);
            let queued = st
                .runs
                .get(&child)
                .is_some_and(|r| r.rec.phase == DelegationPhase::Queued);
            let job = queued.then(|| st.take_queued(rec.root, child)).flatten();
            if let Some(job) = &job {
                self.report_unsent(st, child, job.followups());
                self.tell_lost(st, child, job.senders());
            }
            let taken = job.is_some();
            let waiting = st.runs.get(&child).is_some_and(|r| r.live_ticket.is_some());
            let spawning = if taken {
                None
            } else {
                st.trees
                    .get_mut(&rec.root)
                    .and_then(|t| t.spawning.get_mut(&child))
            };
            let starting = spawning.map(|s| {
                // A wider scope is never narrowed by a later stop, and the
                // first stop's reason stays.
                s.tree |= scope == ScopeArg::Tree;
                if s.stop.is_none() {
                    s.stop = Some(("stopped_by_parent".into(), silent));
                }
                s.cancel_for_stop(child, &mut st.intents);
                waiting
            });
            if starting.is_some() {
                self.drop_waiting_messages(st, child);
            }
            (taken, starting)
        };
        let unsent = async || {
            Arc::clone(self).report_held(child, asked, None).await;
            let mut ids = unsent.lock().clone();
            ids.sort_unstable();
            ids.dedup();
            Some(ids).filter(|ids| !ids.is_empty())
        };
        if was_queued {
            self.settle_stopped_queue(
                child,
                Outcome::new(DelegationStatus::Stopped, Some("stopped_by_parent".into()))
                    .silent(silent),
            )
            .await?;
        }
        if let Some(waiting) = starting {
            return Ok(json!({
                "ok": true,
                "delegate": child,
                "stopped": true,
                "scope": match scope { ScopeArg::Session => "session", ScopeArg::Tree => "tree" },
                "was_queued": waiting,
                "note": format!("Its start is not over yet, and its stop is requested. {CAN_RUN}"),
                "unsent_followups": unsent().await,
            }));
        }

        // A delegate with a session: stop it (and, for the tree scope, what is below).
        if let Some(row) = self
            .sessions
            .get_optional(child)
            .await
            .map_err(|_| ToolError::read_unavailable("the delegate's session state"))?
        {
            // One that already ended reports nothing more, so a reason
            // recorded for it would never be used.
            let ended = matches!(
                row.state,
                SessionState::Stopped | SessionState::Failed { .. }
            );
            let _call = (!ended).then(|| StopCall::new(self, child, silent));
            let stop_scope = match scope {
                ScopeArg::Session => StopScope::Session,
                ScopeArg::Tree => StopScope::Tree,
            };
            if let Err(e) = self.sessions.stop_scoped(child, stop_scope).await {
                #[cfg(test)]
                self.gates.stop_refused.pause(child).await;
                return Err(e.into());
            }
        } else if !was_queued && !rec.status.is_terminal() {
            // No session, not queued and not starting: it is between the two.
            return Err(ToolError::conflict(
                "that delegate is still starting; try again in a moment",
            )
            .retryable());
        }
        let open = self.run_stays_open(child).await;
        let mut answer = json!({
            "ok": true,
            "delegate": child,
            "stopped": true,
            "scope": match scope { ScopeArg::Session => "session", ScopeArg::Tree => "tree" },
            "was_queued": was_queued,
            "unsent_followups": unsent().await,
        });
        if open {
            answer["run_open"] = RUN_OPEN.into();
        }
        Ok(answer)
    }

    // ---- fleet_send_message ----------------------------------------------------

    pub(super) async fn tool_send(
        self: &Arc<Self>,
        caller: SessionId,
        args: SendArgs,
    ) -> Result<Value, ToolError> {
        let processes = self.sessions.harness_identities(caller);
        let me = self.caller(caller).await?;
        let to: SessionId = parse_id(&args.to, "to")?;
        if to == me.id {
            return Err(ToolError::invalid("you cannot send a message to yourself"));
        }
        let caps = Caps::of(&self.limits());
        let text = prompt_text(&args.message, "message", caps.prompt)?;
        let allowance = self
            .state
            .lock()
            .take_send_token(me.id, Instant::now(), caps);
        if let Err(wait) = allowance {
            return Err(ToolError::new(
                "capacity_exceeded",
                format!(
                    "you are sending messages too quickly (at most {} in a burst, then one every {}); retry in about {} s",
                    caps.burst,
                    fleet_core::limits::format_value(
                        fleet_core::limits::LimitUnit::Millis,
                        u64::try_from(caps.interval.as_millis()).unwrap_or(u64::MAX)
                    ),
                    wait.as_secs() + 1
                ),
            )
            .retryable());
        }
        let target = self
            .sessions
            .get_optional(to)
            .await
            .map_err(|_| ToolError::read_unavailable("the recipient's session state"))?
            .ok_or_else(|| ToolError::not_found(format!("no session {to}")))?;
        let Some(project) = me.project_id else {
            return Err(ToolError::new(
                "policy_blocked",
                "your session is not in a project, so it has no peers to message",
            ));
        };
        if target.project_id != Some(project) {
            return Err(ToolError::new(
                "policy_blocked",
                "that session is not in your project",
            ));
        }
        if target.hidden {
            return Err(ToolError::not_found(format!("no session {to}")));
        }
        match &target.state {
            SessionState::Stopped => {
                return Err(ToolError::conflict("that session was stopped"));
            }
            SessionState::Failed { reason } => {
                return Err(ToolError::conflict(format!(
                    "that session failed ({reason})"
                )));
            }
            _ => {}
        }
        // A message makes the recipient act on its own authority, so it may
        // not carry more autonomy than the sender has: a delegate narrowed to
        // `ask` cannot steer its `full_access` parent (or anyone else). While
        // a mode change is pending, the recipient counts at the most it may be
        // running with and the sender at the least it is sure to have (a
        // running Codex turn keeps its mode until it ends).
        let theirs = self
            .sessions
            .autonomy(target.id, target.permission_mode)
            .ceiling;
        let mine = self
            .reach
            .session_authority_from(caller, &processes)
            .await
            .floor
            .unwrap_or(PermissionMode::Plan);
        if !theirs.within(mine) {
            return Err(ToolError::new(
                "policy_blocked",
                format!(
                    "that session runs with more autonomy ({theirs:?}) than you ({mine:?}), so you cannot message it; \
                     report results to your parent by finishing your task (it is notified), not with a message"
                ),
            ));
        }

        // Checked again where the message is delivered (an idle turn's start,
        // or a steer), with the processes captured above.
        let authority = crate::reach::QueuedAuthority {
            floor: mine,
            processes: processes.clone(),
            senders: vec![(caller, String::new())],
            followups: Vec::new(),
        };
        let guard = self.peer_guard(caller, processes, to);
        let wake = args.wake.unwrap_or(true) && target.parent.is_none();
        if (wake || target.state != SessionState::Parked)
            && let Some(refusal) = self.sessions.restart_refusal(to)
        {
            return Err(ToolError::from(refusal).retryable());
        }
        let mut note = None;
        // Without an actor a busy row is no proof: the send reads it again under its claim.
        // `Starting` is then as `Parked`: an open did not come to its end.
        let no_actor = !self.sessions.has_slot(to);
        let parked = target.state == SessionState::Parked
            || no_actor && target.state == SessionState::Starting;
        let delivery = match target.state {
            // A parked top-level session is resumed as an explicit send resumes
            // it (same guard) unless `wake: false`; a parked delegate is held.
            _ if parked && !wake => {
                self.hold_for_parked(&target, me.id, &text, &authority)
                    .await?
            }
            _ if parked || no_actor || target.state == SessionState::Idle => {
                #[cfg(test)]
                self.gates.peer_sending.pause(to).await;
                match self
                    .sessions
                    .send_turn_with_dispatch_fence(
                        &launch_ctx(self),
                        to,
                        mail_input(&me.id, &text),
                        Provenance::Agent { from: me.id },
                        Some(Arc::clone(&guard)),
                        None,
                        wake,
                        Some(crate::sessions::Waits(None)),
                    )
                    .await
                {
                    Ok(_) => "started_turn",
                    // A wake whose turn may have reached the agent is never held
                    // again; a failed open is before any turn.
                    Err(e) if !(e.not_sent || e.harness_open) => return Err(unknown_peer_outcome()),
                    Err(e)
                        if e.code == ErrorCode::Unauthorized
                            && e.unsent_cause != Some(UnsentCause::WakeOpenRefused) =>
                    {
                        return Err(e.into());
                    }
                    Err(e) if e.message == crate::sessions::RESTART_REFUSAL => {
                        return Err(ToolError::from(e).retryable());
                    }
                    Err(mut e) if e.unsent_cause == Some(UnsentCause::SettingsRefused) => {
                        e.message = format!("Not sent. Send it again later. {}", e.message);
                        return Err(ToolError::from(e).retryable());
                    }
                    // A definite refusal follows the state read again, not the first read.
                    Err(e) => {
                        #[cfg(test)]
                        self.gates.peer_conflict_read.pause(to).await;
                        let current = self
                            .sessions
                            .get_optional(to)
                            .await
                            .map_err(|_| {
                                ToolError::read_unavailable("the recipient's session state")
                            })?
                            .ok_or_else(|| ToolError::not_found(format!("no session {to}")))?;
                        // A recipient that stopped, failed or was removed refuses the
                        // wake: nothing is held.
                        if current.hidden {
                            return Err(e.into());
                        }
                        if current.state == SessionState::Parked {
                            note = wake.then(|| {
                                if let Some(UnsentCause::OpeningInProgress) = e.unsent_cause {
                                    String::from(
                                        "a wake is in progress; the message is held for its next turn",
                                    )
                                } else {
                                    let code = ToolError::from(e).code;
                                    format!(
                                        "not woken ({code}); the message is held for its next turn"
                                    )
                                }
                            });
                            self.hold_for_parked(&target, me.id, &text, &authority)
                                .await?
                        } else if current.state.is_live() && e.code == ErrorCode::Conflict {
                            self.deliver_to_busy(
                                &target,
                                me.id,
                                &text,
                                args.next_turn,
                                &guard,
                                &authority,
                            )
                            .await?
                        } else if e.unsent_cause == Some(UnsentCause::Shutdown) {
                            return Err(ToolError::shutting_down());
                        } else {
                            return Err(e.into());
                        }
                    }
                }
            }
            _ => {
                self.deliver_to_busy(&target, me.id, &text, args.next_turn, &guard, &authority)
                    .await?
            }
        };
        let mut out = json!({
            "ok": true,
            "accepted": true,
            "to": to,
            "delivery": delivery,
        });
        if matches!(delivery, "queued" | "held_until_next_turn") {
            let why = note.map_or_else(String::new, |why| format!("{why}. "));
            out["note"] = format!("{why}A restart of Fleet can lose this message.").into();
        }
        Ok(out)
    }

    /// Holds a message for a parked recipient until its next turn starts.
    async fn hold_for_parked(
        &self,
        target: &fleet_core::model::Session,
        from: SessionId,
        text: &str,
        authority: &crate::reach::QueuedAuthority,
    ) -> Result<&'static str, ToolError> {
        // A session that ends empties its queue one time. After that no message may come in.
        let mut looks = 0..8;
        let mut st = loop {
            if looks.next().is_none() {
                return Err(ToolError::conflict("not sent: busy, try again").retryable());
            }
            let ends = self.state.lock().terminal_epoch;
            let row = self.sessions.get_optional(target.id).await;
            let row =
                row.map_err(|_| ToolError::read_unavailable("the recipient's session state"))?;
            let over = |state| matches!(state, SessionState::Stopped | SessionState::Failed { .. });
            if row.is_none_or(|row| row.hidden || over(row.state)) {
                return Err(ToolError::conflict("not sent: that session has ended"));
            }
            #[cfg(test)]
            self.gates.peer_conflict_read.pause(target.id).await;
            let st = self.state.lock();
            if st.terminal_epoch == ends {
                break st;
            }
        };
        // Held mail does not survive a restart. All mail of agents comes through here.
        if self.closing() {
            return Err(ToolError::shutting_down());
        }
        self.check_caller_live(from)?;
        self.worktrees.check_mail_target(target)?;
        st.push_mail(
            target.id,
            Mail {
                from,
                text: text.to_owned(),
                authority: Some(authority.clone()),
            },
            Caps::of(&self.limits()),
        )?;
        self.interest_changed(&st, target.id);
        Ok("held_until_next_turn")
    }

    /// A busy recipient: steer by default when supported, else queue the
    /// message behind its turn.
    async fn deliver_to_busy(
        self: &Arc<Self>,
        target: &fleet_core::model::Session,
        from: SessionId,
        text: &str,
        next_turn: bool,
        guard: &crate::reach::SendGuard,
        authority: &crate::reach::QueuedAuthority,
    ) -> Result<&'static str, ToolError> {
        #[cfg(test)]
        self.gates.peer_sending.pause(target.id).await;
        if !next_turn
            && self.drivers.get(target.harness.kind).is_some_and(|driver| {
                driver
                    .capabilities(target.harness.agent.as_deref())
                    .steer_mid_turn
            })
        {
            match self
                .sessions
                .steer_guarded(
                    target.id,
                    mail_input(&from, text),
                    Provenance::Agent { from },
                    Some(Arc::clone(guard)),
                )
                .await
            {
                Ok(()) => return Ok("steered"),
                // Refused by reach at delivery: nothing is delivered or queued.
                Err(e) if e.code == ErrorCode::Unauthorized => return Err(e.into()),
                Err(e) if e.not_sent => {}
                Err(_) => return Err(unknown_peer_outcome()),
            }
        }
        self.hold_for_parked(target, from, text, authority).await?;
        // It may have gone idle while we queued.
        self.after_idle(target.id);
        Ok("queued")
    }
}

fn unknown_peer_outcome() -> ToolError {
    ToolError::new("runtime_error", "outcome unknown: do not resend blindly")
}

fn capacity_error(cap: u32) -> ToolError {
    ToolError::new(
        "capacity_exceeded",
        format!("all {cap} delegate slots of this tree are in use; retry later, or omit if_busy to queue"),
    )
    .retryable()
}

fn check_queue_room(
    st: &super::state::State,
    root: SessionId,
    caps: Caps,
) -> Result<(), ToolError> {
    if st
        .trees
        .get(&root)
        .is_some_and(|t| t.queue.len() >= caps.queue)
    {
        return Err(ToolError::new(
            "capacity_exceeded",
            format!("the tree's queue is full ({} waiting)", caps.queue),
        )
        .retryable());
    }
    Ok(())
}
