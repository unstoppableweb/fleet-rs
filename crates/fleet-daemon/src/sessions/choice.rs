use fleet_core::model::{
    ModelChoiceAttempt, ModelChoiceCandidate, ModelChoiceJournal, ModelChoicePhase, Session,
};
use fleet_core::{RequestId, SessionId};
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;

use super::actor::ClosePolicy;
use super::env::Env;
use crate::error::{ServiceError, ServiceResult};

pub(super) const REAFFIRM_REQUIRED: &str =
    "reaffirm the saved model choice before sending a message";

pub(super) enum ChoiceFence {
    Live(std::sync::Arc<dyn fleet_harness::HarnessSession>),
    OpenTimedOut(fleet_harness::ModelChoiceFence),
}

impl ChoiceFence {
    fn unsettled(&self) -> bool {
        match self {
            Self::Live(handle) => handle.model_choice_unsettled(),
            Self::OpenTimedOut(fence) => fence.unsettled(),
        }
    }
}

pub(super) fn candidate(row: &Session) -> ModelChoiceCandidate {
    ModelChoiceCandidate {
        revision: RequestId::new(),
        model: row.model.clone(),
        reasoning_effort: row.reasoning_effort.clone(),
    }
}

pub(super) fn blocked(env: &Env, row: &Session, live: bool) -> Option<ServiceError> {
    let message = match env.model_choice_phase(row, live)? {
        ModelChoicePhase::Restoring => {
            "the saved model choice is being restored; retry after it is restored"
        }
        ModelChoicePhase::Orphaned => REAFFIRM_REQUIRED,
        ModelChoicePhase::Consuming => {
            "the agent is confirming the model choice; wait for the result"
        }
        ModelChoicePhase::TimedOut => {
            "the model choice timed out; wait for the last request to settle"
        }
        ModelChoicePhase::PendingConfirmation => {
            "the model choice is being saved; retry after it is saved"
        }
    };
    Some(ServiceError::unavailable(message).not_sent())
}

impl Env {
    pub(super) fn keep_model_choice_fence(
        &self,
        id: SessionId,
        handle: &std::sync::Arc<dyn fleet_harness::HarnessSession>,
    ) {
        if handle.model_choice_unsettled() {
            self.keep_choice_fence(id, ChoiceFence::Live(std::sync::Arc::clone(handle)));
        }
    }

    pub(super) fn keep_choice_fence(&self, id: SessionId, fence: ChoiceFence) -> bool {
        let mut fences = self.model_choice_fences.lock();
        fences.retain(|_, fence| fence.unsettled());
        if !fence.unsettled() {
            return false;
        }
        fences.insert(id, fence);
        true
    }

    pub(super) fn model_choice_phase(&self, row: &Session, live: bool) -> Option<ModelChoicePhase> {
        let attempt = row.model_choice_attempt()?;
        if live {
            if attempt.phase == ModelChoicePhase::Orphaned
                && self
                    .index
                    .live(row.id)
                    .is_some_and(|live| live.handle.model_choice_unsettled())
            {
                return Some(ModelChoicePhase::Consuming);
            }
            return Some(attempt.phase);
        }
        if attempt.owner == self.bus().epoch().0 {
            let mut fences = self.model_choice_fences.lock();
            if let Some(fence) = fences.get(&row.id)
                && fence.unsettled()
            {
                return Some(match (attempt.phase, fence) {
                    (ModelChoicePhase::Restoring, _) => ModelChoicePhase::Restoring,
                    (ModelChoicePhase::TimedOut, _) | (_, ChoiceFence::OpenTimedOut(_)) => {
                        ModelChoicePhase::TimedOut
                    }
                    _ => ModelChoicePhase::Consuming,
                });
            }
            fences.remove(&row.id);
            if attempt.phase == ModelChoicePhase::Restoring
                || self.model_choice_restores.lock().contains(&row.id)
            {
                return Some(ModelChoicePhase::Restoring);
            }
        }
        Some(ModelChoicePhase::Orphaned)
    }

    pub(super) async fn store_model_choice(
        &self,
        row: &mut Session,
        mut attempt: Option<ModelChoiceAttempt>,
    ) -> ServiceResult<()> {
        let mut updated = row.clone();
        let expected = row.model_choice.as_ref().map(|journal| journal.version);
        if attempt.is_some()
            && let Some(hold) = &mut updated.model_hold
        {
            hold.chosen = false;
        }
        if let Some(attempt) = &mut attempt {
            attempt.owner = self.bus().epoch().0;
        }
        updated.model_choice = Some(Box::new(ModelChoiceJournal {
            version: RequestId::new(),
            attempt,
        }));
        self.store()
            .write(WriteCmd::UpdateModelChoice {
                expected,
                session: Box::new(updated.clone()),
            })
            .await?;
        *row = updated;
        Ok(())
    }

    pub(super) async fn restore_model_choice(&self, row: &mut Session) -> ServiceResult<()> {
        let Some(attempt) = row.model_choice_attempt() else {
            return Ok(());
        };
        if self.model_choice_phase(row, false) != Some(ModelChoicePhase::Restoring)
            || self
                .model_choice_fences
                .lock()
                .get(&row.id)
                .is_some_and(ChoiceFence::unsettled)
        {
            return Err(blocked(self, row, false)
                .unwrap_or_else(|| ServiceError::conflict(REAFFIRM_REQUIRED)));
        }
        let mut restored = row.clone();
        restored.model.clone_from(&attempt.intent.model);
        restored
            .reasoning_effort
            .clone_from(&attempt.intent.reasoning_effort);
        if let Some(hold) = &mut restored.model_hold {
            hold.chosen = true;
        }
        self.store_model_choice(&mut restored, None).await?;
        *row = restored;
        Ok(())
    }

    pub(super) fn retry_model_choice_restore(
        self: &std::sync::Arc<Self>,
        id: SessionId,
        revision: RequestId,
    ) {
        if !self.model_choice_restores.lock().insert(id) {
            return;
        }
        let owner = std::sync::Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let Some(env) = owner.upgrade() else { return };
                if env.is_closing() || env.retry_choice_restore(id, revision).await {
                    env.model_choice_restores.lock().remove(&id);
                    return;
                }
            }
        });
    }

    async fn retry_choice_restore(
        self: &std::sync::Arc<Self>,
        id: SessionId,
        revision: RequestId,
    ) -> bool {
        let Ok(_claim) = self.claim(id) else {
            return false;
        };
        let mut row = match self.load(id).await {
            Ok(row) => row,
            Err(error) => return error.code == fleet_protocol::error::ErrorCode::NotFound,
        };
        let Some(mut attempt) = row.model_choice_attempt().cloned() else {
            return true;
        };
        if attempt.intent.revision != revision {
            return true;
        }
        if attempt.phase != ModelChoicePhase::Restoring {
            attempt.phase = ModelChoicePhase::Restoring;
            if self
                .store_model_choice(&mut row, Some(attempt))
                .await
                .is_err()
            {
                return false;
            }
            self.bus().publish(EventBody::SessionUpserted(row.clone()));
        }
        if self.restore_model_choice(&mut row).await.is_err() {
            return false;
        }
        self.bus().publish(EventBody::SessionUpserted(row));
        true
    }

    pub(super) async fn reaffirm_model_choice(
        self: &std::sync::Arc<Self>,
        id: SessionId,
        revision: RequestId,
    ) -> ServiceResult<Session> {
        let check = |row: &Session, live: bool| {
            self.model_choice_phase(row, live) == Some(ModelChoicePhase::Orphaned)
                && row
                    .model_choice_attempt()
                    .is_some_and(|attempt| attempt.intent.revision == revision)
        };
        let changed = || {
            ServiceError::conflict(
                "the orphaned model choice changed; resume to read its current revision",
            )
        };
        if let Some(live) = self.index.live(id) {
            let row = live.row.lock().clone();
            if !check(&row, true) {
                return Err(changed());
            }
            self.park(id, ClosePolicy::KeepJobs, Some(&live.generation))
                .await?;
        }
        let _claim = self.claim(id).map_err(|_| changed())?;
        let mut row = self.load(id).await?;
        if !check(&row, false) || row.model_hold.is_none() {
            return Err(changed());
        }
        let intent = row
            .model_choice_attempt()
            .map(|attempt| attempt.intent.clone())
            .ok_or_else(changed)?;
        row.model = intent.model;
        row.reasoning_effort = intent.reasoning_effort;
        if let Some(hold) = &mut row.model_hold {
            hold.chosen = true;
        }
        self.store_model_choice(&mut row, None).await?;
        self.bus().publish(EventBody::SessionUpserted(row.clone()));
        Ok(row)
    }
}
