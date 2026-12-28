use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::SessionId;
use fleet_protocol::ErrorCode;
use fleet_protocol::extension::{
    MAX_CALL_BYTES, MAX_COMPONENT, MAX_FRAME, MAX_WAITING, MAX_WAITING_PER_EXTENSION, QUEUE_LIMIT,
};
use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, OnceCell, OwnedMutexGuard};
use tokio::time::Instant;

use super::{Admission, Dispatch, End, ExtWorkers, Kernel, RequestCtx, Running, WorkerError};
use crate::{ServiceError, ServiceResult};

#[derive(Debug, Default)]
pub(crate) struct Queue {
    usage: Mutex<Usage>,
    head: AsyncMutex<()>,
    pub(super) workers: OnceCell<ExtWorkers>,
}

#[derive(Debug, Default)]
struct Usage {
    waiting: Vec<(CompactString, SessionId)>,
    bytes: usize,
}

pub(super) struct Charge {
    queue: Arc<Queue>,
    place: Option<(CompactString, SessionId)>,
    bytes: usize,
}

pub(super) fn busy() -> ServiceError {
    ServiceError::new(ErrorCode::ResourceExhausted, "extension busy, try again").not_sent()
}

impl Kernel {
    pub(super) fn queue(&self) -> &Arc<Queue> {
        self.extension_queue.get_or_init(Arc::default)
    }

    pub(super) async fn extension_workers(&self) -> Result<&ExtWorkers, WorkerError> {
        self.queue()
            .workers
            .get_or_try_init(|| async {
                ExtWorkers::installed(self.deps.supervisor.clone(), self.deps.shutdown.clone())
                    .map_err(|_| WorkerError::Start)
            })
            .await
    }
}

impl Queue {
    pub(super) fn state_buffers(self: &Arc<Self>) -> Result<Arc<Charge>, WorkerError> {
        let bytes = 2 * fleet_protocol::extension::MAX_STATE + 4 * MAX_FRAME;
        let mut usage = self.usage.lock();
        if usage.bytes + bytes > MAX_CALL_BYTES {
            return Err(WorkerError::Busy);
        }
        usage.bytes += bytes;
        Ok(Arc::new(Charge {
            queue: Arc::clone(self),
            place: None,
            bytes,
        }))
    }

    async fn choose(
        workers: &ExtWorkers,
        id: &str,
    ) -> (Dispatch, OwnedMutexGuard<Option<Running>>) {
        'choose: loop {
            let mut choice = None;
            for place in workers.dispatch.iter() {
                let removed = place.2.notified();
                if let Ok(mut slot) = Arc::clone(&place.0).try_lock_owned() {
                    Dispatch::remove_ended(&mut slot);
                    let other = slot.as_ref().is_none_or(|held| held.attempt.id != id);
                    let rank = (other, slot.as_ref().map(|held| held.last));
                    if choice.as_ref().is_none_or(|(best, _, _)| rank < *best) {
                        choice = Some((rank, place, slot));
                    }
                } else if place.1.lock().iter().any(|held| held == id) {
                    drop(choice);
                    tokio::select! {
                        _ = place.0.lock() => {}
                        () = removed => {}
                    }
                    continue 'choose;
                }
            }
            if let Some((_, place, slot)) = choice {
                let mut claims = place.1.lock();
                claims.clear();
                claims.push(id.into());
                if let Some(old) = slot.as_ref().filter(|held| held.attempt.id != id) {
                    claims.push(old.attempt.id.clone());
                }
                return (place.clone(), slot);
            }
            let [first, second] = workers.dispatch.as_ref();
            tokio::select! {
                _ = first.0.lock() => {}
                _ = second.0.lock() => {}
            }
        }
    }

    pub(super) fn reserve(self: &Arc<Self>, id: &str, session: SessionId) -> ServiceResult<Charge> {
        let bytes = MAX_COMPONENT + MAX_FRAME;
        let place = (CompactString::from(id), session);
        let mut usage = self.usage.lock();
        if usage.waiting.iter().filter(|held| **held == place).count() >= 2 {
            return Err(ServiceError::new(
                ErrorCode::ResourceExhausted,
                "This session has two waiting calls.",
            )
            .unsent(crate::error::UnsentCause::Busy));
        }
        if usage.bytes + bytes > MAX_CALL_BYTES
            || usage.waiting.len() >= MAX_WAITING
            || usage.waiting.iter().filter(|held| held.0 == id).count() >= MAX_WAITING_PER_EXTENSION
        {
            return Err(busy());
        }
        usage.waiting.push(place.clone());
        usage.bytes += bytes;
        Ok(Charge {
            queue: Arc::clone(self),
            place: Some(place),
            bytes,
        })
    }

    pub(super) async fn wait(
        &self,
        kernel: &Kernel,
        ctx: &RequestCtx,
        call: &Admission,
        workers: &ExtWorkers,
    ) -> Result<(Dispatch, OwnedMutexGuard<Option<Running>>, Instant), WorkerError> {
        let limit = Instant::now() + QUEUE_LIMIT;
        let deadline = call.target.deadline.min(limit);
        let denied = WorkerError::Denied {
            may_have_run: false,
        };
        let (dispatch, slot) = tokio::select! {
            biased;
            () = kernel.deps.shutdown.cancelled() => return Err(WorkerError::Ended {
                cause: End::Stopped, may_have_run: false,
            }),
            () = ctx.cancel.cancelled() => return Err(denied),
            () = call.scope.retired.cancelled() => return Err(denied),
            () = tokio::time::sleep_until(deadline) => return Err(WorkerError::Busy),
            slot = async {
                let _head = self.head.lock().await;
                Self::choose(workers, &call.scope.approval.id).await
            } => slot,
        };
        if Instant::now() >= deadline {
            return Err(WorkerError::Busy);
        }
        Ok((dispatch, slot, deadline))
    }
}

impl Charge {
    pub(super) fn shrink(&mut self, bytes: usize) {
        self.queue.usage.lock().bytes -= self.bytes - bytes;
        self.bytes = bytes;
    }

    pub(super) fn leave(&mut self) {
        if let Some(id) = self.place.take() {
            let mut usage = self.queue.usage.lock();
            if let Some(index) = usage.waiting.iter().position(|held| *held == id) {
                usage.waiting.swap_remove(index);
            }
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.leave();
        self.shrink(0);
    }
}
