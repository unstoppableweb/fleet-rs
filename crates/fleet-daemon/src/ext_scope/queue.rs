use std::sync::Arc;

use compact_str::CompactString;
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
    waiting: Vec<CompactString>,
    bytes: usize,
}

pub(super) struct Charge {
    queue: Arc<Queue>,
    place: Option<CompactString>,
    bytes: usize,
}

pub(super) fn busy() -> ServiceError {
    ServiceError::new(ErrorCode::ResourceExhausted, "extension queue busy").not_sent()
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
    pub(super) fn reserve(self: &Arc<Self>, id: &str) -> ServiceResult<Charge> {
        let bytes = MAX_COMPONENT + MAX_FRAME;
        let mut usage = self.usage.lock();
        if usage.bytes + bytes > MAX_CALL_BYTES
            || usage.waiting.len() >= MAX_WAITING
            || usage.waiting.iter().filter(|held| **held == id).count() >= MAX_WAITING_PER_EXTENSION
        {
            return Err(busy());
        }
        usage.waiting.push(id.into());
        usage.bytes += bytes;
        Ok(Charge {
            queue: Arc::clone(self),
            place: Some(id.into()),
            bytes,
        })
    }

    pub(super) async fn wait(
        &self,
        kernel: &Kernel,
        ctx: &RequestCtx,
        call: &Admission,
        dispatch: &Dispatch,
    ) -> Result<(OwnedMutexGuard<Option<Running>>, Instant), WorkerError> {
        let limit = Instant::now() + QUEUE_LIMIT;
        let deadline = call.deadline.unwrap_or(limit).min(limit);
        let denied = WorkerError::Denied {
            may_have_run: false,
        };
        let slot = tokio::select! {
            biased;
            () = kernel.deps.shutdown.cancelled() => return Err(WorkerError::Ended {
                cause: End::Stopped, may_have_run: false,
            }),
            () = ctx.cancel.cancelled() => return Err(denied),
            () = call.scope.retired.cancelled() => return Err(denied),
            () = tokio::time::sleep_until(deadline) => return Err(WorkerError::Busy),
            slot = async {
                let _head = self.head.lock().await;
                Arc::clone(&dispatch.0).lock_owned().await
            } => slot,
        };
        if Instant::now() >= deadline {
            return Err(WorkerError::Busy);
        }
        Ok((slot, deadline))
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
