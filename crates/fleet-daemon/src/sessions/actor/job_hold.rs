use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::Timestamp;
use fleet_store::{Store, WriteCmd};
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep_until};

use super::{Actor, CallError, Command, Live, PermissionMode, Phase, Reply, ServiceResult};

const NOTICE_GRACE: Duration = Duration::from_mins(15);

type Release = Pin<Box<dyn Future<Output = ()> + Send + Sync>>;

#[derive(Default)]
pub(super) struct Holds(Option<FuturesUnordered<Release>>);

impl Holds {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(super) async fn released(&mut self) {
        if let Some(pending) = &mut self.0 {
            let _ = pending.next().await;
            if pending.is_empty() {
                self.0 = None;
            }
        }
    }

    fn insert(&mut self) -> oneshot::Sender<Instant> {
        let (release, ended) = oneshot::channel::<Instant>();
        self.0.get_or_insert_default().push(Box::pin(async move {
            if let Ok(at) = ended.await {
                sleep_until(at + NOTICE_GRACE).await;
            }
        }));
        release
    }
}

pub(in crate::sessions) struct Hold {
    key: String,
    store: Store,
    release: oneshot::Sender<Instant>,
}

impl Actor {
    pub(super) fn refresh_job_pin(&self) {
        let held = !self.job_holds.is_empty();
        if self.live.job_pin.swap(held, Ordering::AcqRel) && !held {
            self.env.admission.maybe_victim();
        }
    }

    pub(super) fn hold_job(&mut self, id: &str, reply: Reply<Hold>) {
        if reply.is_closed()
            || self.closing.is_some()
            || self.env.is_closing()
            || !matches!(self.live.phase(), Phase::Idle | Phase::Busy)
            || self.live.jobs_revoked.load(Ordering::Acquire)
            || self.live.mode_edits_pending()
            || self.live.autonomy().floor != PermissionMode::FullAccess
        {
            let _ = reply.send(Err(CallError::Gone));
            return;
        }
        let hold = Hold {
            key: format!("agent-job:{}:{id}", self.id),
            store: self.env.store().clone(),
            release: self.job_holds.insert(),
        };
        self.refresh_job_pin();
        let _ = reply.send(Ok(hold));
    }
}

impl Hold {
    #[cfg(test)]
    pub(in crate::sessions) fn for_test(store: Store) -> (Self, impl Future<Output = ()>) {
        let mut holds = Holds::default();
        let hold = Self {
            key: "agent-job:test:job".into(),
            store,
            release: holds.insert(),
        };
        (hold, async move { holds.released().await })
    }

    pub(in crate::sessions) async fn reserve(live: &Live, id: String) -> ServiceResult<Self> {
        live.call(|reply| Command::HoldJob { id, reply })
            .await
            .map_err(|error| error.into_service(live.id))
    }

    pub(in crate::sessions) async fn record(&self) -> ServiceResult<()> {
        self.store
            .write(WriteCmd::PutKv {
                key: self.key.clone(),
                value: Timestamp::now().as_millis().to_le_bytes().into(),
            })
            .await?;
        Ok(())
    }

    pub(in crate::sessions) async fn discard(self) {
        if let Err(error) = self.store.write(WriteCmd::DeleteKv(self.key)).await {
            tracing::warn!(%error, "could not remove background job record");
        }
    }

    pub(in crate::sessions) fn ended(self) {
        let _ = self.release.send(Instant::now());
    }
}
