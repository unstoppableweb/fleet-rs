use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::path::PathBuf;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use fleet_core::SessionId;
use fleet_proc::{Child, EnvPolicy, ExitKind, ShutdownLadder, SpawnSpec, StdioMode, Supervisor};
use futures::FutureExt as _;
use tokio::io::{AsyncRead, AsyncReadExt as _};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;

use crate::{ServiceError, ServiceResult};

const TAIL: usize = 4096;
const LIFETIME: Duration = Duration::from_mins(30);
const RETENTION: Duration = Duration::from_mins(15);
pub(super) const OPEN_LIMIT: usize = 4;

pub(super) type Owner = (SessionId, u64);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Key {
    pub(super) owner: Owner,
    pub(super) id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Status {
    Exit(ExitKind),
    TimedOut,
    ReapUnconfirmed,
}

pub(super) struct Output {
    expires: Instant,
    pub(super) status: Status,
    pub(super) stdout: String,
    pub(super) stderr: String,
    pub(super) stdout_cut: bool,
    pub(super) stderr_cut: bool,
}

impl fmt::Debug for Output {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Output")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

pub(super) enum Lookup<'a> {
    Running,
    Complete(&'a Output),
}

pub(super) enum Event {
    Started(Key),
    Finished(Key, Status),
    Failed(Key, ServiceError),
    Closed,
}

#[derive(Clone)]
pub(super) struct Pool {
    supervisor: Supervisor,
    slots: Arc<Semaphore>,
    shutdown: CancellationToken,
    #[cfg(test)]
    simulate_reap_timeout: bool,
}

impl Pool {
    pub(super) fn new(supervisor: Supervisor, shutdown: &CancellationToken) -> Self {
        Self {
            supervisor,
            slots: Arc::new(Semaphore::new(64)),
            shutdown: shutdown.child_token(),
            #[cfg(test)]
            simulate_reap_timeout: false,
        }
    }

    pub(super) fn close(&self) {
        self.slots.close();
        self.shutdown.cancel();
    }

    pub(super) fn open(&self, owner: Owner, revoked: &CancellationToken) -> Registry {
        Registry {
            pool: self.clone(),
            owner,
            stop: revoked.child_token(),
            slots: Arc::new(Semaphore::new(OPEN_LIMIT)),
            active: Vec::new(),
            results: VecDeque::new(),
        }
    }
}

struct Reservation {
    open: OwnedSemaphorePermit,
    global: OwnedSemaphorePermit,
}

impl Reservation {
    fn forget(self) {
        self.open.forget();
        self.global.forget();
    }
}

struct Slot {
    key: Key,
    started: Option<oneshot::Receiver<()>>,
    worker: JoinHandle<ServiceResult<Output>>,
}

pub(super) struct Registry {
    pool: Pool,
    owner: Owner,
    stop: CancellationToken,
    slots: Arc<Semaphore>,
    active: Vec<Slot>,
    results: VecDeque<(Key, Output)>,
}

impl Drop for Registry {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn stopped() -> ServiceError {
    ServiceError::unavailable("background job stopped")
}

fn failed() -> ServiceError {
    ServiceError::unavailable("background job failed")
}

fn full() -> ServiceError {
    ServiceError::conflict("background job limit reached")
}

impl Registry {
    fn closed(&self) -> bool {
        self.stop.is_cancelled() || self.pool.shutdown.is_cancelled()
    }

    pub(super) fn cancel(&mut self) {
        self.stop.cancel();
        self.results.clear();
    }

    pub(super) fn start(
        &mut self,
        argv: Vec<String>,
        authorize: impl FnOnce(CancellationToken) -> ServiceResult<PathBuf> + Send + 'static,
    ) -> ServiceResult<Key> {
        if self.closed() || self.pool.supervisor.orphan_registry().is_none() {
            return Err(stopped());
        }
        if self.active.len() >= OPEN_LIMIT {
            return Err(full());
        }
        let Some(program) = argv.first() else {
            return Err(ServiceError::invalid("missing background command"));
        };
        if program.is_empty()
            || program.starts_with('-')
            || program.contains('=')
            || argv.len() > 128
            || argv.iter().map(String::len).sum::<usize>() > 16_384
            || argv.iter().any(|arg| arg.contains('\0'))
        {
            return Err(ServiceError::invalid("invalid background command"));
        }
        let key = Key {
            owner: self.owner,
            id: format!("{:032x}", rand::random::<u128>()),
        };
        if self.lookup(&key).is_some() {
            return Err(failed());
        }
        let pool = self.pool.clone();
        let permit = Reservation {
            open: Arc::clone(&self.slots)
                .try_acquire_owned()
                .map_err(|_| full())?,
            global: Arc::clone(&pool.slots)
                .try_acquire_owned()
                .map_err(|_| full())?,
        };
        let stop = self.stop.clone();
        let (notify, started) = oneshot::channel();
        let worker = tokio::spawn(async move {
            let token = stop.child_token();
            let _guard = token.clone().drop_guard();
            let mut check = tokio::task::spawn_blocking(move || authorize(token));
            let checked = tokio::select! {
                biased;
                () = stop.cancelled() => Err(stopped()),
                () = pool.shutdown.cancelled() => Err(stopped()),
                result = &mut check => Ok(result),
                () = tokio::time::sleep(Duration::from_secs(5)) => Err(ServiceError::new(
                    fleet_protocol::error::ErrorCode::Timeout,
                    "background job authorization timed out",
                )),
            };
            let cwd = match checked {
                Ok(result) => result.map_err(|_| failed())??,
                Err(error) => {
                    tokio::spawn(async move {
                        let _ = check.await;
                        drop(permit);
                    });
                    return Err(error);
                }
            };
            let cancel = stop.clone();
            let closing = pool.shutdown.clone();
            let supervisor = pool.supervisor.clone();
            let (child, permit) = tokio::task::spawn_blocking(move || {
                let spec = SpawnSpec::new("/usr/bin/env")
                    .label("background job")
                    .stdin(StdioMode::Null)
                    .env(EnvPolicy::clean().set("PATH", "/usr/bin:/bin"))
                    .stderr_tail_bytes(TAIL)
                    .private_stderr()
                    .args(argv);
                if cancel.is_cancelled() || closing.is_cancelled() {
                    return Err(stopped());
                }
                let child = supervisor.spawn(spec.cwd(cwd)).map_err(|_| failed())?;
                Ok((child, permit))
            })
            .await
            .map_err(|_| failed())??;
            let deadline = Instant::now() + LIFETIME;
            let _ = notify.send(());
            collect(child, deadline, stop, pool, permit).await
        });
        self.active.push(Slot {
            key: key.clone(),
            started: Some(started),
            worker,
        });
        Ok(key)
    }

    fn expire(&mut self) {
        let now = Instant::now();
        while self.results.front().is_some_and(|row| row.1.expires <= now) {
            self.results.pop_front();
        }
    }

    pub(super) fn lookup(&mut self, key: &Key) -> Option<Lookup<'_>> {
        if self.closed() || key.owner != self.owner {
            return None;
        }
        if self.active.iter().any(|slot| slot.key == *key) {
            return Some(Lookup::Running);
        }
        self.expire();
        self.results
            .iter()
            .find(|(candidate, _)| candidate == key)
            .map(|(_, output)| Lookup::Complete(output))
    }

    async fn change(active: &mut Vec<Slot>) -> (Key, Option<ServiceResult<Output>>) {
        poll_fn(|ctx| {
            for (index, slot) in active.iter_mut().enumerate() {
                if let Some(started) = &mut slot.started {
                    let Poll::Ready(result) = started.poll_unpin(ctx) else {
                        continue;
                    };
                    slot.started = None;
                    if result.is_ok() {
                        return Poll::Ready((slot.key.clone(), None));
                    }
                }
                if let Poll::Ready(result) = slot.worker.poll_unpin(ctx) {
                    let key = active.swap_remove(index).key;
                    return Poll::Ready((key, Some(result.unwrap_or_else(|_| Err(failed())))));
                }
            }
            Poll::Pending
        })
        .await
    }

    pub(super) async fn next(&mut self) -> Event {
        loop {
            self.expire();
            let change = Self::change(&mut self.active);
            let expiry = self.results.front().map(|row| row.1.expires);
            let (key, result) = tokio::select! {
                biased;
                () = self.stop.cancelled() => break,
                () = self.pool.shutdown.cancelled() => break,
                ready = async {
                    match expiry {
                        Some(at) => timeout_at(at, change).await.ok(),
                        None => Some(change.await),
                    }
                } => match ready {
                    Some(event) => event,
                    None => continue,
                },
            };
            if self.closed() {
                break;
            }
            return match result {
                None => Event::Started(key),
                Some(Err(error)) => Event::Failed(key, error),
                Some(Ok(output)) => {
                    let status = output.status;
                    let index = self
                        .results
                        .partition_point(|row| row.1.expires <= output.expires);
                    self.results.insert(index, (key.clone(), output));
                    if self.results.len() > 16 {
                        self.results.pop_front();
                    }
                    self.expire();
                    Event::Finished(key, status)
                }
            };
        }
        self.cancel();
        while let Some(slot) = self.active.last_mut() {
            let _ = (&mut slot.worker).await;
            self.active.pop();
        }
        Event::Closed
    }
}

async fn drain(mut pipe: impl AsyncRead + Unpin, bytes: &mut Vec<u8>) -> bool {
    let mut cut = false;
    let mut chunk = [0; TAIL];
    loop {
        match pipe.read(&mut chunk).await {
            Ok(0) => return cut,
            Err(_) => return true,
            Ok(count) => {
                let excess = (bytes.len() + count).saturating_sub(TAIL);
                cut |= excess > 0;
                bytes.drain(..excess);
                bytes.extend_from_slice(&chunk[..count]);
            }
        }
    }
}

fn clip(text: &mut String) -> bool {
    let excess = text.len().saturating_sub(TAIL);
    text.drain(..text.ceil_char_boundary(excess));
    excess > 0
}

async fn collect(
    mut child: Child,
    deadline: Instant,
    stop: CancellationToken,
    pool: Pool,
    permit: Reservation,
) -> ServiceResult<Output> {
    let pipe = child.take_stdout().ok_or_else(failed)?;
    let wait = async {
        let expired = tokio::select! {
            biased;
            () = stop.cancelled() => false,
            () = pool.shutdown.cancelled() => false,
            result = timeout_at(deadline, child.wait()) => match result {
                Ok(Ok(exit)) => return Ok(Status::Exit(exit.into())),
                Ok(Err(_)) => return Ok(Status::ReapUnconfirmed),
                Err(_) => true,
            },
        };
        let shutdown = async {
            #[cfg(test)]
            if pool.simulate_reap_timeout {
                return false;
            }
            child.shutdown(ShutdownLadder::default()).await.is_ok()
        };
        if !shutdown.await {
            let reap = timeout(Duration::from_millis(250), child.wait()).await;
            if !matches!(reap, Ok(Ok(_))) {
                return Ok(Status::ReapUnconfirmed);
            }
        }
        if expired {
            Ok(Status::TimedOut)
        } else {
            Err(stopped())
        }
    };
    let mut bytes = Vec::with_capacity(TAIL);
    let (status, stdout_cut) = {
        let read = drain(pipe, &mut bytes);
        tokio::pin!(wait, read);
        tokio::select! {
            status = &mut wait => {
                let cut = timeout(Duration::from_millis(250), read).await.unwrap_or(true);
                (status?, cut)
            }
            cut = &mut read => (wait.await?, cut),
        }
    };
    let mut stdout = String::from_utf8_lossy(&bytes).into_owned();
    let mut stderr = child.stderr_tail();
    let stderr_cut = child.stderr_truncated();
    if status == Status::ReapUnconfirmed {
        tokio::spawn(async move {
            if child.wait().await.is_err() {
                permit.forget();
            }
        });
    }
    Ok(Output {
        expires: Instant::now() + RETENTION,
        status,
        stdout_cut: clip(&mut stdout) || stdout_cut,
        stderr_cut: clip(&mut stderr) || stderr_cut || status == Status::ReapUnconfirmed,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests;
