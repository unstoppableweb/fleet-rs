//! Starts and supervises extension workers (ARCHITECTURE, "Standalone extension
//! worker"). The daemon dispatches approved probe calls from the local socket.
//!
//! One exchange runs at a time, and its reply must have the id of its request. An
//! uncertain order always ends the worker.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak, mpsc};
use std::time::{Duration, Instant};
use std::{io, thread};

use bytes::{Buf as _, BytesMut};
use compact_str::CompactString;
use data_encoding::{BASE64, HEXLOWER};
use fleet_proc::{Child, EnvPolicy, SpawnSpec, StdioMode, Supervisor};
use fleet_protocol::extension::{
    CHECK_LIMIT, DRAIN_LIMIT, ERRORS, EXCHANGE_LIMIT, KILL_PAUSE, KILL_REPORT, MAX_COMPILES,
    MAX_FRAME, MAX_PROCESS_MEMORY, MAX_STATE, MAX_WORKERS, START_LIMIT, STATE_CHUNK,
    WATCH_INTERVAL,
};
use fleet_protocol::{Codec, Frame, FrameCodec};
use parking_lot::Mutex;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWrite as _, AsyncWriteExt as _};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::{Semaphore, oneshot};
use tokio_util::codec::{Decoder as _, Encoder as _};
use tokio_util::sync::CancellationToken;

/// The program name, and the label of its record in the child registry.
const WORKER: &str = "fleet-ext-host";
/// Raw bytes per upload frame. Base64 adds a third.
const CHUNK: usize = 512 * 1024;

/// Why a worker ended. The first cause stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Stopped,
    TimeLimit,
    MemoryLimit,
    /// A limit could not be set or checked.
    Unsupervised,
    /// The worker or its pipes ended. On Linux this can also be the memory limit.
    WorkerEnded,
    Protocol,
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum WorkerError {
    #[error("cannot read the saved extension list")]
    StateUnreadable,
    #[error("the extension list exceeds 1 MiB or a piece exceeds 128 KiB")]
    StateTooLarge,
    #[error("the extension list was not saved")]
    StateNotSaved,
    #[error("extension request too large")]
    InvalidInput,
    #[error("extension busy, try again")]
    Busy,
    #[error("extension reply check busy (call may have run)")]
    ReplyBusy,
    #[error("an extension worker of an earlier run is not proven gone")]
    EarlierWorker,
    #[error("the extension worker could not start")]
    Start,
    /// The worker did not accept the component. Holds its reply.
    #[error("the extension worker refused the component")]
    Refused(Value),
    #[error("extension call denied (may have run: {may_have_run})")]
    Denied { may_have_run: bool },
    /// `may_have_run` is true once a byte of an `invoke` was written. Such a call
    /// is never sent again.
    #[error("the extension worker ended ({cause:?})")]
    Ended { cause: End, may_have_run: bool },
}

type Sample = fn(&Child) -> Option<io::Result<u64>>;
type StartThread = fn(Box<dyn FnOnce() + Send>) -> io::Result<()>;

#[derive(Debug)]
pub(crate) struct Attempt {
    pub(crate) id: CompactString,
    pub(crate) digest: String,
    pub(crate) failure: OnceLock<WorkerError>,
}

/// The slots of one worker. Both permits are forgotten before the spawn and come
/// back only on proof, so a cancelled or panicked task returns nothing.
#[derive(Debug, Clone)]
struct Slots {
    changed: Arc<tokio::sync::Notify>,
    workers: Arc<Semaphore>,
    compiles: Arc<Semaphore>,
    compiled: Arc<AtomicBool>,
    extensions: Arc<Mutex<Vec<Arc<Attempt>>>>,
    extension: Option<Arc<Attempt>>,
}

impl Slots {
    fn take(&self, extension: Option<&Arc<Attempt>>) -> Result<Self, WorkerError> {
        let mut extensions = self.extensions.lock();
        if let Some(next) = extension
            && let Some(held) = extensions.iter().find(|held| held.id == next.id)
        {
            if held.digest == next.digest
                && let Some(reason) = held.failure.get()
            {
                return Err(reason.clone());
            }
            drop(extensions);
            tracing::warn!(extension = %next.id, "previous extension worker still holds its slot");
            return Err(WorkerError::Busy);
        }
        let worker = self.workers.try_acquire().map_err(|_| WorkerError::Busy)?;
        let compile = self.compiles.try_acquire().map_err(|_| WorkerError::Busy)?;
        worker.forget();
        compile.forget();
        if let Some(attempt) = extension {
            extensions.push(Arc::clone(attempt));
        }
        Ok(Self {
            extension: extension.cloned(),
            compiled: Arc::default(),
            ..self.clone()
        })
    }

    fn compile_ended(&self) {
        if !self.compiled.swap(true, Ordering::AcqRel) {
            self.compiles.add_permits(1);
            self.changed.notify_waiters();
        }
    }

    fn worker_gone(&self) {
        let mut extensions = self.extensions.lock();
        self.compile_ended();
        self.workers.add_permits(1);
        if let Some(attempt) = &self.extension {
            extensions.retain(|held| !Arc::ptr_eq(held, attempt));
        }
        drop(extensions);
        self.changed.notify_waiters();
    }
}

#[derive(Debug)]
struct State {
    ended: Option<End>,
    /// Set while a start or an exchange runs.
    deadline: Option<Instant>,
    /// The last good check of the limits.
    checked: Instant,
    memory_retry: bool,
    /// The daemon stops, or the start was cancelled.
    stop: CancellationToken,
}

impl State {
    /// The one place that says whether the worker is still good.
    fn judge(&mut self, now: Instant, first_write: bool) -> Option<End> {
        if self.stop.is_cancelled() {
            self.ended.get_or_insert(End::Stopped);
        }
        if self.ended.is_none() && (first_write || self.deadline.is_some()) {
            if self.deadline.is_some_and(|deadline| now >= deadline) {
                self.ended = Some(End::TimeLimit);
            } else if now.saturating_duration_since(self.checked) >= CHECK_LIMIT {
                self.ended = Some(End::Unsupervised);
            }
        }
        self.ended
    }

    /// Stores a good check. The gap before it is judged first, and stays judged.
    fn check(&mut self, now: Instant) -> Option<End> {
        let cause = self.judge(now, false);
        if cause.is_none() {
            self.checked = now;
        }
        cause
    }

    /// Takes a reply: an end that is due wins, and only then `valid` decides.
    fn take<T>(&mut self, valid: impl FnOnce() -> Result<T, End>) -> Result<T, End> {
        self.judge(Instant::now(), false).map_or_else(valid, Err)
    }
}

#[derive(Debug)]
struct Shared {
    child: Child,
    /// Never held together with the signal gate of the child.
    state: Mutex<State>,
    stop: CancellationToken,
    /// Wakes the kill thread.
    kill: mpsc::Sender<Arc<Shared>>,
}

impl Shared {
    /// Records the first cause and returns it without a wait for the signal gate.
    fn end(self: &Arc<Self>, cause: End) -> End {
        let cause = *self.state.lock().ended.get_or_insert(cause);
        self.stop.cancel();
        let _ = self.kill.send(Arc::clone(self));
        if thread::panicking() {
            self.child.try_kill_tree();
        }
        cause
    }

    fn judge(&self) -> Option<End> {
        self.state.lock().judge(Instant::now(), false)
    }

    /// Resolves when the exchange must end. It does not need the watchdog.
    async fn overdue(&self) -> End {
        loop {
            if let Some(cause) = self.judge() {
                return cause;
            }
            tokio::select! {
                () = self.stop.cancelled() => {}
                () = tokio::time::sleep(WATCH_INTERVAL) => {}
            }
        }
    }
}

fn pace(pid: u32, reported: &mut bool, elapsed: Duration) -> Duration {
    #[cfg(test)]
    tests::attempted(pid);
    if !*reported && elapsed >= KILL_REPORT {
        *reported = true;
        tracing::error!(pid, "extension worker does not end; its slot stays taken");
    }
    elapsed.clamp(WATCH_INTERVAL, KILL_PAUSE)
}

fn poll_output(stdout: &impl std::os::fd::AsFd) -> Result<(), End> {
    let mut output = [PollFd::new(stdout, PollFlags::IN)];
    if poll(&mut output, Some(&Timespec::default())) == Ok(0) {
        return Ok(());
    }
    if rustix::io::ioctl_fionread(stdout).is_ok_and(|bytes| bytes > 0) {
        return Err(End::Protocol);
    }
    Err(End::WorkerEnded)
}

/// The one kill thread of a worker. It starts before the process and waits for the
/// first end. The kill repeats until it cannot have an effect, because one attempt
/// can find a state in which it must not signal.
fn kill_when_ended(ended: &mpsc::Receiver<Arc<Shared>>) {
    let Ok(shared) = ended.recv() else { return };
    let pid = shared.child.pid();
    let mut reported = false;
    let started = Instant::now();
    let mut kill = || {
        #[cfg(test)]
        tests::before_kill(pid);
        while shared.child.try_exit_kind().is_none() {
            shared.child.try_kill_tree();
            thread::sleep(pace(pid, &mut reported, started.elapsed()));
        }
    };
    while catch_unwind(AssertUnwindSafe(&mut kill)).is_err() {
        tracing::error!(pid, "the kill of an extension worker panicked; it goes on");
        thread::sleep(KILL_PAUSE);
    }
}

/// Ends the worker when it is dropped, also in a panic, until it is disarmed.
struct EndOnDrop(Arc<Shared>, Option<End>);

impl Drop for EndOnDrop {
    fn drop(&mut self) {
        if let Some(cause) = self.1 {
            self.0.end(cause);
        }
    }
}

/// Runs on its own thread until the first cause to end the worker. The guard then
/// does the rest. `ready` gets a message after each good check.
fn watch(shared: Arc<Shared>, sample: Sample, ready: &mpsc::Sender<()>) {
    let mut guard = EndOnDrop(shared, Some(End::Unsupervised));
    let shared = Arc::clone(&guard.0);
    let cause = loop {
        match sample(&shared.child) {
            Some(Ok(bytes)) if bytes < MAX_PROCESS_MEMORY => {}
            Some(Ok(_)) => break End::MemoryLimit,
            Some(Err(_)) => {
                shared.state.lock().memory_retry = true;
                // An ending child can give an error before its exit is confirmed.
                thread::sleep(WATCH_INTERVAL);
                if sample(&shared.child).is_some() {
                    break End::Unsupervised;
                }
                break End::WorkerEnded;
            }
            None => break End::WorkerEnded,
        }
        if let Some(cause) = shared.state.lock().check(Instant::now()) {
            break cause;
        }
        let _ = ready.send(());
        thread::sleep(WATCH_INTERVAL);
    };
    guard.1 = Some(cause);
}

/// Starts workers. One per daemon, because it owns the slots.
#[derive(Debug, Clone)]
pub struct ExtWorkers {
    pub(crate) dispatch: Arc<[crate::ext_scope::Dispatch; MAX_WORKERS]>,
    #[cfg(test)]
    pub(crate) pause_start: Option<fleet_core::SessionId>,
    supervisor: Supervisor,
    program: PathBuf,
    slots: Slots,
    pending: Arc<Mutex<Vec<Weak<Attempt>>>>,
    stop: CancellationToken,
    start_limit: Duration,
    sample: Sample,
    start_kill_thread: StartThread,
}

impl ExtWorkers {
    /// Uses the worker beside the daemon binary, and nothing else.
    pub fn installed(supervisor: Supervisor, stop: CancellationToken) -> io::Result<Self> {
        let daemon = std::env::current_exe()?.canonicalize()?;
        Self::new(supervisor, stop, daemon.with_file_name(WORKER))
    }

    fn check_program(program: &std::path::Path) -> io::Result<()> {
        if !program.is_absolute() || !program.symlink_metadata()?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn new(supervisor: Supervisor, stop: CancellationToken, program: PathBuf) -> io::Result<Self> {
        Self::check_program(&program)?;
        Ok(Self {
            #[cfg(test)]
            pause_start: None,
            supervisor,
            program,
            pending: Arc::default(),
            dispatch: Arc::default(),
            slots: Slots {
                changed: Arc::default(),
                workers: Arc::new(Semaphore::new(MAX_WORKERS)),
                compiles: Arc::new(Semaphore::new(MAX_COMPILES)),
                compiled: Arc::default(),
                extensions: Arc::default(),
                extension: None,
            },
            stop,
            start_limit: START_LIMIT,
            sample: Child::peak_memory,
            start_kill_thread: |kill| {
                let thread = thread::Builder::new().name("fleet-ext-kill".into());
                thread.spawn(kill).map(drop)
            },
        })
    }

    /// Starts a worker and compiles `component` in it, in at most [`START_LIMIT`].
    pub async fn start(&self, component: &[u8]) -> Result<Worker, WorkerError> {
        self.start_for(None, component, None).await
    }

    pub(crate) fn attempt(&self, id: &str, digest: &str) -> Arc<Attempt> {
        let mut pending = self.pending.lock();
        if let Some(held) = self
            .slots
            .extensions
            .lock()
            .iter()
            .find(|held| held.id == id && held.digest == digest)
        {
            return Arc::clone(held);
        }
        pending.retain(|entry| entry.strong_count() != 0);
        if let Some(attempt) = pending
            .iter()
            .filter_map(Weak::upgrade)
            .find(|entry| entry.id == id && entry.digest == digest && entry.failure.get().is_none())
        {
            return attempt;
        }
        let attempt = Arc::new(Attempt {
            id: id.into(),
            digest: digest.to_owned(),
            failure: OnceLock::new(),
        });
        pending.push(Arc::downgrade(&attempt));
        attempt
    }

    pub(crate) async fn start_for(
        &self,
        extension: Option<&Arc<Attempt>>,
        component: &[u8],
        check: Option<(&crate::ext_scope::CallerCheck<'_>, tokio::time::Instant)>,
    ) -> Result<Worker, WorkerError> {
        let ended = |cause| WorkerError::Ended {
            cause,
            may_have_run: false,
        };
        if self.stop.is_cancelled() {
            return Err(ended(End::Stopped));
        }
        if self.supervisor.orphan_registry().is_some_and(|registry| {
            registry.has_unproven_inherited_matching(|record| record.label == WORKER)
        }) {
            return Err(WorkerError::EarlierWorker);
        }
        let slots = loop {
            let changed = self.slots.changed.notified();
            if self.stop.is_cancelled() {
                return Err(ended(End::Stopped));
            }
            if check.is_some_and(|(_, limit)| tokio::time::Instant::now() >= limit) {
                return Err(WorkerError::Busy);
            }
            match (self.slots.take(extension), check) {
                (Err(WorkerError::Busy), Some((caller, limit))) => {
                    tokio::select! {
                        () = self.stop.cancelled() => return Err(ended(End::Stopped)),
                        () = caller.withdrawn() => return Err(WorkerError::Denied { may_have_run: false }),
                        () = tokio::time::sleep_until(limit) => return Err(WorkerError::Busy),
                        () = changed => caller.check_until(limit).await?,
                    }
                }
                (result, _) => break result?,
            }
        };
        let deadline = Instant::now() + self.start_limit;
        let taken = slots.clone();
        // A start that ends early cancels the launch and ends the worker.
        let (workers, stop) = (self.clone(), self.stop.child_token());
        let cancel = stop.clone().drop_guard();
        let spec = SpawnSpec::new(&self.program)
            .arg(std::process::id().to_string())
            .cwd("/")
            .env(EnvPolicy::clean())
            .stderr(StdioMode::Null)
            .label(WORKER);
        let launch =
            tokio::task::spawn_blocking(move || launch(&workers, &spec, taken, stop, deadline));
        let launched = tokio::time::timeout_at(deadline.into(), launch).await;
        let mut failure = WorkerError::Start;
        if Instant::now() >= deadline {
            failure = ended(End::TimeLimit);
        }
        let worker = launched.ok().and_then(Result::ok).flatten();
        let mut worker = worker.ok_or(failure)?;
        #[cfg(test)]
        if let Some(id) = self.pause_start {
            crate::ext_scope::tests::DURING_START.pause(id).await;
        }
        worker.upload(component).await?;
        #[cfg(test)]
        {
            worker.pause = self.pause_start;
        }
        slots.compile_ended();
        cancel.disarm();
        Ok(worker)
    }
}

fn launch(
    workers: &ExtWorkers,
    spec: &SpawnSpec,
    slots: Slots,
    stop: CancellationToken,
    deadline: Instant,
) -> Option<Worker> {
    let (kill, ended) = mpsc::channel();
    let kill_thread = Box::new(move || kill_when_ended(&ended));
    let late = stop.is_cancelled() || Instant::now() >= deadline;
    if late || (workers.start_kill_thread)(kill_thread).is_err() {
        slots.worker_gone();
        return None;
    }
    let (supervisor, sample) = (&workers.supervisor, workers.sample);
    let (notify, mut started) = oneshot::channel();
    let child = supervisor.spawn_guarded_with_env_removals(spec, None, Some(notify), |start| {
        #[cfg(all(test, target_os = "linux"))]
        tests::before_spawn(&stop);
        ExtWorkers::check_program(&workers.program)?;
        if stop.is_cancelled() || Instant::now() >= deadline {
            return Err(io::ErrorKind::Interrupted.into());
        }
        start();
        Ok(())
    });
    // The notice, not the result, says whether a process exists.
    let released = CancellationToken::new();
    if let Ok(started) = started.try_recv() {
        let notice = released.clone();
        tokio::spawn(async move {
            if started.reaped.await.is_ok() {
                #[cfg(test)]
                tests::before_release(started.pid).await;
                slots.worker_gone();
                notice.cancel();
            }
        });
    } else {
        slots.worker_gone();
    }
    let mut child = child.ok()?;
    let pipes = child.take_stdin().zip(child.take_stdout());
    let shared = Arc::new(Shared {
        child,
        state: Mutex::new(State {
            ended: None,
            deadline: Some(deadline),
            checked: Instant::now(),
            memory_retry: false,
            stop: stop.clone(),
        }),
        stop,
        kill,
    });
    let mut guard = EndOnDrop(Arc::clone(&shared), Some(End::Unsupervised));
    // From here on, each return ends the child through the guard.
    #[cfg(target_os = "linux")]
    shared.child.limit_address_space(MAX_PROCESS_MEMORY)?.ok()?;
    let (stdin, stdout) = pipes?;
    let (ready, checked) = mpsc::channel();
    let watched = Arc::clone(&shared);
    thread::Builder::new()
        .name("fleet-ext-watch".into())
        .spawn(move || watch(watched, sample, &ready))
        .ok()?;
    // No worker leaves this function before its watchdog made a good check.
    while checked.recv_timeout(WATCH_INTERVAL).is_err() {
        // A watchdog that is gone has recorded an end.
        if shared.judge().is_some() {
            return None;
        }
    }
    guard.1 = None;
    Some(Worker {
        shared,
        released,
        stdin: Some(stdin),
        stdout,
        input: BytesMut::new(),
        id: 0,
        #[cfg(test)]
        pause: None,
    })
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    id: u64,
    reply: Value,
}

/// Whether `reply` has one of the shapes that a reply to `op` can have.
fn expected(op: &Value, reply: &Value) -> bool {
    let (invoke, field) = (op == "invoke", |name| reply.get(name));
    let invalidated = field("invalidated").is_some_and(Value::is_boolean);
    let error = field("error").and_then(Value::as_str);
    match (reply.as_object().map_or(0, serde_json::Map::len), error) {
        (1, Some(code)) => ERRORS.split(' ').any(|known| known == code),
        (3, Some("output" | "trap")) => invoke && invalidated && reply["message"].is_string(),
        (1, None) => !invoke && op != "restore" && op != "snapshot" && reply["ok"] == true,
        (3, None) => {
            op == "restore"
                && reply["ok"] == true
                && reply["scope"].is_object()
                && reply["offset"].is_u64()
        }
        (4, None) => {
            op == "snapshot"
                && reply["last"].is_boolean()
                && reply["data"].is_string()
                && reply["scope"].is_object()
                && reply["offset"].is_u64()
        }
        (2, None) => invoke && invalidated && field("output").is_some(),
        _ => false,
    }
}

/// One running worker with a compiled component. A drop ends the process.
#[derive(Debug)]
pub struct Worker {
    shared: Arc<Shared>,
    released: CancellationToken,
    stdin: Option<ChildStdin>,
    stdout: ChildStdout,
    input: BytesMut,
    /// The id of the last request.
    id: u64,
    #[cfg(test)]
    pub(crate) pause: Option<fleet_core::SessionId>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.end(End::Stopped);
    }
}

impl Worker {
    pub(crate) fn stop_after_refusal(&self) {
        self.shared.end(End::Protocol);
    }

    /// Checks for an exit and gives the watchdog until the idle stop deadline.
    pub(crate) fn plan_stop(&self, wait_expired: bool) -> Option<End> {
        let mut state = self.shared.state.lock();
        state.ended = state.ended.or_else(|| {
            if self.shared.child.try_exit_kind().is_some() {
                return Some(End::WorkerEnded);
            }
            self.silent().err().or_else(|| {
                if !state.memory_retry && state.checked.elapsed() < CHECK_LIMIT {
                    Some(End::Stopped)
                } else {
                    wait_expired.then_some(End::Unsupervised)
                }
            })
        });
        state.ended
    }

    pub(crate) fn end_cause(&self) -> Option<End> {
        self.shared.judge().or_else(|| {
            self.shared
                .child
                .try_exit_kind()
                .map(|_| self.shared.end(End::WorkerEnded))
        })
    }

    pub(crate) fn end_notice(&self) -> impl Future<Output = ()> + Send + use<> {
        self.shared.stop.clone().cancelled_owned()
    }

    async fn upload(&mut self, component: &[u8]) -> Result<(), WorkerError> {
        let sha256 = HEXLOWER.encode(&Sha256::digest(component));
        let begin = json!({"op": "begin", "size": component.len(), "sha256": sha256});
        let chunks = component
            .chunks(CHUNK)
            .map(|chunk| json!({"op": "chunk", "data": BASE64.encode(chunk)}));
        let compile = json!({"op": "compile"});
        for request in std::iter::once(begin).chain(chunks).chain([compile]) {
            let reply = self.request(&request, None).await?;
            if reply != json!({"ok": true}) {
                return Err(WorkerError::Refused(reply));
            }
        }
        Ok(())
    }

    /// Sends one `open`, `restore`, `invoke`, `snapshot` or `close` and returns the reply, also an error
    /// reply of the worker. If this future is dropped, the worker ends.
    pub async fn exchange(&mut self, request: &Value) -> Result<Value, WorkerError> {
        self.guarded(request, None).await
    }

    pub(crate) async fn restore(
        &mut self,
        scope: &Value,
        caller: &crate::ext_scope::CallerCheck<'_>,
        data: &[u8],
    ) -> Result<(), WorkerError> {
        if data.len() > MAX_STATE {
            return Err(WorkerError::StateUnreadable);
        }
        let mut offset = 0;
        loop {
            let end = (offset + STATE_CHUNK).min(data.len());
            let request = json!({"op":"restore","scope":scope,"offset":offset,
                "data":BASE64.encode(&data[offset..end]),"last":end==data.len()});
            let reply = self.guarded(&request, Some(caller)).await?;
            if reply["error"] == "trap" {
                return Err(WorkerError::Refused(reply));
            }
            if reply["ok"] != true {
                return Err(WorkerError::StateUnreadable);
            }
            if end == data.len() {
                return Ok(());
            }
            offset = end;
        }
    }

    pub(crate) async fn snapshot(
        &mut self,
        scope: &Value,
        caller: &crate::ext_scope::CallerCheck<'_>,
    ) -> Result<Vec<u8>, WorkerError> {
        let mut bytes = Vec::new();
        loop {
            let request = json!({"op":"snapshot","scope":scope,"offset":bytes.len()});
            let reply = self
                .guarded(&request, Some(caller))
                .await
                .map_err(|_| WorkerError::StateNotSaved)?;
            if reply["error"] == "trap" {
                return Err(WorkerError::Refused(reply));
            }
            if reply["error"] == "state_size" {
                return Err(WorkerError::StateTooLarge);
            }
            let last = reply["last"].as_bool().ok_or(WorkerError::StateNotSaved)?;
            let encoded = reply["data"].as_str().ok_or(WorkerError::StateNotSaved)?;
            if encoded.len() > BASE64.encode_len(STATE_CHUNK) {
                return Err(WorkerError::StateTooLarge);
            }
            let piece = BASE64
                .decode(encoded.as_bytes())
                .map_err(|_| WorkerError::StateNotSaved)?;
            if piece.len() > STATE_CHUNK || bytes.len() + piece.len() > MAX_STATE {
                return Err(WorkerError::StateTooLarge);
            }
            if (!last && piece.len() != STATE_CHUNK) || (piece.is_empty() && !bytes.is_empty()) {
                return Err(WorkerError::StateNotSaved);
            }
            bytes.extend_from_slice(&piece);
            if last {
                return Ok(bytes);
            }
            if bytes.len() == MAX_STATE {
                return Err(WorkerError::StateTooLarge);
            }
        }
    }

    pub(crate) async fn guarded(
        &mut self,
        request: &Value,
        caller: Option<&crate::ext_scope::CallerCheck<'_>>,
    ) -> Result<Value, WorkerError> {
        if caller.is_none() {
            self.shared.state.lock().deadline = Some(Instant::now() + EXCHANGE_LIMIT);
        }
        let reply = self.request(request, caller).await?;
        if reply["error"] == "protocol" {
            self.shared.end(End::Protocol);
        }
        Ok(reply)
    }

    async fn request(
        &mut self,
        request: &Value,
        caller: Option<&crate::ext_scope::CallerCheck<'_>>,
    ) -> Result<Value, WorkerError> {
        let shared = Arc::clone(&self.shared);
        let mut guard = EndOnDrop(Arc::clone(&shared), Some(End::Stopped));
        let mut sent = 0;
        let error = |cause, sent| WorkerError::Ended {
            cause,
            may_have_run: sent > 0 && request["op"] == "invoke",
        };
        if let Some(cause) = shared.judge() {
            return Err(error(shared.end(cause), sent));
        }
        let answer = tokio::select! {
            biased;
            answer = self.transfer(request, &mut sent, caller) => answer,
            cause = shared.overdue() => Err(cause),
        };
        let mut state = shared.state.lock();
        let result = state.take(|| {
            let answer = match answer? {
                Ok(answer) => answer,
                Err(reason) => return Ok(Err(reason)),
            };
            self.silent()?;
            let good = answer.id == self.id
                && expected(&request["op"], &answer.reply)
                && (!matches!(request["op"].as_str(), Some("snapshot" | "restore"))
                    || answer.reply["error"].is_string()
                    || (answer.reply["scope"] == request["scope"]
                        && answer.reply["offset"] == request["offset"]));
            good.then_some(Ok(answer.reply)).ok_or(End::Protocol)
        });
        // The clock of a start runs until the compile ends.
        if result.is_ok() && request["op"] != "begin" && request["op"] != "chunk" {
            state.deadline = None;
        }
        drop(state);
        match result {
            Ok(reply) => {
                guard.1 = None;
                reply
            }
            Err(cause) => Err(error(shared.end(cause), sent)),
        }
    }

    /// Whether the output is open and has no byte. Such a byte belongs to no request.
    fn silent(&self) -> Result<(), End> {
        let waiting = rustix::io::ioctl_fionread(&self.stdout).map_err(|_| End::WorkerEnded)?;
        if waiting > 0 || !self.input.is_empty() {
            return Err(End::Protocol);
        }
        poll_output(&self.stdout)
    }

    async fn transfer(
        &mut self,
        request: &Value,
        sent: &mut usize,
        caller: Option<&crate::ext_scope::CallerCheck<'_>>,
    ) -> Result<Result<Answer, WorkerError>, End> {
        self.silent()?;
        self.id += 1;
        let request = json!({"id": self.id, "request": request});
        let mut codec = FrameCodec::with_max_frame_len(MAX_FRAME);
        let mut output = BytesMut::new();
        let payload = serde_json::to_vec(&request).map_err(|_| End::Protocol)?;
        codec
            .encode(Frame::new(Codec::Json, payload.into()), &mut output)
            .map_err(|_| End::Protocol)?;
        let stdin = self.stdin.as_mut().ok_or(End::Stopped)?;
        while !output.is_empty() {
            let write = if let Some(check) = caller.filter(|_| *sent == 0) {
                let result = check
                    .run(|cx| {
                        if let Some(cause) = self.shared.state.lock().judge(Instant::now(), true) {
                            return std::task::Poll::Ready(Err(cause));
                        }
                        Pin::new(&mut *stdin).poll_write(cx, &output[..1]).map(Ok)
                    })
                    .await;
                match result {
                    Ok(write) => {
                        let write = write?;
                        self.shared.state.lock().deadline = Some(Instant::now() + EXCHANGE_LIMIT);
                        write
                    }
                    Err(reason) => return Ok(Err(reason)),
                }
            } else {
                stdin.write(&output).await
            };
            let count = write.map_err(|_| End::WorkerEnded)?;
            if count == 0 {
                return Err(End::WorkerEnded);
            }
            *sent += count;
            output.advance(count);
        }
        #[cfg(test)]
        if request["request"]["op"] != "close"
            && let Some(id) = self.pause.take()
        {
            crate::ext_scope::tests::socket::count_invoke(id);
            tests::INVOKE_SENT
                .pause_with(id, Arc::downgrade(&self.shared))
                .await;
            crate::ext_scope::tests::AFTER_WRITE.pause(id).await;
        }
        loop {
            if let Some(frame) = codec.decode(&mut self.input).map_err(|_| End::Protocol)? {
                // An array could also fill the two fields of the answer.
                if frame.codec != Codec::Json || !frame.payload.starts_with(b"{") {
                    return Err(End::Protocol);
                }
                return serde_json::from_slice(&frame.payload)
                    .map(Ok)
                    .map_err(|_| End::Protocol);
            }
            let count = self.stdout.read_buf(&mut self.input).await;
            if count.map_err(|_| End::WorkerEnded)? == 0 {
                return Err(End::WorkerEnded);
            }
        }
    }

    /// Closes the input and waits at most one drain interval for the slot.
    pub async fn stop(mut self) {
        self.stdin = None;
        let _ = tokio::time::timeout(DRAIN_LIMIT, self.released.cancelled()).await;
    }
}

#[cfg(test)]
#[path = "ext_worker_tests.rs"]
pub(crate) mod tests;
