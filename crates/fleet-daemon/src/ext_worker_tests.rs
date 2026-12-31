//! Real child processes only. A signal goes only to the test's own child.
//!
//! Some tests use a shell script as the worker. It reads the upload, answers each
//! frame, and then does what the test names. The other tests need the built
//! `fleet-ext-host` in the target directory of this test binary.

#[cfg(target_os = "linux")]
use std::cell::Cell;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::{LazyLock, Weak};

use fleet_proc::{OrphanRecord, OrphanRegistry, SupervisorConfig};

use super::*;

const GUEST: &[u8] = include_bytes!("../../fleet-ext-host/fixtures/guest.wasm");
const LONG: Duration = Duration::from_secs(20);

fn workers(program: &Path) -> ExtWorkers {
    ExtWorkers::new(Supervisor::new(), CancellationToken::new(), program.into()).unwrap()
}

pub(crate) fn built() -> ExtWorkers {
    built_with_stop(CancellationToken::new())
}

pub(crate) fn built_with_stop(stop: CancellationToken) -> ExtWorkers {
    let deps = std::env::current_exe().unwrap();
    let program = deps.parent().unwrap().with_file_name(WORKER);
    assert!(
        program.exists(),
        "run `cargo build -p fleet-ext-host` first"
    );
    ExtWorkers::new(Supervisor::new(), stop, program).unwrap()
}

static KILLS: Mutex<Vec<(u32, thread::ThreadId)>> = Mutex::new(Vec::new());
static PANICS: Mutex<Vec<u32>> = Mutex::new(Vec::new());
static BLOCKS: Mutex<Vec<u32>> = Mutex::new(Vec::new());
static ATTEMPTS: Mutex<Vec<(u32, mpsc::Sender<()>)>> = Mutex::new(Vec::new());
static RELEASES: Mutex<Vec<(u32, oneshot::Receiver<()>)>> = Mutex::new(Vec::new());
type IdleSample = (bool, oneshot::Sender<()>, mpsc::Receiver<()>);
static IDLE_SAMPLE: [Mutex<Option<IdleSample>>; 3] = [const { Mutex::new(None) }; 3];
pub(crate) const LATE_SAMPLE: usize = 0;
pub(crate) const FAILED_SAMPLE: usize = 1;
pub(crate) const STALLED_SAMPLE: usize = 2;

pub(crate) fn hold_release(worker: &Worker) -> oneshot::Sender<()> {
    let (release, wait) = oneshot::channel();
    RELEASES.lock().push((worker.shared.child.pid(), wait));
    release
}

pub(super) async fn before_release(pid: u32) {
    let wait = {
        let mut releases = RELEASES.lock();
        let Some(index) = releases.iter().position(|entry| entry.0 == pid) else {
            return;
        };
        releases.swap_remove(index).1
    };
    let _ = wait.await;
}

pub(super) fn attempted(pid: u32) {
    let mut attempts = ATTEMPTS.lock();
    if let Some(index) = attempts.iter().position(|entry| entry.0 == pid) {
        let _ = attempts.swap_remove(index).1.send(());
    }
}

pub(crate) fn block_compile(workers: &ExtWorkers) -> tokio::sync::SemaphorePermit<'_> {
    workers.slots.compiles.try_acquire().unwrap()
}

pub(crate) fn spawned(workers: &ExtWorkers) -> u64 {
    workers.supervisor.spawned_total()
}

pub(crate) fn set_start_limit(workers: &mut ExtWorkers, limit: Duration) {
    workers.start_limit = limit;
}

pub(crate) fn released(worker: &Worker) -> impl Future<Output = End> + use<> {
    let released = worker.released.clone();
    let shared = Arc::clone(&worker.shared);
    async move {
        released.cancelled().await;
        shared.state.lock().ended.unwrap()
    }
}

pub(crate) fn recorded_end(worker: &Worker) -> impl Fn() -> Option<End> + use<> {
    let shared = Arc::clone(&worker.shared);
    move || shared.state.lock().ended
}

pub(crate) fn clock_running(worker: &Worker) -> impl Fn() -> bool + use<> {
    let shared = Arc::clone(&worker.shared);
    move || shared.state.lock().deadline.is_some()
}

pub(crate) async fn stalled_watchdog(
    component: &[u8],
) -> (Worker, impl Fn() + use<>, mpsc::Sender<()>) {
    type Pause = (oneshot::Sender<()>, mpsc::Receiver<()>);
    static PAUSE: Mutex<Option<Pause>> = Mutex::new(None);
    let mut workers = built();
    workers.sample = |child| {
        if let Some((reached, release)) = PAUSE.lock().take() {
            reached.send(()).unwrap();
            let _ = release.recv();
        }
        child.peak_memory()
    };
    let worker = workers.start(component).await.unwrap();
    let (reached, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    *PAUSE.lock() = Some((reached, wait));
    ready.await.unwrap();
    let shared = Arc::clone(&worker.shared);
    let expire = move || {
        shared.state.lock().checked = Instant::now().checked_sub(CHECK_LIMIT).unwrap();
    };
    (worker, expire, release)
}

pub(crate) fn control_idle_sample<const SAMPLE: usize>(workers: &mut ExtWorkers) {
    workers.sample = |child| {
        let mut sample = IDLE_SAMPLE[SAMPLE].lock();
        if let Some((fail, ..)) = sample.as_mut()
            && std::mem::take(fail)
        {
            return Some(Err(io::ErrorKind::Other.into()));
        }
        let pause = sample.take();
        drop(sample);
        if let Some((_, reached, release)) = pause {
            let _ = reached.send(());
            let _ = release.recv();
        }
        child.peak_memory()
    };
}
pub(crate) async fn hold_idle_sample(worker: &Worker, sample: usize) -> mpsc::Sender<()> {
    let (reached, ready) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    *IDLE_SAMPLE[sample].lock() = Some((sample == FAILED_SAMPLE, reached, wait));
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    if sample != FAILED_SAMPLE {
        worker.shared.state.lock().checked = Instant::now().checked_sub(CHECK_LIMIT).unwrap();
    }
    release
}

pub(crate) fn idle_output(worker: &mut Worker) -> io::PipeWriter {
    let (reader, writer) = io::pipe().unwrap();
    worker.stdout = ChildStdout::from_std(std::os::fd::OwnedFd::from(reader).into()).unwrap();
    writer
}

pub(crate) fn end_idle(worker: &mut Worker) {
    worker.stdin = None;
}

pub(crate) fn end_during_call(worker: &Worker) -> impl FnOnce(End) + use<> {
    let shared = Arc::clone(&worker.shared);
    move |cause| {
        shared.end(cause);
    }
}

#[cfg(target_os = "linux")]
thread_local! {
    static BUSY: Cell<Option<(std::fs::File, bool)>> = const { Cell::new(None) };
}

#[cfg(target_os = "linux")]
pub(super) fn before_spawn(stop: &CancellationToken) {
    if let Some((file, retry)) = BUSY.take() {
        if retry {
            stop.cancel();
        } else {
            BUSY.set(Some((file, true)));
        }
    }
}

/// Runs in the kill thread of the worker `pid` before its first attempt.
pub(super) fn before_kill(pid: u32) {
    KILLS.lock().push((pid, thread::current().id()));
    while BLOCKS.lock().contains(&pid) {
        thread::sleep(Duration::from_millis(5));
    }
    let mut panics = PANICS.lock();
    if let Some(index) = panics.iter().position(|&one| one == pid) {
        panics.remove(index);
        drop(panics);
        panic!("the kill panics once");
    }
}

/// A shell command that writes `body` as one frame, and `extra` in the same write.
fn print(body: &str, extra: &str) -> String {
    let length = body.len() + 1;
    let (high, low) = (length / 256, length % 256);
    format!("printf '\\000\\000\\{high:03o}\\{low:03o}\\001%s' '{body}{extra}'\n")
}

/// Waits for the first request after the upload, then writes `body` and `extra`.
fn answer(body: &str, extra: &str) -> String {
    format!("/usr/bin/head -c 1 >/dev/null\n{}", print(body, extra))
}

/// A worker that accepts a single chunk and then runs `then`. It copies all
/// input to `<program>.in`.
struct Script {
    dir: tempfile::TempDir,
}

impl Script {
    fn new(then: &str) -> Self {
        Self::for_component(then, b"x")
    }

    fn for_component(then: &str, component: &[u8]) -> Self {
        let mut codec = FrameCodec::with_max_frame_len(MAX_FRAME);
        let digest = HEXLOWER.encode(&Sha256::digest(component));
        let mut body = String::from("#!/bin/sh\n");
        for (id, request) in [
            (
                1,
                json!({"op": "begin", "size": component.len(), "sha256": digest}),
            ),
            (2, json!({"op": "chunk", "data": BASE64.encode(component)})),
            (3, json!({"op": "compile"})),
        ] {
            let request = json!({"id": id, "request": request});
            let mut frame = BytesMut::new();
            let payload = serde_json::to_vec(&request).unwrap().into();
            let request = Frame::new(Codec::Json, payload);
            codec.encode(request, &mut frame).unwrap();
            body += "/usr/bin/head -c ";
            body += &frame.len().to_string();
            body += " >> \"$0.in\"\n";
            body += &print(&format!(r#"{{"id":{id},"reply":{{"ok":true}}}}"#), "");
        }
        let dir = tempfile::tempdir().unwrap();
        let script = Self { dir };
        std::fs::write(script.program(), body + then + "\n").unwrap();
        let mode = std::fs::Permissions::from_mode(0o700);
        std::fs::set_permissions(script.program(), mode).unwrap();
        script
    }

    fn program(&self) -> PathBuf {
        self.dir.path().join("worker")
    }

    /// Blocks until the script has run [`READY`].
    fn wait_until_ready(&self) {
        let start = Instant::now();
        while !self.program().with_extension("ready").exists() {
            assert!(start.elapsed() < LONG, "the script is not ready");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn input(&self) -> usize {
        std::fs::read(self.program().with_extension("in")).map_or(0, |bytes| bytes.len())
    }
}

const SILENT: &str = "exec /bin/sleep 60";
const READY: &str = ": > \"$0.ready\"\n";

pub(super) static INVOKE_SENT: LazyLock<crate::test_gate::Gate<Weak<Shared>>> =
    LazyLock::new(crate::test_gate::Gate::default);

pub(crate) struct SilentInvoke {
    shared: Arc<Shared>,
    deadline: Instant,
    release: oneshot::Sender<()>,
    script: Script,
}

impl SilentInvoke {
    pub(crate) async fn check(self) {
        self.release.send(()).unwrap();
        tokio::time::timeout(LONG, self.shared.stop.cancelled())
            .await
            .unwrap();
        let state = self.shared.state.lock();
        assert_eq!(state.ended, Some(End::TimeLimit));
        assert_eq!(state.deadline, Some(self.deadline));
        drop(state);
        let input = std::fs::read(self.script.program().with_extension("in")).unwrap();
        let frames = String::from_utf8_lossy(&input);
        assert_eq!(frames.matches("\"invoke\"").count(), 1);
    }
}

pub(crate) fn silent_invoke(
    id: fleet_core::SessionId,
) -> (ExtWorkers, impl Future<Output = SilentInvoke>) {
    let open = answer(r#"{"id":4,"reply":{"ok":true}}"#, "");
    let script = Script::for_component(&(open + "exec /bin/cat 3>&1 >> \"$0.in\""), GUEST);
    let (sent, release) = INVOKE_SENT.arm(id);
    (workers(&script.program()), async move {
        let shared = sent.await.unwrap().upgrade().unwrap();
        let deadline = shared.state.lock().deadline.unwrap();
        SilentInvoke {
            shared,
            deadline,
            release,
            script,
        }
    })
}

fn invoke() -> Value {
    json!({"op": "invoke", "scope": {"session": 1, "activation": 1},
        "operation": {"op": "call-tool", "name": "read", "arguments_json": "{}"}})
}

fn open(session: u64) -> Value {
    json!({"op": "open", "scope": {"session": session, "activation": 1}})
}

fn ended(cause: End, may_have_run: bool) -> WorkerError {
    WorkerError::Ended {
        cause,
        may_have_run,
    }
}

fn free(workers: &ExtWorkers) -> (usize, usize) {
    let slots = &workers.slots;
    (
        slots.workers.available_permits(),
        slots.compiles.available_permits(),
    )
}

/// The slots come back only after the confirmed exit.
pub(crate) async fn all_slots_return(workers: &ExtWorkers) {
    let start = Instant::now();
    while free(workers) != (MAX_WORKERS, MAX_COMPILES) && start.elapsed() < LONG {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(free(workers), (MAX_WORKERS, MAX_COMPILES), "slots");

    // The slot can return before the supervisor removes the child entry.
    let deadline = Instant::now() + Duration::from_secs(2);
    while workers.supervisor.live_count() != 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        workers.supervisor.live_count(),
        0,
        "worker processes still in the supervisor"
    );
}

#[tokio::test]
async fn saved_snapshot_replies_check_scope_and_position() {
    let pool = built();
    let component =
        wat::parse_str(include_str!("../../fleet-ext-host/fixtures/state.wat")).unwrap();
    let mut worker = pool.start(&component).await.unwrap();
    let mut request = open(1);
    request["saved"] = json!(true);
    assert_eq!(worker.exchange(&request).await.unwrap()["ok"], true);
    let scope = request["scope"].clone();
    let fetch = json!({"op":"snapshot","scope":scope,"offset":0});
    let mut read = invoke();
    read["operation"]["arguments_json"] = json!(r#"{"same":true}"#);
    assert_eq!(
        worker.exchange(&read).await.unwrap()["output"]["tool"]["Ok"],
        "0"
    );
    assert_eq!(worker.exchange(&fetch).await.unwrap()["data"], "MA==");
    assert_eq!(
        worker
            .exchange(&json!({"op":"close","scope":scope}))
            .await
            .unwrap()["ok"],
        true
    );
    assert_eq!(worker.exchange(&request).await.unwrap()["ok"], true);
    let restore = json!({"op":"restore","scope":scope,"offset":0,"data":"Mw==","last":true});
    assert_eq!(worker.exchange(&restore).await.unwrap()["ok"], true);
    assert_eq!(
        worker.exchange(&invoke()).await.unwrap()["output"]["tool"]["Ok"],
        "4"
    );
    let reply = worker.exchange(&fetch).await.unwrap();
    assert_eq!(
        reply,
        json!({"scope":scope,"offset":0,"data":"NA==","last":true})
    );
    worker.stop().await;
}

#[tokio::test]
async fn saved_replies_must_match_the_scope_offset_and_request() {
    let scope = open(1)["scope"].take();
    let fetch = json!({"op":"snapshot","scope":scope,"offset":0});
    for (id, session, offset) in [(4, 2, 0), (4, 1, STATE_CHUNK), (3, 1, 0)] {
        let frame = json!({"id":id,"reply":{"scope":open(session)["scope"],"offset":offset,"data":"NA==","last":true}});
        let script = Script::new(&(answer(&frame.to_string(), "") + SILENT));
        let pool = workers(&script.program());
        let mut worker = pool.start(b"x").await.unwrap();
        assert_eq!(
            worker.exchange(&fetch).await,
            Err(ended(End::Protocol, false))
        );
        all_slots_return(&pool).await;
    }
}

#[tokio::test]
async fn runs_calls_and_returns_each_slot_once() {
    let workers = built();
    let mut first = workers.start(GUEST).await.unwrap();
    assert_eq!(free(&workers), (1, 1), "the compile slot is back");
    assert_eq!(first.exchange(&open(1)).await.unwrap(), json!({"ok": true}));
    let reply = json!({"output": {"tool": {"Ok": "0"}}, "invalidated": false});
    assert_eq!(first.exchange(&invoke()).await.unwrap(), reply);
    // A valid error reply is not the end of the worker.
    let reply = json!({"error": "scope"});
    assert_eq!(first.exchange(&open(1)).await.unwrap(), reply);

    let second = workers.start(GUEST).await.unwrap();
    assert_eq!(workers.start(GUEST).await.unwrap_err(), WorkerError::Busy);
    first.stop().await;
    drop(second);
    all_slots_return(&workers).await;
}

/// Four stores with full memories fit under the limit of the process.
#[tokio::test]
async fn four_full_stores_fit_under_the_memory_limit() {
    let source = include_str!("../../fleet-ext-host/fixtures/guest.wat");
    let memory = "(memory (export \"memory\") 1)";
    let full = "(memory (export \"memory\") 1024)";
    assert!(source.contains(memory));
    let guest = wat::parse_str(source.replace(memory, full)).unwrap();
    let workers = built();
    let mut worker = workers.start(&guest).await.unwrap();
    for session in 1..=4 {
        let reply = worker.exchange(&open(session)).await.unwrap();
        assert_eq!(reply, json!({"ok": true}), "store {session}");
    }
    assert!(worker.exchange(&invoke()).await.unwrap()["output"].is_object());
    let reaped = worker.shared.child.reap_notification();
    worker.stop().await;
    tokio::time::timeout(LONG, reaped).await.unwrap().unwrap();
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn a_refused_component_ends_the_worker() {
    let workers = built();
    let refused = workers.start(b"not a component").await.unwrap_err();
    assert_eq!(refused, WorkerError::Refused(json!({"error": "compile"})));
    all_slots_return(&workers).await;
}

/// Compiles for several seconds and needs more than the memory limit.
fn heavy() -> Vec<u8> {
    fn leb(mut value: usize) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = u8::try_from(value & 0x7f).unwrap();
            value >>= 7;
            out.push(byte | if value > 0 { 0x80 } else { 0 });
            if value == 0 {
                return out;
            }
        }
    }
    let section = |id: u8, body: &[u8]| [&[id][..], &leb(body.len()), body].concat();
    // (func (param i32) (result i32) local.get 0 (local.get 0 i32.add)* end)
    let code = [
        &[0, 0x20, 0][..],
        &[0x20, 0, 0x6a].repeat(2_500_000),
        &[0x0b],
    ]
    .concat();
    let module = [
        &b"\0asm\x01\0\0\0"[..],
        &section(1, &[1, 0x60, 1, 0x7f, 1, 0x7f]),
        &section(3, &[1, 0]),
        &section(10, &[&[1][..], &leb(code.len()), &code].concat()),
    ]
    .concat();
    let modules = section(1, &module).repeat(2);
    [&b"\0asm\x0d\0\x01\0"[..], &modules].concat()
}

#[tokio::test]
async fn a_long_compile_ends_at_the_time_limit() {
    let mut workers = built();
    workers.start_limit = Duration::from_millis(1500);
    let begin = Instant::now();
    let error = workers.start(&heavy()).await.unwrap_err();
    assert_eq!(error, ended(End::TimeLimit, false));
    assert!(begin.elapsed() < Duration::from_secs(4));
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn a_large_compile_ends_at_the_memory_limit() {
    let mut workers = built();
    workers.start_limit = Duration::from_secs(60);
    let error = workers.start(&heavy()).await.unwrap_err();
    // Linux can refuse the memory first. The worker then ends by itself.
    let causes = [
        ended(End::MemoryLimit, false),
        ended(End::WorkerEnded, false),
        // On Linux both are right: the memory cannot be read while the worker ends.
        ended(End::Unsupervised, false),
    ];
    let last = if cfg!(target_os = "macos") { 1 } else { 3 };
    assert!(causes[..last].contains(&error), "{error:?}");
    all_slots_return(&workers).await;
}

/// No worker gets input unless its watchdog runs and made a good check.
#[tokio::test]
async fn nothing_starts_without_a_running_watchdog() {
    let samples: [Sample; 4] = [
        |_| panic!("the watchdog dies"),
        |_| Some(Err(io::ErrorKind::Other.into())),
        |_| Some(Ok(MAX_PROCESS_MEMORY)),
        |child| {
            thread::sleep(Duration::from_secs(1));
            child.peak_memory()
        },
    ];
    for (index, sample) in samples.into_iter().enumerate() {
        let script = Script::new(SILENT);
        let mut workers = workers(&script.program());
        workers.start_limit = Duration::from_millis(500);
        workers.sample = sample;
        workers.start(b"x").await.unwrap_err();
        all_slots_return(&workers).await;
        assert_eq!(script.input(), 0, "sample {index}");
    }
}

#[tokio::test]
async fn a_launch_that_ends_too_late_is_stopped_without_input() {
    let script = Script::new(SILENT);
    let mut workers = workers(&script.program());
    workers.start_limit = Duration::ZERO;
    let error = workers.start(b"x").await.unwrap_err();
    assert_eq!(error, ended(End::TimeLimit, false));
    all_slots_return(&workers).await;
    assert_eq!(script.input(), 0);
}

#[tokio::test]
async fn an_exchange_without_a_reply_ends_at_its_limit() {
    for (request, may_have_run) in [(open(1), false), (invoke(), true)] {
        let script = Script::new(SILENT);
        let workers = workers(&script.program());
        let mut worker = workers.start(b"x").await.unwrap();
        let begin = Instant::now();
        let error = worker.exchange(&request).await.unwrap_err();
        assert_eq!(error, ended(End::TimeLimit, may_have_run));
        assert!((3..5).contains(&begin.elapsed().as_secs()));
        // The first cause stays, and nothing is sent any more.
        let error = worker.exchange(&invoke()).await.unwrap_err();
        assert_eq!(error, ended(End::TimeLimit, false));
        all_slots_return(&workers).await;
    }
}

#[test]
fn a_long_gap_is_judged_before_the_new_check_is_stored() {
    let start = Instant::now();
    let mut state = State {
        ended: None,
        deadline: Some(start + LONG),
        checked: start,
        memory_retry: false,
        stop: CancellationToken::new(),
    };
    let almost = start + CHECK_LIMIT / 2;
    assert_eq!(state.check(almost), None);
    let late = almost + CHECK_LIMIT;
    assert_eq!(state.check(late), Some(End::Unsupervised));
    // A later good check does not clear the failure.
    assert_eq!(state.check(late), Some(End::Unsupervised));
}

static STALL: AtomicBool = AtomicBool::new(false);

/// The answer does not wait for the signal gate, and a later good check does not
/// clear the failure. The kill follows when the gate is free.
#[tokio::test]
async fn a_watchdog_that_holds_the_gate_does_not_hold_the_answer() {
    let script = Script::new(SILENT);
    let mut workers = workers(&script.program());
    workers.sample = |child| {
        if STALL.swap(false, Ordering::Relaxed) {
            child.hold_gate(|| thread::sleep(Duration::from_secs(5)));
        }
        child.peak_memory()
    };
    let mut worker = workers.start(b"x").await.unwrap();
    STALL.store(true, Ordering::Relaxed);
    while STALL.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let begin = Instant::now();
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Unsupervised, true));
    assert!(begin.elapsed() < Duration::from_secs(3));
    assert_eq!(free(&workers).0, MAX_WORKERS - 1, "the worker still lives");
    all_slots_return(&workers).await;
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Unsupervised, false));
}

static ENDING_CHECKS: AtomicUsize = AtomicUsize::new(0);

/// The read fails while the child ends, and the exit is confirmed after that.
#[tokio::test]
async fn a_failed_check_of_an_ending_worker_is_not_the_cause() {
    let wait = "while [ ! -e \"$0.go\" ]; do /bin/sleep 0.01; done; exit 0";
    let script = Script::new(wait);
    let mut workers = workers(&script.program());
    workers.sample = |child| {
        if ENDING_CHECKS.fetch_add(1, Ordering::Relaxed) != 1 {
            return child.peak_memory();
        }
        while child.peak_memory().is_some() {
            thread::sleep(Duration::from_millis(1));
        }
        Some(Err(io::ErrorKind::Other.into()))
    };
    let mut worker = workers.start(b"x").await.unwrap();
    std::fs::write(script.program().with_extension("go"), "").unwrap();
    all_slots_return(&workers).await;
    // Give the watchdog time to record its cause first.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::WorkerEnded, false));
}

#[tokio::test]
async fn a_dropped_exchange_ends_the_worker() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let mut worker = workers.start(b"x").await.unwrap();
    let wait = Duration::from_millis(100);
    let request = invoke();
    let exchange = tokio::time::timeout(wait, worker.exchange(&request)).await;
    assert!(exchange.is_err());
    all_slots_return(&workers).await;
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Stopped, false));
}

#[tokio::test]
async fn unrequested_output_never_becomes_a_reply() {
    let script = Script::new(&format!("/bin/sleep 0.2; printf x\n{READY}{SILENT}"));
    let workers = workers(&script.program());
    // The byte can also come together with the last reply of the start.
    let error = match workers.start(b"x").await {
        Ok(mut worker) => {
            script.wait_until_ready();
            worker.exchange(&invoke()).await.unwrap_err()
        }
        Err(error) => error,
    };
    assert_eq!(error, ended(End::Protocol, false));
    all_slots_return(&workers).await;
}

#[test]
fn a_byte_between_output_checks_is_a_protocol_error() {
    use std::io::Write as _;

    let (reader, mut writer) = std::io::pipe().unwrap();
    assert_eq!(rustix::io::ioctl_fionread(&reader).unwrap(), 0);
    writer.write_all(b"x").unwrap();
    assert_eq!(poll_output(&reader), Err(End::Protocol));
    drop(writer);
    assert_eq!(poll_output(&reader), Err(End::Protocol));
}

#[tokio::test]
async fn a_bad_reply_or_a_closed_pipe_ends_a_living_worker() {
    let frame = "printf '\\000\\000\\000\\002\\001x'";
    for (then, cause) in [
        (
            format!("/usr/bin/head -c 1 >/dev/null; {frame}; {SILENT}"),
            End::Protocol,
        ),
        (
            format!("/usr/bin/head -c 1 >/dev/null; {SILENT} >&-"),
            End::WorkerEnded,
        ),
        (
            "/usr/bin/head -c 1 >/dev/null; exit 0".into(),
            End::WorkerEnded,
        ),
    ] {
        let script = Script::new(&then);
        let workers = workers(&script.program());
        let mut worker = workers.start(b"x").await.unwrap();
        let error = worker.exchange(&open(1)).await.unwrap_err();
        assert_eq!(error, ended(cause, false), "{then}");
        all_slots_return(&workers).await;
    }
}

#[tokio::test]
async fn a_daemon_stop_ends_a_worker_and_refuses_the_next_start() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let mut worker = workers.start(b"x").await.unwrap();
    workers.stop.cancel();
    all_slots_return(&workers).await;
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Stopped, false));
    let error = workers.start(b"x").await.unwrap_err();
    assert_eq!(error, ended(End::Stopped, false));
}

#[tokio::test]
async fn an_earlier_worker_that_may_live_blocks_a_start() {
    let script = Script::new(SILENT);
    for (label, blocked) in [(WORKER, true), ("acp:other", false)] {
        let file = script.dir.path().join("children.json");
        let pid = std::process::id();
        let children = json!({"version": 1, "children": [OrphanRecord::for_pid(pid, pid, label)]});
        std::fs::write(&file, children.to_string()).unwrap();
        let supervisor = Supervisor::with_config(SupervisorConfig {
            orphans: Some(OrphanRegistry::open(&file).unwrap()),
            ..SupervisorConfig::default()
        });
        let program = script.program();
        let workers = ExtWorkers::new(supervisor, CancellationToken::new(), program).unwrap();
        let error = workers.start(b"x").await.err();
        assert_eq!(error, blocked.then_some(WorkerError::EarlierWorker));
        all_slots_return(&workers).await;
    }
}

#[test]
fn a_missing_worker_has_no_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(WORKER);
    for link in [false, true] {
        if link {
            std::os::unix::fs::symlink("/bin/sh", &path).unwrap();
        }
        let supervisor = Supervisor::new();
        assert!(ExtWorkers::new(supervisor, CancellationToken::new(), path.clone()).is_err());
    }
}

#[tokio::test]
async fn each_start_checks_the_worker_again_after_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(WORKER);
    std::fs::write(&path, b"#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let workers = workers(&path);
    let saved = dir.path().join("saved");
    std::fs::rename(&path, &saved).unwrap();
    for link in [false, true] {
        if link {
            std::os::unix::fs::symlink(&saved, &path).unwrap();
        }
        let error = workers.start(b"x").await.err();
        assert_eq!(spawned(&workers), 0);
        assert_eq!(error, Some(WorkerError::Start));
        assert_eq!(free(&workers), (MAX_WORKERS, MAX_COMPILES));
    }
}

const TAKEN: &str = r#"{"id":4,"reply":{"output":{"tool":{"Ok":"0"}},"invalidated":false}}"#;

fn taken() -> Value {
    json!({"output": {"tool": {"Ok": "0"}}, "invalidated": false})
}

/// The same ready reply is taken only if nothing is due.
#[test]
fn an_end_that_is_due_wins_over_a_ready_reply() {
    let now = Instant::now();
    let good = || State {
        ended: None,
        deadline: Some(now + LONG),
        checked: now,
        memory_retry: false,
        stop: CancellationToken::new(),
    };
    let mut state = good();
    assert_eq!(state.take(|| Ok("reply")), Ok("reply"));
    assert_eq!(state.ended, None, "a taken reply ends nothing");
    state.stop.cancel();
    let next = state.take(|| -> Result<(), End> { panic!("the reply was looked at") });
    assert_eq!(next, Err(End::Stopped));
    assert_eq!(
        good().take(|| Err::<(), _>(End::Protocol)),
        Err(End::Protocol)
    );
    let past = now.checked_sub(CHECK_LIMIT).unwrap();
    let stopped = good();
    stopped.stop.cancel();
    for (mut state, cause) in [
        (
            State {
                ended: Some(End::MemoryLimit),
                ..good()
            },
            End::MemoryLimit,
        ),
        (
            State {
                deadline: Some(now),
                ..good()
            },
            End::TimeLimit,
        ),
        (
            State {
                checked: past,
                ..good()
            },
            End::Unsupervised,
        ),
        (stopped, End::Stopped),
    ] {
        let looked = state.take(|| -> Result<(), End> { panic!("the reply was looked at") });
        assert_eq!(looked, Err(cause));
        assert_eq!(state.ended, Some(cause), "the end stays");
    }
}

/// Polls the exchange once, blocks the runtime until the script is ready and for
/// `block`, then lets it go on. Everything that is due then waits together.
async fn exchange_after(
    worker: &mut Worker,
    script: &Script,
    block: Duration,
) -> Result<Value, WorkerError> {
    let request = invoke();
    let blocked = async {
        script.wait_until_ready();
        thread::sleep(block);
    };
    tokio::join!(biased; worker.exchange(&request), blocked).0
}

#[tokio::test]
async fn a_reply_that_waits_past_the_limit_is_not_taken() {
    let script = Script::new(&(answer(TAKEN, "") + READY + SILENT));
    let workers = workers(&script.program());
    let mut worker = workers.start(b"x").await.unwrap();
    let error = exchange_after(&mut worker, &script, EXCHANGE_LIMIT + WATCH_INTERVAL).await;
    assert_eq!(error.unwrap_err(), ended(End::TimeLimit, true));
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn a_reply_taken_before_the_end_stays_valid() {
    let script = Script::new(&(answer(TAKEN, "") + READY + SILENT));
    let workers = workers(&script.program());
    let mut worker = workers.start(b"x").await.unwrap();
    let reply = exchange_after(&mut worker, &script, Duration::ZERO).await;
    workers.stop.cancel();
    assert_eq!(reply.unwrap(), taken());
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Stopped, false));
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn output_after_a_reply_is_a_failure() {
    for (then, cause) in [
        (answer(TAKEN, "x") + READY + SILENT, End::Protocol),
        (
            answer(TAKEN, "") + "exec >&-\n" + READY + SILENT,
            End::WorkerEnded,
        ),
    ] {
        let script = Script::new(&then);
        let workers = workers(&script.program());
        let mut worker = workers.start(b"x").await.unwrap();
        let error = exchange_after(&mut worker, &script, Duration::ZERO).await;
        assert_eq!(error.unwrap_err(), ended(cause, true), "{then}");
        all_slots_return(&workers).await;
    }
}

#[test]
fn only_the_expected_shapes_count() {
    let large = json!({"error": "trap", "message": "m", "invalidated": true});
    let ok = json!({"ok": true});
    let scope = json!({"error": "scope"});
    for (op, good) in [
        ("invoke", [&taken(), &large, &scope]),
        ("open", [&ok, &ok, &scope]),
    ] {
        for reply in good {
            assert!(expected(&json!(op), reply), "{op} {reply}");
        }
    }
    for (op, bad) in [
        ("invoke", ok.clone()),
        ("invoke", json!({"output": 1})),
        ("invoke", json!({"output": 1, "invalidated": "no"})),
        ("invoke", json!({"output": 1, "invalidated": true, "x": 1})),
        ("invoke", json!({"error": "trap", "output": 1})),
        (
            "invoke",
            json!({"error": "scope", "message": "m", "invalidated": true}),
        ),
        ("open", taken()),
        ("open", large),
        ("open", json!({"ok": false})),
        ("open", json!({"ok": true, "error": "scope"})),
        ("open", json!({"error": "other"})),
        ("open", json!({"error": ""})),
        ("open", json!({"error": 1})),
        ("open", json!({})),
        ("open", json!([true])),
        ("open", json!("ok")),
    ] {
        assert!(!expected(&json!(op), &bad), "{op} {bad}");
    }
}

#[tokio::test]
async fn a_reply_needs_the_id_of_its_request() {
    let id = |id: u32| answer(&TAKEN.replacen('4', &id.to_string(), 1), "");
    let array = r#"[4,{"output":{"tool":{"Ok":"0"}},"invalidated":false}]"#;
    let other_codec = id(4).replacen("\\001%s", "\\002%s", 1);
    for (then, good) in [
        (id(4), true),
        (id(3), false),
        (id(5), false),
        (answer(array, ""), false),
        (other_codec, false),
    ] {
        let script = Script::new(&(then.clone() + SILENT));
        let workers = workers(&script.program());
        let mut worker = workers.start(b"x").await.unwrap();
        let result = worker.exchange(&invoke()).await;
        let expected = if good {
            Ok(taken())
        } else {
            Err(ended(End::Protocol, true))
        };
        assert_eq!(result, expected, "{then}");
        drop(worker);
        all_slots_return(&workers).await;
    }
}

/// The caller sees the reply. The worker ends after it.
#[tokio::test]
async fn a_protocol_error_is_taken_and_then_ends_the_worker() {
    let body = r#"{"id":4,"reply":{"error":"protocol"}}"#;
    let script = Script::new(&(answer(body, "") + SILENT));
    let workers = workers(&script.program());
    let mut worker = workers.start(b"x").await.unwrap();
    let reply = worker.exchange(&invoke()).await;
    assert_eq!(reply, Ok(json!({"error": "protocol"})));
    all_slots_return(&workers).await;
    let error = worker.exchange(&invoke()).await.unwrap_err();
    assert_eq!(error, ended(End::Protocol, false));
}

#[tokio::test]
async fn a_cancelled_launch_is_killed_at_once() {
    let script = Script::new(SILENT);
    let mut workers = workers(&script.program());
    workers.sample = |child| {
        thread::sleep(Duration::from_secs(4));
        child.peak_memory()
    };
    let started = async {
        while workers.supervisor.spawned_total() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        _ = workers.start(b"x") => panic!("the start ended before the cancel"),
        () = started => {}
    }
    // Without the cancel, only the rule for a missing check ends it, after 2 seconds.
    let begin = Instant::now();
    all_slots_return(&workers).await;
    assert!(
        begin.elapsed() < CHECK_LIMIT * 3 / 4,
        "{:?}",
        begin.elapsed()
    );
    assert_eq!(
        workers.supervisor.spawned_total(),
        1,
        "the process had started"
    );
    assert_eq!(script.input(), 0);
}

/// Row 2 in the state before the process: nothing is spawned, the slots come back.
#[tokio::test]
async fn a_launch_that_is_cancelled_or_late_spawns_nothing() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    for late in [false, true] {
        let (spec, stop) = (SpawnSpec::new(&workers.program), CancellationToken::new());
        let deadline = Instant::now() + if late { Duration::ZERO } else { LONG };
        if !late {
            stop.cancel();
        }
        let slots = workers.slots.take(None).unwrap();
        assert!(launch(&workers, &spec, slots, stop, deadline).is_none());
        assert_eq!(workers.supervisor.spawned_total(), 0, "late: {late}");
        assert_eq!(free(&workers), (MAX_WORKERS, MAX_COMPILES));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_cancel_before_the_spawn_retry_starts_no_process() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let spec = SpawnSpec::new(&workers.program);
    let stop = CancellationToken::new();
    let slots = workers.slots.take(None).unwrap();
    let busy = std::fs::OpenOptions::new()
        .write(true)
        .open(script.program())
        .unwrap();
    BUSY.set(Some((busy, false)));
    let worker = launch(&workers, &spec, slots, stop.clone(), Instant::now() + LONG);
    drop(worker);
    all_slots_return(&workers).await;
    assert!(
        stop.is_cancelled(),
        "the supervisor did not retry the spawn"
    );
    assert_eq!(workers.supervisor.spawned_total(), 0);
}

/// The kill thread is held, so only the direct kill of the panic path can end it.
#[tokio::test]
async fn an_end_in_a_panic_kills_without_the_kill_thread() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let worker = workers.start(b"x").await.unwrap();
    let pid = worker.shared.child.pid();
    BLOCKS.lock().push(pid);
    let shared = Arc::clone(&worker.shared);
    let panicked = thread::spawn(move || {
        let _guard = EndOnDrop(shared, Some(End::Stopped));
        panic!("the owner panics");
    });
    assert!(panicked.join().is_err());
    let exit = tokio::time::timeout(LONG, worker.shared.child.wait()).await;
    BLOCKS.lock().retain(|one| *one != pid);
    assert!(exit.is_ok(), "the panic path did not kill");
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn without_a_kill_thread_no_process_starts() {
    let script = Script::new(SILENT);
    let mut workers = workers(&script.program());
    workers.start_kill_thread = |_| Err(io::ErrorKind::WouldBlock.into());
    assert_eq!(workers.start(b"x").await.unwrap_err(), WorkerError::Start);
    assert_eq!(workers.supervisor.spawned_total(), 0);
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn all_ends_share_one_kill_thread_also_after_a_panic() {
    for panics in [false, true] {
        let script = Script::new(SILENT);
        let workers = workers(&script.program());
        let worker = workers.start(b"x").await.unwrap();
        let pid = worker.shared.child.pid();
        if panics {
            PANICS.lock().push(pid);
        }
        for _ in 0..20 {
            assert_eq!(worker.shared.end(End::Stopped), End::Stopped);
        }
        workers.stop.cancel();
        drop(worker);
        all_slots_return(&workers).await;
        let kills = KILLS.lock();
        let threads: Vec<_> = kills.iter().filter(|(one, _)| *one == pid).collect();
        assert_eq!(threads.len(), if panics { 2 } else { 1 });
        assert!(
            threads.iter().all(|kill| kill.1 == threads[0].1),
            "one thread"
        );
    }
}

#[tokio::test]
async fn an_end_in_a_panic_does_not_wait_for_the_gate() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let worker = workers.start(b"x").await.unwrap();
    let (held, wait) = mpsc::channel();
    let holder = Arc::clone(&worker.shared);
    let holder = thread::spawn(move || {
        holder.child.hold_gate(|| {
            held.send(()).unwrap();
            thread::sleep(Duration::from_secs(3));
        });
    });
    wait.recv().unwrap();
    let begin = Instant::now();
    let shared = Arc::clone(&worker.shared);
    let panicked = thread::spawn(move || {
        let _guard = EndOnDrop(shared, Some(End::Stopped));
        panic!("the owner panics");
    });
    assert!(panicked.join().is_err());
    assert!(
        begin.elapsed() < Duration::from_secs(2),
        "it waited for the gate"
    );
    holder.join().unwrap();
    all_slots_return(&workers).await;
}

#[test]
fn the_kill_slows_down_and_logs_a_worker_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    let subscriber = tracing_subscriber::fmt()
        .with_writer(std::fs::File::create(&path).unwrap())
        .with_ansi(false)
        .finish();
    let log = || std::fs::read_to_string(&path).unwrap();
    tempfile::keep_log_lines();
    tracing::subscriber::with_default(subscriber, || {
        let mut reported = false;
        let mut elapsed = Duration::ZERO;
        let mut last = Duration::ZERO;
        while elapsed < KILL_PAUSE * 2 {
            let pause = pace(123, &mut reported, elapsed);
            assert!(pause >= last && pause >= WATCH_INTERVAL && pause <= KILL_PAUSE);
            elapsed += pause;
            last = pause;
        }
        assert_eq!(last, KILL_PAUSE);
        let limit = Duration::from_secs(30);
        pace(123, &mut reported, Duration::new(29, 999_999_999));
        assert_eq!(log(), "");
        pace(123, &mut reported, limit);
        assert!(log().contains("extension worker does not end"));
        pace(123, &mut reported, limit * 2);
        let output = log();
        assert_eq!(output.lines().count(), 1);
        assert!(output.contains("pid=123"));
    });
}

#[tokio::test]
async fn stop_requests_a_kill_at_one_second_when_the_worker_ignores_eof() {
    use std::os::unix::process::ExitStatusExt as _;

    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let worker = workers.start(b"x").await.unwrap();
    let shared = Arc::clone(&worker.shared);
    tokio::time::pause();
    let mut stop = Box::pin(worker.stop());
    assert!(futures::poll!(&mut stop).is_pending());
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(futures::poll!(&mut stop).is_pending());
    assert_eq!(shared.judge(), None);
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(futures::poll!(&mut stop).is_ready());
    assert_eq!(shared.judge(), Some(End::Stopped));
    tokio::time::resume();
    let status = tokio::time::timeout(LONG, shared.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.signal(), Some(9));
    all_slots_return(&workers).await;
}

#[tokio::test]
async fn a_locked_signal_gate_does_not_stop_the_kill_report_clock() {
    let script = Script::new(SILENT);
    let workers = workers(&script.program());
    let worker = workers.start(b"x").await.unwrap();
    let (attempt, observed) = mpsc::channel();
    ATTEMPTS.lock().push((worker.shared.child.pid(), attempt));
    let mut advanced = false;
    worker.shared.child.hold_gate(|| {
        worker.shared.end(End::Stopped);
        advanced = observed.recv_timeout(Duration::from_secs(5)).is_ok();
        assert_eq!(free(&workers), (1, 1));
    });
    all_slots_return(&workers).await;
    assert!(advanced, "the kill thread waited for the signal gate");
}
