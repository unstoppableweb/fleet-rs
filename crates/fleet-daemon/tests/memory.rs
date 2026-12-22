//! What a session costs in heap (ARCHITECTURE section 12: 64 KiB per session on
//! top of 100 MiB; `docs/perf/scale.md`, "Per-session memory").
//!
//! A counting global allocator measures the bytes the daemon holds live, in
//! process, before and after N fake sessions are created, run one streamed turn
//! and are parked. `fleet bench sessions` measures RSS from outside, which
//! adds allocator retention and fragmentation; this measures what the code
//! itself keeps, per phase and per allocation size, so a regression shows up
//! as a number and a size class, not as a vague slope.
//!
//! Run with output: `cargo test -p fleet-daemon --test memory --release -- --nocapture`.

#![expect(
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_wrap,
    reason = "measurement test"
)]

#[path = "common/wait.rs"]
mod wait;

use crate::test_tempdir as tempfile;

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, HarnessRef, SessionState};
use fleet_daemon::config::Limits;
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::secrets::sealed::VaultKeys;
use fleet_daemon::{DaemonConfig, DriverRegistry, Paths};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::request::CreateSession;
use tokio::sync::mpsc;

// ---- the counting allocator ---------------------------------------------------

/// Live bytes and live allocation counts, in total and per power-of-two size class.
struct Counting;

const CLASSES: usize = 24;
static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static LIVE_ALLOCS: AtomicI64 = AtomicI64::new(0);
static CLASS_COUNT: [AtomicI64; CLASSES] = [const { AtomicI64::new(0) }; CLASSES];
static CLASS_BYTES: [AtomicI64; CLASSES] = [const { AtomicI64::new(0) }; CLASSES];

/// Exact sizes of allocations of at least [`EXACT_FROM`] bytes, in a small
/// open-addressed table (no allocation inside the allocator): the size
/// identifies the owner (a task cell, a channel block) better than a class.
const EXACT_FROM: usize = 512;
const EXACT_SLOTS: usize = 512;
static EXACT_SIZE: [AtomicUsize; EXACT_SLOTS] = [const { AtomicUsize::new(0) }; EXACT_SLOTS];
static EXACT_COUNT: [AtomicI64; EXACT_SLOTS] = [const { AtomicI64::new(0) }; EXACT_SLOTS];

fn record_exact(size: usize, sign: i64) {
    if size < EXACT_FROM {
        return;
    }
    let mut at = size.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    for _ in 0..EXACT_SLOTS {
        at %= EXACT_SLOTS;
        match EXACT_SIZE[at].compare_exchange(0, size, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => {
                EXACT_COUNT[at].fetch_add(sign, Ordering::Relaxed);
                return;
            }
            Err(found) if found == size => {
                EXACT_COUNT[at].fetch_add(sign, Ordering::Relaxed);
                return;
            }
            Err(_) => at += 1,
        }
    }
}

fn exact_snapshot() -> Vec<(usize, i64)> {
    (0..EXACT_SLOTS)
        .map(|i| {
            (
                EXACT_SIZE[i].load(Ordering::Relaxed),
                EXACT_COUNT[i].load(Ordering::Relaxed),
            )
        })
        .filter(|&(size, _)| size != 0)
        .collect()
}

fn class_of(size: usize) -> usize {
    size.max(1).bit_width() as usize % CLASSES
}

/// Stack traces of a few allocations of chosen exact sizes (set in
/// `FLEET_MEM_TRACE`, e.g. `640,880`), to find who owns an unexplained size.
static TRACING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static TRACE_SIZES: std::sync::Mutex<Vec<usize>> = std::sync::Mutex::new(Vec::new());
static TRACES: std::sync::Mutex<Vec<(usize, std::backtrace::Backtrace)>> =
    std::sync::Mutex::new(Vec::new());

thread_local! {
    static IN_TRACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn maybe_trace(size: usize) {
    if !TRACING.load(Ordering::Relaxed) || IN_TRACE.with(std::cell::Cell::get) {
        return;
    }
    IN_TRACE.with(|f| f.set(true));
    let wanted = TRACE_SIZES.lock().is_ok_and(|s| s.contains(&size));
    if wanted
        && let Ok(mut traces) = TRACES.lock()
        && traces.iter().filter(|t| t.0 == size).count() < 2
    {
        traces.push((size, std::backtrace::Backtrace::force_capture()));
    }
    IN_TRACE.with(|f| f.set(false));
}

fn record(size: usize, sign: i64) {
    if sign > 0 {
        maybe_trace(size);
    }
    let delta = size as i64 * sign;
    LIVE_BYTES.fetch_add(delta, Ordering::Relaxed);
    LIVE_ALLOCS.fetch_add(sign, Ordering::Relaxed);
    record_exact(size, sign);
    let class = class_of(size);
    CLASS_COUNT[class].fetch_add(sign, Ordering::Relaxed);
    CLASS_BYTES[class].fetch_add(delta, Ordering::Relaxed);
}

// SAFETY: every method forwards to `System` with the caller's arguments and
// only adds relaxed atomic counting around it.
#[expect(unsafe_code, reason = "a counting global allocator")]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            record(layout.size(), 1);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unchanged.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record(layout.size(), 1);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded unchanged; `ptr` came from this allocator.
        unsafe { System.dealloc(ptr, layout) };
        record(layout.size(), -1);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: forwarded unchanged; `ptr` came from this allocator.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            record(layout.size(), -1);
            record(new_size, 1);
        }
        new
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

#[derive(Clone)]
struct Snapshot {
    exact: Vec<(usize, i64)>,
    bytes: i64,
    allocs: i64,
    class_count: [i64; CLASSES],
    class_bytes: [i64; CLASSES],
}

fn snapshot() -> Snapshot {
    Snapshot {
        exact: exact_snapshot(),
        bytes: LIVE_BYTES.load(Ordering::Relaxed),
        allocs: LIVE_ALLOCS.load(Ordering::Relaxed),
        class_count: std::array::from_fn(|i| CLASS_COUNT[i].load(Ordering::Relaxed)),
        class_bytes: std::array::from_fn(|i| CLASS_BYTES[i].load(Ordering::Relaxed)),
    }
}

/// Prints what changed between two snapshots, per session, by size class.
fn report(phase: &str, from: &Snapshot, to: &Snapshot, sessions: usize, bus_journal_bytes: i64) {
    let n = sessions as f64;
    let bytes = to.bytes - from.bytes;
    println!(
        "{phase:<28} {:>9.0} B/session  ({:.1} allocations/session; bus journal holds {:.1} B/session of it)",
        bytes as f64 / n,
        (to.allocs - from.allocs) as f64 / n,
        bus_journal_bytes as f64 / n,
    );
    // The exact sizes (>= 512 B) that changed by at least one allocation per
    // 100 sessions.
    let mut changed: Vec<(usize, f64)> = to
        .exact
        .iter()
        .map(|&(size, count)| {
            let before = from.exact.iter().find(|e| e.0 == size).map_or(0, |e| e.1);
            (size, (count - before) as f64 / n)
        })
        .filter(|&(_, per)| per.abs() >= 0.01)
        .collect();
    changed.sort_by_key(|&(size, _)| std::cmp::Reverse(size));
    for (size, per) in changed {
        println!(
            "      exactly {size:>7} B x {per:>6.2}/session = {:>8.0} B/session",
            per * size as f64
        );
    }
    for class in 0..CLASSES {
        let count = to.class_count[class] - from.class_count[class];
        let class_bytes = to.class_bytes[class] - from.class_bytes[class];
        // Only classes that matter: at least 1% of the phase or 200 B/session.
        if class_bytes.abs() as f64 / n >= 200.0 || (bytes != 0 && class_bytes * 100 >= bytes) {
            println!(
                "    alloc size {:>7}..{:<7} {:>8.2} allocs/session {:>9.0} B/session",
                1usize << class.saturating_sub(1),
                (1usize << class) - 1,
                count as f64 / n,
                class_bytes as f64 / n,
            );
        }
    }
}

// ---- the rig --------------------------------------------------------------------

/// Session counts of the two runs whose difference is the per-session cost.
const SMALL: usize = 500;
const LARGE: usize = 1_500;

fn create_req(cwd: &Path, agent: &str) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: Some(agent.into()),
        },
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        initial_prompt: None,
        no_endpoint: true,
        disable_native_subagents: None,
        reasoning_effort: None,
        plugins: Some(Vec::new()),
        disabled_skills: Vec::new(),
    }
}

async fn settle() {
    // Let spawned tasks run to their first await and freed buffers return.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Live heap after each phase of one run, relative to the run's start.
struct Run {
    sessions: usize,
    created: i64,
    streamed: i64,
    parked: i64,
    detail: [Snapshot; 4],
}

/// Opens a daemon, creates `n` bench-shaped fake sessions, streams one turn in
/// each, then parks them all.
async fn run(n: usize) -> Run {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let supervisor = Supervisor::new();
    let drivers = DriverRegistry::new().with(Arc::new(
        FakeDriver::new(FakeConfig::default()).with_supervisor(supervisor.clone()),
    ));
    let config = DaemonConfig {
        limits: Limits {
            max_live_sessions: u32::try_from(n).unwrap(),
            max_starting: 16,
            idle_park_after: Duration::from_hours(1),
            ..Limits::default()
        }
        .into(),
        fetch_interval: Duration::from_hours(24),
        vault_keys: VaultKeys::Ephemeral,
        ..DaemonConfig::default()
    };
    let kernel =
        fleet_daemon::test_support::open(Paths::new(home.path()), config, drivers, supervisor)
            .await
            .unwrap();
    let (turn_signal_sender, _turn_signal_receiver) = mpsc::channel(1_024);
    kernel
        .sessions
        .turn_signal_tap()
        .install(Some(turn_signal_sender));
    let ctx = RequestCtx::internal();
    settle().await;
    let base = snapshot();
    if let Ok(list) = std::env::var("FLEET_MEM_TRACE") {
        *TRACE_SIZES.lock().unwrap() = list.split(',').filter_map(|s| s.parse().ok()).collect();
        TRACING.store(true, Ordering::Relaxed);
    }

    // The bench's session: 50 durable stamped upserts per turn.
    let agent = "fake:chunks=50,interval_ms=20,live=1,stamp=1";
    let mut ids: Vec<SessionId> = Vec::with_capacity(n);
    for _ in 0..n {
        let s = kernel
            .sessions
            .create(&ctx, create_req(cwd.path(), agent))
            .await
            .unwrap();
        ids.push(s.id);
    }
    settle().await;
    TRACING.store(false, Ordering::Relaxed);
    let created = snapshot();
    for (size, trace) in TRACES.lock().unwrap().iter() {
        println!("--- allocation of {size} B:");
        for line in format!("{trace}").lines() {
            if line.contains("fleet") || line.contains("tokio::sync") || line.contains("alloc::") {
                println!("    {}", line.trim());
            }
        }
    }

    // One streamed turn each (294-byte prompt = exactly 50 chunks).
    let prompt = "x".repeat(294);
    for id in &ids {
        kernel
            .sessions
            .send_turn(&ctx, *id, TurnInput::text(&prompt))
            .await
            .unwrap();
    }
    // Zero running is also true before accepted turns have started.
    wait::wait_for_within(
        "all streamed turns ended",
        Duration::from_secs(120),
        || async {
            (kernel.sessions.stats().turns_ended >= n as u64
                && kernel.sessions.counters().running == 0)
                .then_some(())
        },
    )
    .await;
    settle().await;
    let streamed = snapshot();

    for id in &ids {
        kernel.sessions.park(*id).await.unwrap();
    }
    settle().await;
    let parked = snapshot();
    for id in ids.iter().take(10) {
        assert!(matches!(
            kernel.sessions.get(*id).await.unwrap().state,
            SessionState::Parked
        ));
    }
    let run = Run {
        sessions: n,
        created: created.bytes - base.bytes,
        streamed: streamed.bytes - base.bytes,
        parked: parked.bytes - base.bytes,
        detail: [base, created, streamed, parked],
    };
    kernel.shutdown().await;
    run
}

/// Bytes per session from the difference of two runs: the bounded pools both
/// runs fill (the bus journal holds 16,384 events however many sessions made
/// them) cancel out.
fn slope(small: i64, large: i64) -> f64 {
    (large - small) as f64 / (LARGE - SMALL) as f64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_session_heap_is_within_budget() {
    let small = run(SMALL).await;
    let large = run(LARGE).await;
    let [base, created, streamed, parked] = &large.detail;

    println!();
    println!(
        "size_of: HarnessEvent {} EventKind {} Item {} SessionEvent {} EventBody {} Session {}",
        std::mem::size_of::<fleet_harness::HarnessEvent>(),
        std::mem::size_of::<fleet_core::event::EventKind>(),
        std::mem::size_of::<fleet_core::event::Item>(),
        std::mem::size_of::<fleet_core::SessionEvent>(),
        std::mem::size_of::<fleet_protocol::event::EventBody>(),
        std::mem::size_of::<fleet_core::model::Session>(),
    );
    println!("detail of the {} session run:", large.sessions);
    report("create (live, idle)", base, created, large.sessions, 0);
    report("one streamed turn", created, streamed, large.sessions, 0);
    report("parked", streamed, parked, large.sessions, 0);

    let live_idle = slope(small.created, large.created);
    let live_streamed = slope(small.streamed, large.streamed);
    let parked_slope = slope(small.parked, large.parked);
    println!();
    println!(
        "per session, from the slope between {SMALL} and {LARGE} sessions (journal and other pools cancel):"
    );
    println!("    live, idle          {live_idle:>8.0} B");
    println!("    live, after a turn  {live_streamed:>8.0} B");
    println!("    parked              {parked_slope:>8.0} B");

    // Budgets with room for noise: the daemon-level target is 40 KiB of RSS
    // per live session (`docs/perf/scale.md`), and the heap is about 60% of
    // what RSS shows. A change that brings a per-session buffer back fails here
    // long before the bench's RSS slope would show it.
    assert!(
        live_streamed < 24.0 * 1024.0,
        "a live session holds {live_streamed:.0} B of heap after a turn"
    );
    assert!(
        parked_slope < 1024.0,
        "a parked session holds {parked_slope:.0} B of heap"
    );
}

use ::tempfile as test_tempdir;
