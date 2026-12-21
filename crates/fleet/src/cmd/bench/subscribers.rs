//! `fleet bench subscribers`: many subscribers, some of them misbehaving.
//!
//! Two phases over the same sessions and the same load:
//!
//! 1. **baseline**: K well-behaved subscribers;
//! 2. **with trouble**: the same K, plus one subscriber whose socket the
//!    client stops reading (the daemon's lane for it fills: lagged ->
//!    `SnapshotRequired`) and one that reads slowly through the normal client
//!    (the client's own queue overflows).
//!
//! The question is whether the K are affected: same events, no gaps, and
//! latency within noise.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result};
use fleet_client::{Client, SubscriptionItem};
use fleet_protocol::{SnapshotReason, SubscriptionFilter, Topics};
use parking_lot::Mutex;
use serde_json::json;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

#[cfg(unix)]
type BenchStream = tokio::net::UnixStream;
#[cfg(windows)]
type BenchStream = tokio::net::windows::named_pipe::NamedPipeClient;

use super::BenchEnv;
use super::daemon::{BENCH_SHUTDOWN_TIMEOUT, BenchDaemon, DaemonOpts, connect_options};
use super::load::{self, Collected, TurnPlan, Waiters};
use super::report::{Report, Section};
use super::sample::Sampler;
use super::stats::Summary;
use crate::cli::SubscribersArgs;
use crate::out::note;

/// A socket whose reads can be switched off: while paused it never reads
/// from the kernel, so the daemon sees a peer that stopped consuming.
struct Pausable {
    inner: BenchStream,
    paused: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl AsyncRead for Pausable {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.paused.load(Ordering::Acquire) {
            *self.waker.lock() = Some(cx.waker().clone());
            // Re-check: a resume between the load and the store must not be lost.
            if self.paused.load(Ordering::Acquire) {
                return Poll::Pending;
            }
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Pausable {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct Phase {
    summary: Summary,
    events: u64,
    gaps: u64,
    snapshots: u64,
    turns_wall: Duration,
    p99_spread_ms: f64,
}

pub(super) async fn run(args: SubscribersArgs, bx: &BenchEnv) -> Result<Report> {
    let n = args.sessions;
    let (mut daemon, _) = BenchDaemon::start(DaemonOpts {
        max_live: u32::try_from(n)?.max(256),
        dir: bx.dir.clone(),
        fleetd: bx.fleetd.clone(),
        ..DaemonOpts::default()
    })
    .await?;
    let mut report = Report::new(
        "subscribers",
        json!({
            "sessions": n, "subscribers": args.subscribers, "turns": args.turns,
            "chunks": args.chunks, "interval_ms": args.interval_ms,
        }),
    );
    #[allow(
        clippy::disallowed_methods,
        reason = "standalone fleet bench creates a writable working directory"
    )]
    let work = tempfile::tempdir().context("session working directory")?;
    let ctl = daemon.client("bench-ctl").await?;
    let agent = load::agent(args.chunks, args.interval_ms, false);
    let clients = Arc::new(load::pool(&daemon, 4, "bench-load").await?);
    for i in 0..n {
        clients[i % clients.len()]
            .create_session(load::create_req(&agent, work.path()))
            .await?;
    }
    let ids = load::list_ids(&ctl).await?;
    let plan = TurnPlan {
        turns: args.turns,
        prompt: "x".repeat(294),
        nominal: Duration::from_millis(args.interval_ms) * load::effective_chunks(294, args.chunks),
        spread: Duration::from_millis(args.interval_ms),
        concurrency: n,
    };
    // Settle: all sessions live.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // ---- phase 1: baseline ---------------------------------------------------
    note("phase 1: well-behaved subscribers only");
    let sub_clients =
        load::pool_with_queue(&daemon, args.subscribers, "bench-sub", Some(1 << 18)).await?;
    let baseline = phase(&clients, &ids, &plan, &sub_clients, None).await?;

    // ---- phase 2: with a stalled and a slow subscriber ------------------------
    note("phase 2: plus a stalled-socket subscriber and a slow reader");
    let before = daemon.status(&ctl).await?;
    let sampler = Sampler::start(daemon.pid(), Duration::from_secs(1));
    let trouble = {
        let stalled = stalled_subscriber(&daemon).await?;
        let slow = slow_subscriber(&daemon).await?;
        let result = phase(&clients, &ids, &plan, &sub_clients, Some((&stalled, &slow))).await?;
        let stalled_out = stalled.finish().await;
        let slow_out = slow.finish().await;
        (result, stalled_out, slow_out)
    };
    let window = sampler.stop().await;
    let after = daemon.status(&ctl).await?;
    let (with_trouble, stalled_out, slow_out) = trouble;

    let mut sec = Section::new("well-behaved subscribers");
    for (label, p) in [("baseline", &baseline), ("with trouble", &with_trouble)] {
        sec.latency(&format!("{label}: event latency"), &p.summary)
            .int(&format!("{label}: events (all)"), p.events, "")
            .int(&format!("{label}: journal gaps"), p.gaps, "")
            .int(
                &format!("{label}: snapshot-required notices"),
                p.snapshots,
                "",
            )
            .num(
                &format!("{label}: p99 spread across subscribers"),
                p.p99_spread_ms,
                "ms",
            )
            .num(&format!("{label}: turns wall"), ms(p.turns_wall), "ms");
    }
    report.sections.push(sec);

    let unaffected = with_trouble.gaps == 0
        && with_trouble.snapshots == 0
        && with_trouble.summary.p99_ms
            <= (baseline.summary.p99_ms * 2.0).max(baseline.summary.p99_ms + 10.0);
    let mut sec = Section::new("the misbehaving subscribers");
    sec.text(
        "stalled socket: what it saw when it resumed",
        describe(&stalled_out),
    )
    .text("slow reader: what it saw", describe(&slow_out))
    .int(
        "daemon: subscriber resets (lane overflows)",
        after.counters.subscriber_resets - before.counters.subscriber_resets,
        "",
    )
    .int("daemon: connections (end)", after.counters.connections, "")
    .num(
        "daemon cpu with trouble",
        window.cpu_percent(),
        "% of one core",
    )
    .num("daemon rss peak with trouble", window.rss_peak_mib(), "MiB")
    .text("others unaffected", if unaffected { "yes" } else { "NO" });
    report.sections.push(sec);
    if !unaffected {
        report.note("well-behaved subscribers were affected: see gaps / snapshot notices / p99");
    }

    drop(sub_clients);
    drop(clients);
    drop(ctl);
    daemon.terminate(BENCH_SHUTDOWN_TIMEOUT).await?;
    Ok(report)
}

#[allow(clippy::cast_precision_loss, reason = "durations far below 2^52 ms")]
fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn describe(out: &Collected) -> String {
    let notices: Vec<String> = out.snapshots.iter().map(|r| format!("{r:?}")).collect();
    format!(
        "{} events then {}{}",
        out.events,
        if notices.is_empty() {
            "no snapshot notice".to_owned()
        } else {
            format!("SnapshotRequired({})", notices.join(","))
        },
        if out.ended {
            ", subscription ended"
        } else {
            ""
        }
    )
}

/// One load phase: `subs` well-behaved subscribers collect while every
/// session runs its turns; the optional misbehavers are stalled/slowed
/// during it.
async fn phase(
    clients: &Arc<Vec<Client>>,
    ids: &[fleet_core::SessionId],
    plan: &TurnPlan,
    subs: &[Client],
    trouble: Option<(&Stalled, &Slow)>,
) -> Result<Phase> {
    let stop = CancellationToken::new();
    let waiters = Arc::new(Waiters::default());
    let mut handles = Vec::new();
    for (i, client) in subs.iter().enumerate() {
        let waiters = (i == 0).then(|| Arc::clone(&waiters));
        handles.push(load::subscribe_and_collect(client, false, waiters, stop.clone()).await?);
    }
    if let Some((stalled, slow)) = trouble {
        stalled.pause();
        slow.start();
    }
    let started = Instant::now();
    let results = load::run_turns(clients, ids, &waiters, plan).await?;
    let turns_wall = started.elapsed();
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.cancel();
    if let Some((stalled, _)) = trouble {
        stalled.resume();
    }
    let _ = results;
    let mut all = Collected::default();
    let mut p99s = Vec::new();
    for h in handles {
        let c = h.await.context("subscriber task")?;
        p99s.push(Summary::of_micros(&mut c.latency_micros.clone()).p99_ms);
        all.latency_micros.extend(c.latency_micros);
        all.events += c.events;
        all.gaps += c.gaps;
        all.snapshots.extend(c.snapshots);
    }
    let min = p99s.iter().copied().fold(f64::MAX, f64::min);
    let max = p99s.iter().copied().fold(0.0, f64::max);
    Ok(Phase {
        summary: Summary::of_micros(&mut all.latency_micros),
        events: all.events,
        gaps: all.gaps,
        snapshots: all.snapshots.len() as u64,
        turns_wall,
        p99_spread_ms: if p99s.is_empty() { 0.0 } else { max - min },
    })
}

/// A subscriber whose socket reads can be paused.
struct Stalled {
    paused: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<Collected>>>,
    _client: Client,
}

impl Stalled {
    fn pause(&self) {
        self.paused.store(true, Ordering::Release);
    }

    fn resume(&self) {
        self.paused.store(false, Ordering::Release);
        if let Some(w) = self.waker.lock().take() {
            w.wake();
        }
    }

    async fn finish(self) -> Collected {
        self.resume();
        // Give it time to drain what the daemon had queued, then stop.
        let task = self.task.lock().await.take();
        match task {
            Some(task) => {
                tokio::time::sleep(Duration::from_secs(3)).await;
                match tokio::time::timeout(Duration::from_secs(20), task).await {
                    Ok(Ok(c)) => c,
                    _ => Collected::default(),
                }
            }
            None => Collected::default(),
        }
    }
}

#[cfg(unix)]
#[expect(
    clippy::unused_async,
    reason = "matches the deadline-aware Windows reader signature"
)]
async fn read_private_bytes_until(
    path: &std::path::Path,
    _deadline: tokio::time::Instant,
) -> io::Result<Vec<u8>> {
    std::fs::read(path)
}

#[cfg(windows)]
const MAX_RUNTIME_FILE_BYTES: u64 = 64 * 1024;

#[cfg(windows)]
fn read_private_bytes_checked(
    path: &std::path::Path,
    active: &dyn Fn() -> bool,
) -> io::Result<Vec<u8>> {
    use std::io::Read as _;

    let timeout = || io::Error::new(io::ErrorKind::TimedOut, "runtime file read timed out");
    let too_big = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "runtime file exceeds size limit",
        )
    };
    if !active() {
        return Err(timeout());
    }
    let mut file = fleet_core::win_ipc_acl::open_private_read_no_retry_checked(path, active)?;
    if !active() {
        return Err(timeout());
    }
    let len = file.metadata()?.len();
    if len > MAX_RUNTIME_FILE_BYTES {
        return Err(too_big());
    }
    let cap = usize::try_from(len).unwrap_or(0);
    let mut buf = Vec::with_capacity(cap);
    let mut chunk = [0u8; 8192];
    loop {
        if !active() {
            return Err(timeout());
        }
        match file.read(&mut chunk)? {
            0 => return Ok(buf),
            n => {
                if u64::try_from(buf.len().saturating_add(n)).unwrap_or(u64::MAX)
                    > MAX_RUNTIME_FILE_BYTES
                {
                    return Err(too_big());
                }
                buf.extend_from_slice(&chunk[..n]);
            }
        }
    }
}

#[cfg(windows)]
async fn read_private_bytes_until(
    path: &std::path::Path,
    deadline: tokio::time::Instant,
) -> io::Result<Vec<u8>> {
    struct CancelOnDrop(Arc<AtomicBool>);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    const ERROR_SHARING_VIOLATION: i32 = 32;
    let timeout = || io::Error::new(io::ErrorKind::TimedOut, "runtime file read timed out");
    let mut delay = Duration::from_millis(2);
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(timeout());
        }
        let std_dl = Instant::now() + deadline.saturating_duration_since(now);
        let owned = path.to_path_buf();
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let _cancel_guard = CancelOnDrop(Arc::clone(&cancelled));
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("bench-runtime-read".into())
            .spawn(move || {
                let active =
                    || !worker_cancelled.load(Ordering::Acquire) && Instant::now() < std_dl;
                let _ = tx.send(read_private_bytes_checked(&owned, &active));
            })?;
        let Ok(received) = tokio::time::timeout_at(deadline, rx).await else {
            return Err(timeout());
        };
        let res = received
            .map_err(|_| io::Error::other("runtime file reader thread exited unexpectedly"))?;
        match res {
            Err(err)
                if err.raw_os_error() == Some(ERROR_SHARING_VIOLATION)
                    && tokio::time::Instant::now() < deadline =>
            {
                let next = (tokio::time::Instant::now() + delay).min(deadline);
                tokio::time::sleep_until(next).await;
                delay = (delay * 2).min(Duration::from_millis(25));
            }
            other => return other,
        }
    }
}

#[cfg(unix)]
async fn connect_stream(socket: &str, _expected_pid: u32) -> io::Result<BenchStream> {
    tokio::net::UnixStream::connect(socket).await
}

#[cfg(windows)]
fn is_local_pipe_path(socket: &str) -> bool {
    const PIPE_PREFIX: &[u8] = br"\\.\pipe\";
    const NAME_PREFIX: &[u8] = b"fleetd-";
    const MIN_HEX_LEN: usize = 16;
    const MAX_HEX_LEN: usize = 64;

    let bytes = socket.as_bytes();
    if bytes.contains(&0) {
        return false;
    }
    let Some((prefix, rest)) = bytes.split_at_checked(PIPE_PREFIX.len()) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case(PIPE_PREFIX) {
        return false;
    }
    let Some((name_prefix, suffix)) = rest.split_at_checked(NAME_PREFIX.len()) else {
        return false;
    };
    name_prefix == NAME_PREFIX
        && (MIN_HEX_LEN..=MAX_HEX_LEN).contains(&suffix.len())
        && suffix.iter().all(u8::is_ascii_hexdigit)
}

#[cfg(windows)]
async fn connect_stream(socket: &str, expected_pid: u32) -> io::Result<BenchStream> {
    use std::os::windows::io::AsHandle as _;

    const ERROR_PIPE_BUSY: i32 = 231;
    const SECURITY_SQOS_IDENTIFICATION: u32 = 0x0011_0000;
    if expected_pid == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid expected daemon pid 0",
        ));
    }
    if !is_local_pipe_path(socket) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            r"expected local named pipe path under \\.\pipe\fleetd-<hex>",
        ));
    }
    let mut opts = tokio::net::windows::named_pipe::ClientOptions::new();
    opts.security_qos_flags(SECURITY_SQOS_IDENTIFICATION);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match opts.open(socket) {
            Ok(client) => {
                let _ = fleet_core::win_ipc_acl::verify_pipe_server_same_user(
                    client.as_handle(),
                    Some(expected_pid),
                )?;
                return Ok(client);
            }
            Err(err)
                if err.raw_os_error() == Some(ERROR_PIPE_BUSY) && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn stalled_subscriber(daemon: &BenchDaemon) -> Result<Stalled> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let discovery = read_private_bytes_until(&daemon.paths.discovery, deadline).await?;
    let discovery: serde_json::Value = serde_json::from_slice(&discovery)?;
    let socket = discovery["socket"]
        .as_str()
        .context("socket in discovery")?;
    let token = read_private_bytes_until(&daemon.paths.token, deadline).await?;
    let stream = connect_stream(socket, daemon.pid()).await?;
    let paused = Arc::new(AtomicBool::new(false));
    let waker = Arc::new(Mutex::new(None));
    let io = Pausable {
        inner: stream,
        paused: Arc::clone(&paused),
        waker: Arc::clone(&waker),
    };
    let client =
        Client::handshake_over(io, token.trim_ascii(), &connect_options("bench-stalled")).await?;
    let sub = client
        .subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await?;
    // It collects whenever the socket is readable; the stop token only ends
    // it if nothing arrives for good.
    let stop = CancellationToken::new();
    let task = tokio::spawn(collect_until_end(sub, stop));
    Ok(Stalled {
        paused,
        waker,
        task: tokio::sync::Mutex::new(Some(task)),
        _client: client,
    })
}

async fn collect_until_end(
    mut sub: fleet_client::Subscription,
    _stop: CancellationToken,
) -> Collected {
    let mut out = Collected::default();
    while let Some(item) = sub.next().await {
        match item {
            SubscriptionItem::Event(_) => out.events += 1,
            SubscriptionItem::Deltas(_) => out.delta_batches += 1,
            SubscriptionItem::SnapshotRequired(r) => out.snapshots.push(r),
        }
    }
    out.ended = true;
    out
}

/// A subscriber that reads far slower than events arrive, through the
/// regular client (so the client's own bounded queue is what overflows).
struct Slow {
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<Collected>>>,
    start_at: Arc<tokio::sync::Notify>,
    stop: CancellationToken,
    _client: Client,
}

impl Slow {
    fn start(&self) {
        self.start_at.notify_one();
    }

    async fn finish(self) -> Collected {
        // It reads on until its queue's lag notice, or until the run is over.
        self.stop.cancel();
        let task = self.task.lock().await.take();
        match task {
            Some(task) => match tokio::time::timeout(Duration::from_secs(20), task).await {
                Ok(Ok(c)) => c,
                _ => Collected::default(),
            },
            None => Collected::default(),
        }
    }
}

/// Pause per event of the slow reader: 500 events/s against thousands.
const SLOW_READER_PAUSE: Duration = Duration::from_millis(2);

async fn slow_subscriber(daemon: &BenchDaemon) -> Result<Slow> {
    let client = daemon.client("bench-slow").await?;
    let sub = client
        .subscribe(
            SubscriptionFilter {
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: false,
                    session_rows: false,
                },
                ..SubscriptionFilter::default()
            },
            None,
        )
        .await?;
    let start_at = Arc::new(tokio::sync::Notify::new());
    let stop = CancellationToken::new();
    let (go, halt) = (Arc::clone(&start_at), stop.clone());
    let task = tokio::spawn(async move {
        go.notified().await;
        let mut sub = sub;
        let mut out = Collected::default();
        loop {
            let item = tokio::select! {
                () = halt.cancelled() => break,
                item = sub.next() => item,
            };
            let Some(item) = item else {
                out.ended = true;
                break;
            };
            match item {
                SubscriptionItem::Event(_) => out.events += 1,
                SubscriptionItem::Deltas(_) => out.delta_batches += 1,
                SubscriptionItem::SnapshotRequired(r) => {
                    out.snapshots.push(r);
                    if r == SnapshotReason::Lagged {
                        out.ended = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(SLOW_READER_PAUSE).await;
        }
        out
    });
    Ok(Slow {
        task: tokio::sync::Mutex::new(Some(task)),
        start_at,
        stop,
        _client: client,
    })
}

#[cfg(all(test, windows))]
mod tests {
    use std::io::{self, Write as _};
    use std::time::Duration;

    use fleet_test_tempdir as tempfile;

    use super::{connect_stream, is_local_pipe_path, read_private_bytes_until};

    #[test]
    fn local_pipe_path_accepts_only_fleetd_local_pipes() {
        assert!(is_local_pipe_path(r"\\.\pipe\fleetd-0123456789abcdef"));
        assert!(is_local_pipe_path(
            r"\\.\PIPE\fleetd-0123456789abcdefABCDEF0123456789abcdef"
        ));
        assert!(!is_local_pipe_path(r"\\.\pipe\other-0123456789abcdef"));
        assert!(!is_local_pipe_path(r"\\.\pipe\others-0123456789abcdef"));
        assert!(!is_local_pipe_path(r"\\.\pipe\FLEETD-0123456789abcdef"));
        assert!(!is_local_pipe_path(r"\\.\pipe\fleetd-0123"));
        assert!(!is_local_pipe_path(r"\\.\pipe\."));
        assert!(!is_local_pipe_path(r"\\.\pipe\.."));
        assert!(!is_local_pipe_path(r"\\.\pipe\fleetd-0123456789abcdef."));
        assert!(!is_local_pipe_path(r"\\.\pipe\fleetd-0123456789abcdef "));
        assert!(!is_local_pipe_path(r"\\?\pipe\fleetd-0123456789abcdef"));
        assert!(!is_local_pipe_path(
            r"\\remote\pipe\fleetd-0123456789abcdef"
        ));
        assert!(!is_local_pipe_path(r"\\.\pipe\"));
        assert!(!is_local_pipe_path(
            r"\\.\pipe\fleetd-0123456789abcdef\nested"
        ));
        assert!(!is_local_pipe_path(r"C:\pipe\fleetd-0123456789abcdef"));
        assert!(!is_local_pipe_path(""));
    }

    #[tokio::test]
    async fn connect_stream_rejects_remote_pipe_path_and_zero_pid() {
        let err = connect_stream(r"\\remote.invalid\pipe\fleetd-0123456789abcdef", 1234)
            .await
            .expect_err("non-local pipe must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let err = connect_stream(r"\\.\pipe\fleetd-0123456789abcdef", 0)
            .await
            .expect_err("zero expected pid must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn windows_private_read_enforces_size_cap_and_deadline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let small = dir.path().join("token");
        let mut f = fleet_core::win_ipc_acl::create_private_file_new(&small).expect("create small");
        f.write_all(b"bench-token").expect("write small");
        drop(f);

        let future = tokio::time::Instant::now() + Duration::from_secs(5);
        let got = read_private_bytes_until(&small, future)
            .await
            .expect("read within cap");
        assert_eq!(got, b"bench-token");

        let expired = tokio::time::Instant::now();
        let err = read_private_bytes_until(&small, expired)
            .await
            .expect_err("expired deadline must time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);

        let oversized = dir.path().join("oversized.json");
        let mut f =
            fleet_core::win_ipc_acl::create_private_file_new(&oversized).expect("create oversized");
        let too_large = vec![b'x'; 64 * 1024 + 1];
        f.write_all(&too_large).expect("write oversized");
        drop(f);

        let err = read_private_bytes_until(&oversized, future)
            .await
            .expect_err("oversized file must be rejected");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
