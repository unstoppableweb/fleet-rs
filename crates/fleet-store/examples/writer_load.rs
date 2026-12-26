//! Paced item-write load against the store writer, shaped like `fleet bench
//! sessions` at scale, without the daemon around it.
//!
//! Why this exists: at 5,000 sessions x 10 events/s the writer thread is the
//! limit the daemon hits first (`docs/perf/scale.md`). Profiling it inside the
//! daemon is noisy (28 cores shared with other jobs); this drives the same
//! write pattern at a fixed rate, so a change to the writer, the schema or the
//! SQLite settings can be A/B-ed in seconds and the writer's busy time compared
//! directly.
//!
//! The pattern: `--sessions` sessions, each re-upserting one growing streaming
//! item (60 -> 300 characters, a new item every `--rotate` upserts, like a new
//! turn), in random session order at `--rate` upserts/s in total, plus
//! `--acked` acknowledged turn upserts per second (turn boundaries wait for
//! their commit).
//!
//! ```text
//! cargo run --release -p fleet-store --example writer_load -- --sessions 5000 --rate 12600
//! ```
//!
//! Flags: `--sessions N`, `--rate UPSERTS_PER_S`, `--acked PER_S`, `--rotate N`,
//! `--secs N`, `--dir PATH`, `--tick-us N`, and the store knobs under test:
//! `--ckpt-ms`, `--restart-pages`, `--restart-after`, `--restart-wait-ms`,
//! `--wal-limit-mib`, `--presize-mib`. `--readers N` adds N short reads a second (as the actors' `max_seq` lookups) and reports their latency. `--tick-us` is the spacing of the
//! generator's writes: the default, 5 ms, sends them in bursts of about 60,
//! which the writer commits as one batch; 150 us is closer to the daemon, where
//! actors write one at a time and batches are 2-5 rows. The output is the
//! writer's busy time, per-phase time per batch, thread CPU, batches over 20 ms
//! (the stalls) and the latency of the acked writes, then a `RESULT` line for
//! scripts. `WL_TRACE=1` adds a line per second.
//!
//! **Compare variants by running them at the same time** (two processes, same
//! disk, same load): on a shared machine the run-to-run spread of one variant
//! is as large as most effects, and a pair measured together cancels it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "measurement tool"
)]

use std::time::{Duration, Instant};

use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
use fleet_core::{ItemId, SessionId, Timestamp, TurnId};
use fleet_store::{Store, StoreConfig, TurnRecord, WriteCmd};

struct Args {
    sessions: usize,
    rate: u64,
    acked: u64,
    rotate: u64,
    secs: u64,
    ckpt_ms: Option<u64>,
    wal_limit_mib: Option<u64>,
    restart_pages: Option<u32>,
    restart_after: Option<u32>,
    restart_wait_ms: Option<u64>,
    presize_mib: Option<u64>,
    tick_us: u64,
    readers: u64,
    dir: Option<std::path::PathBuf>,
}

fn args() -> Args {
    let mut a = Args {
        sessions: 5000,
        rate: 12_600,
        acked: 1000,
        rotate: 12,
        secs: 15,
        ckpt_ms: None,
        wal_limit_mib: None,
        restart_pages: None,
        restart_after: None,
        restart_wait_ms: None,
        presize_mib: None,
        tick_us: 5000,
        readers: 0,
        dir: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || it.next().expect("flag needs a value");
        match flag.as_str() {
            "--sessions" => a.sessions = val().parse().unwrap(),
            "--rate" => a.rate = val().parse().unwrap(),
            "--acked" => a.acked = val().parse().unwrap(),
            "--rotate" => a.rotate = val().parse().unwrap(),
            "--secs" => a.secs = val().parse().unwrap(),
            "--ckpt-ms" => a.ckpt_ms = Some(val().parse().unwrap()),
            "--wal-limit-mib" => a.wal_limit_mib = Some(val().parse().unwrap()),
            "--restart-pages" => a.restart_pages = Some(val().parse().unwrap()),
            "--restart-after" => a.restart_after = Some(val().parse().unwrap()),
            "--restart-wait-ms" => a.restart_wait_ms = Some(val().parse().unwrap()),
            "--presize-mib" => a.presize_mib = Some(val().parse().unwrap()),
            "--tick-us" => a.tick_us = val().parse().unwrap(),
            "--readers" => a.readers = val().parse().unwrap(),
            "--dir" => a.dir = Some(val().into()),
            other => panic!("unknown flag {other}"),
        }
    }
    a
}

struct Stream {
    session: SessionId,
    turn: TurnId,
    item: ItemId,
    upserts: u64,
    order: u64,
}

fn item(s: &Stream) -> Item {
    let len = (60 + s.upserts * 20).min(300) as usize;
    Item {
        id: s.item,
        turn: Some(s.turn),
        body: ItemBody::Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: "x".repeat(len),
            }],
        },
        native_id: None,
        parent: None,
        order: Some(s.order),
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

fn main() {
    let a = args();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let dir = a.dir.clone().unwrap_or_else(|| tmp.path().to_owned());
    let path = dir.join("fleet.db");
    let cfg = StoreConfig::default();
    let mut cfg = cfg;
    if let Some(ms) = a.ckpt_ms {
        cfg.wal_checkpoint_interval = Duration::from_millis(ms);
        if ms >= 100_000 {
            cfg.wal_checkpoint_idle_interval = Duration::from_millis(ms);
            cfg.wal_restart_pages = u32::MAX;
        }
    }
    if let Some(m) = a.wal_limit_mib {
        cfg.wal_size_limit_bytes = m << 20;
    }
    if let Some(p) = a.restart_pages {
        cfg.wal_restart_pages = p;
    }
    if let Some(m) = a.presize_mib {
        cfg.wal_presize_bytes = m << 20;
    }
    if let Some(ms) = a.restart_wait_ms {
        cfg.wal_restart_wait = Duration::from_millis(ms);
    }
    if let Some(n) = a.restart_after {
        cfg.wal_restart_after_intervals = n;
    }
    let store = Store::open(&path, cfg).unwrap();

    let mut streams: Vec<Stream> = (0..a.sessions)
        .map(|_| Stream {
            session: SessionId::new(),
            turn: TurnId::new(),
            item: ItemId::new(),
            upserts: 0,
            order: 1,
        })
        .collect();

    // Warm-up: every session has one stored item, so the table has its steady
    // shape (the daemon's sessions have written their first item by then).
    rt.block_on(async {
        for s in &streams {
            store
                .write_nowait(WriteCmd::UpsertItem {
                    session: s.session,
                    item: item(s),
                })
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
    });

    // Readers: one short read per call, as the session actors do when they
    // open (`max_seq`), at `--readers` per second; their latency shows what
    // the checkpointer's `RESTART` costs the read side.
    let read_lat = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Duration>::new()));
    let readers_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_task = (a.readers > 0).then(|| {
        let (store, lat, stop) = (store.clone(), read_lat.clone(), readers_stop.clone());
        let ids: Vec<SessionId> = streams.iter().map(|s| s.session).collect();
        let every = Duration::from_secs_f64(1.0 / a.readers as f64);
        rt.spawn(async move {
            let mut i = 0usize;
            let mut next = Instant::now();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let session = ids[i % ids.len()];
                i = i.wrapping_add(7919);
                let t = Instant::now();
                let _ = store
                    .read(move |c| fleet_store::items::max_seq(c, session))
                    .await;
                lat.lock().unwrap().push(t.elapsed());
                next += every;
                tokio::time::sleep_until(tokio::time::Instant::from_std(next)).await;
            }
        })
    });
    let tick = Duration::from_micros(a.tick_us);
    let per_tick = (a.rate as f64 * tick.as_secs_f64()).max(1.0);
    let acked_per_tick = a.acked as f64 * tick.as_secs_f64();
    let stats0 = store.stats();
    let begin = Instant::now();
    let mut next = begin;
    let (mut carry, mut acked_carry) = (0.0f64, 0.0f64);
    let mut cursor = 0usize;
    // Sessions are written in a random order, as in the daemon where turns
    // start at random moments (round-robin in id order would hit adjacent rows
    // of the table and flatter the writer).
    let mut order: Vec<usize> = (0..a.sessions).collect();
    let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
    let mut shuffle = |order: &mut Vec<usize>| {
        for i in (1..order.len()).rev() {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            order.swap(i, (rng % (i as u64 + 1)) as usize);
        }
    };
    shuffle(&mut order);
    let mut sent = 0u64;
    let mut ack_lat: Vec<Duration> = Vec::new();
    let (lat_tx, lat_rx) = std::sync::mpsc::channel::<Duration>();
    let mut max_depth = 0usize;
    let mut trace_sec = 0u64;
    let mut trace_prev = (0u64, 0u64);
    while begin.elapsed() < Duration::from_secs(a.secs) {
        next += tick;
        carry += per_tick;
        acked_carry += acked_per_tick;
        rt.block_on(async {
            while carry >= 1.0 {
                carry -= 1.0;
                if cursor.is_multiple_of(a.sessions) {
                    shuffle(&mut order);
                }
                let s = &mut streams[order[cursor % a.sessions]];
                cursor += 1;
                s.upserts += 1;
                if s.upserts.is_multiple_of(a.rotate) {
                    s.item = ItemId::new();
                    s.order += 1;
                    s.upserts = 0;
                }
                store
                    .write_nowait(WriteCmd::UpsertItem {
                        session: s.session,
                        item: item(s),
                    })
                    .await
                    .unwrap();
                sent += 1;
            }
            while acked_carry >= 1.0 {
                acked_carry -= 1.0;
                let s = &streams[order[(cursor * 7) % a.sessions]];
                let store = store.clone();
                let tx = lat_tx.clone();
                let rec = TurnRecord {
                    native_end: None,
                    token_usage: None,
                    session: s.session,
                    turn: s.turn,
                    started_at: Timestamp::now(),
                    ended_at: None,
                    outcome: None,
                };
                tokio::spawn(async move {
                    let t = Instant::now();
                    store.write(WriteCmd::UpsertTurn(rec)).await.unwrap();
                    let _ = tx.send(t.elapsed());
                });
            }
        });
        let st = store.stats();
        max_depth = max_depth.max(st.queue_depth);
        if std::env::var_os("WL_TRACE").is_some() && begin.elapsed().as_secs() > trace_sec {
            trace_sec = begin.elapsed().as_secs();
            let wal = std::fs::metadata(dir.join("fleet.db-wal")).map_or(0, |m| m.len());
            eprintln!(
                "t={trace_sec:2}s busy_ms={:4} slow={:3} wal={:3}MB max_batch_ms={:.0}",
                (st.busy_micros - trace_prev.0) / 1000,
                st.slow_batches - trace_prev.1,
                wal >> 20,
                st.max_batch_micros as f64 / 1e3,
            );
            trace_prev = (st.busy_micros, st.slow_batches);
        }
        let now = Instant::now();
        if next > now {
            std::thread::sleep(next - now);
        }
    }
    readers_stop.store(true, std::sync::atomic::Ordering::Relaxed);
    if let Some(task) = reader_task {
        let _ = rt.block_on(task);
    }
    rt.block_on(async { store.flush().await.unwrap() });
    let wall = begin.elapsed();
    let stats1 = store.stats();
    while let Ok(d) = lat_rx.try_recv() {
        ack_lat.push(d);
    }
    ack_lat.sort();
    let pct = |p: f64| {
        ack_lat
            .get(((ack_lat.len() as f64 * p) as usize).min(ack_lat.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };

    let ops = stats1.ops - stats0.ops;
    let batches = stats1.batches - stats0.batches;
    let busy = stats1.busy_micros - stats0.busy_micros;
    println!(
        "wall {:.1}s  sent {sent} items  ops {ops} ({:.0}/s)  batches {batches} ({:.0}/s)  avg batch {:.1}  max batch {}",
        wall.as_secs_f64(),
        ops as f64 / wall.as_secs_f64(),
        batches as f64 / wall.as_secs_f64(),
        ops as f64 / batches.max(1) as f64,
        stats1.max_batch_size,
    );
    println!(
        "writer busy {:.1}%  ({:.1} us/op, {:.0} us/batch)  queue peak {max_depth}",
        100.0 * busy as f64 / 1e6 / wall.as_secs_f64(),
        busy as f64 / ops.max(1) as f64,
        busy as f64 / batches.max(1) as f64,
    );
    let d = |a: u64, b: u64| (a - b) as f64 / batches.max(1) as f64;
    println!(
        "per batch: begin {:.0} us  apply {:.0} us  commit {:.0} us  | writer cpu {:.1}%  max batch {:.1} ms  batches >= 20 ms: {}",
        d(stats1.begin_micros, stats0.begin_micros),
        d(stats1.apply_micros, stats0.apply_micros),
        d(stats1.commit_micros, stats0.commit_micros),
        100.0 * (stats1.cpu_micros - stats0.cpu_micros) as f64 / 1e6 / wall.as_secs_f64(),
        stats1.max_batch_micros as f64 / 1e3,
        stats1.slow_batches - stats0.slow_batches,
    );
    println!(
        "acked write latency  n {}  p50 {:.2} ms  p99 {:.2} ms  max {:.2} ms",
        ack_lat.len(),
        pct(0.5).as_secs_f64() * 1e3,
        pct(0.99).as_secs_f64() * 1e3,
        pct(1.0).as_secs_f64() * 1e3,
    );
    let mut reads = read_lat.lock().unwrap().clone();
    reads.sort();
    let rp = |p: f64| {
        reads
            .get(((reads.len() as f64 * p) as usize).min(reads.len().saturating_sub(1)))
            .copied()
            .unwrap_or_default()
    };
    if !reads.is_empty() {
        println!(
            "reads  n {}  p50 {:.2} ms  p99 {:.2} ms  max {:.2} ms",
            reads.len(),
            rp(0.5).as_secs_f64() * 1e3,
            rp(0.99).as_secs_f64() * 1e3,
            rp(1.0).as_secs_f64() * 1e3,
        );
    }
    let size = |name: &str| std::fs::metadata(dir.join(name)).map_or(0, |m| m.len());
    println!(
        "db {} KiB  wal {} KiB  (~{:.2} frames/op if never reset)",
        size("fleet.db") / 1024,
        size("fleet.db-wal") / 1024,
        size("fleet.db-wal") as f64 / 4120.0 / ops as f64,
    );
    println!(
        "RESULT readp99={:.2} readmax={:.2} busy={:.2} cpu={:.2} batch={:.1} slow={} maxms={:.1} ackp50={:.2} ackp99={:.2} commit_us={:.0} apply_us={:.0} apply_per_op={:.2} frames_per_op={:.2}",
        rp(0.99).as_secs_f64() * 1e3,
        rp(1.0).as_secs_f64() * 1e3,
        100.0 * busy as f64 / 1e6 / wall.as_secs_f64(),
        100.0 * (stats1.cpu_micros - stats0.cpu_micros) as f64 / 1e6 / wall.as_secs_f64(),
        ops as f64 / batches.max(1) as f64,
        stats1.slow_batches - stats0.slow_batches,
        stats1.max_batch_micros as f64 / 1e3,
        pct(0.5).as_secs_f64() * 1e3,
        pct(0.99).as_secs_f64() * 1e3,
        d(stats1.commit_micros, stats0.commit_micros),
        d(stats1.apply_micros, stats0.apply_micros),
        (stats1.apply_micros - stats0.apply_micros) as f64 / ops.max(1) as f64,
        size("fleet.db-wal") as f64 / 4120.0 / ops as f64,
    );
    rt.block_on(async { store.close().await.unwrap() });
}
