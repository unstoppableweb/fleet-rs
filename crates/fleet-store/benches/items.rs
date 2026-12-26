//! Batched item-upsert throughput through the group-committing writer.
//!
//! Commands are pre-built outside the timed section, so the numbers cover
//! encoding, queueing, the writer's SQL and the group commit up to a durable
//! `flush`.

#![allow(clippy::unwrap_used, clippy::expect_used, reason = "benchmark harness")]

use std::hint::black_box;

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fleet_core::event::{ContentBlock, Item, ItemBody, Role};
use fleet_core::{ItemId, SessionId, TurnId};
use fleet_store::{Store, StoreConfig, WriteCmd};

const OPS: usize = 100_000;
const SESSIONS: usize = 64;

fn item(i: usize) -> Item {
    Item {
        id: ItemId::new(),
        turn: Some(TurnId::new()),
        body: ItemBody::Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: format!("assistant message number {i}: {}", "x".repeat(200)),
            }],
        },
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

/// `OPS` upserts spread over `SESSIONS` sessions; every tenth re-submits an
/// earlier item of the same session (the streaming-completion update pattern).
fn commands() -> Vec<WriteCmd> {
    let sessions: Vec<SessionId> = (0..SESSIONS).map(|_| SessionId::new()).collect();
    let mut inserted: Vec<(SessionId, Item)> = Vec::with_capacity(OPS);
    let mut cmds = Vec::with_capacity(OPS);
    for i in 0..OPS {
        let (session, it) = if i % 10 == 9 {
            inserted[i - 5].clone()
        } else {
            (sessions[i % SESSIONS], item(i))
        };
        // Index `i - 5` stays valid because every command pushes one entry.
        inserted.push((session, it.clone()));
        cmds.push(WriteCmd::UpsertItem { session, item: it });
    }
    cmds
}

fn split(mut cmds: Vec<WriteCmd>, parts: usize) -> Vec<Vec<WriteCmd>> {
    let chunk = cmds.len().div_ceil(parts);
    let mut out = Vec::with_capacity(parts);
    while !cmds.is_empty() {
        let at = cmds.len().saturating_sub(chunk);
        out.push(cmds.split_off(at));
    }
    out
}

fn bench_upserts(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let mut group = c.benchmark_group("item_upsert");
    group
        .sample_size(10)
        .throughput(Throughput::Elements(OPS as u64));

    for producers in [1usize, 4] {
        group.bench_function(format!("fire_and_forget_{producers}_producers"), |b| {
            b.iter_batched(
                || {
                    let dir = tempfile::tempdir().unwrap();
                    let store =
                        Store::open(dir.path().join("fleet.db"), StoreConfig::default()).unwrap();
                    (dir, store, split(commands(), producers))
                },
                |(dir, store, parts)| {
                    rt.block_on(async {
                        let tasks: Vec<_> = parts
                            .into_iter()
                            .map(|part| {
                                let store = store.clone();
                                tokio::spawn(async move {
                                    for cmd in part {
                                        store.write_nowait(cmd).await.unwrap();
                                    }
                                })
                            })
                            .collect();
                        for t in tasks {
                            t.await.unwrap();
                        }
                        store.flush().await.unwrap();
                    });
                    // Dropped by criterion outside the timed section.
                    black_box((dir, store))
                },
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_upserts);
criterion_main!(benches);
