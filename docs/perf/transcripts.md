# Transcript pipeline numbers (slice 4.8)

Measured on the dev laptop (debug profile with `opt-level` from the workspace
`[profile.dev]`), `cargo test -p fleet-daemon --test integration -- --ignored --nocapture tabs_transcripts::bench_`.

| Measurement | Result |
|---|---|
| `open_session` snapshot (`tail = 200`) over a 10,000-item transcript, warm | p50 0.43 ms, p99 0.49 ms |
| Backward paging through all 10,000 items (50 pages of 200) | 23 ms total, 0.47 ms/page |
| 1,000 sessions x 1 streaming turn (50 upserts of one reply item), write-through | 51,000 upserts -> 51,000 item rows (25.5 writes/item), 55,001 store ops |
| Same, coalesced (100 ms) | 51,000 upserts -> 2,000 item rows (1.00 writes/item), 5,001 store ops |

Notes: the fake harness (`fake:chunks=50`) streams *deltas*, which were never
persisted; the benchmark uses a test driver that upserts the full item on
every chunk (what the Claude and ACP adapters do), which is the case
coalescing exists for.
