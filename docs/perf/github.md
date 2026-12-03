# GitHub request cost (`fleet-github`)

Every GitHub request fleet makes goes through one `fleet_github::Github` broker per daemon. A pure
`poller::Planner` decides when to ask. The planner's cadence is simulated deterministically
(`crates/fleet-github/tests/integration/simulation.rs`) for two virtual hours, against a fake GitHub that
answers each GraphQL document in 1 s. The test asserts the budget and staleness bounds below. Run
it with `cargo test -p fleet-github --test integration simulation:: -- --nocapture` to print the full table.

## Model

- **State mix**: 50 % no PR (half pushed upstream), 20 % merged or closed, 25 % open idle, 5 % open
  with pending checks.
- **Repositories**: N worktrees over K repositories, with K = N/20 (clustered) and K = N (one
  repository each).
- **Cadence**:
  - open or draft: 120 s;
  - pending checks or in the merge queue: 60 s;
  - closed: 30 min;
  - merged: terminal;
  - no PR but pushed upstream: a 60 min safety sweep;
  - no PR and not pushed: the gate only.

  Each interval gets ±15 % jitter and is stretched ×2 / ×4 by the broker's pace tiers (≤ 50 % / ≤ 25 %
  of the bucket left). Below 10 % the background lane stops until the bucket resets.
- **Gate**: conditional `GET /repos/{o}/{r}/pulls?state=all&sort=updated` cycles per repository every
  max(120 s, K × 6 s), with a global cap of 600 requests/h including pagination. The first cycle
  processes page 1 and establishes its newest `updated_at` as the watermark; bootstrap sweeps cover
  existing branches, so it does not walk historical pages. An empty first page still completes
  initialization, allowing later bursts to paginate normally. Later cycles page until they cross the
  previous watermark, preserving equal-timestamp boundaries. A `304 Not Modified` costs no primary
  quota. Repository gate generations discard responses from before retracking or an auth change.
- **Sweep**: everything due within the next 30 s goes out as GraphQL documents of ≤ 25 branches,
  batched across repositories. Points are estimated at 1 per document, plus a conservative bound of
  2 per document.

## Results (second simulated hour, steady state)

| N | K | REST req/h | REST 200s/h (worst case) | GraphQL docs/h | points/h (1 / 2 per doc) | staleness max / p95 | startup |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 1 | 30 | ≤ 1 | 116 | 116 / 232 | 1.15× / 1.09× | 1 s |
| 10 | 10 | 300 | ≤ 10 | 116 | 116 / 232 | 1.15× / 1.09× | 1 s |
| 100 | 5 | 150 | ≤ 5 | 138 | 138 / 276 | 1.16× / 1.07× | 4 s |
| 100 | 100 | 600 | ≤ 100 | 136 | 136 / 272 | 1.17× / 1.07× | 4 s |
| 1,000 | 50 | 600 | ≤ 50 | 605 | 605 / 1,210 | 1.16× / 1.02× | 40 s |
| 1,000 | 1,000 | 600 | ≤ 600 | 605 | 605 / 1,210 | 1.23× / 1.02× | 40 s |
| 1,000 | 1,000, token at 5 % | 600 | ≤ 600 | 627 | 627 / 1,254 | 1.16× / 1.02× | 40 s after reset |
| 150 | 1, history/burst case | 60 | ≤ 3 | 253 | 253 / 506 | 1.16× / 1.04× | 6 s |

The history/burst case tracks 150 open branches against a repository with 2,000 historical PRs,
then introduces 150 updated heads within one gate interval. Before the burst only page 1 is fetched;
afterward page 2 completes coverage. All 150 updated branches receive a successful lookup. The
first hour uses 58 REST requests (3 counted 200s), and the second uses 60 (all conditional 304s).

- **Staleness** is the actual interval between two successful lookups of a branch, divided by its
  target interval (including the pace factor). It stays ≤ 1.5× everywhere: an open PR is looked up
  at least every ~3 min, and a PR with pending checks or in the queue every ~90 s.
- **Startup** (every tracked branch looked up once) is ⌈N/25⌉ documents, sent one at a time: 40 s
  at 1,000 worktrees.
- **Bulk creation** of 100 worktrees at once is absorbed in 4 to 44 s.

## Against Canopy

| N (K) | Canopy GraphQL points/h | Canopy REST/h (worst case) | fleet points/h (2/doc bound) | fleet REST/h (200s, worst case) |
|---|---:|---:|---:|---:|
| 10 (2) | ≈ 130 | ≈ 117 | ≤ 232 | ≤ 10 |
| 100 (10) | ≈ 950 | ≈ 1,170 | ≤ 276 | ≤ 100 |
| 1,000 (50) | ≈ 6,500 (over 5,000) | ≈ 11,700 (over 5,000) | ≤ 1,210 | ≤ 50 |

At 10 worktrees fleet spends a few more GraphQL points than Canopy. It looks open PRs up every
120 s in a batched document, where Canopy fingerprints every 120 s and adds 300 s sweeps; both are
far under the limit. From 100 worktrees up, fleet is 3-5× cheaper in points and 10-200× in counted
REST requests, mainly because:
- documents are batched across repositories;
- merged PRs and branches with no PR are not polled one by one;
- a conditional gate (a free 304) replaces per-PR REST reads.

Measured point costs replace these estimates once the daemon poller runs: the live smoke test
logs `rateLimit.cost`.

## The daemon poller against a stub GitHub (`crates/fleet-daemon/tests/github.rs`)

| Scenario | REST | GraphQL | Events |
|---|---:|---:|---|
| One tracked worktree, bootstrap | 1 (gate) | 1 (sweep) | one `worktree_pull_request` |
| A refresh within 30 s of the last lookup | +0 | +0 | none |
| A stale refresh, unchanged answer | +0 | +1 | none (no duplicate) |
| The PR enters the merge queue, then merges | +0 | +2 | one each |
| The worktree is removed (and later push signals) | +0 | +0 | one clearing `None` |
| No token | 0 | 0 | none; `github.auth = no_token` |
| A project not on GitHub | 0 | 0 | none; the driver is idle |

