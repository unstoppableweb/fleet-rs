#![allow(
    clippy::expect_used,
    reason = "planner tests assert fixture invariants"
)]

use std::collections::HashSet;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::{
    Timestamp,
    pull_request::{ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState},
};
use fleet_github::{
    GatePage, GithubError, Lane, Lookup, Pace, PrHead, RepoId, Resource,
    poller::{BranchKey, Evidence, Generation, Planner, PlannerConfig, Work},
};

const SEED: u64 = 0x98ab_76cd_1234_ef00;

fn config(base: Instant) -> PlannerConfig {
    PlannerConfig::with_epoch(SEED, Timestamp(1_000_000), base)
}

fn plus(base: Instant, seconds: u64) -> Instant {
    base + Duration::from_secs(seconds)
}

fn repo() -> RepoId {
    RepoId::new("Acme", "widgets")
}

fn branch(name: &str) -> BranchKey {
    BranchKey::new(repo(), name)
}

fn page(prs: Vec<PrHead>, has_next: bool) -> GatePage {
    GatePage {
        not_modified: false,
        prs,
        has_next,
    }
}

fn not_modified() -> GatePage {
    GatePage {
        not_modified: true,
        prs: Vec::new(),
        has_next: false,
    }
}

fn head(number: u32, branch: &str, owner: &str, updated_at: i64) -> PrHead {
    PrHead {
        number,
        head_ref: CompactString::new(branch),
        head_owner: Some(CompactString::new(owner)),
        updated_at: Timestamp(updated_at),
        state: PullRequestState::Open,
    }
}

fn pull_request(
    number: u32,
    state: PullRequestState,
    checks: Option<ChecksState>,
    queued: bool,
    updated_at: Timestamp,
) -> PullRequest {
    PullRequest {
        number,
        url: format!("https://github.com/acme/widgets/pull/{number}"),
        title: "Planner fixture".into(),
        state,
        merge_queue: queued.then_some(MergeQueueEntry {
            position: Some(1),
            phase: MergeQueuePhase::Queued,
            eta_secs: None,
            enqueued_at: None,
        }),
        checks,
        body_preview: String::new(),
        author: None,
        updated_at,
        base_ref: "main".into(),
    }
}

fn normal(_: Lane, _: Resource) -> Pace {
    Pace::Normal
}

fn page_fixture_seed() -> GatePage {
    page(vec![head(999_999, "archive/untracked", "acme", 1)], false)
}

fn clear_initial_gate(planner: &mut Planner, now: Instant) {
    let Some(Work::Gate {
        repo,
        page,
        generation: gate_generation,
    }) = planner.next_work(now, normal)
    else {
        panic!("the new repository's gate should bootstrap immediately");
    };
    planner.on_gate(&repo, page, gate_generation, Ok(page_fixture_seed()), now);
}

fn take_sweep(planner: &mut Planner, now: Instant) -> (Lane, Vec<(BranchKey, Generation)>) {
    match planner.next_work(now, normal) {
        Some(Work::Sweep { lane, items }) => (lane, items),
        other => panic!("expected a sweep, got {other:?}"),
    }
}

fn complete_first_sweep(planner: &mut Planner, key: &BranchKey, now: Instant, result: Lookup) {
    let (_, items) = take_sweep(planner, now);
    let (found_key, generation) = items
        .into_iter()
        .find(|(found_key, _)| found_key == key)
        .expect("the bootstrapped branch must be in its first sweep");
    planner.on_lookup(&found_key, generation, Ok(result), now);
}

fn startup_planner(base: Instant, count: usize) -> Planner {
    let mut planner = Planner::new(config(base));
    let repository = repo();
    for index in 0..count {
        planner.track(
            startup_key(&repository, index),
            Evidence { upstream: true },
            base,
        );
    }
    clear_initial_gate(&mut planner, base);
    planner
}

fn startup_key(repository: &RepoId, index: usize) -> BranchKey {
    BranchKey::new(repository.clone(), format!("feature/startup/{index:04}"))
}

fn complete_startup_document(
    planner: &mut Planner,
    items: Vec<(BranchKey, Generation)>,
    seen: &mut HashSet<BranchKey>,
    now: Instant,
) {
    for (key, generation) in items {
        assert!(
            seen.insert(key.clone()),
            "a branch reentered its startup round"
        );
        let index = key
            .branch
            .as_str()
            .strip_prefix("feature/startup/")
            .expect("startup branch prefix")
            .parse::<usize>()
            .expect("startup branch index");
        let lookup = if index % 2 == 0 {
            Lookup::NoPr
        } else {
            Lookup::Found(pull_request(
                u32::try_from(index).expect("startup PR number"),
                PullRequestState::Open,
                None,
                false,
                Timestamp(1_000_000),
            ))
        };
        planner.on_lookup(&key, generation, Ok(lookup), now);
    }
}

fn run_until_sweep(planner: &mut Planner, key: &BranchKey, base: Instant, limit_secs: u64) -> u64 {
    for seconds in 1..=limit_secs {
        let now = plus(base, seconds);
        while let Some(work) = planner.next_work(now, normal) {
            match work {
                Work::Gate {
                    repo,
                    page,
                    generation: gate_generation,
                } => {
                    planner.on_gate(&repo, page, gate_generation, Ok(not_modified()), now);
                }
                Work::Sweep { items, .. } => {
                    if items.iter().any(|(found, _)| found == key) {
                        return seconds;
                    }
                    for (found, generation) in items {
                        planner.on_lookup(&found, generation, Ok(Lookup::NoPr), now);
                    }
                }
                Work::LookupOwned { .. } => panic!("this scenario has no foreign-only lookup"),
            }
        }
    }
    panic!("expected branch sweep within {limit_secs}s");
}

#[test]
fn unchanged_evidence_keeps_generation_and_changed_evidence_rearms() {
    let base = Instant::now();
    let key = branch("feature/a");
    let evidence = Evidence { upstream: true };
    let mut planner = Planner::new(config(base));

    let first = planner.track(key.clone(), evidence, base);
    assert_eq!(planner.track(key.clone(), evidence, plus(base, 5)), first);

    clear_initial_gate(&mut planner, base);
    complete_first_sweep(&mut planner, &key, base, Lookup::NoPr);
    let changed = planner.track(key.clone(), Evidence { upstream: false }, plus(base, 20));
    assert!(changed > first);

    let (_, items) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(items, vec![(key, changed)]);
}

#[test]
fn local_push_and_refresh_invalidate_in_flight_generations() {
    let base = Instant::now();
    let key = branch("feature/pushed");
    let mut planner = Planner::new(config(base));
    let first = planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);

    let (_, first_batch) = take_sweep(&mut planner, base);
    assert_eq!(first_batch[0].1, first);
    planner.local_push(&key, plus(base, 1));
    let pushed = planner.generation(&key).expect("the branch is tracked");
    assert!(pushed > first);
    assert!(
        planner
            .on_lookup(
                &key,
                first,
                Ok(Lookup::Found(pull_request(
                    1,
                    PullRequestState::Open,
                    None,
                    false,
                    Timestamp(1_000_001),
                ))),
                plus(base, 2),
            )
            .is_none()
    );

    let (_, pushed_batch) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(pushed_batch[0].1, pushed);
    planner.refresh(&key, plus(base, 31));
    let refreshed = planner.generation(&key).expect("the branch is tracked");
    assert!(refreshed > pushed);
    assert!(
        planner
            .on_lookup(&key, pushed, Ok(Lookup::NoPr), plus(base, 32))
            .is_none()
    );

    let (lane, refresh_batch) = take_sweep(&mut planner, plus(base, 60));
    assert_eq!(lane, Lane::Interactive);
    assert_eq!(refresh_batch[0].1, refreshed);
    planner.on_lookup(&key, refreshed, Ok(Lookup::NoPr), plus(base, 61));
    planner.refresh(&key, plus(base, 80));
    assert_eq!(planner.generation(&key), Some(refreshed));
}

#[test]
fn rearmed_no_pr_lookup_reports_removal_of_the_cached_pull_request() {
    let base = Instant::now();
    let key = branch("feature/removal");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);

    let (_, first_batch) = take_sweep(&mut planner, base);
    let initial = first_batch[0].1;
    let found = pull_request(
        55,
        PullRequestState::Open,
        Some(ChecksState::Passing),
        false,
        Timestamp(1_000_005),
    );
    assert_eq!(
        planner.on_lookup(&key, initial, Ok(Lookup::Found(found.clone())), base),
        Some(fleet_github::poller::Change {
            key: key.clone(),
            pull_request: Some(found),
        })
    );

    planner.local_push(&key, plus(base, 1));
    let rearmed = planner
        .generation(&key)
        .expect("the branch remains tracked");
    let (_, second_batch) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(second_batch[0].1, rearmed);
    assert_eq!(
        planner.on_lookup(&key, rearmed, Ok(Lookup::NoPr), plus(base, 30)),
        Some(fleet_github::poller::Change {
            key,
            pull_request: None,
        })
    );
}

#[test]
fn auth_change_clears_auth_backoff_and_invalidates_in_flight_results_in_stable_order() {
    let base = Instant::now();
    let z = branch("feature/z");
    let a = branch("feature/a");
    let mut planner = Planner::new(config(base));
    planner.track(z.clone(), Evidence { upstream: true }, base);
    planner.track(a.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    let (_, batch) = take_sweep(&mut planner, base);
    let z_generation = batch
        .iter()
        .find(|(key, _)| key == &z)
        .map(|(_, generation)| *generation)
        .expect("the first sweep includes z");
    planner.on_lookup(&z, z_generation, Err(GithubError::NotAuthenticated), base);
    assert_eq!(planner.next_wake(), Some(plus(base, 30 * 60)));

    let changed_at = plus(base, 5);
    planner.auth_changed(changed_at);
    let a_generation = planner.generation(&a).expect("a remains tracked");
    let new_z_generation = planner.generation(&z).expect("z remains tracked");
    assert!(a_generation > z_generation);
    assert!(new_z_generation > z_generation);
    assert!(
        planner
            .on_lookup(&z, z_generation, Ok(Lookup::NoPr), plus(base, 6))
            .is_none()
    );

    let Some(Work::Gate {
        repo: found_repo,
        page: 1,
        generation: gate_generation,
    }) = planner.next_work(changed_at, normal)
    else {
        panic!("authentication change makes the repository gate due");
    };
    assert_eq!(found_repo, z.repo);
    planner.on_gate(
        &found_repo,
        1,
        gate_generation,
        Ok(not_modified()),
        changed_at,
    );
    let (_, fresh_batch) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(fresh_batch.len(), 2);
    assert!(fresh_batch.contains(&(a.clone(), a_generation)));
    assert!(fresh_batch.contains(&(z.clone(), new_z_generation)));

    let mut equivalent = Planner::new(config(base));
    equivalent.track(a.clone(), Evidence { upstream: true }, base);
    equivalent.track(z.clone(), Evidence { upstream: true }, base);
    equivalent.auth_changed(changed_at);
    assert_eq!(
        equivalent.generation(&a),
        Some(a_generation),
        "generation assignment is independent of HashMap order"
    );
    assert_eq!(equivalent.generation(&z), Some(new_z_generation));
}

#[test]
fn auth_change_resets_rate_stops_for_the_replacement_credential() {
    let base = Instant::now();
    let key = branch("feature/token");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    let (_, batch) = take_sweep(&mut planner, base);
    planner.on_lookup(
        &key,
        batch[0].1,
        Err(GithubError::RateLimited {
            retry_at: Timestamp(1_500_000),
            secondary: false,
        }),
        base,
    );
    assert!(planner.next_work(plus(base, 1), normal).is_none());

    let changed_at = plus(base, 2);
    planner.auth_changed(changed_at);
    let generation = planner
        .generation(&key)
        .expect("the branch remains tracked");
    let Some(Work::Gate {
        repo,
        page,
        generation: gate_generation,
    }) = planner.next_work(changed_at, normal)
    else {
        panic!("credential change makes the repository gate due");
    };
    planner.on_gate(&repo, page, gate_generation, Ok(not_modified()), changed_at);
    let (_, rearmed) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(rearmed, vec![(key, generation)]);
}

#[test]
fn refresh_skips_a_recent_lookup_but_not_a_recent_gate_response() {
    let base = Instant::now();
    let key = branch("feature/recent");
    let mut planner = Planner::new(config(base));
    let generation = planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    complete_first_sweep(&mut planner, &key, base, Lookup::NoPr);

    planner.refresh(&key, plus(base, 29));
    assert_eq!(planner.generation(&key), Some(generation));
    planner.refresh(&key, plus(base, 30));
    let forced = planner.generation(&key).expect("the branch is tracked");
    assert!(forced > generation);
}

#[test]
fn sweeps_coalesce_thirty_seconds_ahead_and_drain_rounds_without_document_spacing() {
    let base = Instant::now();
    let repository = repo();
    let mut planner = Planner::new(config(base));
    let mut keys = Vec::new();
    for index in 0..60 {
        let key = BranchKey::new(repository.clone(), format!("feature/{index:02}"));
        planner.track(key.clone(), Evidence { upstream: true }, base);
        keys.push(key);
    }

    clear_initial_gate(&mut planner, base);
    let future_key = BranchKey::new(repository, "feature/future");
    let future_generation = planner.track(
        future_key.clone(),
        Evidence { upstream: true },
        plus(base, 29),
    );
    let (_, first) = take_sweep(&mut planner, base);
    assert_eq!(first.len(), 25);
    assert!(first.iter().all(|(key, _)| keys.contains(key)));

    let (_, second) = take_sweep(&mut planner, base);
    assert_eq!(second.len(), 25);
    let (_, third) = take_sweep(&mut planner, base);
    assert_eq!(third.len(), 11);
    assert!(
        third
            .iter()
            .any(|(key, generation)| { key == &future_key && *generation == future_generation })
    );
    let all = first
        .into_iter()
        .chain(second)
        .chain(third)
        .map(|(key, _)| key)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(all.len(), 61);
    assert!(planner.next_work(base, normal).is_none());
}

#[test]
fn thousand_branch_startup_drains_forty_documents_without_staleness() {
    let base = Instant::now();
    let mut planner = startup_planner(base, 1_000);
    let mut seen = HashSet::with_capacity(1_000);
    let mut documents = 0;
    while let Some(work) = planner.next_work(base, normal) {
        let Work::Sweep { lane, items } = work else {
            panic!("startup round contains only sweep documents");
        };
        assert_eq!(lane, Lane::Background);
        assert!(items.len() <= 25);
        documents += 1;
        complete_startup_document(&mut planner, items, &mut seen, base);
    }
    assert_eq!(documents, 40);
    assert_eq!(seen.len(), 1_000);

    // With one second for each response, the same 40-document round still
    // completes well inside the 120-second idle-open cadence.
    let paced_base = Instant::now();
    let mut paced = startup_planner(paced_base, 1_000);
    let mut paced_seen = HashSet::with_capacity(1_000);
    let mut paced_documents = 0;
    let mut completed_at = None;
    for seconds in 0..120 {
        let now = plus(paced_base, seconds);
        let Some(Work::Sweep { lane, items }) = paced.next_work(now, normal) else {
            panic!("the active startup round must resume each second");
        };
        assert_eq!(lane, Lane::Background);
        assert!(items.len() <= 25);
        paced_documents += 1;
        complete_startup_document(&mut paced, items, &mut paced_seen, now);
        if paced_seen.len() == 1_000 {
            completed_at = Some(seconds);
            break;
        }
    }
    assert_eq!(paced_documents, 40);
    assert_eq!(paced_seen.len(), 1_000);
    assert!(completed_at.is_some_and(|seconds| seconds < 120));
}

#[test]
fn round_drops_rearmed_and_untracked_snapshot_entries_until_the_next_round() {
    let base = Instant::now();
    let repository = repo();
    let keys = (0..60)
        .map(|index| startup_key(&repository, index))
        .collect::<Vec<_>>();
    let mut planner = Planner::new(config(base));
    for key in &keys {
        planner.track(key.clone(), Evidence { upstream: true }, base);
    }
    clear_initial_gate(&mut planner, base);

    let (_, first) = take_sweep(&mut planner, base);
    assert_eq!(first.len(), 25);
    let rearmed_key = &keys[25];
    let removed_key = &keys[26];
    planner.local_push(rearmed_key, plus(base, 1));
    let new_generation = planner
        .generation(rearmed_key)
        .expect("rearmed branch remains tracked");
    planner.untrack(removed_key);
    let mut seen = first
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<HashSet<_>>();
    for (key, generation) in first {
        planner.on_lookup(&key, generation, Ok(Lookup::NoPr), plus(base, 1));
    }

    let now = plus(base, 1);
    let (_, second) = take_sweep(&mut planner, now);
    let (_, third) = take_sweep(&mut planner, now);
    assert_eq!(second.len(), 25);
    assert_eq!(third.len(), 8);
    for (key, _) in second.iter().chain(&third) {
        assert!(seen.insert(key.clone()), "snapshot entry repeated");
        assert_ne!(key, rearmed_key);
        assert_ne!(key, removed_key);
    }
    assert_eq!(seen.len(), 58);
    assert!(planner.next_work(now, normal).is_none());
    assert_eq!(planner.next_wake(), Some(plus(base, 30)));
    assert!(planner.next_work(plus(base, 29), normal).is_none());

    let (_, next_round) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(next_round, vec![(rearmed_key.clone(), new_generation)]);
}

#[test]
fn active_round_survives_rate_and_stopped_pace_pauses() {
    let base = Instant::now();
    let repository = repo();
    let keys = (0..60)
        .map(|index| startup_key(&repository, index))
        .collect::<Vec<_>>();
    let mut planner = Planner::new(config(base));
    for key in &keys {
        planner.track(key.clone(), Evidence { upstream: true }, base);
    }
    clear_initial_gate(&mut planner, base);

    let (_, first) = take_sweep(&mut planner, base);
    assert_eq!(first.len(), 25);
    for (index, (key, generation)) in first.into_iter().enumerate() {
        let result = if index == 0 {
            Err(GithubError::RateLimited {
                retry_at: Timestamp(1_005_000),
                secondary: false,
            })
        } else {
            Ok(Lookup::NoPr)
        };
        planner.on_lookup(&key, generation, result, base);
    }
    assert!(planner.next_work(plus(base, 1), normal).is_none());
    assert_eq!(planner.next_wake(), Some(plus(base, 5)));

    let stopped_until = Timestamp(1_010_000);
    assert!(
        planner
            .next_work(plus(base, 5), |lane, resource| {
                if (lane, resource) == (Lane::Background, Resource::Graphql) {
                    Pace::Stopped {
                        until: stopped_until,
                    }
                } else {
                    Pace::Normal
                }
            })
            .is_none()
    );
    assert_eq!(planner.next_wake(), Some(plus(base, 10)));

    let (_, second) = take_sweep(&mut planner, plus(base, 10));
    let (_, third) = take_sweep(&mut planner, plus(base, 10));
    assert_eq!(second.len(), 25);
    assert_eq!(third.len(), 10);
    assert!(planner.next_work(plus(base, 10), normal).is_none());
    assert_eq!(planner.next_wake(), Some(plus(base, 30)));
}

#[test]
fn interactive_and_background_round_spacing_is_independent() {
    let base = Instant::now();
    let repository = repo();
    let background_key = startup_key(&repository, 0);
    let interactive_key = startup_key(&repository, 1);
    let mut planner = Planner::new(config(base));
    planner.track(background_key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);

    let (lane, _) = take_sweep(&mut planner, base);
    assert_eq!(lane, Lane::Background);

    let interactive_at = plus(base, 10);
    planner.track(
        interactive_key.clone(),
        Evidence { upstream: true },
        interactive_at,
    );
    planner.refresh(&interactive_key, interactive_at);
    let Some(Work::Sweep {
        lane: Lane::Interactive,
        items,
    }) = planner.next_work(interactive_at, normal)
    else {
        panic!("the interactive lane starts independently of background spacing");
    };
    assert_eq!(items[0].0, interactive_key);

    let rearm_at = plus(base, 15);
    planner.local_push(&background_key, rearm_at);
    let next_interactive_key = startup_key(&repository, 2);
    planner.track(
        next_interactive_key.clone(),
        Evidence { upstream: true },
        rearm_at,
    );
    planner.refresh(&next_interactive_key, rearm_at);

    let background_again = plus(base, 30);
    let (lane, items) = take_sweep(&mut planner, background_again);
    assert_eq!(lane, Lane::Background);
    let background_generation = planner
        .generation(&background_key)
        .expect("rearmed background branch remains tracked");
    assert_eq!(items, vec![(background_key.clone(), background_generation)]);
    assert!(planner.next_work(background_again, normal).is_none());
    assert_eq!(planner.next_wake(), Some(plus(base, 40)));

    let (lane, items) = take_sweep(&mut planner, plus(base, 40));
    assert_eq!(lane, Lane::Interactive);
    assert_eq!(items[0].0, next_interactive_key);
}

#[test]
fn state_cadences_include_jitter_and_pending_checks_or_queue_speed_up() {
    let cases = [
        (
            "pending",
            pull_request(
                2,
                PullRequestState::Open,
                Some(ChecksState::Pending),
                false,
                Timestamp(1_000_000),
            ),
            51,
            69,
        ),
        (
            "queued draft",
            pull_request(3, PullRequestState::Draft, None, true, Timestamp(1_000_000)),
            51,
            69,
        ),
        (
            "idle open",
            pull_request(
                4,
                PullRequestState::Open,
                Some(ChecksState::Passing),
                false,
                Timestamp(1_000_000),
            ),
            102,
            138,
        ),
        (
            "closed",
            pull_request(
                6,
                PullRequestState::Closed,
                None,
                false,
                Timestamp(1_000_000),
            ),
            1_530,
            2_070,
        ),
    ];

    for (name, pr, earliest, latest) in cases {
        let base = Instant::now();
        let key = branch(name);
        let mut planner = Planner::new(config(base));
        let generation = planner.track(key.clone(), Evidence { upstream: true }, base);
        clear_initial_gate(&mut planner, base);
        let (_, items) = take_sweep(&mut planner, base);
        planner.on_lookup(&key, generation, Ok(Lookup::Found(pr)), base);

        let started = run_until_sweep(&mut planner, &key, base, latest + 1);
        assert!(
            started >= earliest,
            "{name}: started at {started}s too early"
        );
        assert!(
            started <= latest + 1,
            "{name}: started at {started}s too late"
        );
        assert_eq!(items[0].1, generation);
    }
}

#[test]
fn slow_pace_multiplies_the_next_branch_cadence() {
    let base = Instant::now();
    let key = branch("feature/slow");
    let mut planner = Planner::new(config(base));
    let generation = planner.track(key.clone(), Evidence { upstream: true }, base);
    let Some(Work::Gate {
        repo,
        page,
        generation: gate_generation,
    }) = planner.next_work(base, normal)
    else {
        panic!("gate should be the first request");
    };
    planner.on_gate(&repo, page, gate_generation, Ok(not_modified()), base);
    let Some(Work::Sweep { items, .. }) =
        planner.next_work(base, |lane, resource| match (lane, resource) {
            (Lane::Background, Resource::Graphql) => Pace::Slow,
            _ => Pace::Normal,
        })
    else {
        panic!("the branch should be swept");
    };
    assert_eq!(items[0].1, generation);
    planner.on_lookup(
        &key,
        generation,
        Ok(Lookup::Found(pull_request(
            5,
            PullRequestState::Open,
            None,
            false,
            Timestamp(1_000_000),
        ))),
        base,
    );
    let started = run_until_sweep(&mut planner, &key, base, 277);
    assert!((204..=277).contains(&started));
}

#[test]
fn merged_is_terminal_until_push_or_a_new_gate_head() {
    let base = Instant::now();
    let key = branch("feature/merged");
    let mut planner = Planner::new(config(base));
    let generation = planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    complete_first_sweep(
        &mut planner,
        &key,
        base,
        Lookup::Found(pull_request(
            8,
            PullRequestState::Merged,
            None,
            false,
            Timestamp(1_000_000),
        )),
    );
    assert_eq!(planner.next_wake(), Some(plus(base, 120)));

    planner.local_push(&key, plus(base, 1));
    let pushed = planner
        .generation(&key)
        .expect("tracked branch rearms on push");
    assert!(pushed > generation);
    let (_, items) = take_sweep(&mut planner, plus(base, 30));
    assert_eq!(items[0].1, pushed);
}

#[test]
fn no_pr_uses_upstream_evidence_to_choose_hourly_or_terminal_cadence() {
    let base = Instant::now();
    for upstream in [true, false] {
        let key = BranchKey::new(repo(), format!("feature/no-pr-{upstream}"));
        let mut planner = Planner::new(config(base));
        let generation = planner.track(key.clone(), Evidence { upstream }, base);
        clear_initial_gate(&mut planner, base);
        complete_first_sweep(&mut planner, &key, base, Lookup::NoPr);

        if upstream {
            let started = run_until_sweep(&mut planner, &key, base, 4_141);
            assert!((3_060..=4_141).contains(&started));
        } else {
            for tick in (30..=600).step_by(30) {
                while let Some(work) = planner.next_work(plus(base, tick), normal) {
                    match work {
                        Work::Gate {
                            repo,
                            page,
                            generation: gate_generation,
                        } => {
                            planner.on_gate(
                                &repo,
                                page,
                                gate_generation,
                                Ok(not_modified()),
                                plus(base, tick),
                            );
                        }
                        Work::Sweep { .. } => panic!("branch without an upstream retried"),
                        Work::LookupOwned { .. } => panic!("no owned lookup was requested"),
                    }
                }
            }
            planner.refresh(&key, plus(base, 601));
            let forced = planner.generation(&key).expect("the branch is tracked");
            assert!(forced > generation);
        }
    }
}

#[test]
fn foreign_only_queues_owned_lookup_without_recording_negative_result() {
    let base = Instant::now();
    let key = branch("feature/fork-collision");
    let mut planner = Planner::new(config(base));
    let generation = planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    let (_, items) = take_sweep(&mut planner, base);
    planner.on_lookup(&key, items[0].1, Ok(Lookup::ForeignOnly), base);

    let Some(Work::LookupOwned {
        key: owned,
        r#gen,
        lane: Lane::Background,
    }) = planner.next_work(base, normal)
    else {
        panic!("foreign-only lookup needs an owner-qualified REST read");
    };
    assert_eq!(owned, key);
    assert_eq!(r#gen, generation);
    let change = planner
        .on_lookup(
            &key,
            r#gen,
            Ok(Lookup::Found(pull_request(
                11,
                PullRequestState::Open,
                None,
                false,
                Timestamp(1_000_001),
            ))),
            plus(base, 1),
        )
        .expect("the owned lookup completes with a negative result");
    assert_eq!(change.key, key);
    assert_eq!(change.pull_request.as_ref().map(|pr| pr.number), Some(11));
    assert!(planner.next_wake().is_some());
}

#[test]
fn stopped_quota_waits_for_mapped_timestamp_without_spinning() {
    let base = Instant::now();
    let key = branch("feature/quota");
    let mut planner = Planner::new(config(base));
    planner.track(key, Evidence { upstream: true }, base);
    let until = Timestamp(1_005_000);
    assert!(
        planner
            .next_work(base, |_, _| Pace::Stopped { until })
            .is_none()
    );
    assert_eq!(planner.next_wake(), Some(plus(base, 5)));
}

#[test]
fn rate_limit_retries_at_retry_at_and_permission_errors_back_off_the_repo() {
    let base = Instant::now();
    let key = branch("feature/errors");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    let (_, items) = take_sweep(&mut planner, base);
    planner.on_lookup(
        &key,
        items[0].1,
        Err(GithubError::RateLimited {
            retry_at: Timestamp(1_010_000),
            secondary: false,
        }),
        base,
    );
    assert_eq!(planner.next_work(plus(base, 9), normal), None);
    // The retry is due after ten seconds, but its lane cannot start again
    // until thirty seconds after the previous sweep.
    assert_eq!(planner.next_wake(), Some(plus(base, 30)));

    let base = Instant::now();
    let key = branch("feature/permission");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    let Some(Work::Gate {
        repo,
        page,
        generation: gate_generation,
    }) = planner.next_work(base, normal)
    else {
        panic!("gate should bootstrap");
    };
    planner.on_gate(
        &repo,
        page,
        gate_generation,
        Err(GithubError::PermissionDenied),
        base,
    );
    assert_eq!(planner.next_wake(), Some(plus(base, 30 * 60)));
    assert!(planner.next_work(plus(base, 30 * 60 - 1), normal).is_none());
}

#[test]
fn gate_pages_resume_after_failure_and_advance_only_after_full_coverage() {
    let base = Instant::now();
    let key = branch("feature/gated");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    complete_first_sweep(&mut planner, &key, base, Lookup::NoPr);

    let Some(Work::Gate {
        repo,
        page: 1,
        generation: gate_generation,
    }) = planner.next_work(plus(base, 120), normal)
    else {
        panic!("the first periodic gate is due at 120 seconds");
    };
    let first_page = (0..100)
        .map(|index| {
            let branch = if index == 0 {
                "feature/gated"
            } else {
                "archive/untracked"
            };
            head(index + 1, branch, "acme", 2_000)
        })
        .collect();
    planner.on_gate(
        &repo,
        1,
        gate_generation,
        Ok(page(first_page, true)),
        plus(base, 120),
    );
    let (_, rearmed) = take_sweep(&mut planner, plus(base, 120));
    for (key, generation) in rearmed {
        planner.on_lookup(&key, generation, Ok(Lookup::NoPr), plus(base, 120));
    }

    let Some(Work::Gate { page: 2, .. }) = planner.next_work(plus(base, 120), normal) else {
        panic!("page 2 should continue the same gate cycle");
    };
    planner.on_gate(
        &repo,
        2,
        gate_generation,
        Err(GithubError::Network("temporary fixture failure".into())),
        plus(base, 120),
    );
    let retry_at = plus(base, 121);
    let Some(Work::Gate { page: 2, .. }) = planner.next_work(retry_at, normal) else {
        panic!("failed page must resume at the same page number");
    };
    let second_page = (100..200)
        .map(|index| head(index + 1, "archive/untracked", "acme", 2_000))
        .collect();
    planner.on_gate(
        &repo,
        2,
        gate_generation,
        Ok(GatePage {
            not_modified: true,
            prs: second_page,
            has_next: true,
        }),
        retry_at,
    );
    let Some(Work::Gate { page: 3, .. }) = planner.next_work(retry_at, normal) else {
        panic!("page 3 should continue");
    };
    let third_page = (200..300)
        .map(|index| head(index + 1, "archive/untracked", "acme", 2_000))
        .collect();
    planner.on_gate(
        &repo,
        3,
        gate_generation,
        Ok(page(third_page, true)),
        retry_at,
    );

    // Three gate pages are allowed per tick. Page 4 is the third start at this
    // timestamp; page 5 has to wait for the next scheduler tick.
    let Some(Work::Gate { page: 4, .. }) = planner.next_work(retry_at, normal) else {
        panic!("page 4 should be the third page in this tick");
    };
    let fourth_page = (300..400)
        .map(|index| head(index + 1, "archive/untracked", "acme", 2_000))
        .collect();
    planner.on_gate(
        &repo,
        4,
        gate_generation,
        Ok(page(fourth_page, true)),
        retry_at,
    );
    assert!(planner.next_work(retry_at, normal).is_none());
    let fourth_tick = plus(base, 122);
    let Some(Work::Gate { page: 5, .. }) = planner.next_work(fourth_tick, normal) else {
        panic!("page 5 should resume on the next tick");
    };
    let final_page = (400..410)
        .map(|index| head(index + 1, "archive/untracked", "acme", 2_000))
        .chain([head(411, "feature/gated", "acme", 2_000)])
        .collect();
    planner.on_gate(
        &repo,
        5,
        gate_generation,
        Ok(page(final_page, false)),
        fourth_tick,
    );
    assert!(planner.next_work(fourth_tick, normal).is_none());

    let (_, batch) = take_sweep(&mut planner, plus(base, 150));
    assert_eq!(batch.len(), 1);
    assert!(batch[0].1 > Generation(1));
}

#[test]
fn equal_watermark_boundary_is_deduplicated_and_owned_heads_only_rearm() {
    let base = Instant::now();
    let key = branch("feature/gated");
    let mut planner = Planner::new(config(base));
    let initial = planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    complete_first_sweep(&mut planner, &key, base, Lookup::NoPr);

    let gate_time = plus(base, 120);
    let Some(Work::Gate {
        repo,
        page: 1,
        generation: gate_generation,
    }) = planner.next_work(gate_time, normal)
    else {
        panic!("gate should be due");
    };
    let heads = vec![
        head(1, "feature/gated", "AnotherFork", 2_000),
        head(2, "untracked/branch", "acme", 2_000),
        head(3, "feature/gated", "ACME", 2_000),
    ];
    planner.on_gate(&repo, 1, gate_generation, Ok(page(heads, false)), gate_time);
    let Some(Work::Sweep { items, .. }) = planner.next_work(gate_time, normal) else {
        panic!("the owned, tracked head should rearm the branch");
    };
    let current_generation = items[0].1;
    assert!(current_generation > initial);
    planner.on_lookup(
        &key,
        current_generation,
        Ok(Lookup::Found(pull_request(
            3,
            PullRequestState::Merged,
            None,
            false,
            Timestamp(2_000),
        ))),
        gate_time,
    );

    let next_gate = plus(base, 240);
    let Some(Work::Gate { page: 1, .. }) = planner.next_work(next_gate, normal) else {
        panic!("next gate cycle should be due");
    };
    planner.on_gate(
        &repo,
        1,
        gate_generation,
        Ok(page(
            vec![
                head(3, "feature/gated", "acme", 2_000),
                head(4, "feature/gated", "acme", 1_999),
            ],
            true,
        )),
        next_gate,
    );
    // The identical (number, updated_at) at the strict boundary is not a new
    // gate hit; the older row ends coverage on this page.
    assert!(planner.next_work(next_gate, normal).is_none());
    assert_eq!(
        planner.track(key, Evidence { upstream: true }, next_gate),
        current_generation
    );
}

#[test]
fn untracking_every_branch_discards_the_remaining_round() {
    let base = Instant::now();
    let repository = repo();
    let mut planner = startup_planner(base, 60);
    let (_, first) = take_sweep(&mut planner, base);
    assert_eq!(first.len(), 25);
    for index in 0..60 {
        planner.untrack(&startup_key(&repository, index));
    }
    assert_eq!(planner.next_wake(), None);
    assert_eq!(planner.next_work(base, normal), None);
}

#[test]
fn background_reserve_preserves_interactive_refresh_and_hard_pauses_stop_it() {
    let base = Instant::now();
    let key = branch("feature/reserve");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    let (_, items) = take_sweep(&mut planner, base);
    let until = Timestamp(1_300_000);
    planner.on_lookup(
        &key,
        items[0].1,
        Err(GithubError::RateLimited {
            retry_at: until,
            secondary: false,
        }),
        base,
    );
    planner.refresh(&key, plus(base, 1));
    let reserve = |lane, _| {
        if lane == Lane::Background {
            Pace::Stopped { until }
        } else {
            Pace::Normal
        }
    };
    let Some(Work::Sweep {
        lane: Lane::Interactive,
        items,
    }) = planner.next_work(plus(base, 1), reserve)
    else {
        panic!("a background quota reserve must not block a user refresh");
    };
    planner.on_lookup(
        &key,
        items[0].1,
        Err(GithubError::RateLimited {
            retry_at: until,
            secondary: true,
        }),
        plus(base, 1),
    );
    planner.refresh(&key, plus(base, 2));
    assert!(planner.next_work(plus(base, 2), normal).is_none());
    assert_eq!(planner.next_wake(), Some(plus(base, 300)));
    assert!(matches!(
        planner.next_work(plus(base, 300), normal),
        Some(Work::Sweep {
            lane: Lane::Interactive,
            ..
        })
    ));

    let mut hard = Planner::new(config(base));
    hard.track(key.clone(), Evidence { upstream: true }, base);
    hard.refresh(&key, base);
    assert!(
        hard.next_work(base, |_, _| Pace::Stopped { until })
            .is_none()
    );
    assert_eq!(hard.next_wake(), Some(plus(base, 300)));
}

#[test]
fn refresh_fork_fallback_keeps_interactive_lane_including_retries() {
    let base = Instant::now();
    let key = branch("feature/interactive-fork");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: true }, base);
    clear_initial_gate(&mut planner, base);
    planner.refresh(&key, base);
    let (lane, items) = take_sweep(&mut planner, base);
    assert_eq!(lane, Lane::Interactive);
    planner.on_lookup(&key, items[0].1, Ok(Lookup::ForeignOnly), base);
    let reserve = |lane, _| {
        if lane == Lane::Background {
            Pace::Stopped {
                until: Timestamp(1_300_000),
            }
        } else {
            Pace::Normal
        }
    };
    let Some(Work::LookupOwned {
        key: found,
        r#gen,
        lane,
    }) = planner.next_work(base, reserve)
    else {
        panic!("the owned fallback should run despite the background reserve");
    };
    assert_eq!(found, key);
    assert_eq!(lane, Lane::Interactive);
    planner.on_lookup(
        &key,
        r#gen,
        Err(GithubError::Network("fixture".into())),
        base,
    );
    assert!(matches!(
        planner.next_work(plus(base, 1), reserve),
        Some(Work::LookupOwned {
            lane: Lane::Interactive,
            ..
        })
    ));
}

#[test]
fn initial_gate_processes_page_one_and_seeds_watermark_without_history_scan() {
    let base = Instant::now();
    let key = branch("feature/history");
    let mut planner = Planner::new(config(base));
    let initial = planner.track(key.clone(), Evidence { upstream: false }, base);
    let Some(Work::Gate {
        repo,
        page: 1,
        generation,
    }) = planner.next_work(base, normal)
    else {
        panic!("initial gate");
    };
    let rows = std::iter::once(head(1, &key.branch, "acme", 10_000))
        .chain((2..101).map(|number| {
            head(
                number,
                "archive/untracked",
                "acme",
                10_000 - i64::from(number),
            )
        }))
        .collect();
    planner.on_gate(&repo, 1, generation, Ok(page(rows, true)), base);
    assert!(planner.generation(&key).expect("tracked") > initial);
    let (_, items) = take_sweep(&mut planner, base);
    planner.on_lookup(&key, items[0].1, Ok(Lookup::NoPr), base);
    assert_eq!(planner.next_work(base, normal), None);
    assert_eq!(planner.next_wake(), Some(plus(base, 120)));
    let Some(Work::Gate { generation, .. }) = planner.next_work(plus(base, 120), normal) else {
        panic!("incremental gate");
    };
    let before = planner.generation(&key);
    planner.on_gate(
        &repo,
        1,
        generation,
        Ok(page(
            vec![
                head(1, &key.branch, "acme", 10_001),
                head(2, "archive/untracked", "acme", 9_998),
            ],
            true,
        )),
        plus(base, 120),
    );
    assert!(planner.generation(&key) > before);
    let (_, items) = take_sweep(&mut planner, plus(base, 120));
    planner.on_lookup(&key, items[0].1, Ok(Lookup::NoPr), plus(base, 120));
    assert_eq!(planner.next_work(plus(base, 120), normal), None);
}

#[test]
fn stale_gate_epochs_are_ignored_after_retracking_and_auth_changes() {
    let base = Instant::now();
    let key = branch("feature/retracked-gate");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: false }, base);
    let Some(Work::Gate {
        repo,
        page: gate_page,
        generation: old,
    }) = planner.next_work(base, normal)
    else {
        panic!("old gate");
    };
    planner.untrack(&key);
    let branch_gen = planner.track(key.clone(), Evidence { upstream: false }, plus(base, 1));
    let Some(Work::Gate {
        generation: current,
        ..
    }) = planner.next_work(plus(base, 1), normal)
    else {
        panic!("replacement gate");
    };
    assert_ne!(old, current);
    planner.on_gate(
        &repo,
        gate_page,
        old,
        Err(GithubError::PermissionDenied),
        plus(base, 1),
    );
    assert_eq!(planner.generation(&key), Some(branch_gen));
    planner.on_gate(
        &repo,
        gate_page,
        current,
        Ok(page_fixture_seed()),
        plus(base, 1),
    );
    let (_, items) = take_sweep(&mut planner, plus(base, 1));
    planner.on_lookup(&key, items[0].1, Ok(Lookup::NoPr), plus(base, 1));

    planner.auth_changed(plus(base, 2));
    let Some(Work::Gate {
        generation: authenticated,
        ..
    }) = planner.next_work(plus(base, 2), normal)
    else {
        panic!("auth gate");
    };
    assert_ne!(current, authenticated);
    let branch_gen = planner.generation(&key);
    planner.on_gate(
        &repo,
        gate_page,
        current,
        Ok(page(vec![head(10, &key.branch, "acme", 100)], false)),
        plus(base, 2),
    );
    assert_eq!(planner.generation(&key), branch_gen);
    planner.on_gate(
        &repo,
        gate_page,
        authenticated,
        Ok(page(vec![head(10, &key.branch, "acme", 100)], false)),
        plus(base, 2),
    );
    assert!(planner.generation(&key) > branch_gen);
}

#[test]
fn an_empty_initial_gate_still_pages_a_later_burst_of_new_prs() {
    let base = Instant::now();
    let key = branch("feature/new-after-empty");
    let mut planner = Planner::new(config(base));
    planner.track(key.clone(), Evidence { upstream: false }, base);
    let Some(Work::Gate {
        repo,
        page: 1,
        generation,
    }) = planner.next_work(base, normal)
    else {
        panic!("initial empty gate");
    };
    planner.on_gate(&repo, 1, generation, Ok(page(Vec::new(), false)), base);
    let (_, items) = take_sweep(&mut planner, base);
    planner.on_lookup(&key, items[0].1, Ok(Lookup::NoPr), base);
    let now = plus(base, 120);
    let Some(Work::Gate { generation, .. }) = planner.next_work(now, normal) else {
        panic!("later populated gate");
    };
    planner.on_gate(
        &repo,
        1,
        generation,
        Ok(page(
            (1..=100)
                .map(|number| head(number, "archive/untracked", "acme", 100))
                .collect(),
            true,
        )),
        now,
    );
    assert!(matches!(
        planner.next_work(now, normal),
        Some(Work::Gate { page: 2, .. })
    ));
    let before = planner.generation(&key);
    planner.on_gate(
        &repo,
        2,
        generation,
        Ok(page(vec![head(101, &key.branch, "acme", 100)], false)),
        now,
    );
    assert!(planner.generation(&key) > before);
    assert!(matches!(
        planner.next_work(now, normal),
        Some(Work::Sweep { .. })
    ));
}

#[test]
fn gate_hits_preserve_queued_user_refreshes() {
    let base = Instant::now();
    // Queued sweeps and fallbacks have not read GitHub yet, so they cover the hit.
    for stage in ["due", "round", "owned-due"] {
        let mut planner = Planner::new(config(base));
        let key = branch("feature/user-refresh");
        planner.track(key.clone(), Evidence { upstream: true }, base);
        let mut peers = Vec::new();
        if stage == "round" {
            // Snapshot the target into the second document of an Interactive round.
            for index in 0..25 {
                let peer = branch(&format!("feature/peer-{index}"));
                planner.track(peer.clone(), Evidence { upstream: true }, base);
                peers.push(peer);
            }
        }
        let Some(Work::Gate {
            repo,
            page: gate_page,
            generation: gate_generation,
        }) = planner.next_work(base, normal)
        else {
            panic!("initial gate");
        };
        for peer in &peers {
            planner.refresh(peer, base);
        }
        planner.refresh(&key, base);
        let generation = planner.generation(&key).expect("tracked refresh");
        if stage == "round" {
            let (lane, items) = take_sweep(&mut planner, base);
            assert_eq!(lane, Lane::Interactive);
            assert_eq!(items.len(), 25);
            assert!(items.iter().all(|(found, _)| found != &key));
        } else if stage != "due" {
            let (lane, items) = take_sweep(&mut planner, base);
            assert_eq!(lane, Lane::Interactive);
            assert_eq!(items, vec![(key.clone(), generation)]);
            if stage.starts_with("owned") {
                planner.on_lookup(&key, generation, Ok(Lookup::ForeignOnly), base);
            }
        }
        planner.on_gate(
            &repo,
            gate_page,
            gate_generation,
            Ok(page(vec![head(123, &key.branch, "acme", 2_000)], false)),
            plus(base, 1),
        );
        assert_eq!(
            planner.generation(&key),
            Some(generation),
            "{stage}: gate invalidated the user lookup"
        );
        let reserved = |lane, _| {
            if lane == Lane::Background {
                Pace::Stopped {
                    until: Timestamp(1_300_000),
                }
            } else {
                Pace::Normal
            }
        };
        match stage {
            "due" | "round" => {
                let Some(Work::Sweep { lane, items }) = planner.next_work(plus(base, 1), reserved)
                else {
                    panic!("{stage}: user refresh was blocked by the background reserve");
                };
                assert_eq!(lane, Lane::Interactive);
                assert_eq!(items, vec![(key.clone(), generation)]);
            }
            "owned-due" => {
                let Some(Work::LookupOwned {
                    key: found,
                    r#gen,
                    lane,
                }) = planner.next_work(plus(base, 1), reserved)
                else {
                    panic!("gate replaced the user's owned lookup");
                };
                assert_eq!(found, key);
                assert_eq!(r#gen, generation);
                assert_eq!(lane, Lane::Interactive);
            }
            _ => unreachable!(),
        }
        let pr = pull_request(123, PullRequestState::Merged, None, false, Timestamp(2_000));
        let change = planner
            .on_lookup(
                &key,
                generation,
                Ok(Lookup::Found(pr.clone())),
                plus(base, 2),
            )
            .expect("the user lookup must still apply");
        assert_eq!(change.pull_request, Some(pr));
        // Once the user lookup completes, subsequent gate hits must re-arm it normally.
        let later = plus(base, 121);
        let Some(Work::Gate {
            repo,
            page: gate_page,
            generation: gate_generation,
        }) = planner.next_work(later, normal)
        else {
            panic!("later gate should be due");
        };
        planner.on_gate(
            &repo,
            gate_page,
            gate_generation,
            Ok(page(vec![head(123, &key.branch, "acme", 3_000)], false)),
            later,
        );
        assert!(planner.generation(&key).expect("tracked") > generation);
    }
}

#[test]
fn gate_hits_replace_in_flight_lookups_on_their_original_lane() {
    let base = Instant::now();
    for lane in [Lane::Interactive, Lane::Background] {
        for owned in [false, true] {
            for upstream in [false, true] {
                let case = format!("{lane:?}, owned={owned}, upstream={upstream}");
                let mut planner = Planner::new(config(base));
                let key = branch("feature/new-pr");
                planner.track(key.clone(), Evidence { upstream }, base);
                let Some(Work::Gate {
                    repo,
                    page: gate_page,
                    generation: gate_generation,
                }) = planner.next_work(base, normal)
                else {
                    panic!("{case}: initial gate");
                };
                if lane == Lane::Interactive {
                    planner.refresh(&key, base);
                }
                let (issued_lane, items) = take_sweep(&mut planner, base);
                assert_eq!(issued_lane, lane, "{case}");
                let old_generation = items[0].1;
                if owned {
                    planner.on_lookup(&key, old_generation, Ok(Lookup::ForeignOnly), base);
                    assert!(
                        matches!(
                            planner.next_work(base, normal),
                            Some(Work::LookupOwned { lane: issued_lane, .. }) if issued_lane == lane
                        ),
                        "{case}: owned fallback must be in flight"
                    );
                }
                // The old read may already have returned NoPr at GitHub. A new
                // PR appears before the gate's later read, so it needs another lookup.
                planner.on_gate(
                    &repo,
                    gate_page,
                    gate_generation,
                    Ok(page(vec![head(123, &key.branch, "acme", 2_000)], false)),
                    plus(base, 1),
                );
                let generation = planner.generation(&key).expect("tracked");
                assert!(
                    generation > old_generation,
                    "{case}: gate must invalidate the old read"
                );
                assert!(
                    planner
                        .on_lookup(&key, old_generation, Ok(Lookup::NoPr), plus(base, 2))
                        .is_none(),
                    "{case}: stale NoPr must not be published"
                );
                let now = plus(base, if lane == Lane::Interactive { 2 } else { 30 });
                let pace = |requested_lane, _| {
                    if lane == Lane::Interactive && requested_lane == Lane::Background {
                        Pace::Stopped {
                            until: Timestamp(1_300_000),
                        }
                    } else {
                        Pace::Normal
                    }
                };
                assert!(
                    planner.next_wake().expect("follow-up wake") <= now,
                    "{case}"
                );
                let Some(Work::Sweep {
                    lane: next_lane,
                    items,
                }) = planner.next_work(now, pace)
                else {
                    panic!("{case}: gate follow-up must remain scheduled");
                };
                assert_eq!(next_lane, lane, "{case}: follow-up lane");
                assert_eq!(items, vec![(key.clone(), generation)], "{case}");
                // A stale completion arriving after the replacement starts must
                // also leave that replacement intact.
                assert!(
                    planner
                        .on_lookup(&key, old_generation, Ok(Lookup::NoPr), now)
                        .is_none(),
                    "{case}"
                );
                let pr = pull_request(123, PullRequestState::Open, None, false, Timestamp(2_000));
                let change = planner
                    .on_lookup(&key, generation, Ok(Lookup::Found(pr.clone())), now)
                    .expect("fresh result must be applied");
                assert_eq!(change.pull_request, Some(pr), "{case}");
            }
        }
    }
}
