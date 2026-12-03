#![allow(
    clippy::expect_used,
    reason = "simulation assertions check fixture and planner invariants"
)]
#![allow(
    clippy::print_stdout,
    reason = "the virtual-clock tables are part of the requested regression evidence"
)]

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::{
    Timestamp,
    pull_request::{ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState},
};
use fleet_github::{
    GatePage, Lane, Lookup, Pace, PrHead, RepoId, Resource,
    poller::{BranchKey, Evidence, Generation, Planner, PlannerConfig, Work},
};

const JITTER_SEED: u64 = 0x4d59_5df4_d0f3_3173;
const WALL_EPOCH: Timestamp = Timestamp(1_800_000_000_000);
const SIMULATION_MS: u64 = 2 * 60 * 60 * 1_000;
const HOUR_MS: u64 = 60 * 60 * 1_000;
const GRAPHQL_LATENCY_MS: u64 = 1_000;
const REST_LATENCY_MS: u64 = 100;
const REST_LIMIT_PER_HOUR: u64 = 5_000;
const GRAPHQL_POINTS_PER_HOUR: u64 = 5_000;
const MAX_STARTS_PER_ROLLING_SECOND: usize = 8;
const MAX_PLANNER_WORK_PER_EVENT: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FakeStatus {
    NoPr,
    Open,
    Pending,
    Closed,
    Merged,
    Queued,
    Draft,
}

impl FakeStatus {
    fn lookup(self, number: u32) -> Lookup {
        match self {
            Self::NoPr => Lookup::NoPr,
            Self::Open => Lookup::Found(fake_pr(number, PullRequestState::Open, false)),
            Self::Pending => Lookup::Found(fake_pr(number, PullRequestState::Open, true)),
            Self::Closed => Lookup::Found(fake_pr(number, PullRequestState::Closed, false)),
            Self::Merged => Lookup::Found(fake_pr(number, PullRequestState::Merged, false)),
            Self::Queued => {
                let mut pr = fake_pr(number, PullRequestState::Open, false);
                pr.merge_queue = Some(MergeQueueEntry {
                    position: Some(1),
                    phase: MergeQueuePhase::Queued,
                    eta_secs: None,
                    enqueued_at: Some(WALL_EPOCH),
                });
                Lookup::Found(pr)
            }
            Self::Draft => Lookup::Found(fake_pr(number, PullRequestState::Draft, false)),
        }
    }

    fn target_interval_ms(self, upstream: bool) -> Option<u64> {
        match self {
            Self::NoPr if upstream => Some(60 * 60 * 1_000),
            Self::NoPr | Self::Merged => None,
            Self::Pending | Self::Queued => Some(60 * 1_000),
            Self::Open | Self::Draft => Some(120 * 1_000),
            Self::Closed => Some(30 * 60 * 1_000),
        }
    }

    fn stale_class(self, upstream: bool) -> Option<StaleClass> {
        match self {
            Self::NoPr if upstream => Some(StaleClass::NoPrUpstream),
            Self::NoPr | Self::Merged => None,
            Self::Pending => Some(StaleClass::Pending),
            Self::Queued => Some(StaleClass::Queued),
            Self::Open => Some(StaleClass::Open),
            Self::Draft => Some(StaleClass::Draft),
            Self::Closed => Some(StaleClass::Closed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StaleClass {
    NoPrUpstream,
    Closed,
    Open,
    Pending,
    Queued,
    Draft,
}

impl StaleClass {
    const ALL: [Self; 6] = [
        Self::NoPrUpstream,
        Self::Closed,
        Self::Open,
        Self::Pending,
        Self::Queued,
        Self::Draft,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::NoPrUpstream => "no-pr-upstream",
            Self::Closed => "closed",
            Self::Open => "open",
            Self::Pending => "pending",
            Self::Queued => "queued",
            Self::Draft => "draft",
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct HourMetrics {
    rest_total: u64,
    rest_200_counted: u64,
    gate_requests: u64,
    graphql_docs: u64,
    graphql_docs_completed: u64,
    graphql_points_1: u64,
    graphql_points_2: u64,
    graphql_latency_ms_total: u64,
    graphql_latency_ms_max: u64,
    graphql_first_completion_ms: Option<u64>,
    graphql_last_completion_ms: Option<u64>,
    starts: u64,
}

#[derive(Debug, Clone, Copy)]
struct LookupSample {
    at_ms: u64,
    target_ms: u64,
}

#[derive(Debug, Clone, Copy)]
struct IntervalSample {
    observed_ms: u64,
    target_ms: u64,
    base_target_ms: u64,
    right_censored: bool,
}

impl IntervalSample {
    fn target_ratio(self) -> f64 {
        ratio(self.observed_ms, self.target_ms)
    }

    fn base_ratio(self) -> f64 {
        ratio(self.observed_ms, self.base_target_ms)
    }
}

#[derive(Debug)]
struct FakeGitHub {
    statuses: HashMap<BranchKey, FakeStatus>,
    evidence: HashMap<BranchKey, Evidence>,
    first_due_at_ms: HashMap<BranchKey, u64>,
    base_keys: HashSet<BranchKey>,
    bulk_keys: HashSet<BranchKey>,
    seen_gates: HashSet<RepoId>,
    first_lookups: HashSet<BranchKey>,
    base_first_lookups: HashSet<BranchKey>,
    bulk_first_lookups: HashSet<BranchKey>,
    latest_lookup: HashMap<BranchKey, LookupSample>,
    intervals: BTreeMap<StaleClass, Vec<IntervalSample>>,
    hourly: [HourMetrics; 2],
    low_quota_start: bool,
    forced_pace: Option<Pace>,
    startup_completed_at_ms: Option<u64>,
    bulk_completed_at_ms: Option<u64>,
    max_starts_in_rolling_second: usize,
    max_rest_in_flight: usize,
    max_graphql_in_flight: usize,
    current_rest_in_flight: usize,
    current_graphql_in_flight: usize,
}

impl FakeGitHub {
    fn new(low_quota_start: bool, forced_pace: Option<Pace>) -> Self {
        Self {
            statuses: HashMap::new(),
            evidence: HashMap::new(),
            first_due_at_ms: HashMap::new(),
            base_keys: HashSet::new(),
            bulk_keys: HashSet::new(),
            seen_gates: HashSet::new(),
            first_lookups: HashSet::new(),
            base_first_lookups: HashSet::new(),
            bulk_first_lookups: HashSet::new(),
            latest_lookup: HashMap::new(),
            intervals: BTreeMap::new(),
            hourly: [HourMetrics::default(); 2],
            low_quota_start,
            forced_pace,
            startup_completed_at_ms: None,
            bulk_completed_at_ms: None,
            max_starts_in_rolling_second: 0,
            max_rest_in_flight: 0,
            max_graphql_in_flight: 0,
            current_rest_in_flight: 0,
            current_graphql_in_flight: 0,
        }
    }

    fn hour_index(elapsed_ms: u64) -> usize {
        usize::try_from((elapsed_ms / HOUR_MS).min(1)).unwrap_or(1)
    }

    fn hourly_mut(&mut self, elapsed_ms: u64) -> &mut HourMetrics {
        &mut self.hourly[Self::hour_index(elapsed_ms)]
    }

    fn pace(&self, lane: Lane, resource: Resource, elapsed_ms: u64) -> Pace {
        if resource == Resource::Graphql
            && let Some(forced_pace) = self.forced_pace
        {
            return forced_pace;
        }

        let hour = Self::hour_index(elapsed_ms);
        let metrics = self.hourly[hour];
        let reset_hour = u64::try_from(hour).unwrap_or(1).saturating_add(1);
        let reset =
            Timestamp(WALL_EPOCH.0.saturating_add(
                i64::try_from(reset_hour.saturating_mul(HOUR_MS)).unwrap_or(i64::MAX),
            ));
        let (limit, counted) = match resource {
            Resource::Core => (REST_LIMIT_PER_HOUR, metrics.rest_200_counted),
            Resource::Graphql => (GRAPHQL_POINTS_PER_HOUR, metrics.graphql_points_2),
        };
        let preconsumed = if self.low_quota_start && hour == 0 {
            limit.saturating_mul(95) / 100
        } else {
            0
        };
        let remaining = limit.saturating_sub(preconsumed.saturating_add(counted));
        if remaining == 0 || (lane == Lane::Background && remaining.saturating_mul(10) < limit) {
            return Pace::Stopped { until: reset };
        }
        if remaining.saturating_mul(2) > limit {
            Pace::Normal
        } else if remaining.saturating_mul(4) >= limit {
            Pace::Slow
        } else {
            Pace::Slower
        }
    }

    fn register_start(&mut self, lane: Lane, elapsed_ms: u64) {
        assert!(
            !self.low_quota_start || elapsed_ms >= HOUR_MS || lane == Lane::Interactive,
            "background request started before the low-token reset"
        );
        self.hourly_mut(elapsed_ms).starts += 1;
    }

    fn record_graphql_completion(&mut self, started_at_ms: u64, completed_at_ms: u64) {
        let latency_ms = completed_at_ms.saturating_sub(started_at_ms);
        let hour = self.hourly_mut(completed_at_ms);
        hour.graphql_docs_completed += 1;
        hour.graphql_latency_ms_total = hour.graphql_latency_ms_total.saturating_add(latency_ms);
        hour.graphql_latency_ms_max = hour.graphql_latency_ms_max.max(latency_ms);
        if hour.graphql_first_completion_ms.is_none() {
            hour.graphql_first_completion_ms = Some(completed_at_ms);
        }
        hour.graphql_last_completion_ms = Some(completed_at_ms);
    }

    fn record_lookup(&mut self, key: &BranchKey, elapsed_ms: u64, pace_multiplier: u32) {
        if self.first_lookups.insert(key.clone()) {
            if self.base_keys.contains(key) {
                self.base_first_lookups.insert(key.clone());
                if self.base_first_lookups.len() == self.base_keys.len()
                    && self.startup_completed_at_ms.is_none()
                {
                    self.startup_completed_at_ms = Some(elapsed_ms);
                }
            }
            if self.bulk_keys.contains(key) {
                self.bulk_first_lookups.insert(key.clone());
                if self.bulk_first_lookups.len() == self.bulk_keys.len()
                    && self.bulk_completed_at_ms.is_none()
                {
                    self.bulk_completed_at_ms = Some(elapsed_ms);
                }
            }
        }

        let Some(status) = self.statuses.get(key).copied() else {
            return;
        };
        let Some(evidence) = self.evidence.get(key).copied() else {
            return;
        };
        let Some(base_target_ms) = status.target_interval_ms(evidence.upstream) else {
            return;
        };
        let Some(stale_class) = status.stale_class(evidence.upstream) else {
            return;
        };
        let target_ms = base_target_ms.saturating_mul(u64::from(pace_multiplier));
        if let Some(previous) = self.latest_lookup.get(key).copied() {
            self.intervals
                .entry(stale_class)
                .or_default()
                .push(IntervalSample {
                    observed_ms: elapsed_ms.saturating_sub(previous.at_ms),
                    target_ms: previous.target_ms,
                    base_target_ms,
                    right_censored: false,
                });
        }
        self.latest_lookup.insert(
            key.clone(),
            LookupSample {
                at_ms: elapsed_ms,
                target_ms,
            },
        );
    }

    fn finish_right_censored_intervals(&mut self, end_ms: u64) {
        for (key, status) in &self.statuses {
            let Some(evidence) = self.evidence.get(key).copied() else {
                continue;
            };
            let Some(base_target_ms) = status.target_interval_ms(evidence.upstream) else {
                continue;
            };
            let Some(stale_class) = status.stale_class(evidence.upstream) else {
                continue;
            };
            let default_multiplier = self.forced_pace.map_or(1, pace_multiplier);
            let default_target = base_target_ms.saturating_mul(u64::from(default_multiplier));
            let first_due_at_ms = self.first_due_at_ms.get(key).copied().unwrap_or_default();
            let (last_success_ms, target_ms) = self
                .latest_lookup
                .get(key)
                .map_or((first_due_at_ms, default_target), |sample| {
                    (sample.at_ms, sample.target_ms)
                });
            let observed_ms = end_ms.saturating_sub(last_success_ms);
            if observed_ms >= target_ms {
                self.intervals
                    .entry(stale_class)
                    .or_default()
                    .push(IntervalSample {
                        observed_ms,
                        target_ms,
                        base_target_ms,
                        right_censored: true,
                    });
            }
        }
    }
}

#[derive(Debug)]
enum Request {
    Gate {
        repo: RepoId,
        page: u32,
        generation: Generation,
        response: Option<GatePage>,
    },
    Owned {
        lane: Lane,
        key: BranchKey,
        generation: Generation,
        pace_multiplier: u32,
    },
    Graphql {
        lane: Lane,
        items: Vec<(BranchKey, Generation)>,
        pace_multiplier: u32,
    },
}

impl Request {
    const fn lane(&self) -> Lane {
        match self {
            Self::Gate { .. } => Lane::Background,
            Self::Owned { lane, .. } | Self::Graphql { lane, .. } => *lane,
        }
    }

    const fn resource(&self) -> Resource {
        match self {
            Self::Gate { .. } | Self::Owned { .. } => Resource::Core,
            Self::Graphql { .. } => Resource::Graphql,
        }
    }
}

#[derive(Debug)]
struct InFlight {
    started_at_ms: u64,
    completes_at_ms: u64,
    request: Request,
}

/// The initial history is deliberately much larger than the gate's page cap.
/// A later 150-update burst requires two pages to cover the previous watermark.
#[derive(Debug)]
struct HistoryFixture {
    branches: Vec<BranchKey>,
    versions: HashMap<u32, bool>,
    pre_burst_pages: Vec<u32>,
    covered: HashSet<CompactString>,
    refreshed: HashSet<CompactString>,
    max_page: u32,
}

impl HistoryFixture {
    const BURST_MS: u64 = 180_000;
    const fn burst_timestamp() -> Timestamp {
        Timestamp(WALL_EPOCH.0 + 180_000)
    }

    fn response(&mut self, page: u32, now_ms: u64) -> GatePage {
        let burst = now_ms >= Self::BURST_MS;
        if !burst {
            self.pre_burst_pages.push(page);
        }
        self.max_page = self.max_page.max(page);
        let not_modified = self.versions.insert(page, burst) == Some(burst);
        let updates = if burst { self.branches.len() } else { 0 };
        let total = 2_000 + updates;
        let start = usize::try_from(page - 1).expect("page index") * 100;
        let end = (start + 100).min(total);
        let prs = (start..end)
            .map(|index| {
                if index < updates {
                    PrHead {
                        number: 2_001 + u32::try_from(index).expect("synthetic number"),
                        head_ref: self.branches[index].branch.clone(),
                        head_owner: Some("acme".into()),
                        updated_at: Self::burst_timestamp(),
                        state: PullRequestState::Open,
                    }
                } else {
                    let historical = index - updates;
                    PrHead {
                        number: u32::try_from(historical + 1).expect("synthetic number"),
                        head_ref: "archive/untracked".into(),
                        head_owner: Some("acme".into()),
                        updated_at: Timestamp(
                            WALL_EPOCH.0
                                - i64::try_from(historical).expect("synthetic date") * 1_000,
                        ),
                        state: PullRequestState::Closed,
                    }
                }
            })
            .collect();
        GatePage {
            not_modified,
            prs,
            has_next: end < total,
        }
    }
}

#[derive(Debug)]
struct Simulator {
    n: usize,
    k: usize,
    base: Instant,
    now_ms: u64,
    end_ms: u64,
    bulk_at_ms: Option<u64>,
    bulk_added: bool,
    history: Option<HistoryFixture>,
    planner: Planner,
    fake: FakeGitHub,
    queued: VecDeque<Request>,
    in_flight: Vec<InFlight>,
    start_times_ms: VecDeque<u64>,
}

impl Simulator {
    fn new(
        n: usize,
        k: usize,
        low_quota_start: bool,
        forced_pace: Option<Pace>,
        duration_ms: u64,
        bulk_at_ms: Option<u64>,
    ) -> Self {
        let base = Instant::now();
        Self {
            n,
            k: k.max(1),
            base,
            now_ms: 0,
            end_ms: duration_ms,
            bulk_at_ms,
            bulk_added: false,
            history: None,
            planner: Planner::new(PlannerConfig::with_epoch(JITTER_SEED, WALL_EPOCH, base)),
            fake: FakeGitHub::new(low_quota_start, forced_pace),
            queued: VecDeque::new(),
            in_flight: Vec::new(),
            start_times_ms: VecDeque::new(),
        }
    }

    fn now(&self) -> Instant {
        self.base + Duration::from_millis(self.now_ms)
    }

    fn track_branch(
        &mut self,
        key: BranchKey,
        status: FakeStatus,
        evidence: Evidence,
        first_due_at_ms: u64,
        is_base: bool,
        is_bulk: bool,
    ) {
        self.fake.statuses.insert(key.clone(), status);
        self.fake.evidence.insert(key.clone(), evidence);
        self.fake
            .first_due_at_ms
            .insert(key.clone(), first_due_at_ms);
        if is_base {
            self.fake.base_keys.insert(key.clone());
        }
        if is_bulk {
            self.fake.bulk_keys.insert(key.clone());
        }
        self.planner.track(
            key,
            evidence,
            self.base + Duration::from_millis(first_due_at_ms),
        );
    }

    fn add_initial_branches(&mut self) {
        for index in 0..self.n {
            let repo_index = index * self.k / self.n;
            let key = BranchKey::new(
                RepoId::new("Acme", format!("repo-{repo_index:04}")),
                format!("branch-{index:04}"),
            );
            let status = status_at(index, self.n);
            let upstream = status != FakeStatus::NoPr || index % 2 == 0;
            self.track_branch(key, status, Evidence { upstream }, 0, true, false);
        }
    }

    fn add_special_branches(&mut self, statuses: &[FakeStatus]) {
        for (index, status) in statuses.iter().copied().enumerate() {
            let key = BranchKey::new(
                RepoId::new("Acme", "repo-000"),
                format!("special-{index:02}"),
            );
            self.track_branch(key, status, Evidence { upstream: true }, 0, false, false);
        }
    }

    fn add_bulk_branches(&mut self) {
        for offset in 0..100 {
            let repo_index = offset * self.k / 100;
            let key = BranchKey::new(
                RepoId::new("Acme", format!("repo-{repo_index:04}")),
                format!("added-{offset:04}"),
            );
            self.track_branch(
                key,
                status_at(offset, 100),
                Evidence {
                    upstream: offset >= 25,
                },
                self.now_ms,
                false,
                true,
            );
        }
    }

    fn run(&mut self) {
        loop {
            if self.bulk_at_ms == Some(self.now_ms) && !self.bulk_added {
                self.bulk_added = true;
                self.add_bulk_branches();
            }
            self.complete_due_requests();
            if self.now_ms >= self.end_ms {
                break;
            }
            self.collect_planner_work();
            self.start_ready_requests();
            let next_ms = self.next_event_ms();
            assert!(
                next_ms > self.now_ms,
                "virtual event loop must advance time: now={} next={next_ms}",
                self.now_ms
            );
            self.now_ms = next_ms.min(self.end_ms);
        }
        self.fake.finish_right_censored_intervals(self.end_ms);
    }

    fn collect_planner_work(&mut self) {
        for _ in 0..MAX_PLANNER_WORK_PER_EVENT {
            let now = self.now();
            let work = {
                let fake = &self.fake;
                self.planner
                    .next_work(now, |lane, resource| fake.pace(lane, resource, self.now_ms))
            };
            let Some(work) = work else {
                return;
            };
            match work {
                Work::Gate {
                    repo,
                    page,
                    generation,
                } => self.queued.push_back(Request::Gate {
                    repo,
                    page,
                    generation,
                    response: None,
                }),
                Work::LookupOwned { key, r#gen, lane } => {
                    let pace = self.fake.pace(lane, Resource::Core, self.now_ms);
                    self.queued.push_back(Request::Owned {
                        lane,
                        key,
                        generation: r#gen,
                        pace_multiplier: pace_multiplier(pace),
                    });
                }
                Work::Sweep { lane, items } => {
                    let pace = self.fake.pace(lane, Resource::Graphql, self.now_ms);
                    let pace_multiplier = pace_multiplier(pace);
                    for chunk in items.chunks(25) {
                        self.queued.push_back(Request::Graphql {
                            lane,
                            items: chunk.to_vec(),
                            pace_multiplier,
                        });
                    }
                }
            }
        }
        panic!("planner yielded more than {MAX_PLANNER_WORK_PER_EVENT} work items at one event");
    }

    fn start_ready_requests(&mut self) {
        loop {
            self.prune_start_times();
            if self.start_times_ms.len() >= MAX_STARTS_PER_ROLLING_SECOND {
                return;
            }
            let candidate = self.queued.iter().position(|request| {
                let lane = request.lane();
                let resource = request.resource();
                let pace = self.fake.pace(lane, resource, self.now_ms);
                let has_capacity = match resource {
                    Resource::Core => self.fake.current_rest_in_flight < 2,
                    Resource::Graphql => self.fake.current_graphql_in_flight < 1,
                };
                has_capacity && !matches!(pace, Pace::Stopped { .. })
            });
            let Some(position) = candidate else {
                return;
            };
            let Some(mut request) = self.queued.remove(position) else {
                continue;
            };
            let lane = request.lane();
            let resource = request.resource();
            let latency_ms = match resource {
                Resource::Core => REST_LATENCY_MS,
                Resource::Graphql => GRAPHQL_LATENCY_MS,
            };
            self.start_times_ms.push_back(self.now_ms);
            self.fake.max_starts_in_rolling_second = self
                .fake
                .max_starts_in_rolling_second
                .max(self.start_times_ms.len());
            assert!(
                self.start_times_ms.len() <= MAX_STARTS_PER_ROLLING_SECOND,
                "fake broker exceeded eight starts in a rolling second"
            );
            self.fake.register_start(lane, self.now_ms);

            match &mut request {
                Request::Gate {
                    repo,
                    page,
                    response,
                    ..
                } => {
                    *response = Some(if let Some(history) = &mut self.history {
                        history.response(*page, self.now_ms)
                    } else {
                        GatePage {
                            not_modified: !self.fake.seen_gates.insert(repo.clone()),
                            prs: Vec::new(),
                            has_next: false,
                        }
                    });
                    let hour = self.fake.hourly_mut(self.now_ms);
                    hour.rest_total += 1;
                    hour.gate_requests += 1;
                    if !response.as_ref().expect("prepared response").not_modified {
                        hour.rest_200_counted += 1;
                    }
                    self.fake.current_rest_in_flight += 1;
                    self.fake.max_rest_in_flight = self
                        .fake
                        .max_rest_in_flight
                        .max(self.fake.current_rest_in_flight);
                    assert!(self.fake.current_rest_in_flight <= 2);
                }
                Request::Owned { .. } => {
                    let hour = self.fake.hourly_mut(self.now_ms);
                    hour.rest_total += 1;
                    hour.rest_200_counted += 1;
                    self.fake.current_rest_in_flight += 1;
                    self.fake.max_rest_in_flight = self
                        .fake
                        .max_rest_in_flight
                        .max(self.fake.current_rest_in_flight);
                    assert!(self.fake.current_rest_in_flight <= 2);
                }
                Request::Graphql { items, .. } => {
                    assert!(
                        items.len() <= 25,
                        "one GraphQL document exceeds 25 branches"
                    );
                    let hour = self.fake.hourly_mut(self.now_ms);
                    hour.graphql_docs += 1;
                    hour.graphql_points_1 += 1;
                    hour.graphql_points_2 += 2;
                    self.fake.current_graphql_in_flight += 1;
                    self.fake.max_graphql_in_flight = self
                        .fake
                        .max_graphql_in_flight
                        .max(self.fake.current_graphql_in_flight);
                    assert!(self.fake.current_graphql_in_flight <= 1);
                }
            }
            self.in_flight.push(InFlight {
                started_at_ms: self.now_ms,
                completes_at_ms: self.now_ms.saturating_add(latency_ms),
                request,
            });
        }
    }

    fn complete_due_requests(&mut self) {
        loop {
            let Some(position) = self
                .in_flight
                .iter()
                .position(|request| request.completes_at_ms <= self.now_ms)
            else {
                return;
            };
            let InFlight {
                started_at_ms,
                request,
                ..
            } = self.in_flight.remove(position);
            match request {
                Request::Gate {
                    repo,
                    page,
                    generation,
                    response,
                } => {
                    self.fake.current_rest_in_flight =
                        self.fake.current_rest_in_flight.saturating_sub(1);
                    let response = response.expect("started gate has a response");
                    let changed = response
                        .prs
                        .iter()
                        .filter(|head| head.updated_at == HistoryFixture::burst_timestamp())
                        .map(|head| head.head_ref.clone())
                        .collect::<Vec<_>>();
                    self.planner
                        .on_gate(&repo, page, generation, Ok(response), self.now());
                    if let Some(history) = &mut self.history {
                        history.covered.extend(changed);
                    }
                }
                Request::Owned {
                    key,
                    generation,
                    pace_multiplier,
                    ..
                } => {
                    self.fake.current_rest_in_flight =
                        self.fake.current_rest_in_flight.saturating_sub(1);
                    let status = self.fake.statuses[&key];
                    let evidence = self.fake.evidence[&key];
                    self.record_completed_lookup(&key, generation, pace_multiplier);
                    self.planner.on_lookup(
                        &key,
                        generation,
                        Ok(status.lookup(branch_number(&key))),
                        self.now(),
                    );
                    if status.target_interval_ms(evidence.upstream).is_none() {
                        self.fake.latest_lookup.remove(&key);
                    }
                }
                Request::Graphql {
                    items,
                    pace_multiplier,
                    ..
                } => {
                    self.fake.current_graphql_in_flight =
                        self.fake.current_graphql_in_flight.saturating_sub(1);
                    self.fake
                        .record_graphql_completion(started_at_ms, self.now_ms);
                    for (key, generation) in items {
                        let status = self.fake.statuses[&key];
                        let evidence = self.fake.evidence[&key];
                        self.record_completed_lookup(&key, generation, pace_multiplier);
                        self.planner.on_lookup(
                            &key,
                            generation,
                            Ok(status.lookup(branch_number(&key))),
                            self.now(),
                        );
                        if status.target_interval_ms(evidence.upstream).is_none() {
                            self.fake.latest_lookup.remove(&key);
                        }
                    }
                }
            }
        }
    }

    fn record_completed_lookup(
        &mut self,
        key: &BranchKey,
        generation: Generation,
        pace_multiplier: u32,
    ) {
        if self.planner.generation(key) == Some(generation) {
            self.fake.record_lookup(key, self.now_ms, pace_multiplier);
            if let Some(history) = &mut self.history
                && history.covered.contains(&key.branch)
            {
                history.refreshed.insert(key.branch.clone());
            }
        }
    }

    fn prune_start_times(&mut self) {
        while self
            .start_times_ms
            .front()
            .is_some_and(|started| self.now_ms.saturating_sub(*started) >= 1_000)
        {
            self.start_times_ms.pop_front();
        }
    }

    fn next_event_ms(&self) -> u64 {
        let mut next = self.end_ms;
        if !self.bulk_added
            && let Some(bulk_at_ms) = self.bulk_at_ms
            && bulk_at_ms > self.now_ms
        {
            next = next.min(bulk_at_ms);
        }
        if let Some(completion) = self
            .in_flight
            .iter()
            .map(|request| request.completes_at_ms)
            .filter(|at| *at > self.now_ms)
            .min()
        {
            next = next.min(completion);
        }
        if let Some(wake) = self.planner.next_wake() {
            let wake_ms = u64::try_from(
                wake.checked_duration_since(self.base)
                    .unwrap_or_default()
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            if wake_ms > self.now_ms {
                next = next.min(wake_ms);
            }
        }
        if !self.queued.is_empty() {
            if self.start_times_ms.len() >= MAX_STARTS_PER_ROLLING_SECOND
                && let Some(oldest) = self.start_times_ms.front()
            {
                let global_release = oldest.saturating_add(1_000);
                if global_release > self.now_ms {
                    next = next.min(global_release);
                }
            }
            let quota_reset = (self.now_ms / HOUR_MS)
                .saturating_add(1)
                .saturating_mul(HOUR_MS);
            if quota_reset > self.now_ms {
                next = next.min(quota_reset);
            }
        }
        next
    }

    fn finish(self, label: String) -> ScenarioResult {
        let all_samples = self
            .fake
            .intervals
            .values()
            .flat_map(|samples| samples.iter().copied())
            .collect::<Vec<_>>();
        let startup_seconds = self.fake.startup_completed_at_ms.map(|at| {
            at.saturating_sub(if self.fake.low_quota_start {
                HOUR_MS
            } else {
                0
            }) / 1_000
        });
        let bulk_seconds = self
            .fake
            .bulk_completed_at_ms
            .map(|at| at.saturating_sub(HOUR_MS) / 1_000);
        ScenarioResult {
            label,
            n: self.n,
            k: self.k,
            low_quota: self.fake.low_quota_start,
            forced_pace: self.fake.forced_pace,
            hourly: self.fake.hourly,
            startup_seconds,
            bulk_seconds,
            base_completed: self.fake.base_first_lookups.len(),
            base_total: self.fake.base_keys.len(),
            bulk_completed: self.fake.bulk_first_lookups.len(),
            bulk_total: self.fake.bulk_keys.len(),
            intervals: self.fake.intervals,
            aggregate_intervals: all_samples,
            sample_bound: self
                .fake
                .statuses
                .len()
                .saturating_mul(usize::try_from(self.end_ms / 60_000 + 2).unwrap_or(usize::MAX)),
            max_starts_in_rolling_second: self.fake.max_starts_in_rolling_second,
            max_rest_in_flight: self.fake.max_rest_in_flight,
            max_graphql_in_flight: self.fake.max_graphql_in_flight,
        }
    }
}

#[derive(Debug)]
struct ScenarioResult {
    label: String,
    n: usize,
    k: usize,
    low_quota: bool,
    forced_pace: Option<Pace>,
    hourly: [HourMetrics; 2],
    startup_seconds: Option<u64>,
    bulk_seconds: Option<u64>,
    base_completed: usize,
    base_total: usize,
    bulk_completed: usize,
    bulk_total: usize,
    intervals: BTreeMap<StaleClass, Vec<IntervalSample>>,
    aggregate_intervals: Vec<IntervalSample>,
    sample_bound: usize,
    max_starts_in_rolling_second: usize,
    max_rest_in_flight: usize,
    max_graphql_in_flight: usize,
}

impl ScenarioResult {
    fn quota_label(&self) -> &'static str {
        if self.low_quota {
            "5%->reset"
        } else {
            "normal"
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the simulation scenario dimensions are independently varied by the test"
)]
fn run_scenario(
    n: usize,
    k: usize,
    low_quota: bool,
    forced_pace: Option<Pace>,
    duration_ms: u64,
    bulk_at_ms: Option<u64>,
    extra_statuses: &[FakeStatus],
    label: String,
) -> ScenarioResult {
    let mut simulation = Simulator::new(n, k, low_quota, forced_pace, duration_ms, bulk_at_ms);
    simulation.add_initial_branches();
    simulation.add_special_branches(extra_statuses);
    simulation.run();
    simulation.finish(label)
}

fn fake_pr(number: u32, state: PullRequestState, pending: bool) -> PullRequest {
    PullRequest {
        number,
        url: format!("https://github.com/acme/repo/pull/{number}"),
        title: "Scale simulation".into(),
        state,
        merge_queue: None,
        checks: pending.then_some(ChecksState::Pending),
        body_preview: String::new(),
        author: Some(CompactString::new("fixture")),
        updated_at: WALL_EPOCH,
        base_ref: CompactString::new("main"),
    }
}

fn status_at(position: usize, count: usize) -> FakeStatus {
    let no_pr = count / 2;
    let closed = count / 10;
    let merged = count / 10;
    let open = count / 4;
    if position < no_pr {
        FakeStatus::NoPr
    } else if position < no_pr + closed {
        FakeStatus::Closed
    } else if position < no_pr + closed + merged {
        FakeStatus::Merged
    } else if position < no_pr + closed + merged + open {
        FakeStatus::Open
    } else {
        FakeStatus::Pending
    }
}

fn branch_number(key: &BranchKey) -> u32 {
    key.branch
        .as_str()
        .rsplit(['-', '/'])
        .next()
        .and_then(|number| number.parse::<u32>().ok())
        .map_or(1, |number| number.saturating_add(1))
}

fn pace_multiplier(pace: Pace) -> u32 {
    match pace {
        Pace::Normal | Pace::Stopped { .. } => 1,
        Pace::Slow => 2,
        Pace::Slower => 4,
    }
}

fn ratio(numerator: u64, denominator: u64) -> f64 {
    let numerator = u32::try_from(numerator).expect("simulation interval fits in u32 milliseconds");
    let denominator = u32::try_from(denominator).expect("target interval fits in u32 milliseconds");
    f64::from(numerator) / f64::from(denominator)
}

fn summarize(samples: &[IntervalSample]) -> Option<(f64, f64, usize, usize)> {
    if samples.is_empty() {
        return None;
    }
    let mut ratios = samples
        .iter()
        .copied()
        .map(IntervalSample::target_ratio)
        .collect::<Vec<_>>();
    ratios.sort_by(f64::total_cmp);
    let max = *ratios.last().expect("nonempty ratios");
    let rank = ratios
        .len()
        .saturating_mul(95)
        .div_ceil(100)
        .saturating_sub(1);
    let p95 = ratios[rank];
    let censored = samples
        .iter()
        .filter(|sample| sample.right_censored)
        .count();
    Some((max, p95, samples.len(), censored))
}

fn value_text(value: Option<f64>) -> String {
    value.map_or_else(|| "—".to_owned(), |value| format!("{value:.2}"))
}

fn elapsed_text(value: Option<u64>) -> String {
    value.map_or_else(
        || "—".to_owned(),
        |elapsed_ms| {
            let total_seconds = elapsed_ms / 1_000;
            let hours = total_seconds / 3_600;
            let minutes = (total_seconds % 3_600) / 60;
            let seconds = total_seconds % 60;
            let milliseconds = elapsed_ms % 1_000;
            format!("{hours:02}:{minutes:02}:{seconds:02}.{milliseconds:03}")
        },
    )
}

fn average_latency_ms(metrics: HourMetrics) -> String {
    metrics
        .graphql_latency_ms_total
        .checked_div(metrics.graphql_docs_completed)
        .map_or_else(|| "—".to_owned(), |average| average.to_string())
}

fn pace_text(pace: Option<Pace>) -> &'static str {
    match pace {
        None | Some(Pace::Normal) => "normal",
        Some(Pace::Slow) => "slow",
        Some(Pace::Slower) => "slower",
        Some(Pace::Stopped { .. }) => "stopped",
    }
}

fn print_reports(results: &[ScenarioResult]) {
    println!("AGGREGATED: virtual-hour throughput and normalized staleness");
    println!(
        "scenario\thour\tN\tK\tquota/pace\tREST/h\tREST200/h\tdocsStarted/h\tdocsCompleted/h\tpoints1/h\tpoints2/h\tavgDocLatency_ms\tmaxDocLatency_ms\tfirstDocCompletion\tlastDocCompletion\tstaleMax×\tstaleP95×\tstartup_s\tbulk_s"
    );
    for result in results {
        let aggregate = summarize(&result.aggregate_intervals);
        for (hour, metrics) in result.hourly.iter().enumerate() {
            println!(
                "{}\t{}\t{}\t{}\t{}/{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                result.label,
                hour + 1,
                result.n,
                result.k,
                result.quota_label(),
                pace_text(result.forced_pace),
                metrics.rest_total,
                metrics.rest_200_counted,
                metrics.graphql_docs,
                metrics.graphql_docs_completed,
                metrics.graphql_points_1,
                metrics.graphql_points_2,
                average_latency_ms(*metrics),
                if metrics.graphql_docs_completed == 0 {
                    "—".to_owned()
                } else {
                    metrics.graphql_latency_ms_max.to_string()
                },
                elapsed_text(metrics.graphql_first_completion_ms),
                elapsed_text(metrics.graphql_last_completion_ms),
                value_text(aggregate.map(|summary| summary.0)),
                value_text(aggregate.map(|summary| summary.1)),
                result
                    .startup_seconds
                    .map_or_else(|| "—".to_owned(), |seconds| seconds.to_string()),
                result
                    .bulk_seconds
                    .map_or_else(|| "—".to_owned(), |seconds| seconds.to_string()),
            );
        }
    }

    println!("PER-STATE: normalized completed intervals plus overdue right-censored intervals");
    println!("scenario\tN\tK\tquota/pace\tstate\tsamples\tcensored\tmax×target\tp95×target");
    for result in results {
        for stale_class in StaleClass::ALL {
            let samples = result
                .intervals
                .get(&stale_class)
                .map_or(&[][..], Vec::as_slice);
            let summary = summarize(samples);
            println!(
                "{}\t{}\t{}\t{}/{}\t{}\t{}\t{}\t{}\t{}",
                result.label,
                result.n,
                result.k,
                result.quota_label(),
                pace_text(result.forced_pace),
                stale_class.label(),
                summary.map_or(0, |value| value.2),
                summary.map_or(0, |value| value.3),
                value_text(summary.map(|value| value.0)),
                value_text(summary.map(|value| value.1)),
            );
        }
    }
}

fn collect_failures(result: &ScenarioResult, failures: &mut Vec<String>) {
    if result.base_completed != result.base_total {
        failures.push(format!(
            "{} discovered {}/{} base branches",
            result.label, result.base_completed, result.base_total
        ));
    }
    if result.bulk_completed != result.bulk_total {
        failures.push(format!(
            "{} discovered {}/{} bulk branches",
            result.label, result.bulk_completed, result.bulk_total
        ));
    }
    for (hour, metrics) in result.hourly.iter().enumerate() {
        if metrics.rest_total > REST_LIMIT_PER_HOUR {
            failures.push(format!(
                "{} hour {} used {} REST starts",
                result.label,
                hour + 1,
                metrics.rest_total
            ));
        }
        if metrics.rest_200_counted > REST_LIMIT_PER_HOUR {
            failures.push(format!(
                "{} hour {} used {} REST 200s",
                result.label,
                hour + 1,
                metrics.rest_200_counted
            ));
        }
        if metrics.gate_requests > 600 {
            failures.push(format!(
                "{} hour {} exceeded the 600-gate budget",
                result.label,
                hour + 1
            ));
        }
        if metrics.graphql_docs.saturating_mul(2) > GRAPHQL_POINTS_PER_HOUR {
            failures.push(format!(
                "{} hour {} exceeded the conservative two-point GraphQL budget",
                result.label,
                hour + 1
            ));
        }
        if metrics.graphql_points_1 != metrics.graphql_docs
            || metrics.graphql_points_2 != metrics.graphql_docs.saturating_mul(2)
        {
            failures.push(format!(
                "{} has inconsistent GraphQL point estimates",
                result.label
            ));
        }
    }
    if result.max_starts_in_rolling_second > MAX_STARTS_PER_ROLLING_SECOND {
        failures.push(format!(
            "{} exceeded 8 starts per rolling second",
            result.label
        ));
    }
    if result.max_rest_in_flight > 2 {
        failures.push(format!(
            "{} exceeded 2 concurrent REST requests",
            result.label
        ));
    }
    if result.max_graphql_in_flight > 1 {
        failures.push(format!(
            "{} exceeded 1 concurrent GraphQL request",
            result.label
        ));
    }
    let total_samples = result.intervals.values().map(Vec::len).sum::<usize>();
    if total_samples > result.sample_bound {
        failures.push(format!(
            "{} retained {total_samples} staleness samples beyond bound {}",
            result.label, result.sample_bound
        ));
    }
    if result.label == "queued-draft" {
        for stale_class in [StaleClass::Queued, StaleClass::Draft] {
            if result.intervals.get(&stale_class).is_none_or(Vec::is_empty) {
                failures.push(format!(
                    "{} produced no {} interval samples",
                    result.label,
                    stale_class.label()
                ));
            }
        }
    }
    if let Some((maximum, _, _, _)) = summarize(&result.aggregate_intervals)
        && maximum > 1.5
    {
        failures.push(format!(
            "{} aggregate normalized stale maximum {maximum:.2} exceeds 1.5",
            result.label
        ));
    }
    for stale_class in StaleClass::ALL {
        let samples = result
            .intervals
            .get(&stale_class)
            .map_or(&[][..], Vec::as_slice);
        if let Some((maximum, _, _, _)) = summarize(samples)
            && maximum > 1.5
        {
            failures.push(format!(
                "{} {} normalized stale maximum {maximum:.2} exceeds 1.5",
                result.label,
                stale_class.label()
            ));
        }
    }
    let is_scale_startup = result.n == 1_000 && result.forced_pace.is_none();
    if is_scale_startup
        && let Some(startup_seconds) = result.startup_seconds
        && startup_seconds >= 120
    {
        failures.push(format!(
            "{} startup took {startup_seconds}s; expected <120s",
            result.label
        ));
    } else if is_scale_startup && result.startup_seconds.is_none() {
        failures.push(format!("{} has no completed startup time", result.label));
    }
    if result.low_quota
        && let Some(startup_seconds) = result.startup_seconds
        && startup_seconds >= 120
    {
        failures.push(format!(
            "{} startup after reset took {startup_seconds}s; expected <120s",
            result.label
        ));
    }
    if result.bulk_total == 100
        && let Some(bulk_seconds) = result.bulk_seconds
        && bulk_seconds > 45
    {
        failures.push(format!(
            "{} bulk100 took {bulk_seconds}s after addition; expected <=45s",
            result.label
        ));
    }
}

fn historical_gate_scenario() -> ScenarioResult {
    let mut simulation = Simulator::new(150, 1, false, None, SIMULATION_MS, None);
    simulation.add_initial_branches();
    for status in simulation.fake.statuses.values_mut() {
        *status = FakeStatus::Open;
    }
    let mut branches = simulation.fake.statuses.keys().cloned().collect::<Vec<_>>();
    branches.sort_by(|a, b| a.branch.cmp(&b.branch));
    simulation.history = Some(HistoryFixture {
        branches,
        versions: HashMap::new(),
        pre_burst_pages: Vec::new(),
        covered: HashSet::new(),
        refreshed: HashSet::new(),
        max_page: 0,
    });
    simulation.run();
    let history = simulation.history.as_ref().expect("history fixture");
    assert!(
        history.pre_burst_pages.iter().all(|page| *page == 1),
        "bootstrap must not walk 2,000 historical PRs"
    );
    assert_eq!(history.max_page, 2, "150 updates require exactly two pages");
    assert_eq!(
        history.covered.len(),
        150,
        "gate must cover every updated branch"
    );
    assert_eq!(
        history.refreshed.len(),
        150,
        "every gate hit must be looked up"
    );
    simulation.finish("history-2000-burst150".into())
}

#[test]
fn virtual_two_hour_scale_simulation() {
    let mut results = Vec::new();
    for n in [10, 100, 1_000] {
        let k_sparse = (n / 20).max(1);
        results.push(run_scenario(
            n,
            k_sparse,
            false,
            None,
            SIMULATION_MS,
            Some(HOUR_MS),
            &[],
            "scale".to_owned(),
        ));
        results.push(run_scenario(
            n,
            n,
            false,
            None,
            SIMULATION_MS,
            Some(HOUR_MS),
            &[],
            "scale".to_owned(),
        ));
    }
    results.push(run_scenario(
        1_000,
        1_000,
        true,
        None,
        SIMULATION_MS,
        Some(HOUR_MS),
        &[],
        "low-quota".to_owned(),
    ));

    let specials = run_scenario(
        0,
        1,
        false,
        None,
        SIMULATION_MS,
        None,
        &[FakeStatus::Queued, FakeStatus::Draft],
        "queued-draft".to_owned(),
    );
    let slow = run_scenario(
        0,
        1,
        false,
        Some(Pace::Slow),
        SIMULATION_MS,
        None,
        &[FakeStatus::Pending],
        "pace-slow".to_owned(),
    );
    let slower = run_scenario(
        0,
        1,
        false,
        Some(Pace::Slower),
        SIMULATION_MS,
        None,
        &[FakeStatus::Pending],
        "pace-slower".to_owned(),
    );
    results.push(specials);
    results.push(slow);
    results.push(slower);

    results.push(historical_gate_scenario());
    print_reports(&results);

    let mut failures = Vec::new();
    for result in &results {
        collect_failures(result, &mut failures);
    }
    for (label, expected_multiplier) in [("pace-slow", 2.0), ("pace-slower", 4.0)] {
        let Some(result) = results.iter().find(|result| result.label == label) else {
            failures.push(format!("missing {label} interval scenario"));
            continue;
        };
        let base_ratios = result
            .intervals
            .get(&StaleClass::Pending)
            .into_iter()
            .flatten()
            .filter(|sample| !sample.right_censored)
            .map(|sample| sample.base_ratio())
            .collect::<Vec<_>>();
        if base_ratios.is_empty() {
            failures.push(format!("{label} produced no completed pending intervals"));
        } else {
            let mut ordered = base_ratios;
            ordered.sort_by(f64::total_cmp);
            let median = ordered[ordered.len() / 2];
            if median < expected_multiplier * 0.8 {
                failures.push(format!(
                    "{label} median interval stretch {median:.2}× is below {expected_multiplier:.0}×"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "simulation regressions:\n{}",
        failures.join("\n")
    );
}
