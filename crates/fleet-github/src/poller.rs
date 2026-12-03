//! Deterministic scheduling for pull-request sweeps, owned lookups, and repo gates.
//!
//! The planner only owns scheduling state. Its caller performs network requests and
//! reports their results back through [`Planner::on_gate`] and
//! [`Planner::on_lookup`]. Timestamps supplied by the caller are monotonic
//! [`Instant`] values; GitHub's wall-clock rate-limit timestamps are translated
//! through the clock mapping in [`PlannerConfig`].
//!
//! The scheduling model ports Canopy's 25-branch request cap, per-state
//! cadences, and serially spaced polling behavior
//! (`apps/desktop-app/src/main/lib/github-poller.ts:119-127,1676-1706`; its
//! aliased sweep is capped at 25 branches in
//! `apps/desktop-app/src/main/lib/github-pr-sweep.ts:94-129`). Fleet adds a
//! bounded per-repository gate and seeded cadence jitter for scale.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::{
    Timestamp,
    pull_request::{ChecksState, PullRequest, PullRequestState},
};
use rand::RngExt as _;

use crate::{GatePage, GithubError, Lane, Lookup, Pace, RepoId, Resource};

const SWEEP_COALESCE: Duration = Duration::from_secs(30);
const SWEEP_SPACING: Duration = Duration::from_secs(30);
const REFRESH_FRESHNESS: Duration = Duration::from_secs(30);
const GATE_MIN_INTERVAL: Duration = Duration::from_secs(120);
const GATE_MAX_REQUESTS_PER_HOUR: usize = 600;
const GATE_PAGE_LIMIT_PER_TICK: u8 = 3;
const GATE_TICK_COOLDOWN: Duration = Duration::from_secs(1);
const GATE_DEDUP_CAPACITY: usize = 4096;
const REPO_FAILURE_BACKOFF: Duration = Duration::from_mins(30);
const GENERAL_RETRY: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_hours(1);
const MAX_SWEEP_ITEMS: usize = 25;
const JITTER_DENOMINATOR: u64 = 1_000_000;
const JITTER_MIN: u64 = 850_000;
const JITTER_SPAN: u64 = 300_001;

/// A branch identity inside its origin repository.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BranchKey {
    /// The repository that owns the branch.
    pub repo: RepoId,
    /// Exact Git branch name; branch names are case-sensitive.
    pub branch: CompactString,
}

impl BranchKey {
    /// Creates a branch identity.
    #[must_use]
    pub fn new(repo: RepoId, branch: impl Into<CompactString>) -> Self {
        Self {
            repo,
            branch: branch.into(),
        }
    }
}

/// Evidence known locally about a branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Evidence {
    /// Whether the branch has an upstream configured.
    pub upstream: bool,
}

/// Monotonically increasing identity for a tracked branch's current work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation(pub u64);

/// Clock and jitter inputs for a [`Planner`].
///
/// Set both epoch values together when using a virtual clock. [`Default`] uses
/// a stable jitter seed and captures the current wall and monotonic clocks as
/// the mapping origin.
#[derive(Debug, Clone)]
pub struct PlannerConfig {
    /// Seed used to sample each recurring cadence deterministically.
    pub jitter_seed: u64,
    /// Wall-clock instant corresponding to `monotonic_epoch`.
    pub wall_epoch: Timestamp,
    /// Monotonic instant corresponding to `wall_epoch`.
    pub monotonic_epoch: Instant,
}

impl PlannerConfig {
    /// Makes a planner configuration anchored to an explicit wall/monotonic pair.
    #[must_use]
    pub const fn with_epoch(
        jitter_seed: u64,
        wall_epoch: Timestamp,
        monotonic_epoch: Instant,
    ) -> Self {
        Self {
            jitter_seed,
            wall_epoch,
            monotonic_epoch,
        }
    }
}

impl Default for PlannerConfig {
    fn default() -> Self {
        Self {
            jitter_seed: 0x6a09_e667_f3bc_c909,
            wall_epoch: Timestamp::now(),
            monotonic_epoch: Instant::now(),
        }
    }
}

/// Work selected by the planner. The adapter reports each completed gate page
/// or branch lookup through the corresponding callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Work {
    /// Read one page of the repository's cheap updated-PR gate. Echo its
    /// generation in `on_gate`; it changes after retracking or authentication.
    Gate {
        repo: RepoId,
        page: u32,
        generation: Generation,
    },
    /// Read a coalesced set of branch fingerprints.
    Sweep {
        lane: Lane,
        items: Vec<(BranchKey, Generation)>,
    },
    /// Resolve a fork-collided branch with an owner-qualified REST lookup,
    /// preserving the originating sweep's lane.
    LookupOwned {
        key: BranchKey,
        r#gen: Generation,
        lane: Lane,
    },
}

/// A successful change to a branch's pull-request result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    /// Branch whose cached result changed.
    pub key: BranchKey,
    /// The current PR, or `None` when the owned lookup found no PR.
    pub pull_request: Option<PullRequest>,
}

#[derive(Debug, Clone, Copy)]
struct Due {
    at: Instant,
    sequence: u64,
}

#[derive(Debug, Clone)]
struct SweepRound {
    started_at: Instant,
    sequence: u64,
    items: VecDeque<(BranchKey, Generation)>,
}

#[derive(Debug, Clone, Copy)]
enum FlightKind {
    Sweep,
    Owned,
}

#[derive(Debug, Clone)]
struct BranchState {
    evidence: Evidence,
    generation: Generation,
    pull_request: Option<PullRequest>,
    last_lookup_at: Option<Instant>,
    // User intent survives moving a due entry into a round or in-flight request.
    interactive_pending: bool,
    sweep_due: Option<(Due, Lane)>,
    owned_due: Option<(Due, Lane)>,
    in_flight: Option<(FlightKind, Lane, Pace)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct PrIdentity {
    number: u32,
    updated_at: Timestamp,
}

/// A capped insertion-ordered set. Eviction only permits harmless repeated
/// scheduling; it never advances a gate watermark or skips an item.
#[derive(Debug, Clone, Default)]
struct BoundedPairs {
    values: HashSet<PrIdentity>,
    order: VecDeque<PrIdentity>,
}

impl BoundedPairs {
    fn contains(&self, value: &PrIdentity) -> bool {
        self.values.contains(value)
    }

    fn insert(&mut self, value: PrIdentity) -> bool {
        if !self.values.insert(value) {
            return false;
        }
        self.order.push_back(value);
        if self.order.len() > GATE_DEDUP_CAPACITY
            && let Some(oldest) = self.order.pop_front()
        {
            self.values.remove(&oldest);
        }
        true
    }

    fn retain_timestamp(&mut self, timestamp: Timestamp) {
        self.order.retain(|entry| entry.updated_at == timestamp);
        self.values.retain(|entry| entry.updated_at == timestamp);
    }

    fn merge_timestamp(&mut self, other: &Self, timestamp: Timestamp) {
        for value in other.order.iter().copied() {
            if value.updated_at == timestamp {
                self.insert(value);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct GateCycle {
    bootstrap: bool,
    previous_watermark: Option<Timestamp>,
    maximum_updated_at: Option<Timestamp>,
    seen: BoundedPairs,
}

#[derive(Debug, Clone)]
struct RepoState {
    initialized: bool,
    generation: Generation,
    /// Branch name to tracked identity. Gate processing therefore visits only
    /// returned page rows and does not scan every tracked branch.
    branches: HashMap<CompactString, BranchKey>,
    watermark: Option<Timestamp>,
    watermark_pairs: BoundedPairs,
    cycle: Option<GateCycle>,
    next_page: u32,
    in_flight: bool,
    gate_due: Option<Due>,
    backoff_until: Option<Instant>,
    auth_backoff: bool,
    last_pace: Pace,
}

#[derive(Debug, Clone)]
enum Candidate {
    Sweep {
        lane: Lane,
        due: Due,
    },
    Owned {
        key: BranchKey,
        due: Due,
        lane: Lane,
    },
    Gate {
        repo: RepoId,
        due: Due,
    },
}

impl Candidate {
    fn order(&self) -> (Instant, u64) {
        let due = match self {
            Self::Sweep { due, .. } | Self::Owned { due, .. } | Self::Gate { due, .. } => *due,
        };
        (due.at, due.sequence)
    }

    fn lane(&self) -> Lane {
        match self {
            Self::Sweep { lane, .. } | Self::Owned { lane, .. } => *lane,
            Self::Gate { .. } => Lane::Background,
        }
    }

    fn resource(&self) -> Resource {
        match self {
            Self::Sweep { .. } => Resource::Graphql,
            Self::Owned { .. } | Self::Gate { .. } => Resource::Core,
        }
    }
}

/// Pure, deterministic planner for GitHub branch-to-PR polling.
///
/// Each callback and scheduler decision is driven by the supplied monotonic
/// instant. The only state transitions depending on wall time are rate-limit
/// timestamps, translated by `PlannerConfig`'s explicit clock mapping.
#[derive(Debug)]
pub struct Planner {
    config: PlannerConfig,
    jitter: rand::rngs::StdRng,
    branches: HashMap<BranchKey, BranchState>,
    stable_branches: BTreeMap<(CompactString, CompactString, CompactString), BranchKey>,
    repos: HashMap<RepoId, RepoState>,
    stable_repos: BTreeMap<(CompactString, CompactString), RepoId>,
    sweep_due: [BTreeMap<(Instant, u64), BranchKey>; 2],
    owned_due: [BTreeMap<(Instant, u64), BranchKey>; 2],
    gate_due: BTreeMap<(Instant, u64), RepoId>,
    sweep_rounds: [Option<SweepRound>; 2],
    next_generation: u64,
    next_gate_generation: u64,
    next_sequence: u64,
    last_sweep_started: [Option<Instant>; 2],
    interactive_streak: u8,
    pace_stops: [[Option<Instant>; 2]; 2],
    rate_stops: [[Option<Instant>; 2]; 2],
    gate_starts: VecDeque<Instant>,
    gate_tick_anchor: Option<Instant>,
    gate_tick_count: u8,
    gate_tick_resume: Option<Instant>,
}

impl Planner {
    /// Creates an empty planner with deterministic seeded cadence jitter.
    #[must_use]
    pub fn new(config: PlannerConfig) -> Self {
        Self {
            jitter: rand::SeedableRng::seed_from_u64(config.jitter_seed),
            config,
            branches: HashMap::new(),
            stable_branches: BTreeMap::new(),
            repos: HashMap::new(),
            stable_repos: BTreeMap::new(),
            sweep_due: std::array::from_fn(|_| BTreeMap::new()),
            owned_due: std::array::from_fn(|_| BTreeMap::new()),
            gate_due: BTreeMap::new(),
            sweep_rounds: [None, None],
            next_generation: 0,
            next_gate_generation: 0,
            next_sequence: 0,
            last_sweep_started: [None; 2],
            interactive_streak: 0,
            pace_stops: [[None; 2]; 2],
            rate_stops: [[None; 2]; 2],
            gate_starts: VecDeque::new(),
            gate_tick_anchor: None,
            gate_tick_count: 0,
            gate_tick_resume: None,
        }
    }

    /// Tracks a branch. New or changed evidence bootstraps due work at `now`;
    /// identical evidence preserves the generation and every existing due time.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "tracking accepts ownership of newly inserted branch identities"
    )]
    pub fn track(&mut self, key: BranchKey, evidence: Evidence, now: Instant) -> Generation {
        self.observe_now(now);
        if let Some(existing) = self.branches.get(&key)
            && existing.evidence == evidence
        {
            return existing.generation;
        }

        let generation = self.fresh_generation();
        if self.branches.contains_key(&key) {
            if let Some(existing) = self.branches.get_mut(&key) {
                existing.evidence = evidence;
                existing.generation = generation;
                existing.last_lookup_at = None;
                existing.in_flight = None;
            }
            self.set_owned_due(&key, None);
            self.set_sweep_due(&key, Some((now, Lane::Background)));
            return generation;
        }

        let repo = key.repo.clone();
        let branch = key.branch.clone();
        let repo_was_tracked = self.repos.contains_key(&repo);
        self.stable_branches
            .insert(stable_branch_order_key(&key), key.clone());
        self.stable_repos
            .entry(stable_repo_order_key(&repo))
            .or_insert_with(|| repo.clone());
        self.branches.insert(
            key.clone(),
            BranchState {
                evidence,
                generation,
                pull_request: None,
                last_lookup_at: None,
                interactive_pending: false,
                sweep_due: None,
                owned_due: None,
                in_flight: None,
            },
        );
        let gate_generation = if repo_was_tracked {
            self.repos[&repo].generation
        } else {
            self.fresh_gate_generation()
        };
        let repo_state = self.repos.entry(repo.clone()).or_insert_with(|| RepoState {
            initialized: false,
            generation: gate_generation,
            branches: HashMap::new(),
            watermark: None,
            watermark_pairs: BoundedPairs::default(),
            cycle: None,
            next_page: 1,
            in_flight: false,
            gate_due: None,
            backoff_until: None,
            auth_backoff: false,
            last_pace: Pace::Normal,
        });
        repo_state.branches.insert(branch, key.clone());
        if !repo_was_tracked {
            self.set_gate_due(&repo, Some(now));
        }
        self.set_sweep_due(&key, Some((now, Lane::Background)));
        generation
    }

    /// Stops tracking a branch and removes it from its repository's gate index.
    pub fn untrack(&mut self, key: &BranchKey) {
        let Some(state) = self.branches.remove(key) else {
            return;
        };
        self.stable_branches.remove(&stable_branch_order_key(key));
        if let Some((due, lane)) = state.sweep_due {
            self.sweep_due[lane_index(lane)].remove(&(due.at, due.sequence));
        }
        if let Some((due, lane)) = state.owned_due {
            self.owned_due[lane_index(lane)].remove(&(due.at, due.sequence));
        }
        let remove_repo = if let Some(repo_state) = self.repos.get_mut(&key.repo) {
            repo_state.branches.remove(&key.branch);
            repo_state.branches.is_empty()
        } else {
            false
        };
        if remove_repo
            && let Some(repo_state) = self.repos.remove(&key.repo)
            && let Some(due) = repo_state.gate_due
        {
            self.gate_due.remove(&(due.at, due.sequence));
        }
        if remove_repo {
            self.stable_repos.remove(&stable_repo_order_key(&key.repo));
        }
        if self.branches.is_empty() {
            self.sweep_rounds = [None, None];
        }
    }

    /// Rearms a branch after local content changed. The generation bump makes
    /// any result from an older in-flight request stale.
    pub fn local_push(&mut self, key: &BranchKey, now: Instant) {
        self.rearm(key, now, Lane::Background);
    }

    /// Requests an interactive refresh unless a lookup completed in the last
    /// 30 seconds or an interactive refresh is already pending/in flight.
    pub fn refresh(&mut self, key: &BranchKey, now: Instant) {
        self.observe_now(now);
        let Some(state) = self.branches.get(key) else {
            return;
        };
        let fresh = state.last_lookup_at.is_some_and(|last| {
            now.checked_duration_since(last).unwrap_or_default() < REFRESH_FRESHNESS
        });
        if fresh || state.interactive_pending {
            return;
        }
        self.rearm(key, now, Lane::Interactive);
    }

    /// Notifies the planner that the credential generation or authentication
    /// state changed. Call this after the broker observes a login, logout,
    /// token replacement, or authentication rejection. It invalidates all
    /// in-flight branch generations, clears authentication and quota stops,
    /// and makes tracked lookups and repository gates due immediately. The
    /// caller can then submit work through [`Planner::next_work`].
    pub fn auth_changed(&mut self, now: Instant) {
        self.observe_now(now);
        self.pace_stops = [[None; 2]; 2];
        self.rate_stops = [[None; 2]; 2];

        let repos = self.stable_repos.values().cloned().collect::<Vec<_>>();
        for repo in &repos {
            let generation = self.fresh_gate_generation();
            if let Some(state) = self.repos.get_mut(repo) {
                state.generation = generation;
                if state.auth_backoff {
                    state.backoff_until = None;
                    state.auth_backoff = false;
                }
                state.in_flight = false;
                state.cycle = None;
                state.next_page = 1;
            }
        }

        let keys = self.stable_branches.values().cloned().collect::<Vec<_>>();
        for key in &keys {
            self.rearm(key, now, Lane::Background);
        }
        for repo in &repos {
            self.set_gate_due(repo, Some(now));
        }
    }

    /// Returns the current generation for regression tests and diagnostics.
    #[must_use]
    pub fn generation(&self, key: &BranchKey) -> Option<Generation> {
        self.branches.get(key).map(|state| state.generation)
    }

    /// Returns one available unit of work, respecting lane/resource pacing.
    ///
    /// When one branch is due, its lane captures all branches due within the
    /// next 30 seconds, then emits that fixed round in documents of at most 25
    /// items. Lanes start at most one round every 30 seconds; documents in an
    /// active round are not spaced by the planner. Gate pages continue on later
    /// ticks, at most three per tick.
    pub fn next_work(
        &mut self,
        now: Instant,
        pace: impl Fn(Lane, Resource) -> Pace,
    ) -> Option<Work> {
        self.observe_now(now);
        self.reset_gate_tick(now);
        self.prune_gate_starts(now);
        let mut blocked = [[false; 2]; 2];

        for _ in 0..8 {
            let interactive = [
                self.sweep_candidate(Lane::Interactive, now, blocked),
                self.owned_candidate(Lane::Interactive, now, blocked),
            ]
            .into_iter()
            .flatten()
            .min_by_key(Candidate::order);
            let background = self.background_candidate(now, blocked);
            let selected = match (interactive, background) {
                (Some(_), Some(background)) if self.interactive_streak >= 5 => background,
                (Some(interactive), _) => interactive,
                (None, Some(background)) => background,
                (None, None) => return None,
            };

            let lane = selected.lane();
            let resource = selected.resource();
            let p = pace(lane, resource);
            if self.apply_pace(lane, resource, p, now) {
                blocked[lane_index(lane)][resource_index(resource)] = true;
                continue;
            }
            if self.rate_stopped(lane, resource, now) {
                blocked[lane_index(lane)][resource_index(resource)] = true;
                continue;
            }

            match selected {
                Candidate::Sweep { lane, .. } => {
                    if self.sweep_rounds[lane_index(lane)].is_none()
                        && !self.sweep_spacing_ready(lane, now)
                    {
                        blocked[lane_index(lane)][resource_index(resource)] = true;
                        continue;
                    }
                    let work = self.start_sweep(lane, now, p);
                    if work.is_some() {
                        self.record_lane_start(lane);
                        return work;
                    }
                }
                Candidate::Owned { key, lane, .. } => {
                    let Some((due, generation)) = self.branches.get_mut(&key).and_then(|state| {
                        let (due, _) = state.owned_due.take()?;
                        state.in_flight = Some((FlightKind::Owned, lane, p));
                        Some((due, state.generation))
                    }) else {
                        continue;
                    };
                    self.owned_due[lane_index(lane)].remove(&(due.at, due.sequence));
                    self.record_lane_start(lane);
                    return Some(Work::LookupOwned {
                        key,
                        r#gen: generation,
                        lane,
                    });
                }
                Candidate::Gate { repo, .. } => {
                    if self.gate_rate_blocked(now) || self.gate_tick_blocked(now) {
                        return None;
                    }
                    let Some(state) = self.repos.get_mut(&repo) else {
                        continue;
                    };
                    if state.in_flight {
                        continue;
                    }
                    let Some(due) = state.gate_due.take() else {
                        continue;
                    };
                    self.gate_due.remove(&(due.at, due.sequence));
                    if state.cycle.is_none() {
                        state.cycle = Some(GateCycle {
                            bootstrap: !state.initialized,
                            previous_watermark: state.watermark,
                            maximum_updated_at: state.watermark,
                            seen: BoundedPairs::default(),
                        });
                        state.next_page = 1;
                    }
                    state.in_flight = true;
                    state.last_pace = p;
                    self.gate_starts.push_back(now);
                    self.gate_tick_count = self.gate_tick_count.saturating_add(1);
                    if self.gate_tick_count >= GATE_PAGE_LIMIT_PER_TICK {
                        self.gate_tick_resume = now.checked_add(GATE_TICK_COOLDOWN);
                    }
                    return Some(Work::Gate {
                        repo,
                        page: state.next_page,
                        generation: state.generation,
                    });
                }
            }
        }
        None
    }

    /// Returns the earliest scheduler wakeup, accounting for due coalescing,
    /// per-lane spacing, quota pauses, gate budgets, and gate tick limits.
    #[must_use]
    pub fn next_wake(&self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        for lane in [Lane::Interactive, Lane::Background] {
            let index = lane_index(lane);
            let sweep_wake = if let Some(round) = &self.sweep_rounds[index] {
                Some(round.started_at)
            } else {
                self.sweep_due[index]
                    .first_key_value()
                    .map(|((due_at, _), _)| {
                        self.last_sweep_started[index]
                            .and_then(|last| last.checked_add(SWEEP_SPACING))
                            .map_or(*due_at, |spacing| spacing.max(*due_at))
                    })
            };
            if let Some(mut at) = sweep_wake {
                at = self.apply_wake_stop(at, lane, Resource::Graphql);
                earliest = min_instant(earliest, Some(at));
            }
        }
        for lane in [Lane::Interactive, Lane::Background] {
            if let Some(((due_at, _), _)) = self.owned_due[lane_index(lane)].first_key_value() {
                let at = self.apply_wake_stop(*due_at, lane, Resource::Core);
                earliest = min_instant(earliest, Some(at));
            }
        }
        if let Some(((due_at, _), _)) = self.gate_due.first_key_value() {
            let mut at = *due_at;
            at = self.apply_wake_stop(at, Lane::Background, Resource::Core);
            if self.gate_starts.len() >= GATE_MAX_REQUESTS_PER_HOUR
                && let Some(oldest) = self.gate_starts.front()
                && let Some(release) = oldest.checked_add(HOUR)
            {
                at = at.max(release);
            }
            if let Some(resume) = self.gate_tick_resume {
                at = at.max(resume);
            }
            earliest = min_instant(earliest, Some(at));
        }
        earliest
    }

    /// Applies a gate page for the generation carried by `Work::Gate`.
    /// The first page seeds a new repository's watermark without walking its
    /// history. Later cycles advance only after reaching a row strictly older
    /// than the previous watermark or exhausting the repository. Failed pages
    /// keep their cursor; stale repository generations are ignored.
    pub fn on_gate(
        &mut self,
        repo: &RepoId,
        page: u32,
        generation: Generation,
        result: Result<GatePage, GithubError>,
        now: Instant,
    ) {
        self.observe_now(now);
        let repo = repo.clone();
        let matches_flight = self.repos.get(&repo).is_some_and(|state| {
            state.generation == generation && state.in_flight && state.next_page == page
        });
        if !matches_flight {
            return;
        }

        match result {
            Err(error) => {
                if let Some(state) = self.repos.get_mut(&repo) {
                    state.in_flight = false;
                }
                if let Some(retry) = self.error_retry_at(&error, now) {
                    if matches!(error, GithubError::RateLimited { .. }) {
                        self.set_rate_stop_for_error(
                            &error,
                            Resource::Core,
                            retry,
                            Lane::Background,
                        );
                    }
                    if matches!(error, GithubError::NotAuthenticated) {
                        self.backoff_repo_auth(&repo, now, REPO_FAILURE_BACKOFF);
                    } else if matches!(error, GithubError::NotFound | GithubError::PermissionDenied)
                    {
                        self.backoff_repo(&repo, now, REPO_FAILURE_BACKOFF);
                    } else {
                        self.set_gate_due(&repo, Some(retry));
                    }
                } else {
                    self.backoff_repo(&repo, now, REPO_FAILURE_BACKOFF);
                }
            }
            Ok(page_result) => {
                let mut touched = Vec::new();
                let mut touched_set = HashSet::new();
                let owner = repo.owner.as_ref();

                let Some(state) = self.repos.get_mut(&repo) else {
                    return;
                };
                state.in_flight = false;
                let gate_pace = state.last_pace;
                let Some(cycle) = state.cycle.as_mut() else {
                    return;
                };
                let mut crossed_watermark = false;
                for head in &page_result.prs {
                    if let Some(maximum) = cycle.maximum_updated_at {
                        cycle.maximum_updated_at = Some(maximum.max(head.updated_at));
                    } else {
                        cycle.maximum_updated_at = Some(head.updated_at);
                    }

                    if cycle
                        .previous_watermark
                        .is_some_and(|watermark| head.updated_at < watermark)
                    {
                        crossed_watermark = true;
                        continue;
                    }

                    let identity = PrIdentity {
                        number: head.number,
                        updated_at: head.updated_at,
                    };
                    let was_at_watermark = state.watermark_pairs.contains(&identity);
                    let first_in_cycle = cycle.seen.insert(identity);
                    if !first_in_cycle || was_at_watermark {
                        continue;
                    }
                    if !head
                        .head_owner
                        .as_ref()
                        .is_some_and(|head_owner| ascii_case_eq(head_owner.as_str(), owner))
                    {
                        continue;
                    }
                    if let Some(key) = state.branches.get(&head.head_ref).cloned()
                        && touched_set.insert(key.clone())
                    {
                        touched.push(key);
                    }
                }

                // Bootstrap lookups cover existing branches; the first gate only
                // seeds its watermark from page one, regardless of history size.
                let completed = cycle.bootstrap || crossed_watermark || !page_result.has_next;
                if completed {
                    state.initialized = true;
                    let previous = cycle.previous_watermark;
                    let maximum = cycle.maximum_updated_at;
                    let new_watermark = match (previous, maximum) {
                        (Some(previous), Some(maximum)) => Some(previous.max(maximum)),
                        (Some(previous), None) => Some(previous),
                        (None, maximum) => maximum,
                    };
                    if let Some(watermark) = new_watermark {
                        if previous == Some(watermark) {
                            let mut boundary = std::mem::take(&mut state.watermark_pairs);
                            boundary.merge_timestamp(&cycle.seen, watermark);
                            state.watermark_pairs = boundary;
                        } else {
                            let mut boundary = cycle.seen.clone();
                            boundary.retain_timestamp(watermark);
                            state.watermark_pairs = boundary;
                        }
                    } else {
                        state.watermark_pairs = BoundedPairs::default();
                    }
                    state.watermark = new_watermark;
                    state.cycle = None;
                    state.next_page = 1;
                } else {
                    state.next_page = page.saturating_add(1);
                }

                for key in touched {
                    let Some(branch) = self.branches.get(&key) else {
                        continue;
                    };
                    // Queued Interactive work has not read GitHub yet and can
                    // cover this hit. An issued read may predate the change:
                    // invalidate it and preserve its lane for the fresh read.
                    if branch.interactive_pending && branch.in_flight.is_none() {
                        continue;
                    }
                    let lane = branch
                        .in_flight
                        .map_or(Lane::Background, |(_, lane, _)| lane);
                    self.rearm(&key, now, lane);
                    if lane == Lane::Interactive {
                        self.continue_interactive_sweep(&key, now);
                    }
                }
                if completed {
                    let interval = self.gate_interval(gate_pace);
                    self.set_gate_due(&repo, Some(add_duration(now, interval)));
                } else {
                    self.set_gate_due(&repo, Some(now));
                }
            }
        }
    }

    /// Applies a branch lookup result. Stale generations are ignored. A
    /// `ForeignOnly` sweep result queues an owner-qualified REST read without
    /// recording it as a negative PR result. The adapter should map that REST
    /// read's `Option<PullRequest>` to `Lookup::Found` or `Lookup::NoPr` before
    /// calling this method again.
    pub fn on_lookup(
        &mut self,
        key: &BranchKey,
        generation: Generation,
        result: Result<Lookup, GithubError>,
        now: Instant,
    ) -> Option<Change> {
        self.observe_now(now);
        let key = key.clone();
        let current = self.branches.get(&key)?;
        if current.generation != generation || current.in_flight.is_none() {
            return None;
        }
        let flight = current.in_flight;

        match result {
            Err(error) => {
                let (_, lane, _) = flight?;
                let resource = match flight? {
                    (FlightKind::Sweep, _, _) => Resource::Graphql,
                    (FlightKind::Owned, _, _) => Resource::Core,
                };
                if let Some(state) = self.branches.get_mut(&key) {
                    state.in_flight = None;
                }
                if let Some(retry) = self.error_retry_at(&error, now) {
                    if matches!(error, GithubError::RateLimited { .. }) {
                        self.set_rate_stop_for_error(&error, resource, retry, lane);
                    }
                    if matches!(error, GithubError::NotAuthenticated) {
                        self.backoff_repo_auth(&key.repo, now, REPO_FAILURE_BACKOFF);
                    } else if matches!(error, GithubError::NotFound | GithubError::PermissionDenied)
                    {
                        self.backoff_repo(&key.repo, now, REPO_FAILURE_BACKOFF);
                    } else {
                        match flight? {
                            (FlightKind::Owned, _, _) => {
                                self.set_owned_due(&key, Some((retry, lane)));
                            }
                            (FlightKind::Sweep, _, _) => {
                                self.set_sweep_due(&key, Some((retry, lane)));
                            }
                        }
                    }
                } else {
                    self.backoff_repo(&key.repo, now, REPO_FAILURE_BACKOFF);
                }
                None
            }
            Ok(Lookup::ForeignOnly) => {
                let (kind, lane, _) = flight?;
                if matches!(kind, FlightKind::Owned) {
                    if let Some(state) = self.branches.get_mut(&key) {
                        state.in_flight = None;
                        state.interactive_pending = false;
                    }
                    return None;
                }
                if let Some(state) = self.branches.get_mut(&key) {
                    state.in_flight = None;
                }
                self.set_owned_due(&key, Some((now, lane)));
                None
            }
            Ok(Lookup::NoPr) => self
                .record_lookup(&key, now, None, flight?)
                .then_some(Change {
                    key,
                    pull_request: None,
                }),
            Ok(Lookup::Found(pull_request)) => self
                .record_lookup(&key, now, Some(&pull_request), flight?)
                .then_some(Change {
                    key,
                    pull_request: Some(pull_request),
                }),
        }
    }

    fn record_lookup(
        &mut self,
        key: &BranchKey,
        now: Instant,
        pull_request: Option<&PullRequest>,
        flight: (FlightKind, Lane, Pace),
    ) -> bool {
        let (changed, interval) = {
            let Some(state) = self.branches.get_mut(key) else {
                return false;
            };
            state.in_flight = None;
            state.interactive_pending = false;
            state.last_lookup_at = Some(now);
            let changed = state.pull_request.as_ref() != pull_request;
            if changed {
                if let Some(pull_request) = pull_request {
                    if let Some(cached) = &mut state.pull_request {
                        cached.clone_from(pull_request);
                    } else {
                        state.pull_request = Some(pull_request.clone());
                    }
                } else {
                    state.pull_request = None;
                }
            }
            let interval = match pull_request {
                Some(pr) => cadence_for_pr(pr),
                None if state.evidence.upstream => Some(Duration::from_hours(1)),
                None => None,
            };
            (changed, interval)
        };
        let due = interval.map(|interval| {
            let jittered = self.jittered_duration(interval);
            add_duration(now, multiply_duration(jittered, pace_multiplier(flight.2)))
        });
        // A focus/explicit refresh can be interactive, but the recurring
        // cadence always returns to the background lane.
        self.set_sweep_due(key, due.map(|at| (at, Lane::Background)));
        changed
    }

    fn rearm(&mut self, key: &BranchKey, now: Instant, lane: Lane) {
        self.observe_now(now);
        if !self.branches.contains_key(key) {
            return;
        }
        let generation = self.fresh_generation();
        if let Some(state) = self.branches.get_mut(key) {
            state.generation = generation;
            state.last_lookup_at = None;
            state.in_flight = None;
        }
        self.set_owned_due(key, None);
        self.set_sweep_due(key, Some((now, lane)));
    }

    // A gate invalidating an issued refresh needs another document in that
    // round, even if its original documents have drained. Keep the round's
    // start time so this does not reset or bypass spacing for later rounds.
    fn continue_interactive_sweep(&mut self, key: &BranchKey, now: Instant) {
        let Some(branch) = self.branches.get(key) else {
            return;
        };
        let Some((due, Lane::Interactive)) = branch.sweep_due else {
            return;
        };
        if due.at > now {
            return;
        }
        let generation = branch.generation;
        self.set_sweep_due(key, None);
        let index = lane_index(Lane::Interactive);
        let started_at = self.last_sweep_started[index].unwrap_or(now);
        self.sweep_rounds[index]
            .get_or_insert_with(|| SweepRound {
                started_at,
                sequence: due.sequence,
                items: VecDeque::new(),
            })
            .items
            .push_back((key.clone(), generation));
    }

    fn fresh_gate_generation(&mut self) -> Generation {
        self.next_gate_generation = self.next_gate_generation.saturating_add(1).max(1);
        Generation(self.next_gate_generation)
    }

    fn fresh_generation(&mut self) -> Generation {
        self.next_generation = self.next_generation.saturating_add(1).max(1);
        Generation(self.next_generation)
    }

    fn next_sequence(&mut self) -> u64 {
        self.next_sequence = self.next_sequence.saturating_add(1).max(1);
        self.next_sequence
    }

    fn set_sweep_due(&mut self, key: &BranchKey, due: Option<(Instant, Lane)>) {
        let old = self.branches.get(key).and_then(|state| state.sweep_due);
        if let Some((old_due, old_lane)) = old {
            self.sweep_due[lane_index(old_lane)].remove(&(old_due.at, old_due.sequence));
        }
        let scheduled = due.map(|(at, lane)| {
            let backoff = self
                .repos
                .get(&key.repo)
                .and_then(|repo| repo.backoff_until)
                .filter(|until| *until > at);
            let at = backoff.unwrap_or(at);
            let sequence = self.next_sequence();
            let due = Due { at, sequence };
            self.sweep_due[lane_index(lane)].insert((at, sequence), key.clone());
            (due, lane)
        });
        if let Some(state) = self.branches.get_mut(key) {
            state.sweep_due = scheduled;
            if let Some((_, lane)) = scheduled {
                state.interactive_pending = lane == Lane::Interactive;
            }
        }
    }

    fn set_owned_due(&mut self, key: &BranchKey, due_at: Option<(Instant, Lane)>) {
        let old = self.branches.get(key).and_then(|state| state.owned_due);
        if let Some((old, lane)) = old {
            self.owned_due[lane_index(lane)].remove(&(old.at, old.sequence));
        }
        let scheduled = due_at.map(|(at, lane)| {
            let at = self
                .repos
                .get(&key.repo)
                .and_then(|repo| repo.backoff_until)
                .filter(|until| *until > at)
                .unwrap_or(at);
            let sequence = self.next_sequence();
            self.owned_due[lane_index(lane)].insert((at, sequence), key.clone());
            (Due { at, sequence }, lane)
        });
        if let Some(state) = self.branches.get_mut(key) {
            state.owned_due = scheduled;
            if let Some((_, lane)) = scheduled {
                state.interactive_pending = lane == Lane::Interactive;
            }
        }
    }

    fn set_gate_due(&mut self, repo: &RepoId, due_at: Option<Instant>) {
        let old = self.repos.get(repo).and_then(|state| state.gate_due);
        if let Some(old) = old {
            self.gate_due.remove(&(old.at, old.sequence));
        }
        let scheduled = due_at.map(|at| {
            let at = self
                .repos
                .get(repo)
                .and_then(|state| state.backoff_until)
                .filter(|until| *until > at)
                .unwrap_or(at);
            let sequence = self.next_sequence();
            self.gate_due.insert((at, sequence), repo.clone());
            Due { at, sequence }
        });
        if let Some(state) = self.repos.get_mut(repo) {
            state.gate_due = scheduled;
        }
    }

    fn sweep_candidate(
        &self,
        lane: Lane,
        now: Instant,
        blocked: [[bool; 2]; 2],
    ) -> Option<Candidate> {
        let index = lane_index(lane);
        if blocked[index][resource_index(Resource::Graphql)] {
            return None;
        }
        if let Some(round) = &self.sweep_rounds[index] {
            return (!round.items.is_empty()).then_some(Candidate::Sweep {
                lane,
                due: Due {
                    at: round.started_at,
                    sequence: round.sequence,
                },
            });
        }
        if !self.sweep_spacing_ready(lane, now) {
            return None;
        }
        let (key, _) = self.sweep_due[lane_index(lane)].first_key_value()?;
        (key.0 <= now).then_some(Candidate::Sweep {
            lane,
            due: Due {
                at: key.0,
                sequence: key.1,
            },
        })
    }

    fn owned_candidate(
        &self,
        lane: Lane,
        now: Instant,
        blocked: [[bool; 2]; 2],
    ) -> Option<Candidate> {
        if blocked[lane_index(lane)][resource_index(Resource::Core)] {
            return None;
        }
        let ((at, sequence), key) = self.owned_due[lane_index(lane)].first_key_value()?;
        (*at <= now).then(|| Candidate::Owned {
            key: key.clone(),
            due: Due {
                at: *at,
                sequence: *sequence,
            },
            lane,
        })
    }

    fn background_candidate(&self, now: Instant, blocked: [[bool; 2]; 2]) -> Option<Candidate> {
        if self.sweep_rounds[lane_index(Lane::Background)].is_some()
            && let Some(sweep) = self.sweep_candidate(Lane::Background, now, blocked)
        {
            return Some(sweep);
        }

        let mut candidates = Vec::with_capacity(3);
        if !blocked[lane_index(Lane::Background)][resource_index(Resource::Core)] {
            if let Some(owned) = self.owned_candidate(Lane::Background, now, blocked) {
                candidates.push(owned);
            }
            if let Some(((at, sequence), repo)) = self.gate_due.first_key_value()
                && *at <= now
                && !self.gate_rate_blocked(now)
                && !self.gate_tick_blocked(now)
            {
                candidates.push(Candidate::Gate {
                    repo: repo.clone(),
                    due: Due {
                        at: *at,
                        sequence: *sequence,
                    },
                });
            }
        }
        if let Some(sweep) = self.sweep_candidate(Lane::Background, now, blocked) {
            candidates.push(sweep);
        }
        candidates.into_iter().min_by_key(Candidate::order)
    }

    fn start_sweep(&mut self, lane: Lane, now: Instant, pace: Pace) -> Option<Work> {
        let index = lane_index(lane);
        if self.sweep_rounds[index].is_none()
            && (!self.sweep_spacing_ready(lane, now) || !self.start_sweep_round(lane, now))
        {
            return None;
        }

        let mut items = Vec::with_capacity(MAX_SWEEP_ITEMS);
        while items.len() < MAX_SWEEP_ITEMS {
            let Some((key, generation)) = self.sweep_rounds[index]
                .as_mut()
                .and_then(|round| round.items.pop_front())
            else {
                break;
            };
            if let Some(state) = self.branches.get_mut(&key)
                && state.generation == generation
                && state.sweep_due.is_none()
                && state.in_flight.is_none()
            {
                state.in_flight = Some((FlightKind::Sweep, lane, pace));
                items.push((key, generation));
            }
        }
        if items.is_empty() {
            self.sweep_rounds[index] = None;
            return None;
        }
        if self.sweep_rounds[index]
            .as_ref()
            .is_some_and(|round| round.items.is_empty())
        {
            self.sweep_rounds[index] = None;
        }
        Some(Work::Sweep { lane, items })
    }

    fn start_sweep_round(&mut self, lane: Lane, now: Instant) -> bool {
        let index = lane_index(lane);
        let cutoff = add_duration(now, SWEEP_COALESCE);
        let due_items = self.sweep_due[index]
            .range(..=(cutoff, u64::MAX))
            .map(|((at, sequence), key)| (*at, *sequence, key.clone()))
            .collect::<Vec<_>>();
        let mut items = VecDeque::with_capacity(due_items.len());
        let mut first_sequence = None;

        for (at, sequence, key) in due_items {
            self.sweep_due[index].remove(&(at, sequence));
            let is_current = self
                .branches
                .get(&key)
                .and_then(|state| state.sweep_due)
                .is_some_and(|(due, due_lane)| {
                    due.at == at && due.sequence == sequence && due_lane == lane
                });
            if !is_current {
                continue;
            }

            let backoff = self
                .repos
                .get(&key.repo)
                .and_then(|repo| repo.backoff_until)
                .filter(|until| *until > now);
            if let Some(until) = backoff {
                self.set_sweep_due(&key, Some((until, lane)));
                continue;
            }

            if let Some(state) = self.branches.get_mut(&key) {
                state.sweep_due = None;
                first_sequence.get_or_insert(sequence);
                items.push_back((key, state.generation));
            }
        }

        let Some(sequence) = first_sequence else {
            return false;
        };
        self.last_sweep_started[index] = Some(now);
        self.sweep_rounds[index] = Some(SweepRound {
            started_at: now,
            sequence,
            items,
        });
        true
    }

    fn record_lane_start(&mut self, lane: Lane) {
        if lane == Lane::Interactive {
            self.interactive_streak = self.interactive_streak.saturating_add(1);
        } else {
            self.interactive_streak = 0;
        }
    }

    fn sweep_spacing_ready(&self, lane: Lane, now: Instant) -> bool {
        self.last_sweep_started[lane_index(lane)]
            .and_then(|last| last.checked_add(SWEEP_SPACING))
            .is_none_or(|allowed| allowed <= now)
    }

    fn apply_pace(&mut self, lane: Lane, resource: Resource, pace: Pace, now: Instant) -> bool {
        let lane_index = lane_index(lane);
        let resource_index = resource_index(resource);
        match pace {
            Pace::Stopped { until } => {
                let until = self.instant_from_timestamp(until);
                if until > now {
                    self.pace_stops[lane_index][resource_index] = Some(until);
                    true
                } else {
                    self.pace_stops[lane_index][resource_index] = None;
                    false
                }
            }
            Pace::Normal | Pace::Slow | Pace::Slower => {
                self.pace_stops[lane_index][resource_index] = None;
                false
            }
        }
    }

    fn rate_stopped(&self, lane: Lane, resource: Resource, now: Instant) -> bool {
        self.rate_stops[lane_index(lane)][resource_index(resource)].is_some_and(|until| until > now)
    }

    fn apply_wake_stop(&self, at: Instant, lane: Lane, resource: Resource) -> Instant {
        let dynamic = self.pace_stops[lane_index(lane)][resource_index(resource)];
        let rate = self.rate_stops[lane_index(lane)][resource_index(resource)];
        dynamic.into_iter().chain(rate).fold(at, Instant::max)
    }

    fn gate_interval(&self, pace: Pace) -> Duration {
        let repository_count = u64::try_from(self.repos.len()).unwrap_or(u64::MAX);
        let scaled = Duration::from_secs(repository_count.saturating_mul(6));
        multiply_duration(GATE_MIN_INTERVAL.max(scaled), pace_multiplier(pace))
    }

    fn gate_rate_blocked(&self, now: Instant) -> bool {
        self.gate_starts.len() >= GATE_MAX_REQUESTS_PER_HOUR
            && self
                .gate_starts
                .front()
                .and_then(|oldest| oldest.checked_add(HOUR))
                .is_some_and(|release| release > now)
    }

    fn gate_tick_blocked(&self, now: Instant) -> bool {
        self.gate_tick_count >= GATE_PAGE_LIMIT_PER_TICK
            && self.gate_tick_resume.is_some_and(|resume| resume > now)
    }

    fn reset_gate_tick(&mut self, now: Instant) {
        if self.gate_tick_anchor != Some(now) {
            self.gate_tick_anchor = Some(now);
            self.gate_tick_count = 0;
            self.gate_tick_resume = None;
        }
    }

    fn prune_gate_starts(&mut self, now: Instant) {
        while self
            .gate_starts
            .front()
            .is_some_and(|started| started.checked_add(HOUR).is_some_and(|end| end <= now))
        {
            self.gate_starts.pop_front();
        }
    }

    fn error_retry_at(&self, error: &GithubError, now: Instant) -> Option<Instant> {
        error
            .retry_at(self.timestamp_from_instant(now))
            .map(|timestamp| self.instant_from_timestamp(timestamp))
            .or_else(|| match error {
                GithubError::NotFound | GithubError::PermissionDenied => {
                    Some(add_duration(now, REPO_FAILURE_BACKOFF))
                }
                GithubError::NotAuthenticated => Some(add_duration(now, REPO_FAILURE_BACKOFF)),
                _ => Some(add_duration(now, GENERAL_RETRY)),
            })
    }

    fn set_rate_stop_for_error(
        &mut self,
        error: &GithubError,
        resource: Resource,
        until: Instant,
        origin_lane: Lane,
    ) {
        let secondary = matches!(
            error,
            GithubError::RateLimited {
                secondary: true,
                ..
            }
        );
        // A non-secondary background refusal may only be the quota reserve.
        // The broker's per-lane pace still stops Interactive for a hard pause.
        for lane in [Lane::Interactive, Lane::Background] {
            if !secondary && origin_lane == Lane::Background && lane != origin_lane {
                continue;
            }
            self.rate_stops[lane_index(lane)][resource_index(resource)] = Some(until);
            if secondary {
                let other = if resource == Resource::Core {
                    Resource::Graphql
                } else {
                    Resource::Core
                };
                self.rate_stops[lane_index(lane)][resource_index(other)] = Some(until);
            }
        }
    }

    fn backoff_repo(&mut self, repo: &RepoId, now: Instant, duration: Duration) {
        self.backoff_repo_with_kind(repo, now, duration, false);
    }

    fn backoff_repo_auth(&mut self, repo: &RepoId, now: Instant, duration: Duration) {
        self.backoff_repo_with_kind(repo, now, duration, true);
    }

    fn backoff_repo_with_kind(
        &mut self,
        repo: &RepoId,
        now: Instant,
        duration: Duration,
        auth_backoff: bool,
    ) {
        let until = add_duration(now, duration);
        let keys = self
            .repos
            .get(repo)
            .map(|state| state.branches.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        let mut keys = keys;
        keys.sort_by(|left, right| left.branch.cmp(&right.branch));
        if let Some(state) = self.repos.get_mut(repo) {
            state.backoff_until = Some(until);
            state.auth_backoff = auth_backoff;
            state.in_flight = false;
        }
        for key in keys {
            let lane = self
                .branches
                .get(&key)
                .and_then(|state| state.in_flight.map(|(_, lane, _)| lane))
                .or_else(|| {
                    self.branches
                        .get(&key)
                        .and_then(|state| state.sweep_due.map(|(_, lane)| lane))
                })
                .unwrap_or(Lane::Background);
            if let Some(state) = self.branches.get_mut(&key) {
                state.in_flight = None;
                state.last_lookup_at = None;
            }
            self.set_owned_due(&key, None);
            self.set_sweep_due(&key, Some((until, lane)));
        }
        self.set_gate_due(repo, Some(until));
    }

    fn jittered_duration(&mut self, base: Duration) -> Duration {
        let scale = JITTER_MIN + self.jitter.random_range(0..JITTER_SPAN);
        let base_ms = u64::try_from(base.as_millis()).unwrap_or(u64::MAX);
        let millis = base_ms.saturating_mul(scale) / JITTER_DENOMINATOR;
        Duration::from_millis(millis)
    }

    fn timestamp_from_instant(&self, instant: Instant) -> Timestamp {
        let difference =
            if let Some(after) = instant.checked_duration_since(self.config.monotonic_epoch) {
                i64::try_from(after.as_millis()).unwrap_or(i64::MAX)
            } else {
                let before = self
                    .config
                    .monotonic_epoch
                    .checked_duration_since(instant)
                    .unwrap_or_default();
                -i64::try_from(before.as_millis()).unwrap_or(i64::MAX)
            };
        Timestamp(self.config.wall_epoch.0.saturating_add(difference))
    }

    fn instant_from_timestamp(&self, timestamp: Timestamp) -> Instant {
        let delta = timestamp.0.saturating_sub(self.config.wall_epoch.0);
        let duration = Duration::from_millis(delta.unsigned_abs());
        if delta >= 0 {
            self.config
                .monotonic_epoch
                .checked_add(duration)
                .unwrap_or(self.config.monotonic_epoch)
        } else {
            self.config
                .monotonic_epoch
                .checked_sub(duration)
                .unwrap_or(self.config.monotonic_epoch)
        }
    }

    fn observe_now(&mut self, now: Instant) {
        for lane in [Lane::Interactive, Lane::Background] {
            for resource in [Resource::Core, Resource::Graphql] {
                let lane_index = lane_index(lane);
                let resource_index = resource_index(resource);
                if self.rate_stops[lane_index][resource_index].is_some_and(|until| until <= now) {
                    self.rate_stops[lane_index][resource_index] = None;
                }
                if self.pace_stops[lane_index][resource_index].is_some_and(|until| until <= now) {
                    self.pace_stops[lane_index][resource_index] = None;
                }
            }
        }
    }
}

fn cadence_for_pr(pr: &PullRequest) -> Option<Duration> {
    match pr.state {
        PullRequestState::Merged => None,
        PullRequestState::Closed => Some(Duration::from_mins(30)),
        PullRequestState::Open | PullRequestState::Draft => {
            if pr.merge_queue.is_some() || pr.checks == Some(ChecksState::Pending) {
                Some(Duration::from_secs(60))
            } else {
                Some(Duration::from_secs(120))
            }
        }
    }
}

fn pace_multiplier(pace: Pace) -> u32 {
    match pace {
        Pace::Normal | Pace::Stopped { .. } => 1,
        Pace::Slow => 2,
        Pace::Slower => 4,
    }
}

fn multiply_duration(duration: Duration, multiplier: u32) -> Duration {
    duration.checked_mul(multiplier).unwrap_or(Duration::MAX)
}

fn add_duration(instant: Instant, duration: Duration) -> Instant {
    instant.checked_add(duration).unwrap_or(instant)
}

fn min_instant(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(instant), None) | (None, Some(instant)) => Some(instant),
        (None, None) => None,
    }
}

fn lane_index(lane: Lane) -> usize {
    match lane {
        Lane::Interactive => 0,
        Lane::Background => 1,
    }
}

fn resource_index(resource: Resource) -> usize {
    match resource {
        Resource::Core => 0,
        Resource::Graphql => 1,
    }
}

fn ascii_case_eq(left: &str, right: &str) -> bool {
    left.eq_ignore_ascii_case(right)
}

fn stable_repo_order_key(repo: &RepoId) -> (CompactString, CompactString) {
    (
        CompactString::new(repo.owner.to_ascii_lowercase()),
        CompactString::new(repo.name.to_ascii_lowercase()),
    )
}

fn stable_branch_order_key(key: &BranchKey) -> (CompactString, CompactString, CompactString) {
    let (owner, name) = stable_repo_order_key(&key.repo);
    (owner, name, key.branch.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_jitter_repeats_the_sequence_but_varies_each_cadence() {
        let config = PlannerConfig::default();
        let mut first = Planner::new(config.clone());
        let mut second = Planner::new(config);
        let intervals = (0..1_000)
            .map(|_| first.jittered_duration(Duration::from_secs(60)))
            .collect::<Vec<_>>();
        assert!(intervals.windows(2).any(|pair| pair[0] != pair[1]));
        let (minimum, maximum) = intervals.iter().copied().fold(
            (Duration::MAX, Duration::ZERO),
            |(minimum, maximum), interval| (minimum.min(interval), maximum.max(interval)),
        );
        assert!(maximum.as_millis().saturating_mul(2) <= minimum.as_millis().saturating_mul(3));
        for interval in intervals {
            assert!((Duration::from_secs(51)..=Duration::from_secs(69)).contains(&interval));
            assert_eq!(interval, second.jittered_duration(Duration::from_secs(60)));
        }
    }
}
