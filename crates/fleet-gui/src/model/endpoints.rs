//! What the endpoints section holds: the daemon's profiles, the last test of
//! each, which sessions use them and how their routes have fared, and the one
//! save or removal in flight. Pure Rust: no GPUI.
//!
//! The profiles are the daemon's (another client changes them without an
//! event), so the section lists them afresh whenever it opens and after every
//! change it makes itself. A test is one request per profile; its answer is
//! kept until the next test of that profile or until the app closes.

use std::collections::{HashMap, HashSet};

use compact_str::CompactString;
use fleet_core::{EndpointId, SessionId};
use fleet_protocol::{EndpointInfo, EndpointSource, EndpointTest, SessionRoute};

use super::account_proxy::AccountProxyModel;
use super::endpoint_form::EndpointForm;
use super::session::SessionRow;

/// Sessions of one profile whose routes are asked about at once.
pub const ROUTE_SAMPLE: usize = 24;
/// Accounts listed per profile.
const ACCOUNTS_LISTED: usize = 8;

/// Where one profile's test stands.
#[derive(Debug, Clone, PartialEq)]
pub enum TestState {
    /// The request is out.
    Running,
    /// The daemon answered.
    Done(Box<EndpointTest>),
    /// The request itself failed (not connected, an older daemon).
    Failed(String),
}

/// What a save or removal does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    /// Create or update; `then_test` tests the saved profile at once.
    Save {
        /// Test it when the save lands.
        then_test: bool,
    },
    /// Delete a stored profile.
    Remove,
}

/// A save or removal waiting for the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Op {
    /// The number the answer carries.
    pub id: u64,
    /// What it does.
    pub kind: OpKind,
    /// The profile's name, for the words around it.
    pub name: CompactString,
}

/// What the daemon did.
#[derive(Debug, Clone, PartialEq)]
pub enum Done {
    /// The profile as stored.
    Saved(Box<EndpointInfo>),
    /// The profile with this id is gone.
    Removed(EndpointId),
}

/// How an operation ended.
#[derive(Debug, Clone, PartialEq)]
pub struct Finished {
    /// The operation.
    pub op: Op,
    /// What happened: the daemon's work, or its reason.
    pub result: Result<Done, String>,
}

/// Sessions that were routed through one profile.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Usage {
    /// All sessions that recorded the profile.
    pub sessions: u32,
    /// Those holding a live harness (the ones that have a route).
    pub live: u32,
    /// The most recently active live ones, at most [`ROUTE_SAMPLE`].
    pub recent_live: Vec<SessionId>,
}

/// Counts the sessions of each profile.
#[must_use]
pub fn usage_of<'a>(
    sessions: impl IntoIterator<Item = &'a SessionRow>,
) -> HashMap<EndpointId, Usage> {
    let mut live_by: HashMap<EndpointId, Vec<(fleet_core::Timestamp, SessionId)>> = HashMap::new();
    let mut out: HashMap<EndpointId, Usage> = HashMap::new();
    for row in sessions {
        let Some(endpoint) = row.endpoint else {
            continue;
        };
        let usage = out.entry(endpoint).or_default();
        usage.sessions += 1;
        if row.state.is_live() {
            usage.live += 1;
            live_by
                .entry(endpoint)
                .or_default()
                .push((row.last_active_at, row.id));
        }
    }
    for (endpoint, mut live) in live_by {
        live.sort_by(|a, b| b.cmp(a));
        live.truncate(ROUTE_SAMPLE);
        if let Some(usage) = out.get_mut(&endpoint) {
            usage.recent_live = live.into_iter().map(|(_, id)| id).collect();
        }
    }
    out
}

/// One proxy account's share of a profile's recent responses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountShare {
    /// The proxy's index of the credential (opaque).
    pub index: String,
    /// Responses it served for the sampled sessions.
    pub responses: u64,
    /// It served the latest turn of at least one of them.
    pub current: bool,
}

/// What the sampled live sessions of one profile have sent through it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rollup {
    /// Sessions that had a route.
    pub routes: u32,
    /// Requests that reached the routes.
    pub requests: u64,
    /// 2xx answers.
    pub success: u64,
    /// 4xx answers.
    pub client_errors: u64,
    /// 5xx answers.
    pub server_errors: u64,
    /// Requests the upstream never answered.
    pub upstream_errors: u64,
    /// 401 and 403 answers (a rejected key).
    pub credential_rejections: u64,
    /// The accounts that served them, most responses first.
    pub accounts: Vec<AccountShare>,
    /// `X-CPA-VERSION`, once a proxy answered.
    pub proxy_version: Option<String>,
    /// The `[[account_proxy]]` connection serving the routes.
    pub connection: Option<CompactString>,
}

/// Adds up route statistics per profile.
#[must_use]
pub(super) fn rollup(routes: &[SessionRoute]) -> HashMap<EndpointId, Rollup> {
    let mut out: HashMap<EndpointId, Rollup> = HashMap::new();
    for route in routes {
        let r = out.entry(route.endpoint).or_default();
        r.routes += 1;
        r.requests += route.requests;
        r.success += route.success;
        r.client_errors += route.client_errors;
        r.server_errors += route.server_errors;
        r.upstream_errors += route.upstream_errors;
        r.credential_rejections += route.credential_rejections;
        if r.proxy_version.is_none() {
            r.proxy_version.clone_from(&route.cpa_version);
        }
        if r.connection.is_none() {
            r.connection.clone_from(&route.connection);
        }
        for account in &route.accounts {
            match r
                .accounts
                .iter_mut()
                .find(|a| a.index == account.auth_index)
            {
                Some(share) => {
                    share.responses += account.responses;
                    share.current |= account.current;
                }
                None => r.accounts.push(AccountShare {
                    index: account.auth_index.clone(),
                    responses: account.responses,
                    current: account.current,
                }),
            }
        }
    }
    for r in out.values_mut() {
        r.accounts.sort_by(|a, b| {
            b.responses
                .cmp(&a.responses)
                .then_with(|| a.index.cmp(&b.index))
        });
        r.accounts.truncate(ACCOUNTS_LISTED);
    }
    out
}

/// The route statistics being gathered or gathered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Routes {
    generation: u64,
    loading: bool,
    asked: u32,
    by_endpoint: HashMap<EndpointId, Rollup>,
}

impl Routes {
    /// Whether a request is out.
    #[must_use]
    pub const fn loading(&self) -> bool {
        self.loading
    }

    /// The rollup of `endpoint`, once asked and answered.
    #[must_use]
    pub fn of(&self, endpoint: EndpointId) -> Option<&Rollup> {
        self.by_endpoint.get(&endpoint)
    }

    /// Whether any question has been answered yet.
    #[must_use]
    pub const fn answered(&self) -> bool {
        self.generation > 0 && !self.loading
    }

    /// How many routes the last question asked about.
    #[must_use]
    pub const fn asked(&self) -> u32 {
        self.asked
    }
}

/// The endpoints section's data.
#[derive(Debug, Default)]
pub struct EndpointsModel {
    list: Option<Vec<EndpointInfo>>,
    list_error: Option<String>,
    details: bool,
    tests: HashMap<EndpointId, TestState>,
    open: HashSet<EndpointId>,
    op: Option<Op>,
    finished: Option<Finished>,
    next_op: u64,
    form: Option<EndpointForm>,
    removal: Option<EndpointId>,
    usage: HashMap<EndpointId, Usage>,
    routes: Routes,
    proxy: AccountProxyModel,
    advanced: Option<bool>,
}

impl EndpointsModel {
    /// The profiles, once the daemon has listed them.
    #[must_use]
    pub fn list(&self) -> Option<&[EndpointInfo]> {
        self.list.as_deref()
    }

    /// Why the last listing failed.
    #[must_use]
    pub fn list_error(&self) -> Option<&str> {
        self.list_error.as_deref()
    }

    /// Whether the daemon reports defaults, connections and test details
    /// (the `endpoint.details` feature).
    #[must_use]
    pub const fn details_supported(&self) -> bool {
        self.details
    }

    /// Takes a listing.
    pub fn set_list(&mut self, result: Result<(Vec<EndpointInfo>, bool), String>) {
        match result {
            Ok((list, details)) => {
                // A profile that is gone has no test or open details left.
                self.tests
                    .retain(|id, _| list.iter().any(|e| e.profile.id == *id));
                self.open
                    .retain(|id| list.iter().any(|e| e.profile.id == *id));
                self.list = Some(list);
                self.list_error = None;
                self.details = details;
            }
            Err(message) => self.list_error = Some(message),
        }
    }

    /// Takes a profile the daemon just stored (the answer to a save made
    /// here): replaces the one with its id, or is added after the rest.
    /// Nothing happens before the profiles were first listed.
    pub fn upsert(&mut self, info: EndpointInfo) {
        let Some(list) = &mut self.list else {
            return;
        };
        match list.iter_mut().find(|e| e.profile.id == info.profile.id) {
            Some(slot) => *slot = info,
            None => list.push(info),
        }
    }

    /// Drops the profile `id` (the daemon just removed it here), with its
    /// test and open details.
    pub fn remove(&mut self, id: EndpointId) {
        if let Some(list) = &mut self.list {
            list.retain(|e| e.profile.id != id);
        }
        self.tests.remove(&id);
        self.open.remove(&id);
    }

    /// The profile `id`.
    #[must_use]
    pub fn get(&self, id: EndpointId) -> Option<&EndpointInfo> {
        self.list()?.iter().find(|e| e.profile.id == id)
    }

    /// Names of every profile but `except`: what a form's name must differ
    /// from.
    #[must_use]
    pub fn names_except(&self, except: Option<EndpointId>) -> Vec<CompactString> {
        self.list()
            .into_iter()
            .flatten()
            .filter(|e| Some(e.profile.id) != except)
            .map(|e| e.profile.name.clone())
            .collect()
    }

    // -- the account proxy card --

    /// The account proxy card's data.
    #[must_use]
    pub const fn proxy(&self) -> &AccountProxyModel {
        &self.proxy
    }

    /// The account proxy card's data, for a change.
    pub const fn proxy_mut(&mut self) -> &mut AccountProxyModel {
        &mut self.proxy
    }

    /// Whether the advanced profile list is open: what the user chose, else
    /// open exactly when some profile is not derived from the account proxy.
    #[must_use]
    pub fn advanced_open(&self) -> bool {
        self.advanced.unwrap_or_else(|| {
            self.list()
                .is_some_and(|list| list.iter().any(|e| e.connection.is_none()))
        })
    }

    /// Opens or closes the advanced profile list.
    pub fn toggle_advanced(&mut self) {
        self.advanced = Some(!self.advanced_open());
    }

    // -- tests --

    /// The last test of `id`.
    #[must_use]
    pub fn test(&self, id: EndpointId) -> Option<&TestState> {
        self.tests.get(&id)
    }

    /// Marks `id` as being tested; `false` when it already is.
    pub fn begin_test(&mut self, id: EndpointId) -> bool {
        if matches!(self.tests.get(&id), Some(TestState::Running)) {
            return false;
        }
        self.tests.insert(id, TestState::Running);
        self.open.insert(id);
        true
    }

    /// Takes the answer of a test.
    pub fn finish_test(&mut self, id: EndpointId, result: Result<(EndpointTest, bool), String>) {
        let state = match result {
            Ok((test, details)) => {
                self.details = details;
                TestState::Done(Box::new(test))
            }
            Err(message) => TestState::Failed(message),
        };
        self.tests.insert(id, state);
        self.open.insert(id);
    }

    // -- the open entries --

    /// Whether `id`'s details are open.
    #[must_use]
    pub fn is_open(&self, id: EndpointId) -> bool {
        self.open.contains(&id)
    }

    /// Opens or closes `id`'s details.
    pub fn toggle_open(&mut self, id: EndpointId) {
        if !self.open.remove(&id) {
            self.open.insert(id);
        }
    }

    // -- save and removal --

    /// Starts a save or removal; `None` while another is in flight.
    pub fn begin_op(&mut self, kind: OpKind, name: CompactString) -> Option<u64> {
        if self.op.is_some() {
            return None;
        }
        self.next_op += 1;
        self.finished = None;
        self.op = Some(Op {
            id: self.next_op,
            kind,
            name,
        });
        Some(self.next_op)
    }

    /// The operation in flight.
    #[must_use]
    pub const fn op(&self) -> Option<&Op> {
        self.op.as_ref()
    }

    /// Whether a save or removal is in flight.
    #[must_use]
    pub const fn is_busy(&self) -> bool {
        self.op.is_some()
    }

    /// Takes the answer of operation `id`. Returns the profile to test next,
    /// when the operation asked for it and succeeded. An answer to an
    /// operation that is not the one in flight is stale and ignored.
    pub fn finish_op(&mut self, id: u64, result: Result<Done, String>) -> Option<EndpointId> {
        let op = self.op.take_if(|op| op.id == id)?;
        let test_next = match (&op.kind, &result) {
            (OpKind::Save { then_test: true }, Ok(Done::Saved(info))) => Some(info.profile.id),
            _ => None,
        };
        if let Ok(Done::Removed(id)) = &result {
            self.tests.remove(id);
            self.open.remove(id);
        }
        self.finished = Some(Finished { op, result });
        test_next
    }

    /// How the last operation ended, until it is dismissed.
    #[must_use]
    pub const fn finished(&self) -> Option<&Finished> {
        self.finished.as_ref()
    }

    /// The outcome of operation `id`, if it has ended.
    #[must_use]
    pub fn outcome_of(&self, id: u64) -> Option<&Finished> {
        self.finished.as_ref().filter(|f| f.op.id == id)
    }

    /// Forgets how the last operation ended.
    pub fn dismiss(&mut self) {
        self.finished = None;
    }

    // -- staged requests (an overlay request is `Copy`, so what it needs
    //    waits here) --

    /// Stages a form for the dialog about to open.
    pub fn stage_form(&mut self, form: EndpointForm) {
        self.form = Some(form);
    }

    /// The dialog takes its form.
    pub const fn take_form(&mut self) -> Option<EndpointForm> {
        self.form.take()
    }

    /// Stages the profile a removal confirmation is about.
    pub const fn stage_removal(&mut self, id: EndpointId) {
        self.removal = Some(id);
    }

    /// Forgets the staged profile removal (a disconnect confirmation is
    /// about to take the dialog).
    pub const fn unstage_removal(&mut self) {
        self.removal = None;
    }

    /// The profile the open confirmation is about.
    #[must_use]
    pub const fn removal(&self) -> Option<EndpointId> {
        self.removal
    }

    // -- sessions and routes --

    /// Replaces the per-profile session counts.
    pub fn set_usage(&mut self, usage: HashMap<EndpointId, Usage>) {
        self.usage = usage;
    }

    /// The sessions of `id`.
    #[must_use]
    pub fn usage(&self, id: EndpointId) -> Option<&Usage> {
        self.usage.get(&id)
    }

    /// The sessions whose routes to ask about: the most recent live ones of
    /// every profile.
    #[must_use]
    pub fn route_sample(&self) -> Vec<SessionId> {
        self.usage
            .values()
            .flat_map(|u| u.recent_live.iter().copied())
            .collect()
    }

    /// Starts gathering route statistics; the number names the question.
    pub fn begin_routes(&mut self, asked: u32) -> u64 {
        self.routes.generation += 1;
        self.routes.loading = true;
        self.routes.asked = asked;
        self.routes.generation
    }

    /// Takes the routes of question `generation`; an older question's answer
    /// is stale.
    pub fn finish_routes(&mut self, generation: u64, routes: &[SessionRoute]) {
        if generation != self.routes.generation {
            return;
        }
        self.routes.loading = false;
        self.routes.by_endpoint = rollup(routes);
    }

    /// The route statistics.
    #[must_use]
    pub const fn routes(&self) -> &Routes {
        &self.routes
    }

    /// Whether the profile is declared in `config.toml` (read-only).
    #[must_use]
    pub fn is_config(&self, id: EndpointId) -> bool {
        self.get(id)
            .is_some_and(|e| e.source == EndpointSource::Config)
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::endpoint::{EndpointApi, EndpointAuth, EndpointCompat, EndpointVia};
    use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, SessionState};
    use fleet_core::{Timestamp, TurnId};
    use fleet_protocol::RouteAccount;

    use super::*;

    fn info(name: &str, source: EndpointSource) -> EndpointInfo {
        EndpointInfo {
            profile: fleet_core::EndpointProfile {
                id: EndpointId::new(),
                name: name.into(),
                api: EndpointApi::Anthropic,
                base_url: "http://127.0.0.1:8317".into(),
                auth: EndpointAuth::None,
                headers: std::collections::BTreeMap::new(),
                model_map: std::collections::BTreeMap::new(),
                compat: EndpointCompat::default(),
                via: EndpointVia::Gateway,
            },
            source,
            shadowed: false,
            default_for: Vec::new(),
            default_for_agents: Vec::new(),
            connection: None,
        }
    }

    fn row(endpoint: Option<EndpointId>, state: SessionState, active: i64) -> SessionRow {
        SessionRow {
            id: SessionId::new(),
            parent: None,
            root: SessionId::new(),
            depth: 0,
            project: None,
            worktree: None,
            cwd: "/".into(),
            harness: HarnessRef::new(HarnessKind::Claude),
            model: None,
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint,
            native_sign_in: false,
            title: "t".into(),
            state,
            created_at: Timestamp(0),
            last_active_at: Timestamp(active),
            tab_order: 0,
            hidden: false,
            pinned: false,
            focus: false,
            background: Vec::new(),
            handoff: None,
            has_native: true,
            native_key: 0,
            has_history: true,
            awaits_plan: false,
            unanswered_plan: None,
            last_turn_failed: false,
            last_turn_sign_in: None,
            silent: false,
            interrupted: None,
        }
    }

    fn route(endpoint: EndpointId, requests: u64, accounts: &[(&str, u64, bool)]) -> SessionRoute {
        SessionRoute {
            session: SessionId::new(),
            endpoint,
            name: "cpa-claude".into(),
            requests,
            in_flight: 0,
            success: requests.saturating_sub(1),
            client_errors: 1,
            server_errors: 0,
            upstream_errors: 0,
            credential_rejections: 0,
            observation_drops: 0,
            bytes_in: 0,
            bytes_out: 0,
            attribution: Vec::new(),
            connection: Some("cpa".into()),
            cpa_version: Some("8.0.27".into()),
            accounts: accounts
                .iter()
                .map(|(i, n, c)| RouteAccount {
                    auth_index: (*i).to_owned(),
                    responses: *n,
                    current: *c,
                })
                .collect(),
        }
    }

    #[test]
    fn sessions_are_counted_per_profile_and_the_live_sample_is_the_most_recent() {
        let (a, b) = (EndpointId::new(), EndpointId::new());
        let mut rows = vec![
            row(None, SessionState::Idle, 1),
            row(Some(b), SessionState::Stopped, 1),
        ];
        let live: Vec<SessionRow> = (0..30)
            .map(|i| row(Some(a), SessionState::Idle, i))
            .collect();
        let newest = live[29].id;
        rows.extend(live);
        rows.push(row(
            Some(a),
            SessionState::Running {
                turn: TurnId::new(),
            },
            100,
        ));
        let usage = usage_of(&rows);
        assert_eq!(usage[&a].sessions, 31);
        assert_eq!(usage[&a].live, 31);
        assert_eq!(usage[&a].recent_live.len(), ROUTE_SAMPLE);
        assert_eq!(
            usage[&a].recent_live[0],
            rows[rows.len() - 1].id,
            "newest first"
        );
        assert!(usage[&a].recent_live.contains(&newest));
        assert_eq!((usage[&b].sessions, usage[&b].live), (1, 0));
        assert!(
            usage[&b].recent_live.is_empty(),
            "a stopped session has no route"
        );
        assert!(!usage.contains_key(&EndpointId::new()));
    }

    #[test]
    fn routes_add_up_per_profile_with_accounts_merged_and_ranked() {
        let a = EndpointId::new();
        let rolled = rollup(&[
            route(a, 10, &[("a1", 6, true), ("b2", 3, false)]),
            route(a, 5, &[("b2", 4, true), ("c3", 1, false)]),
        ]);
        let r = &rolled[&a];
        assert_eq!(
            (r.routes, r.requests, r.success, r.client_errors),
            (2, 15, 13, 2)
        );
        assert_eq!(r.proxy_version.as_deref(), Some("8.0.27"));
        assert_eq!(r.connection.as_deref(), Some("cpa"));
        let ranked: Vec<(&str, u64, bool)> = r
            .accounts
            .iter()
            .map(|s| (s.index.as_str(), s.responses, s.current))
            .collect();
        assert_eq!(
            ranked,
            vec![("b2", 7, true), ("a1", 6, true), ("c3", 1, false)]
        );
        assert!(rollup(&[]).is_empty());
    }

    #[test]
    fn a_stale_route_answer_is_ignored() {
        let a = EndpointId::new();
        let mut m = EndpointsModel::default();
        let first = m.begin_routes(3);
        let second = m.begin_routes(5);
        assert!(m.routes().loading());
        m.finish_routes(first, &[route(a, 1, &[])]);
        assert!(m.routes().loading() && m.routes().of(a).is_none());
        m.finish_routes(second, &[route(a, 9, &[])]);
        assert!(!m.routes().loading() && m.routes().answered());
        assert_eq!(m.routes().of(a).map(|r| r.requests), Some(9));
        assert_eq!(m.routes().asked(), 5);
    }

    #[test]
    fn a_listing_forgets_what_it_no_longer_lists_and_keeps_the_rest() {
        let (keep, gone) = (
            info("keep", EndpointSource::Store),
            info("gone", EndpointSource::Store),
        );
        let mut m = EndpointsModel::default();
        m.set_list(Ok((vec![keep.clone(), gone.clone()], true)));
        assert!(m.details_supported());
        for e in [&keep, &gone] {
            assert!(m.begin_test(e.profile.id));
        }
        m.set_list(Ok((vec![keep.clone()], false)));
        assert!(m.test(keep.profile.id).is_some() && m.test(gone.profile.id).is_none());
        assert!(!m.is_open(gone.profile.id) && m.is_open(keep.profile.id));
        assert!(!m.details_supported());
        // A failed listing leaves the last good one on screen with the reason.
        m.set_list(Err("not connected".into()));
        assert_eq!(m.list().map(<[_]>::len), Some(1));
        assert_eq!(m.list_error(), Some("not connected"));
        m.set_list(Ok((vec![keep], true)));
        assert_eq!(m.list_error(), None);
    }

    #[test]
    fn one_save_or_removal_runs_at_a_time_and_a_stale_answer_is_ignored() {
        let saved = info("cpa", EndpointSource::Store);
        let mut m = EndpointsModel::default();
        let id = m
            .begin_op(OpKind::Save { then_test: true }, "cpa".into())
            .expect("idle");
        assert!(m.is_busy());
        assert_eq!(m.begin_op(OpKind::Remove, "x".into()), None);
        assert_eq!(m.finish_op(id + 1, Err("stale".into())), None);
        assert!(m.is_busy(), "a stale answer changes nothing");
        let next = m.finish_op(id, Ok(Done::Saved(Box::new(saved.clone()))));
        assert_eq!(
            next,
            Some(saved.profile.id),
            "save and test goes on to test"
        );
        assert!(!m.is_busy());
        assert!(m.outcome_of(id).is_some_and(|f| f.result.is_ok()));
        assert!(m.outcome_of(id + 1).is_none());
        m.dismiss();
        assert!(m.finished().is_none());
    }

    #[test]
    fn a_failed_or_plain_save_tests_nothing_and_a_removal_forgets_the_test() {
        let p = info("cpa", EndpointSource::Store);
        let mut m = EndpointsModel::default();
        m.set_list(Ok((vec![p.clone()], true)));
        let id = m
            .begin_op(OpKind::Save { then_test: true }, "cpa".into())
            .expect("idle");
        assert_eq!(m.finish_op(id, Err("refused".into())), None);
        assert!(matches!(m.finished(), Some(f) if f.result.is_err()));
        let id = m
            .begin_op(OpKind::Save { then_test: false }, "cpa".into())
            .expect("idle");
        assert_eq!(m.finish_op(id, Ok(Done::Saved(Box::new(p.clone())))), None);
        m.begin_test(p.profile.id);
        let id = m.begin_op(OpKind::Remove, "cpa".into()).expect("idle");
        m.finish_op(id, Ok(Done::Removed(p.profile.id)));
        assert!(m.test(p.profile.id).is_none() && !m.is_open(p.profile.id));
    }

    #[test]
    fn a_test_runs_once_at_a_time_per_profile_and_opens_its_entry() {
        let p = info("cpa", EndpointSource::Store);
        let mut m = EndpointsModel::default();
        assert!(m.begin_test(p.profile.id));
        assert!(!m.begin_test(p.profile.id), "already running");
        assert!(m.is_open(p.profile.id), "the answer will show");
        m.finish_test(p.profile.id, Err("older fleetd".into()));
        assert!(matches!(m.test(p.profile.id), Some(TestState::Failed(_))));
        assert!(m.begin_test(p.profile.id), "again after an answer");
        m.toggle_open(p.profile.id);
        assert!(!m.is_open(p.profile.id));
    }

    #[test]
    fn the_names_a_form_must_avoid_leave_out_the_profile_being_edited() {
        let (a, b) = (
            info("a", EndpointSource::Store),
            info("b", EndpointSource::Config),
        );
        let mut m = EndpointsModel::default();
        m.set_list(Ok((vec![a.clone(), b.clone()], true)));
        assert_eq!(m.names_except(None), vec!["a", "b"]);
        assert_eq!(m.names_except(Some(a.profile.id)), vec!["b"]);
        assert!(m.is_config(b.profile.id) && !m.is_config(a.profile.id));
    }

    #[test]
    fn the_advanced_list_opens_for_a_profile_the_proxy_did_not_make_until_chosen() {
        let mut derived = info("cpa-claude", EndpointSource::Config);
        derived.connection = Some("cpa".into());
        let mut m = EndpointsModel::default();
        assert!(!m.advanced_open(), "nothing listed yet");
        m.set_list(Ok((vec![derived.clone()], true)));
        assert!(!m.advanced_open(), "only derived profiles");
        m.set_list(Ok((
            vec![derived, info("corp", EndpointSource::Store)],
            true,
        )));
        assert!(m.advanced_open(), "a generic profile is there");
        m.toggle_advanced();
        assert!(!m.advanced_open(), "the choice wins over the list");
        m.set_list(Ok((Vec::new(), true)));
        assert!(!m.advanced_open());
        m.toggle_advanced();
        assert!(m.advanced_open());
    }
}
