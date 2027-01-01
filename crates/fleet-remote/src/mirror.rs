//! One row-only daemon connection, shared by every eligible controller.
//!
//! A reload keeps the last ready view in service until the new one is ready.
//! Invalidations only mark the view dirty: one reload runs at a time, and a
//! reload starts at most once per [`RELOAD_GAP`].
//!
//! Chat summaries come from the session rows and the detail reader
//! ([`crate::reader`]); this module runs the reader's actions.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered};

use fleet_client::{Client, Connector, Subscription, SubscriptionItem};
use fleet_core::{
    ProjectId, SessionId, Timestamp, WorktreeId,
    model::{Project, Session},
};
use fleet_protocol::{
    EventBody, PageRequest, SessionFilter, SubscriptionFilter, Topics, WorktreeEntry,
    handshake::feature,
};
use fleet_relay::{
    codec::Value,
    rpc::{RemoteError, SendError},
};
use tokio::{
    sync::{OnceCell, mpsc, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use crate::{
    HostEnv,
    channels::{Filter, Scope, Transcript},
    outbound::Prepared,
    projection::{self, Activity, Chat},
    reader::{self, Action, Found, SessionDetailState},
};

const TRANSCRIPT_BATCH: u32 = 8;
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const LOADING_EVENTS: usize = 1024;
/// The least time between the starts of two reloads.
const RELOAD_GAP: Duration = Duration::from_secs(1);
/// Parameter sets cached per view. Controllers choose the ids, so the cache
/// is bounded; other sets are built for each request.
const CACHED_SCOPES: usize = 32;
// Bytes of scoped answers the cache keeps. Each scope's answer can copy every
// workspace row, so the scope count alone does not bound the memory.
const CACHED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Mirror {
    state: Arc<Mutex<Served>>,
    changed: watch::Sender<u64>,
    refresh: watch::Sender<u64>,
    demand: watch::Sender<usize>,
}

/// The served view, and the one detail reader of the mirror: it outlives
/// views, subscriptions and connections.
#[derive(Default)]
struct Served {
    view: Option<View>,
    generation: u64,
    reader: SessionDetailState,
}

impl Served {
    fn install(&mut self, view: View) {
        self.generation = self.generation.wrapping_add(1);
        self.view = Some(view);
    }
}

pub(crate) struct StaleView {
    state: Arc<Mutex<Served>>,
    generation: u64,
}

impl StaleView {
    pub(crate) fn send_if_current(
        &self,
        send: impl FnOnce() -> Result<bool, SendError>,
    ) -> Result<bool, SendError> {
        let served = lock(&self.state);
        if served.view.is_some() && served.generation == self.generation {
            send()
        } else {
            Ok(false)
        }
    }
}

/// Where a connection's reader task takes its reads, timers and epoch end.
type Asks = mpsc::UnboundedSender<Action>;

/// Steps the reader under the mirror's lock and runs the actions: a push
/// clears the cached answers (the caller signals it once the lock is
/// released); the others go to the connection's reader task. Returns
/// whether to push.
fn read_step(served: &mut Served, event: reader::Event, asks: &Asks) -> bool {
    let mut push = false;
    for action in reader::step(&mut served.reader, event, Instant::now()) {
        if action == Action::Push {
            if let Some(view) = served.view.as_mut() {
                view.clear_answers();
            }
            push = true;
        } else {
            // The receiver lives as long as the connection; a closed one
            // drops the action with it.
            let _ = asks.send(action);
        }
    }
    push
}

pub(crate) struct MirrorTask {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl MirrorTask {
    pub(crate) async fn stop(self) {
        self.stop.send_replace(true);
        let _ = self.task.await;
    }
}

impl Mirror {
    pub(crate) fn start<E: HostEnv>(env: Arc<E>) -> (Self, MirrorTask) {
        let mirror = Self {
            state: Arc::new(Mutex::new(Served::default())),
            changed: watch::channel(0).0,
            refresh: watch::channel(0).0,
            demand: watch::channel(0).0,
        };
        let (stop, mut stopped) = watch::channel(false);
        let worker = mirror.clone();
        let task = tokio::spawn(async move {
            let mut demand = worker.demand.subscribe();
            loop {
                while *demand.borrow_and_update() == 0 {
                    tokio::select! {
                        _ = stopped.changed() => return,
                        changed = demand.changed() => if changed.is_err() { return; },
                    }
                }
                tokio::select! {
                    _ = stopped.changed() => break,
                    () = async {
                        loop {
                            if demand.changed().await.is_err() || *demand.borrow_and_update() == 0 { break; }
                        }
                    } => {},
                    () = worker.run(env.as_ref()) => {},
                }
                // No change signal: a stale push goes out only when a new
                // view holds the change; a waiting read waits for that view.
                lock(&worker.state).view = None;
                if *stopped.borrow() {
                    break;
                }
            }
        });
        (mirror, MirrorTask { stop, task })
    }

    pub(crate) fn eligible(&self, add: bool) {
        self.demand.send_modify(|count| {
            if add {
                *count += 1;
            } else {
                *count = count.saturating_sub(1);
            }
        });
    }

    pub(crate) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Queues a session's stale push for the current view. Returns true if
    /// the queue accepts the push or the mirror has no view.
    pub(crate) fn push_stale(
        &self,
        eligible: bool,
        queue: impl FnOnce(StaleView) -> Result<(), SendError>,
    ) -> bool {
        let served = lock(&self.state);
        served.view.is_none()
            || (eligible
                && queue(StaleView {
                    state: Arc::clone(&self.state),
                    generation: served.generation,
                })
                .is_ok())
    }

    pub(crate) fn invalidate(&self) {
        self.refresh
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    fn signal(&self) {
        self.changed
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    async fn ready<T>(&self, read: impl Fn(&mut View) -> T) -> Result<T, RemoteError> {
        let mut changed = self.changes();
        let wait = async {
            loop {
                if let Some(view) = lock(&self.state).view.as_mut() {
                    return Ok(read(view));
                }
                if changed.changed().await.is_err() {
                    return Err(unavailable());
                }
            }
        };
        tokio::time::timeout(READ_TIMEOUT, wait)
            .await
            .unwrap_or_else(|_| Err(unavailable()))
    }

    pub(crate) async fn transcript(
        &self,
        request: Transcript,
    ) -> Result<Arc<Prepared>, RemoteError> {
        let deadline = Instant::now() + READ_TIMEOUT;
        let empty = || Arc::new(Prepared::new(projection::page(Vec::new(), None)));
        let Some(id) = request.chat else {
            return Ok(empty());
        };
        let visible = |view: &View| {
            view.chats
                .get(&id)
                .and_then(|chat| view.chat_project(&request.scope, chat))
                .is_some()
        };
        let Some(client) = self
            .ready(|view| view.client.clone().filter(|_| visible(view)))
            .await?
        else {
            return Ok(empty());
        };
        #[expect(clippy::match_bool, reason = "Both scope outcomes are explicit.")]
        let fail = || match lock(&self.state).view.as_ref().is_some_and(visible) {
            true => Err(unavailable()),
            false => Ok(empty()),
        };
        let session = async |until| {
            let row = match timeout_at(until, client.get_session(id)).await {
                Ok(Ok(row)) => row,
                Ok(Err(error)) if error.is_not_found() => return Ok(None),
                _ => return Err(()),
            };
            Ok(row.worktree_id.filter(|tree| {
                row.id == id
                    && !row.hidden
                    && row.parent.is_none()
                    && row
                        .project_id
                        .is_some_and(|project| request.scope.workspace.admits(&project))
                    && request.scope.worktree.admits(tree)
            }))
        };
        let mut anchor = request.before;
        let mut before = anchor.map(|order| fleet_protocol::transcript_before(order + 1));
        let mut limit = TRANSCRIPT_BATCH;
        let answer = loop {
            match session(deadline).await {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(empty()),
                Err(()) => return fail(),
            }
            let count = limit + u32::from(anchor.is_some());
            let read = client.transcript_before(id, before.clone(), count);
            let Ok(result) = timeout_at(deadline, read).await else {
                break None;
            };
            match result {
                Ok(mut page) => {
                    if let Some(order) = anchor {
                        if page.items.pop().and_then(|item| item.order) != Some(order) {
                            return Ok(empty());
                        }
                        // The cursor item filled the page: ask once more, without it.
                        if page.items.is_empty() && page.next.is_some() {
                            (anchor, before) = (None, page.next);
                            continue;
                        }
                    }
                    break tokio::task::spawn_blocking(move || projection::transcript(page))
                        .await
                        .ok()
                        .flatten();
                }
                Err(err) if err.is_not_found() => return Ok(empty()),
                Err(fleet_client::ClientError::Daemon(error))
                    if limit > 1
                        && error.code == fleet_protocol::ErrorCode::Internal
                        && error.message == "response could not be encoded (too large)" =>
                {
                    limit /= 2;
                }
                Err(_) => break None,
            }
        };
        let check = || deadline.max(Instant::now() + Duration::from_secs(1));
        let tree = match session(check()).await {
            Ok(Some(tree)) => tree,
            Ok(None) => return Ok(empty()),
            Err(()) => return fail(),
        };
        let base = client.get_worktree_base(tree);
        match timeout_at(check(), base).await {
            Ok(Ok(base)) if base.worktree == tree => {}
            Ok(Err(error)) if error.is_not_found() => return Ok(empty()),
            _ => return fail(),
        }
        if !lock(&self.state).view.as_ref().is_some_and(visible) {
            return Ok(empty());
        }
        answer.map(Arc::new).ok_or_else(unavailable)
    }

    /// Returns the shared answer for this scope from the ready view. Only the
    /// first request per view and scope builds and prices it.
    pub(crate) async fn snapshot(&self, scope: &Scope) -> Result<Arc<Prepared>, RemoteError> {
        let cell = self.ready(|view| view.cell(scope)).await?;
        cell.get_or_try_init(|| async {
            let value = {
                let served = lock(&self.state);
                served
                    .view
                    .as_ref()
                    .map(|view| view.shell(scope, &served.reader))
                    .ok_or_else(unavailable)?
            };
            // Encoding a large shell is CPU work; keep it off the async workers.
            let prepared = tokio::task::spawn_blocking(move || Arc::new(Prepared::new(value)))
                .await
                .map_err(|_| unavailable())?;
            if let Some(view) = lock(&self.state).view.as_mut() {
                view.keep(scope, &cell, prepared.retained());
            }
            Ok(prepared)
        })
        .await
        .cloned()
    }

    async fn run<E: HostEnv>(&self, env: &E) {
        // Preserve the remote proof and caller identity supplied by fleetd.
        let supplied = env.daemon();
        let options = supplied.options().clone().features(vec![
            feature::APPROVAL_QUESTIONS.into(),
            // A plan then stays a plan: never read as a question.
            feature::APPROVAL_PLAN.into(),
            feature::TURN_OUTCOMES.into(),
            feature::WORKTREE_PULL_REQUEST.into(),
            feature::ITEM_FOCUSED_RESPONSE.into(),
        ]);
        let connector = Connector::new(supplied.paths().clone(), options);
        let mut backoff = Duration::from_millis(100);
        loop {
            if let Ok(client) = connector.connect().await {
                let connection = Connection(client);
                let filter = SubscriptionFilter {
                    topics: Topics {
                        projects: true,
                        worktrees: true,
                        session_rows: true,
                        sessions: false,
                    },
                    ..SubscriptionFilter::default()
                };
                let (asks, asked) = mpsc::unbounded_channel();
                read_step(&mut lock(&self.state), reader::Event::NewEpoch, &asks);
                let following = async {
                    while connection.0.is_connected() {
                        let Ok(mut events) = connection.0.subscribe(filter.clone(), None).await
                        else {
                            break;
                        };
                        backoff = Duration::from_millis(100);
                        self.follow(&connection.0, &mut events, &asks).await;
                        drop(events);
                        // The view stops following the daemon here: stop serving it.
                        self.clear();
                        // A live socket can refuse reads too. Do not spin through
                        // subscribe/list failures when the daemon is unhealthy.
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                };
                // The reads live with the connection, across subscriptions;
                // the watchdog ends both.
                tokio::select! {
                    () = following => {},
                    () = self.read_details(&connection.0, asked, &asks) => {},
                }
            }
            self.clear();
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }

    /// Stops serving the view. No change signal: a stale push goes out only
    /// when a new view holds the change.
    fn clear(&self) {
        lock(&self.state).view = None;
    }

    /// Runs one connection's detail reads and the reader's timers, in every
    /// mode (following, reloading, between subscriptions). Returns when the
    /// watchdog ends the connection epoch.
    async fn read_details(
        &self,
        client: &Client,
        mut asked: mpsc::UnboundedReceiver<Action>,
        asks: &Asks,
    ) {
        let mut reads = FuturesUnordered::new();
        loop {
            let due = lock(&self.state).reader.next_timer();
            let event = tokio::select! {
                Some(action) = asked.recv() => match action {
                    Action::Read(id, read) => {
                        reads.push(async move { (id, read, client.get_session_detail(id).await) });
                        continue;
                    }
                    Action::EndEpoch => return,
                    Action::Timer | Action::Push => continue,
                },
                Some((id, read, result)) = reads.next() => {
                    reader::Event::Done(id, read, result.ok().as_ref().map(Found::of))
                },
                () = async {
                    match due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => reader::Event::Tick,
            };
            if read_step(&mut lock(&self.state), event, asks) {
                self.signal();
            }
        }
    }

    async fn follow(&self, client: &Client, events: &mut Subscription, asks: &Asks) {
        let mut refresh = self.refresh.subscribe();
        let mut started: Option<Instant> = None;
        'reload: loop {
            // The served view stays as it is until the new one is ready. The
            // reload reads the current rows, so events before it are moot.
            if let Some(started) = started {
                let due = started + RELOAD_GAP;
                loop {
                    tokio::select! {
                        () = tokio::time::sleep_until(due) => break,
                        item = events.next() => if item.is_none() { return; },
                    }
                }
            }
            started = Some(Instant::now());
            refresh.borrow_and_update();
            {
                let mut served = lock(&self.state);
                read_step(&mut served, reader::Event::ReloadStart, asks);
                if let Some(view) = served.view.as_mut() {
                    view.clear_answers();
                }
            }
            let loading = load(client);
            tokio::pin!(loading);
            let mut buffered = Vec::new();
            // An invalidation during the load waits for it, then reloads once.
            let mut view = loop {
                tokio::select! {
                    result = &mut loading => match result { Ok(view) => break view, Err(_) => return },
                    item = events.next() => match item {
                        Some(SubscriptionItem::Event(event)) => {
                            if buffered.len() == LOADING_EVENTS { return; }
                            if matches!(event.body, EventBody::SnapshotRequired {..}) { continue 'reload; }
                            buffered.push(event.body);
                        },
                        Some(SubscriptionItem::SnapshotRequired(_)) => continue 'reload,
                        Some(_) => {},
                        None => return,
                    },
                }
            };
            // The subscription's bounded lane retains events while pages load.
            // Apply its ready tail too, before making the generation visible.
            loop {
                match events.next().now_or_never() {
                    Some(Some(SubscriptionItem::Event(event))) => {
                        if buffered.len() == LOADING_EVENTS {
                            return;
                        }
                        if matches!(event.body, EventBody::SnapshotRequired { .. }) {
                            continue 'reload;
                        }
                        buffered.push(event.body);
                    }
                    Some(Some(SubscriptionItem::SnapshotRequired(_))) => continue 'reload,
                    Some(Some(_)) => {}
                    Some(None) => return,
                    None => break,
                }
            }
            let mut found = Vec::new();
            for event in buffered {
                view.apply(event, &mut found);
            }
            let rows = view.rows();
            {
                let mut served = lock(&self.state);
                served.install(view);
                for event in found {
                    read_step(&mut served, event, asks);
                }
                // The new view always signals: a read waiting for a view
                // takes it. A row whose detail needs a read pushes again
                // when its read ends.
                read_step(&mut served, reader::Event::Install(rows), asks);
            }
            self.signal();
            loop {
                tokio::select! {
                    _ = refresh.changed() => continue 'reload,
                    item = events.next() => match item {
                        Some(SubscriptionItem::Event(event)) => {
                            if matches!(event.body, EventBody::SnapshotRequired {..}) { continue 'reload; }
                            // A session row's push is the reader's to send:
                            // now, or when its read ends.
                            let session = matches!(event.body, EventBody::SessionUpserted(_));
                            let mut found = Vec::new();
                            let mut served = lock(&self.state);
                            let changed = served.view.as_mut().is_some_and(|view| view.apply(event.body, &mut found));
                            let mut push = changed && !session;
                            for event in found { push |= read_step(&mut served, event, asks); }
                            drop(served);
                            if push { self.signal(); }
                        },
                        Some(SubscriptionItem::SnapshotRequired(_)) => continue 'reload,
                        Some(_) => {},
                        None => return,
                    },
                }
            }
        }
    }
}

// Dropping a cancelled load or the last eligible session closes the socket,
// rather than leaving fleet-client's connection tasks alive until lease expiry.
struct Connection(Client);
impl Drop for Connection {
    fn drop(&mut self) {
        self.0.close();
    }
}

async fn load(client: &Client) -> fleet_client::Result<View> {
    let mut view = View {
        client: Some(client.clone()),
        ..View::default()
    };
    let mut page = PageRequest::first(500);
    loop {
        let result = client.list_projects(page).await?;
        for project in result.items {
            view.project(project);
        }
        let Some(after) = result.next else {
            break;
        };
        page = PageRequest {
            limit: 500,
            after: Some(after),
        };
    }
    page = PageRequest::first(500);
    loop {
        let result = client.list_worktrees(None, page).await?;
        for entry in result.items {
            view.worktree(entry);
        }
        let Some(after) = result.next else {
            break;
        };
        page = PageRequest {
            limit: 500,
            after: Some(after),
        };
    }
    page = PageRequest::first(500);
    loop {
        let result = client
            .list_sessions(
                SessionFilter {
                    top_level: true,
                    ..SessionFilter::default()
                },
                page,
            )
            .await?;
        for session in result.items {
            view.session(&session);
        }
        let Some(after) = result.next else {
            break;
        };
        page = PageRequest {
            limit: 500,
            after: Some(after),
        };
    }
    Ok(view)
}

type Shared = Arc<OnceCell<Arc<Prepared>>>;

#[derive(Default)]
struct View {
    client: Option<Client>,
    projects: BTreeMap<ProjectId, (Project, Value)>,
    children: BTreeMap<ProjectId, BTreeSet<WorktreeId>>,
    worktrees: BTreeMap<WorktreeId, Tree>,
    /// Visible top-level sessions. A session whose worktree row is not here
    /// is kept for its worktree's activity and starts no work.
    chats: BTreeMap<SessionId, Chat>,
    activity: BTreeMap<WorktreeId, Activity>,
    /// Shared answers by (workspace, worktree) scope. A change clears them,
    /// and an answer is built from the rows current when it is first read.
    answers: HashMap<Scope, Shared>,
    /// The priced bytes of the scoped answers in `answers`.
    cached_bytes: usize,
}

struct Tree {
    entry: WorktreeEntry,
    row: Option<Value>,
    checked_at: String,
}

impl View {
    fn cell(&mut self, scope: &Scope) -> Shared {
        if let Some(answer) = self.answers.get(scope) {
            return Arc::clone(answer);
        }
        let answer = Shared::default();
        // The unscoped answers always keep their places: every controller
        // reads them, so scoped ids never push them out, and they do not
        // count against the scoped answers' places.
        let scoped = self.answers.keys().filter(|kept| !kept.unscoped()).count();
        if scope.unscoped() || scoped < CACHED_SCOPES {
            self.answers.insert(*scope, Arc::clone(&answer));
        }
        answer
    }

    /// Counts a built answer once, by the memory it keeps. An answer that
    /// cannot be sent (`None`) is never kept. A scoped answer that would take
    /// the cache past [`CACHED_BYTES`] is not kept; the unscoped answers are.
    fn keep(&mut self, scope: &Scope, cell: &Shared, retained: Option<usize>) {
        if !self
            .answers
            .get(scope)
            .is_some_and(|kept| Arc::ptr_eq(kept, cell))
        {
            return;
        }
        let Some(bytes) = retained else {
            self.answers.remove(scope);
            return;
        };
        if scope.unscoped() {
            return;
        }
        if self.cached_bytes.saturating_add(bytes) > CACHED_BYTES {
            self.answers.remove(scope);
        } else {
            self.cached_bytes += bytes;
        }
    }

    fn clear_answers(&mut self) {
        self.answers.clear();
        self.cached_bytes = 0;
    }

    fn shell(&self, scope: &Scope, reader: &SessionDetailState) -> Value {
        let summaries = self.summaries(scope, reader);
        if scope.unscoped() {
            return projection::shell(
                self.projects.values().map(|(_, row)| row.clone()).collect(),
                self.worktrees
                    .values()
                    .filter_map(|tree| tree.row.clone())
                    .collect(),
                summaries,
            );
        }
        let workspaces = match scope.workspace {
            Filter::All => self.projects.values().map(|(_, row)| row.clone()).collect(),
            Filter::Only(id) => self
                .projects
                .get(&id)
                .map(|(_, row)| row.clone())
                .into_iter()
                .collect(),
            Filter::Nothing => Vec::new(),
        };
        let worktrees = match (scope.worktree, scope.workspace) {
            (Filter::Only(id), workspace) => self
                .worktrees
                .get(&id)
                .filter(|tree| workspace.admits(&tree.entry.worktree.project_id))
                .and_then(|tree| tree.row.clone())
                .into_iter()
                .collect(),
            (Filter::All, Filter::Only(project)) => self
                .children
                .get(&project)
                .into_iter()
                .flatten()
                .filter_map(|id| self.worktrees.get(id).and_then(|tree| tree.row.clone()))
                .collect(),
            (Filter::All, Filter::All | Filter::Nothing) | (Filter::Nothing, _) => Vec::new(),
        };
        projection::shell(workspaces, worktrees, summaries)
    }

    /// The scope's chat summaries: one per visible top-level session whose
    /// worktree row the scope holds.
    fn summaries(&self, scope: &Scope, reader: &SessionDetailState) -> Vec<Value> {
        if !scope.summaries {
            return Vec::new();
        }
        self.chats
            .iter()
            .filter_map(|(id, chat)| {
                let project = self.chat_project(scope, chat)?;
                Some(projection::summary(*id, project, chat, &reader.shown(id)))
            })
            .collect()
    }

    fn chat_project(&self, scope: &Scope, chat: &Chat) -> Option<ProjectId> {
        let tree = self.worktrees.get(&chat.worktree)?;
        let project = tree.entry.worktree.project_id;
        (tree.row.is_some()
            && scope.worktree.admits(&chat.worktree)
            && scope.workspace.admits(&project))
        .then_some(project)
    }

    /// The reader's rows: the visible sessions whose worktree row is here.
    fn rows(&self) -> Vec<(SessionId, reader::Row)> {
        self.chats
            .iter()
            .filter(|(_, chat)| self.worktrees.contains_key(&chat.worktree))
            .map(|(id, chat)| (*id, chat.row()))
            .collect()
    }

    fn project(&mut self, project: Project) {
        let id = project.id;
        let refresh_children = self.projects.get(&id).is_none_or(|(old, _)| {
            old.name != project.name || old.default_branch != project.default_branch
        });
        let row = projection::workspace(&project);
        self.projects.insert(id, (project, row));
        if refresh_children && let Some(children) = self.children.get(&id) {
            for id in children {
                Self::refresh_tree(&self.projects, &self.activity, &mut self.worktrees, *id);
            }
        }
    }

    fn worktree(&mut self, entry: WorktreeEntry) {
        let id = entry.worktree.id;
        if let Some(old) = self.worktrees.get(&id)
            && let Some(children) = self.children.get_mut(&old.entry.worktree.project_id)
        {
            children.remove(&id);
        }
        self.children
            .entry(entry.worktree.project_id)
            .or_default()
            .insert(id);
        self.worktrees.insert(
            id,
            Tree {
                entry,
                row: None,
                checked_at: projection::iso(Timestamp::now()),
            },
        );
        self.refresh(id);
    }

    fn refresh(&mut self, id: WorktreeId) {
        Self::refresh_tree(&self.projects, &self.activity, &mut self.worktrees, id);
    }

    fn refresh_tree(
        projects: &BTreeMap<ProjectId, (Project, Value)>,
        activity: &BTreeMap<WorktreeId, Activity>,
        trees: &mut BTreeMap<WorktreeId, Tree>,
        id: WorktreeId,
    ) {
        if let Some(tree) = trees.get_mut(&id) {
            tree.row = projects
                .get(&tree.entry.worktree.project_id)
                .map(|(project, _)| {
                    projection::worktree(
                        &tree.entry,
                        project,
                        activity.get(&id).copied().unwrap_or_default(),
                        &tree.checked_at,
                    )
                });
        }
    }

    fn session(&mut self, session: &Session) -> bool {
        let mut relevant = false;
        let old = self.chats.remove(&session.id);
        if let Some(old) = &old {
            let (id, old) = (old.worktree, old.activity());
            let counts = self.activity.entry(id).or_default();
            counts.streaming = counts.streaming.saturating_sub(old.streaming);
            counts.approval = counts.approval.saturating_sub(old.approval);
            if counts.streaming == 0 && counts.approval == 0 {
                self.activity.remove(&id);
            }
            self.refresh(id);
            relevant = true;
        }
        if session.parent.is_none()
            && !session.hidden
            && let Some(id) = session.worktree_id
        {
            let chat = Chat::of(session, id);
            let new = chat.activity();
            let counts = self.activity.entry(id).or_default();
            counts.streaming += new.streaming;
            counts.approval += new.approval;
            self.chats.insert(session.id, chat);
            self.refresh(id);
            relevant = true;
        }
        relevant
    }

    /// Applies a change; `found` receives what the detail reader must know.
    fn apply(&mut self, event: EventBody, found: &mut Vec<reader::Event>) -> bool {
        match event {
            EventBody::ProjectUpserted(project) => self.project(project),
            EventBody::ProjectRemoved { id } => {
                self.projects.remove(&id);
                if let Some(children) = self.children.remove(&id) {
                    for id in &children {
                        self.worktrees.remove(id);
                    }
                    found.push(reader::Event::WorktreesGone(children.into_iter().collect()));
                }
            }
            EventBody::WorktreeUpserted(worktree) => {
                let id = worktree.id;
                if let Some(tree) = self.worktrees.get_mut(&id) {
                    if tree.entry.worktree.project_id != worktree.project_id {
                        if let Some(children) =
                            self.children.get_mut(&tree.entry.worktree.project_id)
                        {
                            children.remove(&id);
                        }
                        self.children
                            .entry(worktree.project_id)
                            .or_default()
                            .insert(id);
                    }
                    tree.entry.worktree = worktree;
                    self.refresh(id);
                } else {
                    self.worktree(WorktreeEntry {
                        worktree,
                        status: None,
                        diff_provenance: None,
                        pull_request: None,
                    });
                    // Its sessions start their detail work.
                    found.extend(
                        self.chats
                            .iter()
                            .filter(|(_, chat)| chat.worktree == id)
                            .map(|(id, chat)| reader::Event::Row(*id, chat.row())),
                    );
                }
            }
            EventBody::WorktreeStatus { id, status, .. } => {
                if let Some(tree) = self.worktrees.get_mut(&id) {
                    tree.entry.status = Some(status);
                    self.refresh(id);
                }
            }
            EventBody::WorktreePullRequest {
                id, pull_request, ..
            } => {
                if let Some(tree) = self.worktrees.get_mut(&id) {
                    tree.entry.pull_request = pull_request;
                    tree.checked_at = projection::iso(Timestamp::now());
                    self.refresh(id);
                }
            }
            EventBody::WorktreeRemoved { id, project } => {
                self.worktrees.remove(&id);
                if let Some(children) = self.children.get_mut(&project) {
                    children.remove(&id);
                }
                found.push(reader::Event::WorktreesGone(vec![id]));
            }
            EventBody::SessionUpserted(session) => {
                if !self.session(&session) {
                    return false;
                }
                found.push(
                    match self
                        .chats
                        .get(&session.id)
                        .filter(|chat| self.worktrees.contains_key(&chat.worktree))
                    {
                        Some(chat) => reader::Event::Row(session.id, chat.row()),
                        None => reader::Event::Gone(session.id),
                    },
                );
            }
            _ => return false,
        }
        self.clear_answers();
        true
    }
}

fn unavailable() -> RemoteError {
    RemoteError::new(
        "remote_snapshot_unavailable",
        "This computer's session snapshot is not ready.",
    )
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // These locks protect disposable read projections and counters. No external
    // invariant depends on poisoning; a later load replaces the projection.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_relay::rpc::Transport;

    #[test]
    fn a_last_turn_end_stays_while_the_next_turn_runs() {
        use fleet_core::{
            ItemId, TurnId,
            event::TurnOutcome,
            model::{HarnessKind, HarnessRef, LastTurn, PermissionMode, SessionState},
        };
        use serde_json::json;

        let (id, tree, project) = (SessionId::new(), WorktreeId::new(), ProjectId::new());
        let (last, running, item) = (TurnId::new(), TurnId::new(), ItemId::new());
        let mut row: Session = serde_json::from_value(json!({
            "id": id, "root": id, "depth": 0, "worktree_id": tree, "cwd": "/",
            "harness": HarnessRef::new(HarnessKind::Fake), "permission_mode": PermissionMode::Ask,
            "title": "chat", "state": SessionState::Idle, "created_at": 0, "last_active_at": 0,
            "last_turn": LastTurn::new(last, Timestamp(1234), &TurnOutcome::Completed),
        }))
        .unwrap();
        let mut view = View::default();
        view.session(&row);
        let now = Instant::now();
        let mut state = reader::SessionDetailState::default();
        let actions = reader::step(
            &mut state,
            reader::Event::Row(id, view.chats[&id].row()),
            now,
        );
        let reader::Action::Read(_, read) = actions[0] else {
            panic!("the row must start a read")
        };
        let detail =
            serde_json::from_value(json!({"session": row, "last_turn_user_item": item})).unwrap();
        reader::step(
            &mut state,
            reader::Event::Done(id, read, Some(reader::Found::of(&detail))),
            now,
        );
        row.state = SessionState::Running { turn: running };
        row.last_turn = None;
        view.session(&row);

        let chat = &view.chats[&id];
        assert_eq!(chat.row().last, None);
        reader::step(&mut state, reader::Event::Row(id, chat.row()), now);
        let summary = projection::summary(id, project, chat, &state.shown(&id)).to_json();
        assert_eq!(
            summary["lastTurnEnd"],
            json!({
                "userMessageId": item.to_string(), "outcome": "completed", "endedAt": "1970-01-01T00:00:01.234Z",
            }),
            "the summary must keep the record for the last ended turn"
        );
    }

    #[test]
    fn a_question_entry_has_a_request_id_and_a_fixed_placeholder() {
        use fleet_core::{
            RequestId, TurnId,
            event::{ApprovalRequest, ApprovalSubject},
            model::{HarnessKind, HarnessRef, PermissionMode, SessionState},
            question::{Question, QuestionDelivery, QuestionInput, QuestionOption},
        };
        use fleet_protocol::response::SessionDetail;
        use serde_json::json;

        let (id, tree, project) = (SessionId::new(), WorktreeId::new(), ProjectId::new());
        let marker = "unique-question-marker-".repeat(100);
        let question = Question {
            id: marker.as_str().into(),
            header: marker.as_str().into(),
            prompt: marker.clone(),
            input: QuestionInput::Choice {
                options: vec![QuestionOption::new(marker.as_str())],
                multi_select: false,
                other: false,
            },
            required: false,
            secret: false,
            placeholder: None,
        };
        let turn = TurnId::new();
        for subject in [
            ApprovalSubject::Questions {
                questions: vec![question],
                delivery: QuestionDelivery::Blocking,
            },
            ApprovalSubject::Question {
                prompt: marker.clone(),
            },
        ] {
            let request_id = RequestId::new();
            let approval = ApprovalRequest {
                id: request_id,
                turn,
                item: None,
                subject,
                options: Vec::new(),
            };
            let detail: SessionDetail = serde_json::from_value(json!({
                "session": {
                    "id": id, "root": id, "depth": 0, "worktree_id": tree, "cwd": "/",
                    "harness": HarnessRef::new(HarnessKind::Fake), "permission_mode": PermissionMode::Ask,
                    "title": "chat", "state": SessionState::Idle, "created_at": 0, "last_active_at": 0,
                    "open_questions": 1,
                },
                "pending_approvals": [approval],
            })).unwrap();
            let chat = Chat::of(&detail.session, tree);
            let mut state = reader::SessionDetailState::default();
            let now = Instant::now();
            let actions = reader::step(&mut state, reader::Event::Row(id, chat.row()), now);
            let reader::Action::Read(_, read) = actions[0] else {
                panic!("the row must start a read")
            };
            reader::step(
                &mut state,
                reader::Event::Done(id, read, Some(reader::Found::of(&detail))),
                now,
            );
            let summary = projection::summary(id, project, &chat, &state.shown(&id)).to_json();
            let pending = &summary["pendingQuestions"];
            assert!(
                !pending.to_string().contains("unique-question-marker-"),
                "a question entry must not contain text from the approval"
            );
            assert_eq!(
                *pending,
                json!([{
                    "requestId": request_id,
                    "questions": [{"question": "A question is waiting. Open Fleet to answer it.", "options": []}],
                    "answered": false,
                }])
            );
        }
    }

    /// Records whether the mirror's lock is held when a push is sent.
    struct Probe {
        state: Arc<Mutex<Served>>,
        held: Mutex<Vec<bool>>,
    }
    impl Transport for Probe {
        fn send(&self, _: &Value) -> Result<(), fleet_relay::rpc::SendError> {
            lock(&self.held).push(self.state.try_lock().is_err());
            Ok(())
        }
        fn close(&self, _: fleet_relay::rpc::CloseReason) {}
    }

    #[test]
    fn a_stale_push_is_checked_and_queued_under_the_mirrors_lock() {
        let mirror = Mirror {
            state: Arc::new(Mutex::new(Served {
                view: Some(View::default()),
                ..Served::default()
            })),
            changed: watch::channel(0).0,
            refresh: watch::channel(0).0,
            demand: watch::channel(0).0,
        };
        let probe = Probe {
            state: Arc::clone(&mirror.state),
            held: Mutex::new(Vec::new()),
        };
        assert!(mirror.push_stale(true, |_| probe.send(&Value::Null)));
        // While the queue accepts the push, a clear cannot take the lock.
        assert_eq!(*lock(&probe.held), [true]);
        // With no view, nothing is sent and the mark is done.
        lock(&mirror.state).view = None;
        assert!(mirror.push_stale(true, |_| probe.send(&Value::Null)));
        assert_eq!(lock(&probe.held).len(), 1);
    }

    #[test]
    fn the_unscoped_answers_keep_their_places_when_scoped_answers_fill_the_cache() {
        let mut view = View::default();
        for _ in 0..CACHED_SCOPES {
            view.cell(&Scope {
                worktree: Filter::Only(WorktreeId::new()),
                ..Scope::default()
            });
        }
        for summaries in [false, true] {
            let scope = Scope {
                summaries,
                ..Scope::default()
            };
            view.cell(&scope);
            assert!(view.answers.contains_key(&scope), "summaries: {summaries}");
        }
    }

    #[test]
    fn scoped_answers_get_all_their_places_beside_the_unscoped_ones() {
        let mut view = View::default();
        for summaries in [false, true] {
            view.cell(&Scope {
                summaries,
                ..Scope::default()
            });
        }
        let scopes: Vec<Scope> = (0..=CACHED_SCOPES)
            .map(|_| Scope {
                worktree: Filter::Only(WorktreeId::new()),
                ..Scope::default()
            })
            .collect();
        for scope in &scopes {
            view.cell(scope);
        }
        for (n, scope) in scopes.iter().enumerate() {
            assert_eq!(
                view.answers.contains_key(scope),
                n < CACHED_SCOPES,
                "scoped key {}",
                n + 1
            );
        }
    }

    #[test]
    fn caller_ids_that_name_nothing_share_one_cache_entry() {
        let mut view = View::default();
        for index in 0..CACHED_SCOPES {
            // A long string that is not a fleet id, different each time.
            let id = format!("{index}-{}", "x".repeat(64 * 1024));
            let args = Value::object([("workspaceLocalId", Value::String(id))]);
            let scope = Scope::parse(Some(&args)).expect("a string id is a valid scope");
            view.cell(&scope);
        }
        assert_eq!(view.answers.len(), 1, "the cache kept caller strings");
    }

    #[test]
    fn scoped_answers_stay_within_the_cache_byte_limit() {
        let mut view = View::default();
        let each = 4 * 1024 * 1024;
        for _ in 0..CACHED_SCOPES {
            // Each real worktree id is its own scope, and each such answer
            // copies every workspace row.
            let scope = Scope {
                worktree: Filter::Only(WorktreeId::new()),
                ..Scope::default()
            };
            let cell = view.cell(&scope);
            view.keep(&scope, &cell, Some(each));
        }
        let kept = view.answers.len() * each;
        assert!(kept <= CACHED_BYTES, "kept {kept} bytes of scoped answers");
        // The unscoped answers are always kept, whatever their size, with
        // or without the chat summaries.
        for summaries in [false, true] {
            let scope = Scope {
                summaries,
                ..Scope::default()
            };
            let cell = view.cell(&scope);
            view.keep(&scope, &cell, Some(2 * CACHED_BYTES));
            assert!(view.answers.contains_key(&scope), "summaries: {summaries}");
        }
        // An answer that cannot be sent is never kept, unscoped or not.
        let mut view = View::default();
        let cell = view.cell(&Scope::default());
        view.keep(&Scope::default(), &cell, None);
        assert!(view.answers.is_empty());
    }

    #[test]
    fn a_cached_answer_counts_each_entry_slot_and_capacity() {
        // Many entries with empty keys: the slots, not the text, are the cost.
        let entries = 10_000;
        let value = Value::Object((0..entries).map(|_| (String::new(), Value::Null)).collect());
        let prepared = Prepared::new(value);
        let retained = prepared.retained().expect("the answer can be sent");
        let slots = entries * std::mem::size_of::<(String, Value)>();
        assert!(
            retained >= slots,
            "counted {retained} bytes for {slots} of slots"
        );
    }

    #[test]
    fn a_cached_answer_counts_the_memory_it_keeps_not_its_encoded_size() {
        // Eight MiB that compress to almost nothing on the wire.
        let size = 8 * 1024 * 1024;
        let prepared = Prepared::new(Value::String("x".repeat(size)));
        let retained = prepared.retained().expect("the answer can be sent");
        assert!(retained >= size, "counted {retained} bytes for {size}");
    }
}
