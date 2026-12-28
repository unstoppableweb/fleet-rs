//! Public reorder requests, persistence, events and listing cursors through a
//! real Kernel backed by pre-seeded rows (no daemon process or git checkout).

#![expect(
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, Session,
    SessionState, Worktree, WorktreeState,
};
use fleet_core::{ProjectId, SessionId, Slug, Timestamp, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{RequestBody, SessionFilter};
use fleet_protocol::response::{ResponseBody, WorktreeEntry};
use fleet_store::{Store, StoreConfig, WriteCmd};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const WAIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(150);

struct Seed {
    projects: [Project; 3],
    worktrees: [[Worktree; 3]; 3],
    sessions: Sessions,
}

struct Sessions {
    top_a: Session,
    parent_a: Session,
    top_hidden: Session,
    top_c: Session,
    parent_b: Session,
    other_worktree_tab: Session,
    child_a: Session,
    child_b: Session,
    child_hidden: Session,
    other_child: Session,
}

struct Env {
    paths: Paths,
    kernel: Option<Arc<Kernel>>,
    _home: TempDir,
}

impl Env {
    async fn new() -> TestResult<(Self, Seed)> {
        let mut builder = tempfile::Builder::new();
        builder.prefix("fleet-order-");
        #[cfg(unix)]
        let home = builder.tempdir_in("/tmp")?;
        #[cfg(not(unix))]
        let home = builder.tempdir()?;
        let paths = Paths::new(home.path());
        paths.create_private_dirs()?;
        let seed = seed_rows(home.path());
        seed_store(&paths, &seed).await?;

        let kernel = open(&paths).await?;
        let env = Self {
            _home: home,
            paths,
            kernel: Some(kernel),
        };
        // MoveWorktree waits for the asynchronous worktree boot before it
        // validates its inputs. This self-anchor is rejected without writing
        // and proves the seeded rows have reached the booted worktree index.
        assert_eq!(
            code(
                env.request(RequestBody::MoveWorktree {
                    worktree: seed.worktrees[0][0].id,
                    anchor: seed.worktrees[0][0].id,
                    place: fleet_core::order::Place::Before,
                })
                .await
            ),
            ErrorCode::InvalidRequest
        );
        Ok((env, seed))
    }

    fn kernel(&self) -> &Arc<Kernel> {
        self.kernel.as_ref().expect("kernel is open")
    }

    async fn request(&self, body: RequestBody) -> Result<ResponseBody, ServiceError> {
        self.kernel().handle(&RequestCtx::internal(), body).await
    }

    fn subscribe_after_head(&self) -> TestResult<Subscription> {
        let bus = self.kernel().bus();
        Ok(bus.subscribe(SubscriptionFilter::default(), Some(bus.head()))?)
    }

    async fn restart(&mut self, worktree: WorktreeId) -> TestResult {
        let old = self.kernel.take().expect("kernel is open");
        old.shutdown().await;
        drop(old);
        self.kernel = Some(open(&self.paths).await?);
        assert_eq!(
            code(
                self.request(RequestBody::MoveWorktree {
                    worktree,
                    anchor: worktree,
                    place: fleet_core::order::Place::Before,
                })
                .await
            ),
            ErrorCode::InvalidRequest
        );
        Ok(())
    }
}

fn seed_rows(home: &std::path::Path) -> Seed {
    // Creation order and ranks intentionally disagree, so each list and the
    // composite all-worktrees cursor must follow the persisted rank instead.
    let projects = [
        project(home, "project-a", 300, 10),
        project(home, "project-b", 100, 20),
        project(home, "project-c", 200, 30),
    ];
    let worktrees = [
        [
            worktree(home, &projects[0], "a-wt-0", 300, 100),
            worktree(home, &projects[0], "a-wt-1", 100, 110),
            worktree(home, &projects[0], "a-wt-2", 200, 120),
        ],
        [
            worktree(home, &projects[1], "b-wt-0", 200, 200),
            worktree(home, &projects[1], "b-wt-1", 300, 210),
            worktree(home, &projects[1], "b-wt-2", 100, 220),
        ],
        [
            worktree(home, &projects[2], "c-wt-0", 100, 300),
            worktree(home, &projects[2], "c-wt-1", 300, 310),
            worktree(home, &projects[2], "c-wt-2", 200, 320),
        ],
    ];

    let top_a = session_row(&worktrees[0][0], "tab-a", 10, false, None);
    let parent_a = session_row(&worktrees[0][0], "parent-a", 20, false, None);
    let top_hidden = session_row(&worktrees[0][0], "tab-hidden", 30, true, None);
    let top_c = session_row(&worktrees[0][0], "tab-c", 40, false, None);
    let parent_b = session_row(&worktrees[0][0], "parent-b", 50, false, None);
    let other_worktree_tab = session_row(&worktrees[1][0], "other-worktree", 10, false, None);
    let child_a = session_row(&worktrees[0][0], "child-a", 100, false, Some(&parent_a));
    let child_b = session_row(&worktrees[0][0], "child-b", 200, false, Some(&parent_a));
    let child_hidden = session_row(&worktrees[0][0], "child-hidden", 300, true, Some(&parent_a));
    let other_child = session_row(&worktrees[0][0], "other-child", 100, false, Some(&parent_b));
    let sessions = Sessions {
        top_a,
        parent_a,
        top_hidden,
        top_c,
        parent_b,
        other_worktree_tab,
        child_a,
        child_b,
        child_hidden,
        other_child,
    };
    Seed {
        projects,
        worktrees,
        sessions,
    }
}

fn project(home: &std::path::Path, name: &str, rank: i64, created_at: i64) -> Project {
    let id = ProjectId::new();
    Project {
        id,
        slug: slug(name),
        name: name.into(),
        source: ProjectSource::Remote {
            url: format!("https://example.test/{name}.git"),
        },
        mirror_path: home.join("repos").join(format!("{id}.git")),
        default_branch: "main".into(),
        local_repo: None,
        state: fleet_core::model::ProjectState::Ready,
        created_at: Timestamp(created_at),
        rank: Some(rank),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

fn worktree(
    home: &std::path::Path,
    project: &Project,
    name: &str,
    rank: i64,
    created_at: i64,
) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        id: WorktreeId::new(),
        project_id: project.id,
        slug: slug(name),
        branch: name.into(),
        base_ref: "main".into(),
        path: home.join("checkouts").join(name),
        state: WorktreeState::Archived,
        created_at: Timestamp(created_at),
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: None,
        rank: Some(rank),
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn session_row(
    worktree: &Worktree,
    title: &str,
    tab_order: i64,
    hidden: bool,
    parent: Option<&Session>,
) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        speed: fleet_core::SessionSpeed::Normal,
        id,
        parent: parent.map(|row| row.id),
        root: parent.map_or(id, |row| row.root),
        depth: parent.map_or(0, |row| row.depth + 1),
        project_id: Some(worktree.project_id),
        worktree_id: Some(worktree.id),
        cwd: worktree.path.clone(),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: title.into(),
        state: SessionState::Stopped,
        native: NativeRef::default(),
        created_at: Timestamp(tab_order + 1_000),
        last_active_at: Timestamp(tab_order + 1_000),
        tab_order,
        hidden,
        background: Vec::new(),
        last_turn: None,
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

fn slug(value: &str) -> Slug {
    Slug::parse(value).expect("fixture slugs are valid")
}

async fn seed_store(paths: &Paths, seed: &Seed) -> TestResult {
    let store = Store::open(&paths.db, StoreConfig::default())?;
    let mut commands = Vec::new();
    for project in &seed.projects {
        commands.push(WriteCmd::UpsertProject(project.clone()));
        // Keep the background fetch loop asleep; the seeded mirror does not
        // exist and this test is about the request/store path, not git.
        commands.push(WriteCmd::PutKv {
            key: format!("project.fetch.v1.{}", project.id),
            value: serde_json::to_vec(&serde_json::json!({
                "last_ok": Timestamp::now(),
            }))?,
        });
    }
    commands.extend(
        seed.worktrees
            .iter()
            .flatten()
            .cloned()
            .map(WriteCmd::UpsertWorktree),
    );
    let rows = &seed.sessions;
    commands.extend(
        [
            &rows.top_a,
            &rows.parent_a,
            &rows.top_hidden,
            &rows.top_c,
            &rows.parent_b,
            &rows.other_worktree_tab,
            &rows.child_a,
            &rows.child_b,
            &rows.child_hidden,
            &rows.other_child,
        ]
        .into_iter()
        .cloned()
        .map(WriteCmd::UpsertSession),
    );
    store.write(WriteCmd::Batch(commands)).await?;
    store.close().await?;
    Ok(())
}

async fn open(paths: &Paths) -> TestResult<Arc<Kernel>> {
    let config = DaemonConfig {
        fetch_interval: Duration::from_hours(8760),
        canopy_roots: Some(Vec::new()),
        ..DaemonConfig::default()
    };
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
    Ok(Kernel::open(paths.clone(), config, drivers, Supervisor::default()).await?)
}

fn code<T: Debug>(result: Result<T, ServiceError>) -> ErrorCode {
    match result {
        Ok(value) => panic!("expected an error, got {value:?}"),
        Err(error) => error.code,
    }
}

async fn expect_project_upsert(sub: &mut Subscription, id: ProjectId) -> TestResult<Project> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| "timed out waiting for project_upserted")?;
        match delivery {
            Some(Delivery::Event(event)) => {
                if let EventBody::ProjectUpserted(row) = &*event.body
                    && row.id == id
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

async fn expect_worktree_upsert(sub: &mut Subscription, id: WorktreeId) -> TestResult<Worktree> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| "timed out waiting for worktree_upserted")?;
        match delivery {
            Some(Delivery::Event(event)) => {
                if let EventBody::WorktreeUpserted(row) = &*event.body
                    && row.id == id
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

async fn expect_session_upsert(sub: &mut Subscription, id: SessionId) -> TestResult<Session> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, sub.next())
            .await
            .map_err(|_| "timed out waiting for session_upserted")?;
        match delivery {
            Some(Delivery::Event(event)) => {
                if let EventBody::SessionUpserted(row) = &*event.body
                    && row.id == id
                {
                    return Ok(row.clone());
                }
            }
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

async fn expect_no_events_since(env: &Env, request: RequestBody) -> TestResult {
    let bus = env.kernel().bus();
    let marker = bus.head();
    let mut sub = bus.subscribe(SubscriptionFilter::default(), Some(marker))?;
    assert_eq!(env.request(request).await?, ResponseBody::Ok);
    assert_eq!(
        bus.head(),
        marker,
        "a no-op must not publish a durable event"
    );
    match tokio::time::timeout(QUIET, sub.next()).await {
        Err(_) => Ok(()),
        Ok(Some(delivery)) => Err(format!("no-op produced an event: {delivery:?}").into()),
        Ok(None) => Err("event bus closed while checking a no-op".into()),
    }
}

async fn list_projects(env: &Env) -> TestResult<Vec<Project>> {
    match env
        .request(RequestBody::ListProjects {
            page: PageRequest::default(),
        })
        .await?
    {
        ResponseBody::Projects(page) => Ok(page.items),
        other => Err(format!("expected Projects, got {other:?}").into()),
    }
}

async fn list_worktrees(env: &Env, project: Option<ProjectId>) -> TestResult<Vec<WorktreeEntry>> {
    match env
        .request(RequestBody::ListWorktrees {
            pinned: false,
            project,
            page: PageRequest::default(),
        })
        .await?
    {
        ResponseBody::Worktrees(page) => Ok(page.items),
        other => Err(format!("expected Worktrees, got {other:?}").into()),
    }
}

async fn list_sessions(env: &Env, filter: SessionFilter) -> TestResult<Vec<Session>> {
    match env
        .request(RequestBody::ListSessions {
            filter,
            page: PageRequest::default(),
        })
        .await?
    {
        ResponseBody::Sessions(page) => Ok(page.items),
        other => Err(format!("expected Sessions, got {other:?}").into()),
    }
}

async fn list_all_worktrees_paged(env: &Env, limit: u32) -> TestResult<Vec<WorktreeId>> {
    let mut after = None;
    let mut ids = Vec::new();
    loop {
        let response = env
            .request(RequestBody::ListWorktrees {
                pinned: false,
                project: None,
                page: PageRequest { limit, after },
            })
            .await?;
        let ResponseBody::Worktrees(page) = response else {
            return Err(format!("expected Worktrees, got {response:?}").into());
        };
        ids.extend(page.items.into_iter().map(|entry| entry.worktree.id));
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(ids),
        }
    }
}

#[tokio::test]
async fn public_moves_publish_upserts_and_persist_order_across_restart() -> TestResult {
    let (mut env, seed) = Box::pin(Env::new()).await?;
    let [project_a, project_b, project_c] = seed.projects.clone();

    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveProject {
            project: project_a.id,
            anchor: project_b.id,
            place: fleet_core::order::Place::Before,
        })
        .await?,
        ResponseBody::Ok
    );
    let project_event = expect_project_upsert(&mut events, project_a.id).await?;
    assert!(project_event.rank.is_some());
    assert_eq!(
        list_projects(&env)
            .await?
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        [project_a.id, project_b.id, project_c.id]
    );

    let moved_worktree = seed.worktrees[0][0].id;
    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveWorktree {
            worktree: moved_worktree,
            anchor: seed.worktrees[0][1].id,
            place: fleet_core::order::Place::Before,
        })
        .await?,
        ResponseBody::Ok
    );
    let worktree_event = expect_worktree_upsert(&mut events, moved_worktree).await?;
    assert!(worktree_event.rank.is_some());
    assert_eq!(
        list_worktrees(&env, Some(project_a.id))
            .await?
            .into_iter()
            .map(|entry| entry.worktree.id)
            .collect::<Vec<_>>(),
        [
            seed.worktrees[0][0].id,
            seed.worktrees[0][1].id,
            seed.worktrees[0][2].id,
        ]
    );

    let moved_hidden_tab = seed.sessions.top_hidden.id;
    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveSession {
            session: moved_hidden_tab,
            anchor: seed.sessions.top_a.id,
            place: fleet_core::order::Place::Before,
        })
        .await?,
        ResponseBody::Ok
    );
    let session_event = expect_session_upsert(&mut events, moved_hidden_tab).await?;
    assert!(session_event.tab_order < seed.sessions.top_a.tab_order);

    let moved_delegate = seed.sessions.child_b.id;
    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveSession {
            session: moved_delegate,
            anchor: seed.sessions.child_a.id,
            place: fleet_core::order::Place::Before,
        })
        .await?,
        ResponseBody::Ok
    );
    let delegate_event = expect_session_upsert(&mut events, moved_delegate).await?;
    assert_eq!(delegate_event.parent, Some(seed.sessions.parent_a.id));
    assert!(delegate_event.tab_order < seed.sessions.child_a.tab_order);

    let children_before_parent_move = list_sessions(
        &env,
        SessionFilter {
            parent: Some(seed.sessions.parent_a.id),
            include_hidden: true,
            ..SessionFilter::default()
        },
    )
    .await?;
    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveSession {
            session: seed.sessions.parent_a.id,
            anchor: seed.sessions.top_c.id,
            place: fleet_core::order::Place::After,
        })
        .await?,
        ResponseBody::Ok
    );
    let parent_event = expect_session_upsert(&mut events, seed.sessions.parent_a.id).await?;
    assert_eq!(parent_event.parent, None);

    assert_session_lists(&env, &seed).await?;
    let children = list_sessions(
        &env,
        SessionFilter {
            parent: Some(seed.sessions.parent_a.id),
            include_hidden: true,
            ..SessionFilter::default()
        },
    )
    .await?;
    assert_eq!(
        children.iter().map(|row| row.id).collect::<Vec<_>>(),
        [
            seed.sessions.child_b.id,
            seed.sessions.child_a.id,
            seed.sessions.child_hidden.id,
        ]
    );
    for original in children_before_parent_move {
        let child = children
            .iter()
            .find(|child| child.id == original.id)
            .expect("child remains listed under its parent");
        assert_eq!(child.parent, Some(seed.sessions.parent_a.id));
        assert_eq!(child.tab_order, original.tab_order);
    }

    let expected_all = [
        seed.worktrees[0][0].id,
        seed.worktrees[0][1].id,
        seed.worktrees[0][2].id,
        seed.worktrees[1][2].id,
        seed.worktrees[1][0].id,
        seed.worktrees[1][1].id,
        seed.worktrees[2][0].id,
        seed.worktrees[2][2].id,
        seed.worktrees[2][1].id,
    ];
    assert_eq!(list_all_worktrees_paged(&env, 2).await?, expected_all);

    env.restart(seed.worktrees[0][0].id).await?;
    assert_eq!(
        list_projects(&env)
            .await?
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        [project_a.id, project_b.id, project_c.id]
    );
    assert_eq!(
        list_worktrees(&env, Some(project_a.id))
            .await?
            .into_iter()
            .map(|entry| entry.worktree.id)
            .collect::<Vec<_>>(),
        [
            seed.worktrees[0][0].id,
            seed.worktrees[0][1].id,
            seed.worktrees[0][2].id,
        ]
    );
    assert_session_lists(&env, &seed).await?;
    assert_eq!(list_all_worktrees_paged(&env, 2).await?, expected_all);
    Ok(())
}

async fn assert_session_lists(env: &Env, seed: &Seed) -> TestResult {
    let top_level = list_sessions(
        env,
        SessionFilter {
            worktree: Some(seed.worktrees[0][0].id),
            top_level: true,
            include_hidden: true,
            ..SessionFilter::default()
        },
    )
    .await?;
    assert_eq!(
        top_level.iter().map(|row| row.id).collect::<Vec<_>>(),
        [
            seed.sessions.top_hidden.id,
            seed.sessions.top_a.id,
            seed.sessions.top_c.id,
            seed.sessions.parent_a.id,
            seed.sessions.parent_b.id,
        ]
    );
    assert!(top_level[0].hidden);

    let visible = list_sessions(
        env,
        SessionFilter {
            worktree: Some(seed.worktrees[0][0].id),
            top_level: true,
            ..SessionFilter::default()
        },
    )
    .await?;
    assert_eq!(
        visible.iter().map(|row| row.id).collect::<Vec<_>>(),
        [
            seed.sessions.top_a.id,
            seed.sessions.top_c.id,
            seed.sessions.parent_a.id,
            seed.sessions.parent_b.id,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn invalid_scopes_and_no_ops_have_no_side_effects() -> TestResult {
    let (env, seed) = Box::pin(Env::new()).await?;

    expect_no_events_since(
        &env,
        RequestBody::MoveProject {
            project: seed.projects[1].id,
            anchor: seed.projects[2].id,
            place: fleet_core::order::Place::Before,
        },
    )
    .await?;
    expect_no_events_since(
        &env,
        RequestBody::MoveWorktree {
            worktree: seed.worktrees[0][1].id,
            anchor: seed.worktrees[0][2].id,
            place: fleet_core::order::Place::Before,
        },
    )
    .await?;
    expect_no_events_since(
        &env,
        RequestBody::MoveSession {
            session: seed.sessions.top_a.id,
            anchor: seed.sessions.parent_a.id,
            place: fleet_core::order::Place::Before,
        },
    )
    .await?;
    expect_no_events_since(
        &env,
        RequestBody::MoveSession {
            session: seed.sessions.child_a.id,
            anchor: seed.sessions.child_b.id,
            place: fleet_core::order::Place::Before,
        },
    )
    .await?;

    let invalid = [
        (
            RequestBody::MoveWorktree {
                worktree: seed.worktrees[0][0].id,
                anchor: seed.worktrees[1][0].id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveWorktree {
                worktree: seed.worktrees[0][0].id,
                anchor: WorktreeId::new(),
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveProject {
                project: seed.projects[0].id,
                anchor: ProjectId::new(),
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveProject {
                project: seed.projects[0].id,
                anchor: seed.projects[0].id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveSession {
                session: seed.sessions.top_a.id,
                anchor: seed.sessions.other_worktree_tab.id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveSession {
                session: seed.sessions.child_a.id,
                anchor: seed.sessions.other_child.id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveSession {
                session: seed.sessions.parent_a.id,
                anchor: seed.sessions.child_a.id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveSession {
                session: seed.sessions.top_a.id,
                anchor: seed.sessions.top_a.id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::InvalidRequest,
        ),
        (
            RequestBody::MoveProject {
                project: ProjectId::new(),
                anchor: seed.projects[0].id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::NotFound,
        ),
        (
            RequestBody::MoveSession {
                session: SessionId::new(),
                anchor: seed.sessions.top_a.id,
                place: fleet_core::order::Place::Before,
            },
            ErrorCode::NotFound,
        ),
    ];
    for (request, expected) in invalid {
        assert_eq!(code(env.request(request).await), expected);
    }
    Ok(())
}

#[tokio::test]
async fn a_dense_project_move_announces_each_changed_row_once() -> TestResult {
    let (env, seed) = Box::pin(Env::new()).await?;
    let [first, anchor, moving] = seed.projects.map(|project| project.id);
    env.kernel()
        .deps
        .store
        .write(WriteCmd::SetProjectRanks {
            ranks: vec![(first, 100), (anchor, 101), (moving, 102)],
        })
        .await?;
    let before = list_projects(&env).await?;
    let mut events = env.subscribe_after_head()?;
    assert_eq!(
        env.request(RequestBody::MoveProject {
            project: moving,
            anchor,
            place: fleet_core::order::Place::Before,
        })
        .await?,
        ResponseBody::Ok
    );
    let after = list_projects(&env).await?;
    assert_eq!(
        after.iter().map(|row| row.id).collect::<Vec<_>>(),
        [first, moving, anchor]
    );
    let mut changed: std::collections::HashMap<_, _> = after
        .into_iter()
        .filter(|row| {
            before
                .iter()
                .any(|old| old.id == row.id && old.rank != row.rank)
        })
        .map(|row| (row.id, row))
        .collect();
    assert!(changed.len() > 1, "the dense gap must force a rebalance");
    let deadline = tokio::time::Instant::now() + WAIT;
    while !changed.is_empty() {
        let delivery = tokio::time::timeout_at(deadline, events.next()).await?;
        match delivery {
            Some(Delivery::Event(event)) => {
                let EventBody::ProjectUpserted(row) = &*event.body else {
                    return Err(format!("unexpected rebalance event: {:?}", event.body).into());
                };
                let expected = changed
                    .remove(&row.id)
                    .ok_or("duplicate or unchanged project was announced")?;
                assert_eq!(*row, expected);
            }
            other => return Err(format!("unexpected delivery: {other:?}").into()),
        }
    }
    assert!(
        tokio::time::timeout(QUIET, events.next()).await.is_err(),
        "a rebalance must not announce extra rows"
    );
    Ok(())
}
