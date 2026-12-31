//! Worktree group lifecycle contracts through public dispatch, with real git
//! projects and independent store/cache/event observations.

#![expect(
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::group::{GroupColor, GroupPosition, TopBlock};
use fleet_core::model::{Project, ProjectSource, Worktree, WorktreeState};
use fleet_core::order::Place;
use fleet_core::{OperationId, ProjectId, WorktreeGroupId, WorktreeId};
use fleet_daemon::bus::{Delivery, Subscription};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError, ServiceResult};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::{EventBody, SubscriptionFilter};
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::{ResponseBody, WorktreeGroupEntry};
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const WAIT: Duration = super::common::EVENT_WAIT;

fn git(dir: &Path, args: &[&str]) -> TestResult<String> {
    let output = crate::git_cmd()
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
        ])
        .args(args)
        .current_dir(dir)
        .output()?;
    if !output.status.success() {
        return Err(format!(
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn make_repo(path: &Path) -> TestResult {
    std::fs::create_dir_all(path)?;
    git(path, &["init", "-q", "-b", "main"])?;
    std::fs::write(path.join("README"), "worktree groups\n")?;
    git(path, &["add", "."])?;
    git(path, &["commit", "-q", "-m", "initial"])?;
    Ok(())
}

fn config(git_bin: Option<PathBuf>) -> DaemonConfig {
    DaemonConfig {
        fetch_interval: Duration::from_hours(24),
        canopy_roots: Some(Vec::new()),
        git_bin,
        ..DaemonConfig::default()
    }
}

async fn open(paths: &Paths, git_bin: Option<PathBuf>) -> TestResult<Arc<Kernel>> {
    let drivers = DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default())));
    Ok(fleet_daemon::test_support::open(
        paths.clone(),
        config(git_bin),
        drivers,
        Supervisor::default(),
    )
    .await?)
}

struct Env {
    _tmp: TempDir,
    root: PathBuf,
    paths: Paths,
    git_bin: Option<PathBuf>,
    kernel: Arc<Kernel>,
    repo: PathBuf,
    wt_a: PathBuf,
    wt_b: PathBuf,
}

impl Env {
    async fn new() -> TestResult<Self> {
        Self::with_git_bin(None).await
    }

    async fn with_git_bin(git_bin: Option<PathBuf>) -> TestResult<Self> {
        #[cfg(unix)]
        let tmp = tempfile::tempdir_in("/tmp")?;
        #[cfg(windows)]
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        #[cfg(windows)]
        let root = root
            .to_str()
            .and_then(|s| s.strip_prefix(r"\\?\"))
            .filter(|s| s.as_bytes().get(1) == Some(&b':'))
            .map_or(root.clone(), PathBuf::from);
        let repo = root.join("source").join("repo");
        make_repo(&repo)?;
        let wt_a = root.join("source").join("repo-a");
        let wt_b = root.join("source").join("repo-b");
        for (path, branch) in [(&wt_a, "feature-a"), (&wt_b, "feature-b")] {
            let path = path.to_str().ok_or("worktree path is not UTF-8")?;
            git(&repo, &["worktree", "add", "-q", "-b", branch, path])?;
        }
        let paths = Paths::new(root.join("fleet"));
        let kernel = open(&paths, git_bin.clone()).await?;
        Ok(Self {
            _tmp: tmp,
            root,
            paths,
            git_bin,
            kernel,
            repo,
            wt_a,
            wt_b,
        })
    }

    async fn restart(&mut self) -> TestResult {
        self.kernel.shutdown().await;
        self.kernel = open(&self.paths, self.git_bin.clone()).await?;
        Ok(())
    }

    async fn add_project(&self) -> TestResult<Project> {
        self.add_project_at(&self.repo).await
    }

    async fn add_project_at(&self, path: &Path) -> TestResult<Project> {
        Ok(self
            .kernel
            .projects
            .add(
                &RequestCtx::internal(),
                None,
                ProjectSource::Local {
                    path: path.to_owned(),
                },
                None,
            )
            .await?)
    }

    async fn attach(&self, project: ProjectId, path: &Path) -> TestResult<Worktree> {
        Ok(self
            .kernel
            .worktrees
            .attach(&RequestCtx::internal(), project, path.to_owned(), None)
            .await?
            .worktree)
    }

    async fn attach_pair(&self, project: ProjectId) -> TestResult<(Worktree, Worktree)> {
        Ok((
            self.attach(project, &self.wt_a).await?,
            self.attach(project, &self.wt_b).await?,
        ))
    }

    async fn dispatch(&self, body: RequestBody) -> ServiceResult<ResponseBody> {
        self.kernel.handle(&RequestCtx::internal(), body).await
    }

    fn subscribe(&self) -> Subscription {
        self.kernel
            .bus()
            .subscribe(SubscriptionFilter::default(), None)
            .expect("subscribe")
    }

    async fn stored_worktree(&self, id: WorktreeId) -> TestResult<Option<Worktree>> {
        Ok(self
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await?)
    }

    async fn stored_group(
        &self,
        id: WorktreeGroupId,
    ) -> TestResult<Option<fleet_core::group::WorktreeGroup>> {
        Ok(self
            .kernel
            .deps
            .store
            .read(move |conn| fleet_store::worktree_groups::get(conn, id))
            .await?)
    }
}

async fn next_body(subscription: &mut Subscription) -> TestResult<EventBody> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let delivery = tokio::time::timeout_at(deadline, subscription.next())
            .await
            .map_err(|_| "timed out waiting for a daemon event")?;
        match delivery {
            Some(Delivery::Event(event))
                if matches!(
                    &*event.body,
                    EventBody::WorktreeStatus { .. } | EventBody::WorktreePullRequest { .. }
                ) => {}
            Some(Delivery::Event(event)) => return Ok((*event.body).clone()),
            Some(Delivery::Deltas { .. }) => {}
            Some(Delivery::Lagged) => return Err("event subscription lagged".into()),
            None => return Err("event bus closed".into()),
        }
    }
}

async fn expect_group_upsert(
    subscription: &mut Subscription,
    id: WorktreeGroupId,
) -> TestResult<fleet_core::group::WorktreeGroup> {
    loop {
        if let EventBody::WorktreeGroupUpserted(group) = next_body(subscription).await?
            && group.id == id
        {
            return Ok(group);
        }
    }
}

async fn expect_group_removed(subscription: &mut Subscription, id: WorktreeGroupId) -> TestResult {
    loop {
        if matches!(next_body(subscription).await?, EventBody::WorktreeGroupRemoved { id: seen, .. } if seen == id)
        {
            return Ok(());
        }
    }
}

async fn expect_worktree_upsert(
    subscription: &mut Subscription,
    id: WorktreeId,
) -> TestResult<Worktree> {
    loop {
        if let EventBody::WorktreeUpserted(row) = next_body(subscription).await?
            && row.id == id
        {
            return Ok(row);
        }
    }
}

/// A no-op membership request must not replace a worktree row or emit a group
/// event. Ignore status-only updates from the background scanner.
async fn no_membership_event_for(subscription: &mut Subscription, quiet: Duration) -> TestResult {
    let deadline = tokio::time::Instant::now() + quiet;
    loop {
        let delivery = tokio::time::timeout_at(deadline, subscription.next()).await;
        match delivery {
            Err(_) => return Ok(()),
            Ok(Some(Delivery::Event(event))) => {
                if matches!(
                    &*event.body,
                    EventBody::WorktreeGroupUpserted(_)
                        | EventBody::WorktreeGroupRemoved { .. }
                        | EventBody::WorktreeUpserted(_)
                ) {
                    return Err(format!("unexpected membership event: {:?}", event.body).into());
                }
            }
            Ok(Some(Delivery::Deltas { .. })) => {}
            Ok(Some(Delivery::Lagged)) => return Err("event subscription lagged".into()),
            Ok(None) => return Err("event bus closed".into()),
        }
    }
}

async fn membership_events_for(
    subscription: &mut Subscription,
    quiet: Duration,
) -> TestResult<Vec<EventBody>> {
    let deadline = tokio::time::Instant::now() + quiet;
    let mut events = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, subscription.next()).await {
            Err(_) => return Ok(events),
            Ok(Some(Delivery::Event(event))) => {
                if matches!(
                    &*event.body,
                    EventBody::WorktreeGroupUpserted(_)
                        | EventBody::WorktreeGroupRemoved { .. }
                        | EventBody::WorktreeUpserted(_)
                        | EventBody::WorktreeRemoved { .. }
                ) {
                    events.push((*event.body).clone());
                }
            }
            Ok(Some(Delivery::Deltas { .. })) => {}
            Ok(Some(Delivery::Lagged)) => return Err("event subscription lagged".into()),
            Ok(None) => return Err("event bus closed".into()),
        }
    }
}

fn sql_id(bytes: &[u8]) -> String {
    let mut value = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(value, "{byte:02X}");
    }
    value
}

/// Checks the durable SQL rows and the public cache views against one expected
/// snapshot. The project fixtures in this module stay small enough for one page.
async fn assert_group_state(
    env: &Env,
    project: ProjectId,
    expected_groups: &[(WorktreeGroupId, u32)],
    expected_worktrees: &[(WorktreeId, Option<WorktreeGroupId>)],
) -> TestResult {
    let (stored_groups, stored_worktrees) = env
        .kernel
        .deps
        .store
        .read(move |conn| {
            let project_id = project.as_bytes().to_vec();
            let mut statement = conn.prepare(
                "SELECT id, hex(project_id), label_key, sort_key, created_at, data \
                 FROM worktree_groups WHERE project_id = ?1 ORDER BY id",
            )?;
            let groups = statement
                .query_map([project_id.as_slice()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(statement);

            let mut statement = conn.prepare(
                "SELECT hex(id), group_id, json_extract(data, '$.group') \
                 FROM worktrees WHERE project_id = ?1 ORDER BY id",
            )?;
            let worktrees = statement
                .query_map([project_id.as_slice()], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((groups, worktrees))
        })
        .await?;

    let mut stored_groups = stored_groups
        .into_iter()
        .map(|(id, project_id, label_key, sort_key, created_at, data)| {
            let group: fleet_core::group::WorktreeGroup = serde_json::from_str(&data)?;
            assert_eq!(group.id.to_string(), id, "worktree_groups.id matches data");
            assert_eq!(
                sql_id(group.project_id.as_bytes()),
                project_id,
                "worktree_groups.project_id matches data"
            );
            assert_eq!(
                group.label.key(),
                label_key,
                "worktree_groups.label_key matches data"
            );
            assert_eq!(
                group.rank.unwrap_or(group.created_at.as_millis()),
                sort_key,
                "worktree_groups.sort_key matches data"
            );
            assert_eq!(group.created_at.as_millis(), created_at);
            Ok::<_, serde_json::Error>((id, group))
        })
        .collect::<Result<Vec<_>, _>>()?;
    stored_groups.sort_unstable_by(|left, right| left.0.cmp(&right.0));

    let mut expected_group_ids = expected_groups
        .iter()
        .map(|(id, _)| id.to_string())
        .collect::<Vec<_>>();
    expected_group_ids.sort_unstable();
    assert_eq!(
        stored_groups
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>(),
        expected_group_ids,
        "worktree_groups SQL rows"
    );

    let mut actual_worktrees = stored_worktrees
        .into_iter()
        .map(|(id, group_id, json_group)| {
            assert_eq!(
                group_id, json_group,
                "worktrees.group_id and $.group agree for {id}"
            );
            (id, group_id)
        })
        .collect::<Vec<_>>();
    let mut expected_worktree_memberships = expected_worktrees
        .iter()
        .map(|(id, group)| (sql_id(id.as_bytes()), group.map(|group| group.to_string())))
        .collect::<Vec<_>>();
    actual_worktrees.sort_unstable();
    expected_worktree_memberships.sort_unstable();
    assert_eq!(
        actual_worktrees, expected_worktree_memberships,
        "worktrees.group_id / $.group SQL rows"
    );

    let mut cache_groups = env
        .kernel
        .worktrees
        .list_worktree_groups(project)
        .await?
        .into_iter()
        .map(|entry| (entry.group.id.to_string(), entry.group, entry.worktrees))
        .collect::<Vec<_>>();
    cache_groups.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    let expected_group_counts = {
        let mut counts = expected_groups
            .iter()
            .map(|(id, count)| (id.to_string(), *count))
            .collect::<Vec<_>>();
        counts.sort_unstable();
        counts
    };
    assert_eq!(
        cache_groups
            .iter()
            .map(|(id, _, count)| (id.clone(), *count))
            .collect::<Vec<_>>(),
        expected_group_counts,
        "list_worktree_groups cache counts"
    );
    assert_eq!(
        stored_groups
            .iter()
            .map(|(_, group)| group.clone())
            .collect::<Vec<_>>(),
        cache_groups
            .iter()
            .map(|(_, group, _)| group.clone())
            .collect::<Vec<_>>(),
        "worktree_groups SQL data matches cache groups"
    );

    let page = env
        .kernel
        .worktrees
        .list(Some(project), PageRequest::default())
        .await?;
    assert!(page.next.is_none(), "fixture worktrees fit on one page");
    let mut cache_worktrees = page
        .items
        .into_iter()
        .map(|entry| (entry.worktree.id.to_string(), entry.worktree.group))
        .collect::<Vec<_>>();
    let mut expected_cache_worktrees = expected_worktrees
        .iter()
        .map(|(id, group)| (id.to_string(), *group))
        .collect::<Vec<_>>();
    cache_worktrees.sort_unstable();
    expected_cache_worktrees.sort_unstable();
    assert_eq!(
        cache_worktrees, expected_cache_worktrees,
        "list_worktrees cache membership"
    );
    Ok(())
}

async fn groups(env: &Env, project: ProjectId) -> TestResult<Vec<WorktreeGroupEntry>> {
    match env
        .dispatch(RequestBody::ListWorktreeGroups { project })
        .await?
    {
        ResponseBody::WorktreeGroups(groups) => Ok(groups),
        other => Err(format!("expected worktree groups, got {other:?}").into()),
    }
}

async fn update_group(
    env: &Env,
    project: ProjectId,
    group: impl Into<String>,
    label: Option<String>,
    color: Option<GroupColor>,
    retain: Option<bool>,
) -> ServiceResult<fleet_core::group::WorktreeGroup> {
    match env
        .dispatch(RequestBody::UpdateWorktreeGroup {
            project,
            group: group.into(),
            label,
            color,
            retain,
        })
        .await?
    {
        ResponseBody::WorktreeGroup(group) => Ok(group),
        other => unreachable!("unexpected update-worktree-group response: {other:?}"),
    }
}

fn assert_error(error: &ServiceError, code: ErrorCode) {
    assert_eq!(error.code, code, "{error}");
}

#[tokio::test]
async fn set_creates_moves_and_ungroups_with_durable_cache_and_event_state() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let (a, _) = env.attach_pair(project.id).await?;
    let mut events = env.subscribe();

    let created = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: a.id,
            group: Some("  Build   Queue ".into()),
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(created) = created else {
        panic!("expected worktree response, got {created:?}");
    };
    let first_group_id = created.worktree.group.expect("created group membership");
    let first = groups(&env, project.id).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].group.id, first_group_id);
    assert_eq!(first[0].group.label.as_str(), "Build Queue");
    assert_eq!(first[0].group.color, GroupColor::PALETTE[0]);
    assert_eq!(first[0].group.rank, Some(a.order_key().0));
    assert_eq!(first[0].worktrees, 1);
    assert_eq!(
        env.stored_group(first_group_id).await?,
        Some(first[0].group.clone())
    );
    assert_eq!(
        env.kernel.worktrees.get(a.id).await?.group,
        Some(first_group_id)
    );
    assert_eq!(
        env.stored_worktree(a.id).await?.unwrap().group,
        Some(first_group_id)
    );
    let cached_page = env
        .kernel
        .worktrees
        .list(Some(project.id), PageRequest::default())
        .await?;
    assert_eq!(
        cached_page
            .items
            .iter()
            .find(|entry| entry.worktree.id == a.id)
            .unwrap()
            .worktree
            .group,
        Some(first_group_id)
    );
    assert_eq!(
        expect_group_upsert(&mut events, first_group_id).await?,
        first[0].group
    );
    assert_eq!(
        expect_worktree_upsert(&mut events, a.id).await?.group,
        Some(first_group_id)
    );

    let moved = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: a.id,
            group: Some("Review Queue".into()),
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(moved) = moved else {
        panic!("expected worktree response, got {moved:?}");
    };
    let second_group_id = moved.worktree.group.expect("destination group membership");
    assert_ne!(first_group_id, second_group_id);
    let second = groups(&env, project.id).await?;
    assert_eq!(second.len(), 1, "the non-retained source group is deleted");
    assert_eq!(second[0].group.id, second_group_id);
    assert_eq!(second[0].group.color, GroupColor::PALETTE[1]);
    assert_eq!(second[0].group.rank, Some(a.order_key().0));
    assert_eq!(env.stored_group(first_group_id).await?, None);
    assert_eq!(
        env.stored_group(second_group_id).await?,
        Some(second[0].group.clone())
    );
    assert_eq!(
        expect_group_upsert(&mut events, second_group_id).await?,
        second[0].group
    );
    assert_eq!(
        expect_worktree_upsert(&mut events, a.id).await?.group,
        Some(second_group_id)
    );
    expect_group_removed(&mut events, first_group_id).await?;

    let ungrouped = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: a.id,
            group: None,
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(ungrouped) = ungrouped else {
        panic!("expected worktree response, got {ungrouped:?}");
    };
    assert_eq!(ungrouped.worktree.group, None);
    assert_eq!(env.kernel.worktrees.get(a.id).await?.group, None);
    assert_eq!(env.stored_worktree(a.id).await?.unwrap().group, None);
    assert_eq!(
        groups(&env, project.id).await?,
        Vec::<WorktreeGroupEntry>::new()
    );
    assert_eq!(expect_worktree_upsert(&mut events, a.id).await?.group, None);
    expect_group_removed(&mut events, second_group_id).await?;
    Ok(())
}

#[tokio::test]
async fn retained_last_leave_and_boot_counts_survive_restart() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let (a, b) = env.attach_pair(project.id).await?;
    let retained = update_group(&env, project.id, "Keep", None, None, Some(true)).await?;
    let mut events = env.subscribe();

    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: a.id,
        group: Some(retained.id.to_string()),
        position: None,
    })
    .await?;
    assert_eq!(
        expect_worktree_upsert(&mut events, a.id).await?.group,
        Some(retained.id)
    );
    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: a.id,
        group: None,
        position: None,
    })
    .await?;
    assert_eq!(expect_worktree_upsert(&mut events, a.id).await?.group, None);
    assert_eq!(groups(&env, project.id).await?[0].worktrees, 0);
    assert_eq!(env.stored_group(retained.id).await?, Some(retained.clone()));

    let nonempty = update_group(&env, project.id, "Nonempty", None, None, None).await?;
    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: b.id,
        group: Some(nonempty.id.to_string()),
        position: None,
    })
    .await?;
    expect_group_upsert(&mut events, nonempty.id).await?;
    assert_eq!(
        expect_worktree_upsert(&mut events, b.id).await?.group,
        Some(nonempty.id)
    );
    drop(events);

    env.restart().await?;
    let restored = groups(&env, project.id).await?;
    assert_eq!(restored.len(), 2);
    assert_eq!(
        restored
            .iter()
            .find(|entry| entry.group.id == retained.id)
            .unwrap()
            .worktrees,
        0,
        "boot restores the retained empty group"
    );
    assert_eq!(
        restored
            .iter()
            .find(|entry| entry.group.id == nonempty.id)
            .unwrap()
            .worktrees,
        1,
        "boot restores member counts"
    );
    assert_eq!(env.stored_group(retained.id).await?, Some(retained.clone()));

    let mut events = env.subscribe();
    let post_change = update_group(
        &env,
        project.id,
        retained.id.to_string(),
        None,
        None,
        Some(false),
    )
    .await?;
    assert!(
        !post_change.retain,
        "the response describes the post-change group"
    );
    assert_eq!(env.stored_group(retained.id).await?, None);
    expect_group_removed(&mut events, retained.id).await?;
    assert_eq!(
        env.kernel
            .worktrees
            .list_worktree_groups(project.id)
            .await?
            .len(),
        1,
        "the nonempty group remains"
    );

    let default_empty = update_group(&env, project.id, "Default empty", None, None, None).await?;
    let post_change = update_group(
        &env,
        project.id,
        default_empty.id.to_string(),
        None,
        None,
        Some(false),
    )
    .await?;
    assert!(!post_change.retain);
    assert_eq!(env.stored_group(default_empty.id).await?, None);
    expect_group_removed(&mut events, default_empty.id).await?;
    Ok(())
}

#[tokio::test]
async fn create_worktree_group_is_auto_created_and_remove_deletes_the_last_member_group()
-> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let mut events = env.subscribe();

    let created = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: None,
            group: Some("Disposable".into()),
        })
        .await?;
    let ResponseBody::Worktree(created) = created else {
        panic!("expected worktree response, got {created:?}");
    };
    assert!(matches!(created.worktree.state, WorktreeState::Ready));
    let group_id = created
        .worktree
        .group
        .expect("create_worktree.group membership");
    let group = env
        .stored_group(group_id)
        .await?
        .expect("auto-created group row");
    assert_eq!(group.color, GroupColor::PALETTE[0]);
    assert_eq!(group.rank, Some(created.worktree.order_key().0));
    assert_eq!(groups(&env, project.id).await?[0].worktrees, 1);
    assert_eq!(expect_group_upsert(&mut events, group_id).await?, group);
    let creating = expect_worktree_upsert(&mut events, created.worktree.id).await?;
    assert!(matches!(creating.state, WorktreeState::Creating { .. }));
    assert_eq!(creating.group, Some(group_id));
    let ready = expect_worktree_upsert(&mut events, created.worktree.id).await?;
    assert!(matches!(ready.state, WorktreeState::Ready));
    assert_eq!(ready.group, Some(group_id));

    let removed = env
        .dispatch(RequestBody::RemoveWorktree {
            id: created.worktree.id,
            force: true,
        })
        .await?;
    assert!(matches!(removed, ResponseBody::Ok));
    loop {
        if let EventBody::WorktreeUpserted(row) = next_body(&mut events).await?
            && row.id == created.worktree.id
        {
            assert!(matches!(row.state, WorktreeState::Removing { .. }));
            break;
        }
    }
    loop {
        if matches!(next_body(&mut events).await?, EventBody::WorktreeRemoved { id, .. } if id == created.worktree.id)
        {
            break;
        }
    }
    expect_group_removed(&mut events, group_id).await?;
    assert_eq!(env.stored_worktree(created.worktree.id).await?, None);
    assert_eq!(env.stored_group(group_id).await?, None);
    assert_eq!(
        groups(&env, project.id).await?,
        Vec::<WorktreeGroupEntry>::new()
    );
    Ok(())
}

#[tokio::test]
async fn rename_recolor_conflicts_and_bulk_ungroup_have_ordered_contracts() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let (a, b) = env.attach_pair(project.id).await?;
    let alpha = update_group(&env, project.id, "Alpha", None, None, None).await?;
    let beta = update_group(&env, project.id, "Beta", None, None, None).await?;
    let mut events = env.subscribe();

    let renamed = update_group(
        &env,
        project.id,
        alpha.id.to_string(),
        Some("aLPHa".into()),
        Some(GroupColor::Categorical2),
        None,
    )
    .await?;
    assert_eq!(renamed.id, alpha.id);
    assert_eq!(
        renamed.label.as_str(),
        "aLPHa",
        "case-only rename is accepted"
    );
    assert_eq!(renamed.color, GroupColor::Categorical2);
    assert_eq!(expect_group_upsert(&mut events, alpha.id).await?, renamed);

    let collision = update_group(
        &env,
        project.id,
        alpha.id.to_string(),
        Some("Beta".into()),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert_error(&collision, ErrorCode::Conflict);
    let missing_rename = update_group(
        &env,
        project.id,
        "Missing",
        Some("Renamed Missing".into()),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert_error(&missing_rename, ErrorCode::NotFound);
    no_membership_event_for(&mut events, Duration::from_millis(150)).await?;

    for worktree in [&a, &b] {
        let response = env
            .dispatch(RequestBody::SetWorktreeGroup {
                worktree: worktree.id,
                group: Some(alpha.id.to_string()),
                position: None,
            })
            .await?;
        assert!(matches!(response, ResponseBody::Worktree(_)));
        assert_eq!(
            expect_worktree_upsert(&mut events, worktree.id)
                .await?
                .group,
            Some(alpha.id)
        );
    }
    let conflict = env
        .dispatch(RequestBody::RemoveWorktreeGroup {
            project: project.id,
            group: alpha.id.to_string(),
            ungroup: false,
        })
        .await
        .unwrap_err();
    assert_error(&conflict, ErrorCode::Conflict);
    assert!(conflict.message.contains("2 worktrees"), "{conflict}");
    no_membership_event_for(&mut events, Duration::from_millis(150)).await?;

    let removed = env
        .dispatch(RequestBody::RemoveWorktreeGroup {
            project: project.id,
            group: alpha.id.to_string(),
            ungroup: true,
        })
        .await?;
    assert!(matches!(removed, ResponseBody::Ok));
    let mut expected = vec![a, b];
    expected.sort_unstable_by_key(|row| (row.order_key().0, TopBlock::Worktree(row.id).tiebreak()));
    for worktree in expected {
        assert_eq!(
            expect_worktree_upsert(&mut events, worktree.id)
                .await?
                .group,
            None,
            "each member is cleared before the group removal"
        );
        assert_eq!(env.kernel.worktrees.get(worktree.id).await?.group, None);
        assert_eq!(env.stored_worktree(worktree.id).await?.unwrap().group, None);
    }
    expect_group_removed(&mut events, alpha.id).await?;
    assert_eq!(env.stored_group(alpha.id).await?, None);
    assert_eq!(env.stored_group(beta.id).await?, Some(beta));
    Ok(())
}

#[tokio::test]
async fn group_positions_and_top_level_moves_persist_order_and_noop_quietly() -> TestResult {
    let env = Env::new().await?;
    let project = env.add_project().await?;
    let (a, b) = env.attach_pair(project.id).await?;
    let mut events = env.subscribe();

    let joined = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: a.id,
            group: Some("Queue".into()),
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(joined) = joined else {
        panic!("expected worktree response, got {joined:?}");
    };
    let group_id = joined.worktree.group.expect("group membership");
    expect_group_upsert(&mut events, group_id).await?;
    expect_worktree_upsert(&mut events, a.id).await?;

    let desired_before = b.order_key() >= a.order_key();
    let requested_side = if desired_before {
        Place::Before
    } else {
        Place::After
    };
    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: b.id,
        group: Some("Queue".into()),
        position: Some(GroupPosition {
            anchor: TopBlock::Worktree(a.id),
            place: requested_side,
        }),
    })
    .await?;
    let b_after_join = env.kernel.worktrees.get(b.id).await?;
    let a_after_join = env.kernel.worktrees.get(a.id).await?;
    assert_eq!(
        b_after_join.order_key() < a_after_join.order_key(),
        desired_before
    );
    assert_eq!(
        env.stored_worktree(b.id).await?.unwrap().rank,
        b_after_join.rank
    );
    assert_eq!(
        expect_worktree_upsert(&mut events, b.id).await?.rank,
        b_after_join.rank
    );

    drop(events);
    let mut same_membership_events = env.subscribe();
    let unchanged = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: b.id,
            group: Some(group_id.to_string()),
            position: None,
        })
        .await?;
    assert!(matches!(unchanged, ResponseBody::Worktree(_)));
    update_group(&env, project.id, group_id.to_string(), None, None, None).await?;
    no_membership_event_for(&mut same_membership_events, Duration::from_millis(150)).await?;

    let mut events = env.subscribe();
    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: b.id,
        group: None,
        position: Some(GroupPosition {
            anchor: TopBlock::Group(group_id),
            place: Place::After,
        }),
    })
    .await?;
    let group = env
        .stored_group(group_id)
        .await?
        .expect("retained member group");
    let b_after_leave = env.kernel.worktrees.get(b.id).await?;
    assert_eq!(b_after_leave.group, None);
    assert!(b_after_leave.order_key().0 > group.rank.unwrap());
    assert_eq!(
        env.stored_worktree(b.id).await?.unwrap().rank,
        b_after_leave.rank
    );
    assert_eq!(
        expect_worktree_upsert(&mut events, b.id).await?.rank,
        b_after_leave.rank
    );

    let other = update_group(&env, project.id, "Other", None, None, None).await?;
    expect_group_upsert(&mut events, other.id).await?;
    env.dispatch(RequestBody::MoveWorktreeGroup {
        group: group_id,
        anchor: TopBlock::Group(other.id),
        place: Place::After,
    })
    .await?;
    let ordered = groups(&env, project.id).await?;
    assert_eq!(
        ordered
            .iter()
            .map(|entry| entry.group.id)
            .collect::<Vec<_>>(),
        vec![other.id, group_id]
    );
    let moved_group = env.stored_group(group_id).await?.unwrap();
    assert_eq!(
        env.kernel
            .worktrees
            .list_worktree_groups(project.id)
            .await?[1]
            .group,
        moved_group
    );

    drop(events);
    let mut no_op_events = env.subscribe();
    let no_op = env
        .dispatch(RequestBody::MoveWorktreeGroup {
            group: group_id,
            anchor: TopBlock::Group(other.id),
            place: Place::After,
        })
        .await?;
    assert!(matches!(no_op, ResponseBody::Ok));
    no_membership_event_for(&mut no_op_events, Duration::from_millis(150)).await?;
    Ok(())
}

#[tokio::test]
async fn group_validation_rejects_unknown_cross_project_invalid_and_over_limit_inputs() -> TestResult
{
    let env = Env::new().await?;
    let first_project = env.add_project().await?;
    let second_repo = env.root.join("source").join("second");
    make_repo(&second_repo)?;
    let second_project = env.add_project_at(&second_repo).await?;
    let (worktree, _) = env.attach_pair(first_project.id).await?;
    let first_group = update_group(&env, first_project.id, "First", None, None, None).await?;
    let second_group = update_group(&env, second_project.id, "Second", None, None, None).await?;

    let cross_project = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: worktree.id,
            group: Some(second_group.id.to_string()),
            position: None,
        })
        .await
        .unwrap_err();
    assert_error(&cross_project, ErrorCode::NotFound);
    let unknown = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: worktree.id,
            group: Some(WorktreeGroupId::new().to_string()),
            position: None,
        })
        .await
        .unwrap_err();
    assert_error(&unknown, ErrorCode::NotFound);
    let wrong_owner = env
        .dispatch(RequestBody::UpdateWorktreeGroup {
            project: first_project.id,
            group: second_group.id.to_string(),
            label: Some("Wrong project".into()),
            color: None,
            retain: None,
        })
        .await
        .unwrap_err();
    assert_error(&wrong_owner, ErrorCode::NotFound);
    let cross_project_move = env
        .dispatch(RequestBody::MoveWorktreeGroup {
            group: second_group.id,
            anchor: TopBlock::Group(first_group.id),
            place: Place::After,
        })
        .await
        .unwrap_err();
    assert_error(&cross_project_move, ErrorCode::InvalidRequest);

    let too_long = "x".repeat(81);
    for bad_label in ["  ", too_long.as_str(), "bad\u{0000}label"] {
        let error = env
            .dispatch(RequestBody::SetWorktreeGroup {
                worktree: worktree.id,
                group: Some(bad_label.to_owned()),
                position: None,
            })
            .await
            .unwrap_err();
        assert_error(&error, ErrorCode::InvalidRequest);
    }
    let unknown_color = update_group(
        &env,
        first_project.id,
        "Color check",
        None,
        Some(GroupColor::Unknown),
        None,
    )
    .await
    .unwrap_err();
    assert_error(&unknown_color, ErrorCode::InvalidRequest);

    for index in 0..98 {
        let label = format!("Cap {index:03}");
        update_group(&env, first_project.id, label, None, None, None).await?;
    }
    assert_eq!(groups(&env, first_project.id).await?.len(), 99);
    let hundredth = update_group(&env, first_project.id, "Cap 098", None, None, None).await?;
    assert_eq!(groups(&env, first_project.id).await?.len(), 100);
    assert_eq!(env.stored_group(hundredth.id).await?, Some(hundredth));
    let over_limit = update_group(&env, first_project.id, "Cap 099", None, None, None)
        .await
        .unwrap_err();
    assert_error(&over_limit, ErrorCode::InvalidRequest);
    Ok(())
}

#[tokio::test]
async fn detach_leaves_non_retained_group_and_persists_removal_across_restart() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let (detached, remaining) = env.attach_pair(project.id).await?;
    let joined = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: detached.id,
            group: Some("Detach me".into()),
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(joined) = joined else {
        panic!("expected worktree response, got {joined:?}");
    };
    let group_id = joined.worktree.group.expect("group membership");
    let mut events = env.subscribe();

    assert!(matches!(
        env.dispatch(RequestBody::DetachWorktree {
            id: detached.id,
            force: false,
        })
        .await?,
        ResponseBody::Ok
    ));
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    assert!(
        observed.iter().any(
            |event| matches!(event, EventBody::WorktreeRemoved { id, .. } if *id == detached.id)
        ),
        "detach publishes removal of the tracked row: {observed:?}"
    );
    assert!(
        observed.iter().any(
            |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id)
        ),
        "detach publishes removal of its last-member group: {observed:?}"
    );
    assert_eq!(env.stored_worktree(detached.id).await?, None);
    assert_group_state(&env, project.id, &[], &[(remaining.id, None)]).await?;

    env.restart().await?;
    assert_eq!(env.stored_worktree(detached.id).await?, None);
    assert_group_state(&env, project.id, &[], &[(remaining.id, None)]).await?;
    Ok(())
}

// Worktree reuse returns Unsupported on Windows.
#[cfg(unix)]
#[tokio::test]
async fn reuse_retires_grouped_worktree_and_new_row_is_ungrouped_after_restart() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let created = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: None,
            group: Some("Reusable".into()),
        })
        .await?;
    let ResponseBody::Worktree(old) = created else {
        panic!("expected worktree response, got {created:?}");
    };
    let old = old.worktree;
    let group_id = old.group.expect("created worktree is grouped");
    assert!(matches!(
        env.dispatch(RequestBody::RecycleWorktree {
            id: old.id,
            recyclable: true,
            force: false,
        })
        .await?,
        ResponseBody::Worktree(_)
    ));
    let mut events = env.subscribe();

    let reused = env
        .dispatch(RequestBody::ReuseWorktree {
            project: project.id,
            worktree: Some(old.id),
            base_ref: None,
            branch: Some("reuse-retired-row".into()),
            label: None,
            create_if_none: false,
            force: false,
        })
        .await?;
    let ResponseBody::Worktree(reused) = reused else {
        panic!("expected reused worktree response, got {reused:?}");
    };
    assert_ne!(reused.worktree.id, old.id);
    assert_eq!(reused.worktree.path, old.path);
    assert_eq!(reused.worktree.group, None);
    assert_eq!(env.stored_worktree(old.id).await?, None);

    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    assert!(
        observed
            .iter()
            .any(|event| matches!(event, EventBody::WorktreeRemoved { id, .. } if *id == old.id)),
        "reuse publishes retirement of the old row: {observed:?}"
    );
    assert!(
        observed.iter().any(
            |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id)
        ),
        "reuse removes the old non-retained group: {observed:?}"
    );
    assert!(
        observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeUpserted(row)
                if row.id == reused.worktree.id && row.group.is_none()
        )),
        "reuse publishes the new ungrouped row: {observed:?}"
    );
    assert_group_state(&env, project.id, &[], &[(reused.worktree.id, None)]).await?;

    env.restart().await?;
    assert_eq!(env.stored_worktree(old.id).await?, None);
    assert_eq!(
        env.kernel.worktrees.get(reused.worktree.id).await?.group,
        None
    );
    assert_group_state(&env, project.id, &[], &[(reused.worktree.id, None)]).await?;
    Ok(())
}

#[tokio::test]
async fn request_error_create_with_group_leaves_no_group_or_membership() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let created = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: Some("already-used".into()),
            group: None,
        })
        .await?;
    let ResponseBody::Worktree(existing) = created else {
        panic!("expected worktree response, got {created:?}");
    };
    let mut events = env.subscribe();

    let error = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: Some("already-used".into()),
            group: Some("Rejected request".into()),
        })
        .await
        .unwrap_err();
    assert_error(&error, ErrorCode::Conflict);
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    let attempted_group = observed.iter().find_map(|event| match event {
        EventBody::WorktreeGroupUpserted(group) if group.label.as_str() == "Rejected request" => {
            Some(group.id)
        }
        _ => None,
    });
    if let Some(group_id) = attempted_group {
        assert!(
            observed.iter().any(
                |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id)
            ),
            "request-error rollback removes the transient group: {observed:?}"
        );
    }
    assert_group_state(&env, project.id, &[], &[(existing.worktree.id, None)]).await?;

    env.restart().await?;
    assert_group_state(&env, project.id, &[], &[(existing.worktree.id, None)]).await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn operational_create_failure_leaves_failed_row_ungrouped_and_deletes_group() -> TestResult {
    let shim_dir = tempfile::tempdir_in("/tmp")?;
    let shim_root = shim_dir.path().canonicalize()?;
    let git_bin = install_failing_git(&shim_root)?;
    let mut env = Env::with_git_bin(Some(git_bin)).await?;
    let project = env.add_project().await?;
    let mut events = env.subscribe();

    let error = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: None,
            group: Some("Checkout failure".into()),
        })
        .await
        .unwrap_err();
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    let creating = observed.iter().find_map(|event| match event {
        EventBody::WorktreeUpserted(row) if matches!(row.state, WorktreeState::Creating { .. }) => {
            Some(row.clone())
        }
        _ => None,
    });
    let failed = observed.iter().find_map(|event| match event {
        EventBody::WorktreeUpserted(row) if matches!(row.state, WorktreeState::Failed { .. }) => {
            Some(row.clone())
        }
        _ => None,
    });
    let group_id = observed.iter().find_map(|event| match event {
        EventBody::WorktreeGroupUpserted(group) if group.label.as_str() == "Checkout failure" => {
            Some(group.id)
        }
        _ => None,
    });
    let creating = creating.ok_or_else(|| format!("missing Creating event: {observed:?}"))?;
    let failed =
        failed.ok_or_else(|| format!("missing Failed event after {error}: {observed:?}"))?;
    let group_id = group_id.ok_or_else(|| format!("missing group-upsert event: {observed:?}"))?;
    assert_eq!(creating.id, failed.id);
    assert_eq!(creating.group, Some(group_id));
    assert_eq!(failed.group, None, "failed row has left its new group");
    assert!(observed.iter().any(
        |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id)
    ));
    assert!(matches!(
        env.kernel.worktrees.get(failed.id).await?.state,
        WorktreeState::Failed { .. }
    ));
    assert_eq!(
        env.stored_worktree(failed.id)
            .await?
            .ok_or("failed worktree row missing")?
            .group,
        None
    );
    assert_group_state(&env, project.id, &[], &[(failed.id, None)]).await?;

    env.restart().await?;
    assert!(matches!(
        env.kernel.worktrees.get(failed.id).await?.state,
        WorktreeState::Failed { .. }
    ));
    assert_group_state(&env, project.id, &[], &[(failed.id, None)]).await?;
    Ok(())
}

#[tokio::test]
async fn interrupted_grouped_create_recovery_leaves_group() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let created = env
        .dispatch(RequestBody::CreateWorktree {
            project: project.id,
            slug: None,
            base_ref: None,
            branch: None,
            group: Some("Interrupted".into()),
        })
        .await?;
    let ResponseBody::Worktree(created) = created else {
        panic!("expected worktree response, got {created:?}");
    };
    let group_id = created.worktree.group.expect("grouped create");
    let creating = Worktree {
        state: WorktreeState::Creating {
            op: OperationId::new(),
        },
        ..created.worktree.clone()
    };
    env.kernel.shutdown().await;
    fleet_store::Store::open(&env.paths.db, fleet_store::StoreConfig::default())?
        .write(fleet_store::WriteCmd::UpsertWorktree(creating.clone()))
        .await?;
    // Retry transient Windows sharing violation (error 32) for at most 5s while
    // post-shutdown git status exits; fail immediately on any other error.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match std::fs::remove_dir_all(&creating.path) {
            Ok(()) => break,
            Err(err) if cfg!(windows) && err.raw_os_error() == Some(32) => {
                let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
                    return Err(err.into());
                };
                tokio::time::sleep(rem.min(Duration::from_millis(25))).await;
                if std::time::Instant::now() >= deadline {
                    return Err(err.into());
                }
            }
            Err(err) => return Err(err.into()),
        }
    }
    env.kernel = open(&env.paths, env.git_bin.clone()).await?;
    let deadline = tokio::time::Instant::now() + WAIT;
    let recovered = loop {
        let current = env.kernel.worktrees.get(creating.id).await?;
        if matches!(current.state, WorktreeState::Failed { .. }) {
            break current;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("interrupted create was not recovered: {current:?}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(matches!(recovered.state, WorktreeState::Failed { .. }));
    assert_eq!(recovered.group, None);
    assert_eq!(env.stored_group(group_id).await?, None);
    assert_group_state(&env, project.id, &[], &[(creating.id, None)]).await?;
    Ok(())
}

#[tokio::test]
async fn update_group_rejects_case_folded_group_id_as_label() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let group = update_group(&env, project.id, "A", None, None, None).await?;
    let mut events = env.subscribe();

    // Its lowercase key is A's id, so it may neither create a group nor be a
    // rename target: either would shadow A's id.
    let id_as_label = group.id.to_string().to_uppercase();
    let error = update_group(&env, project.id, id_as_label.clone(), None, None, None)
        .await
        .unwrap_err();
    assert_error(&error, ErrorCode::InvalidRequest);
    let error = update_group(&env, project.id, "A", Some(id_as_label), None, None)
        .await
        .unwrap_err();
    assert_error(&error, ErrorCode::InvalidRequest);
    no_membership_event_for(&mut events, Duration::from_millis(150)).await?;
    assert_eq!(env.stored_group(group.id).await?, Some(group.clone()));
    assert_group_state(&env, project.id, &[(group.id, 0)], &[]).await?;

    env.restart().await?;
    assert_eq!(env.stored_group(group.id).await?, Some(group.clone()));
    assert_group_state(&env, project.id, &[(group.id, 0)], &[]).await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_group_and_ungroup_of_one_worktree_leave_consistent_state() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let (worktree, other) = env.attach_pair(project.id).await?;
    let mut events = env.subscribe();

    let (grouped, ungrouped) = tokio::join!(
        env.dispatch(RequestBody::SetWorktreeGroup {
            worktree: worktree.id,
            group: Some("Race".into()),
            position: None,
        }),
        env.dispatch(RequestBody::SetWorktreeGroup {
            worktree: worktree.id,
            group: None,
            position: None,
        }),
    );
    let ResponseBody::Worktree(grouped) = grouped? else {
        panic!("expected grouped worktree response");
    };
    assert!(matches!(ungrouped?, ResponseBody::Worktree(_)));
    let group_id = grouped
        .worktree
        .group
        .expect("group request created a group");
    let current = env.kernel.worktrees.get(worktree.id).await?.group;
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    assert!(observed.iter().any(
        |event| matches!(event, EventBody::WorktreeGroupUpserted(group) if group.id == group_id)
    ));
    if current == Some(group_id) {
        assert!(observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeUpserted(row)
                if row.id == worktree.id && row.group == Some(group_id)
        )));
        assert!(!observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id
        )));
        assert_group_state(
            &env,
            project.id,
            &[(group_id, 1)],
            &[(worktree.id, Some(group_id)), (other.id, None)],
        )
        .await?;
    } else {
        assert_eq!(current, None);
        assert!(observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeUpserted(row)
                if row.id == worktree.id && row.group == Some(group_id)
        )));
        assert!(observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeUpserted(row)
                if row.id == worktree.id && row.group.is_none()
        )));
        assert!(observed.iter().any(
            |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id)
        ));
        assert_group_state(
            &env,
            project.id,
            &[],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    }

    env.restart().await?;
    let current = env.kernel.worktrees.get(worktree.id).await?.group;
    if current == Some(group_id) {
        assert_group_state(
            &env,
            project.id,
            &[(group_id, 1)],
            &[(worktree.id, Some(group_id)), (other.id, None)],
        )
        .await?;
    } else {
        assert_eq!(current, None);
        assert_group_state(
            &env,
            project.id,
            &[],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_last_leave_and_retain_leave_one_consistent_group_state() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let (worktree, other) = env.attach_pair(project.id).await?;
    let group = update_group(&env, project.id, "Retain race", None, None, None).await?;
    env.dispatch(RequestBody::SetWorktreeGroup {
        worktree: worktree.id,
        group: Some(group.id.to_string()),
        position: None,
    })
    .await?;
    let mut events = env.subscribe();

    let (leave, retain) = tokio::join!(
        env.dispatch(RequestBody::SetWorktreeGroup {
            worktree: worktree.id,
            group: None,
            position: None,
        }),
        update_group(
            &env,
            project.id,
            group.id.to_string(),
            None,
            None,
            Some(true)
        ),
    );
    assert!(matches!(leave?, ResponseBody::Worktree(_)));
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    let retained = match retain {
        Ok(group) => {
            assert!(group.retain);
            assert!(observed.iter().any(|event| matches!(
                event,
                EventBody::WorktreeGroupUpserted(updated)
                    if updated.id == group.id && updated.retain
            )));
            assert!(!observed.iter().any(|event| matches!(
                event,
                EventBody::WorktreeGroupRemoved { id, .. } if *id == group.id
            )));
            true
        }
        Err(error) => {
            assert_error(&error, ErrorCode::NotFound);
            assert!(observed.iter().any(|event| matches!(
                event,
                EventBody::WorktreeGroupRemoved { id, .. } if *id == group.id
            )));
            false
        }
    };
    assert!(observed.iter().any(|event| matches!(
        event,
        EventBody::WorktreeUpserted(row)
            if row.id == worktree.id && row.group.is_none()
    )));
    if retained {
        assert_group_state(
            &env,
            project.id,
            &[(group.id, 0)],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    } else {
        assert_group_state(
            &env,
            project.id,
            &[],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    }

    env.restart().await?;
    if retained {
        let restored = env
            .stored_group(group.id)
            .await?
            .ok_or("retained group missing")?;
        assert!(restored.retain);
        assert_group_state(
            &env,
            project.id,
            &[(group.id, 0)],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    } else {
        assert_eq!(env.stored_group(group.id).await?, None);
        assert_group_state(
            &env,
            project.id,
            &[],
            &[(worktree.id, None), (other.id, None)],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_group_rename_and_delete_have_one_clean_winner() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let group = update_group(&env, project.id, "Rename race", None, None, None).await?;
    let mut events = env.subscribe();

    let (renamed, removed) = tokio::join!(
        update_group(
            &env,
            project.id,
            group.id.to_string(),
            Some("Renamed race".into()),
            None,
            None,
        ),
        env.dispatch(RequestBody::RemoveWorktreeGroup {
            project: project.id,
            group: group.id.to_string(),
            ungroup: false,
        }),
    );
    assert!(matches!(removed?, ResponseBody::Ok));
    let rename_succeeded = renamed.is_ok();
    match renamed {
        Ok(renamed) => assert_eq!(renamed.label.as_str(), "Renamed race"),
        Err(error) => assert_error(&error, ErrorCode::NotFound),
    }
    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    assert!(observed.iter().any(
        |event| matches!(event, EventBody::WorktreeGroupRemoved { id, .. } if *id == group.id)
    ));
    if rename_succeeded {
        assert!(observed.iter().any(|event| matches!(
            event,
            EventBody::WorktreeGroupUpserted(updated)
                if updated.id == group.id && updated.label.as_str() == "Renamed race"
        )));
    }
    assert_group_state(&env, project.id, &[], &[]).await?;

    env.restart().await?;
    assert_group_state(&env, project.id, &[], &[]).await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_creates_with_same_new_group_label_share_one_group() -> TestResult {
    let mut env = Env::new().await?;
    let project = env.add_project().await?;
    let mut events = env.subscribe();

    let request = || RequestBody::CreateWorktree {
        project: project.id,
        slug: None,
        base_ref: None,
        branch: None,
        group: Some("Concurrent creates".into()),
    };
    let (first, second) = tokio::join!(env.dispatch(request()), env.dispatch(request()));
    let ResponseBody::Worktree(first) = first? else {
        panic!("expected first worktree response");
    };
    let ResponseBody::Worktree(second) = second? else {
        panic!("expected second worktree response");
    };
    assert_ne!(first.worktree.id, second.worktree.id);
    let group_id = first.worktree.group.expect("first create joins group");
    assert_eq!(second.worktree.group, Some(group_id));

    let observed = membership_events_for(&mut events, Duration::from_millis(150)).await?;
    assert!(observed.iter().any(|event| matches!(
        event,
        EventBody::WorktreeGroupUpserted(group) if group.id == group_id
    )));
    for id in [first.worktree.id, second.worktree.id] {
        assert!(
            observed.iter().any(|event| matches!(
                event,
                EventBody::WorktreeUpserted(row) if row.id == id && row.group == Some(group_id)
            )),
            "missing grouped worktree event for {id}: {observed:?}"
        );
    }
    assert!(!observed.iter().any(|event| matches!(
        event,
        EventBody::WorktreeGroupRemoved { id, .. } if *id == group_id
    )));
    let expected = [
        (first.worktree.id, Some(group_id)),
        (second.worktree.id, Some(group_id)),
    ];
    assert_group_state(&env, project.id, &[(group_id, 2)], &expected).await?;

    env.restart().await?;
    assert_group_state(&env, project.id, &[(group_id, 2)], &expected).await?;
    Ok(())
}

#[cfg(unix)]
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(unix)]
fn install_blocking_git(dir: &Path) -> TestResult<(PathBuf, PathBuf, PathBuf, PathBuf)> {
    use std::os::unix::fs::PermissionsExt as _;

    let real_git = std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .map(|entry| entry.join("git"))
        .find(|path| path.is_file())
        .ok_or("no git executable on PATH")?;
    let hold = dir.join("hold-worktree-add");
    let started = dir.join("worktree-add-started");
    let release = dir.join("release-worktree-add");
    let wrapper = dir.join("git-blocking-wrapper");
    let script = format!(
        "#!/bin/sh\n\
         [ \"$1\" = __warm_up__ ] && exit 0\n\
         if [ -f {hold} ]; then\n\
           case \" $* \" in\n\
             *worktree\\ add*) : > {started}; while [ ! -f {release} ]; do /bin/sleep 0.01; done ;;\n\
           esac\n\
         fi\n\
         exec {real_git} \"$@\"\n",
        hold = shell_quote(&hold.display().to_string()),
        started = shell_quote(&started.display().to_string()),
        release = shell_quote(&release.display().to_string()),
        real_git = shell_quote(&real_git.display().to_string()),
    );
    std::fs::write(&wrapper, script)?;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700))?;
    for _ in 0..500 {
        match Command::new(&wrapper).arg("__warm_up__").status() {
            Err(error) if error.raw_os_error() == Some(26) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(status) if status.success() => return Ok((wrapper, hold, started, release)),
            result => return Err(format!("git wrapper did not warm up: {result:?}").into()),
        }
    }
    Err("git wrapper stayed busy for five seconds".into())
}

#[cfg(unix)]
pub(super) fn install_failing_git(dir: &Path) -> TestResult<PathBuf> {
    use std::os::unix::fs::PermissionsExt as _;

    let real_git = std::env::var_os("PATH")
        .into_iter()
        .flat_map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .map(|entry| entry.join("git"))
        .find(|path| path.is_file())
        .ok_or("no git executable on PATH")?;
    let wrapper = dir.join("git-failing-wrapper");
    let script = format!(
        "#!/bin/sh\n\
         [ \"$1\" = __warm_up__ ] && exit 0\n\
         case \" $* \" in\n\
           *worktree\\ add*) echo 'intentional worktree add failure' >&2; exit 42 ;;\n\
         esac\n\
         exec {real_git} \"$@\"\n",
        real_git = shell_quote(&real_git.display().to_string()),
    );
    std::fs::write(&wrapper, script)?;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700))?;
    for _ in 0..500 {
        match Command::new(&wrapper).arg("__warm_up__").status() {
            Err(error) if error.raw_os_error() == Some(26) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(status) if status.success() => return Ok(wrapper),
            result => return Err(format!("failing git wrapper did not warm up: {result:?}").into()),
        }
    }
    Err("failing git wrapper stayed busy for five seconds".into())
}

#[cfg(unix)]
struct ReleaseGate(PathBuf);

#[cfg(unix)]
impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, b"release");
    }
}

#[cfg(unix)]
async fn wait_for_file(path: &Path) -> TestResult {
    let waited = tokio::time::timeout(WAIT, async {
        loop {
            if path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if waited.is_err() {
        return Err(format!("timed out waiting for {}", path.display()).into());
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn bulk_ungroup_during_create_survives_full_row_completion_and_restart() -> TestResult {
    let gate_dir = tempfile::tempdir_in("/tmp")?;
    let gate_root = gate_dir.path().canonicalize()?;
    let (git_bin, hold, started, release) = install_blocking_git(&gate_root)?;
    let env = Env::with_git_bin(Some(git_bin)).await?;
    let project = env.add_project().await?;
    let (existing, _) = env.attach_pair(project.id).await?;
    let grouped = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: existing.id,
            group: Some("In flight".into()),
            position: None,
        })
        .await?;
    let ResponseBody::Worktree(grouped) = grouped else {
        panic!("expected worktree response, got {grouped:?}");
    };
    let group_id = grouped.worktree.group.expect("existing member group");
    let mut events = env.subscribe();

    std::fs::write(&hold, b"block create")?;
    let _release_on_drop = ReleaseGate(release.clone());
    let kernel = Arc::clone(&env.kernel);
    let create = tokio::spawn(async move {
        kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::CreateWorktree {
                    project: project.id,
                    slug: None,
                    base_ref: None,
                    branch: None,
                    group: Some("In flight".into()),
                },
            )
            .await
    });
    wait_for_file(&started).await?;

    let creating = match next_body(&mut events).await? {
        EventBody::WorktreeUpserted(row) if matches!(row.state, WorktreeState::Creating { .. }) => {
            row
        }
        other => return Err(format!("expected Creating upsert, got {other:?}").into()),
    };
    let creating_id = creating.id;
    assert_eq!(creating.group, Some(group_id));
    assert!(matches!(
        env.stored_worktree(creating_id).await?.unwrap().state,
        WorktreeState::Creating { .. }
    ));
    assert_eq!(
        env.kernel.worktrees.get(creating_id).await?.group,
        Some(group_id)
    );

    let busy = env
        .dispatch(RequestBody::SetWorktreeGroup {
            worktree: creating_id,
            group: None,
            position: None,
        })
        .await
        .unwrap_err();
    assert_error(&busy, ErrorCode::Conflict);

    let removed = env
        .dispatch(RequestBody::RemoveWorktreeGroup {
            project: project.id,
            group: group_id.to_string(),
            ungroup: true,
        })
        .await?;
    assert!(matches!(removed, ResponseBody::Ok));
    let mut expected = vec![existing, creating.clone()];
    expected.sort_unstable_by_key(|row| (row.order_key().0, TopBlock::Worktree(row.id).tiebreak()));
    for row in expected {
        let changed = expect_worktree_upsert(&mut events, row.id).await?;
        assert_eq!(changed.group, None, "bulk ungroup clears every member");
        assert_eq!(env.kernel.worktrees.get(row.id).await?.group, None);
        assert_eq!(env.stored_worktree(row.id).await?.unwrap().group, None);
    }
    expect_group_removed(&mut events, group_id).await?;
    assert_eq!(env.stored_group(group_id).await?, None);
    assert_eq!(
        groups(&env, project.id).await?,
        Vec::<WorktreeGroupEntry>::new()
    );

    std::fs::write(&release, b"release create")?;
    let completed = tokio::time::timeout(WAIT, create).await???;
    let ResponseBody::Worktree(completed) = completed else {
        panic!("expected worktree response, got {completed:?}");
    };
    assert!(matches!(completed.worktree.state, WorktreeState::Ready));
    assert_eq!(
        completed.worktree.group, None,
        "completion response preserves the ungroup"
    );
    let completion_event = expect_worktree_upsert(&mut events, creating_id).await?;
    assert!(matches!(completion_event.state, WorktreeState::Ready));
    assert_eq!(
        completion_event.group, None,
        "completion event preserves the ungroup"
    );
    assert_eq!(completion_event, completed.worktree);
    assert_eq!(
        env.kernel.worktrees.get(creating_id).await?,
        completed.worktree
    );
    assert_eq!(
        env.stored_worktree(creating_id).await?,
        Some(completed.worktree)
    );

    env.kernel.shutdown().await;
    let mut env = env;
    env.kernel = open(&env.paths, env.git_bin.clone()).await?;
    assert_eq!(
        groups(&env, project.id).await?,
        Vec::<WorktreeGroupEntry>::new()
    );
    assert_eq!(env.kernel.worktrees.get(creating_id).await?.group, None);
    Ok(())
}

mod socket_support {
    use std::collections::VecDeque;

    use crate::ipc::{IpcStream, connect_paths};
    use fleet_protocol::{
        Auth, ClientCodec, ClientInfo, ClientKind, ClientMessage, Codec, Hello, Proof,
        ProtocolRange, Request, ResponseBody, ServerMessage, auth_proof,
    };
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_util::codec::Framed;

    use super::{Duration, EventBody, RequestBody, SubscriptionFilter, TestResult, WAIT};

    pub(super) struct Client {
        io: Framed<IpcStream, ClientCodec>,
        next_id: u64,
        pending: VecDeque<ServerMessage>,
    }

    impl Client {
        pub(super) async fn connect(
            paths: &super::Paths,
            worktree_groups: bool,
        ) -> TestResult<Self> {
            let stream = connect_paths(paths).await?;
            let mut io = Framed::new(stream, ClientCodec::new(Codec::MessagePack));
            let features = if worktree_groups {
                vec![fleet_protocol::handshake::feature::WORKTREE_GROUPS.into()]
            } else {
                Vec::new()
            };
            io.send(ClientMessage::Hello(Hello {
                protocol: ProtocolRange::CURRENT,
                codec: Codec::MessagePack,
                client: ClientInfo {
                    kind: ClientKind::Cli,
                    name: "worktree-groups-test".into(),
                    version: "0".into(),
                },
                features,
                client_nonce: None,
                session: None,
            }))
            .await?;
            let challenge = match read_raw(&mut io).await? {
                ServerMessage::Challenge(challenge) => challenge,
                other => return Err(format!("expected challenge, got {other:?}").into()),
            };
            let token = std::fs::read_to_string(&paths.token)?;
            io.send(ClientMessage::Auth(Auth {
                proof: Proof(auth_proof(
                    token.trim().as_bytes(),
                    challenge.nonce.as_bytes(),
                )),
                session: None,
                remote: None,
            }))
            .await?;
            match read_raw(&mut io).await? {
                ServerMessage::Welcome(_) => Ok(Self {
                    io,
                    next_id: 1,
                    pending: VecDeque::new(),
                }),
                other => Err(format!("expected welcome, got {other:?}").into()),
            }
        }

        pub(super) async fn subscribe(
            &mut self,
            filter: SubscriptionFilter,
            after: Option<fleet_protocol::Cursor>,
        ) -> TestResult<fleet_protocol::Cursor> {
            match self.call(RequestBody::Subscribe { filter, after }).await? {
                ResponseBody::Subscribed { cursor, .. } => Ok(cursor),
                other => Err(format!("expected subscription, got {other:?}").into()),
            }
        }

        async fn call(&mut self, body: RequestBody) -> TestResult<ResponseBody> {
            let id = self.next_id;
            self.next_id += 1;
            self.io
                .send(ClientMessage::Request(Request::new(id, body)))
                .await?;
            let mut parked = VecDeque::new();
            let result = loop {
                match read_raw(&mut self.io).await? {
                    ServerMessage::Response(response) if response.id == id => {
                        break response.result;
                    }
                    other => parked.push_back(other),
                }
            };
            self.pending.extend(parked);
            Ok(result?)
        }

        pub(super) async fn next_event(&mut self) -> TestResult<fleet_protocol::EventEnvelope> {
            loop {
                match self.read().await? {
                    ServerMessage::Event(event)
                        if matches!(
                            &event.body,
                            EventBody::WorktreeStatus { .. }
                                | EventBody::WorktreePullRequest { .. }
                        ) => {}
                    ServerMessage::Event(event) => return Ok(event),
                    ServerMessage::Deltas(_) => {}
                    other => return Err(format!("expected event, got {other:?}").into()),
                }
            }
        }

        async fn read(&mut self) -> TestResult<ServerMessage> {
            if let Some(message) = self.pending.pop_front() {
                return Ok(message);
            }
            read_raw(&mut self.io).await
        }

        pub(super) async fn no_membership_event_for(&mut self, quiet: Duration) -> TestResult {
            let deadline = tokio::time::Instant::now() + quiet;
            loop {
                match tokio::time::timeout_at(deadline, self.read()).await {
                    Err(_) => return Ok(()),
                    Ok(Ok(ServerMessage::Deltas(_))) => {}
                    Ok(Ok(ServerMessage::Event(event))) => {
                        if matches!(
                            &event.body,
                            EventBody::WorktreeGroupUpserted(_)
                                | EventBody::WorktreeGroupRemoved { .. }
                                | EventBody::WorktreeUpserted(_)
                        ) {
                            return Err(
                                format!("unexpected membership event: {:?}", event.body).into()
                            );
                        }
                    }
                    Ok(Ok(other)) => {
                        return Err(format!("unexpected socket message: {other:?}").into());
                    }
                    Ok(Err(error)) => return Err(error),
                }
            }
        }
    }

    async fn read_raw(io: &mut Framed<IpcStream, ClientCodec>) -> TestResult<ServerMessage> {
        let next = tokio::time::timeout(WAIT, io.next())
            .await
            .map_err(|_| "timed out waiting for the server")?;
        match next {
            Some(Ok(Ok(message))) => Ok(message),
            Some(Ok(Err(error))) => Err(format!("undecodable server message: {error:?}").into()),
            Some(Err(error)) => Err(error.into()),
            None => Err("server connection closed".into()),
        }
    }

    pub(super) fn filter(project: fleet_core::ProjectId) -> SubscriptionFilter {
        SubscriptionFilter {
            projects: vec![project],
            topics: fleet_protocol::Topics {
                sessions: false,
                projects: false,
                worktrees: true,
                session_rows: false,
            },
            ..SubscriptionFilter::default()
        }
    }

    pub(super) fn is_group_upsert(
        event: &fleet_protocol::EventEnvelope,
        id: fleet_core::WorktreeGroupId,
    ) -> bool {
        matches!(&event.body, EventBody::WorktreeGroupUpserted(group) if group.id == id)
    }

    pub(super) fn is_worktree_upsert(
        event: &fleet_protocol::EventEnvelope,
        id: fleet_core::WorktreeId,
    ) -> bool {
        matches!(&event.body, EventBody::WorktreeUpserted(worktree) if worktree.id == id)
    }
}

#[tokio::test]
async fn socket_replay_gates_group_events_and_filters_by_project_scope() -> TestResult {
    use fleet_daemon::server::{Server, ServerOptions};
    use socket_support::Client;

    let env = Env::new().await?;
    let first_project = env.add_project().await?;
    let second_repo = env.root.join("source").join("second");
    make_repo(&second_repo)?;
    let second_project = env.add_project_at(&second_repo).await?;
    let (a, b) = env.attach_pair(first_project.id).await?;
    let server = Server::bind(Arc::clone(&env.kernel), ServerOptions::default()).await?;
    let stop = server.stop_token();
    let server_task = tokio::spawn(server.run());

    let outcome = Box::pin(async {
        let mut checkpoint = Client::connect(&env.paths, true).await?;
        let cursor = checkpoint
            .subscribe(socket_support::filter(first_project.id), None)
            .await?;
        drop(checkpoint);

        let set = env
            .dispatch(RequestBody::SetWorktreeGroup {
                worktree: a.id,
                group: Some("Scoped".into()),
                position: None,
            })
            .await?;
        let ResponseBody::Worktree(grouped) = set else {
            return Err(format!("expected worktree response, got {set:?}").into());
        };
        let group_id = grouped.worktree.group.expect("group created");
        let outside = update_group(&env, second_project.id, "Outside", None, None, None).await?;

        let mut legacy = Client::connect(&env.paths, false).await?;
        let mut capable = Client::connect(&env.paths, true).await?;
        let filter = socket_support::filter(first_project.id);
        legacy.subscribe(filter.clone(), Some(cursor)).await?;
        capable.subscribe(filter, Some(cursor)).await?;

        let first = capable.next_event().await?;
        assert!(
            socket_support::is_group_upsert(&first, group_id),
            "{first:?}"
        );
        let second = capable.next_event().await?;
        assert!(
            socket_support::is_worktree_upsert(&second, a.id),
            "{second:?}"
        );
        let old_client = legacy.next_event().await?;
        assert!(
            socket_support::is_worktree_upsert(&old_client, a.id),
            "{old_client:?}"
        );
        legacy
            .no_membership_event_for(Duration::from_millis(150))
            .await?;
        capable
            .no_membership_event_for(Duration::from_millis(150))
            .await?;

        let recolored = update_group(
            &env,
            first_project.id,
            group_id.to_string(),
            None,
            Some(GroupColor::Categorical3),
            None,
        )
        .await?;
        let live_group = capable.next_event().await?;
        assert!(
            socket_support::is_group_upsert(&live_group, group_id),
            "{live_group:?}"
        );
        assert!(matches!(
            &live_group.body,
            EventBody::WorktreeGroupUpserted(group) if group == &recolored
        ));
        legacy
            .no_membership_event_for(Duration::from_millis(150))
            .await?;

        env.dispatch(RequestBody::SetWorktreeGroup {
            worktree: b.id,
            group: Some(group_id.to_string()),
            position: None,
        })
        .await?;
        let capable_worktree = capable.next_event().await?;
        let legacy_worktree = legacy.next_event().await?;
        assert!(socket_support::is_worktree_upsert(&capable_worktree, b.id));
        assert!(socket_support::is_worktree_upsert(&legacy_worktree, b.id));

        env.dispatch(RequestBody::RemoveWorktreeGroup {
            project: first_project.id,
            group: group_id.to_string(),
            ungroup: true,
        })
        .await?;
        let mut members = [a.id, b.id];
        members.sort_unstable();
        let mut capable_members = Vec::new();
        let mut legacy_members = Vec::new();
        for _ in 0..2 {
            let event = capable.next_event().await?;
            let EventBody::WorktreeUpserted(row) = event.body else {
                return Err(format!("expected member before group removal: {event:?}").into());
            };
            assert_eq!(row.group, None);
            capable_members.push(row.id);
            let event = legacy.next_event().await?;
            let EventBody::WorktreeUpserted(row) = event.body else {
                return Err(format!("legacy client received a group event: {event:?}").into());
            };
            assert_eq!(row.group, None);
            legacy_members.push(row.id);
        }
        capable_members.sort_unstable();
        legacy_members.sort_unstable();
        assert_eq!(capable_members, members);
        assert_eq!(legacy_members, members);
        let removed = capable.next_event().await?;
        assert!(
            matches!(removed.body, EventBody::WorktreeGroupRemoved { id, .. } if id == group_id)
        );
        legacy
            .no_membership_event_for(Duration::from_millis(150))
            .await?;

        update_group(
            &env,
            second_project.id,
            outside.id.to_string(),
            None,
            Some(GroupColor::Categorical4),
            None,
        )
        .await?;
        capable
            .no_membership_event_for(Duration::from_millis(150))
            .await?;
        legacy
            .no_membership_event_for(Duration::from_millis(150))
            .await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await;

    stop.cancel();
    tokio::time::timeout(WAIT, server_task).await???;
    outcome?;
    Ok(())
}
