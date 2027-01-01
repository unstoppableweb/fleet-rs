//! A headless proof of the real pull-request sidebar, tooltip, detail and
//! daemon-status views.
//!
//! Six worktrees arrive without PR data, then receive five PR updates through
//! the same mailbox as the live bridge. The checks below verify that those
//! events populate the model's cached glyph and tooltip, and that hovering the
//! actual glyph hitboxes shows those cached strings. Captures cover dark and
//! light themes, including the GitHub poller's ready, no-token and rejected
//! readouts on Settings > Daemon.

use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context as _, Result, anyhow};
use compact_str::CompactString;
use fleet_client::BuildMatch;
use fleet_core::model::{DiffStats, LineDelta, Project, ProjectSource, ProjectState, Worktree};
use fleet_core::pull_request::{
    ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
};
use fleet_core::{ProjectId, Slug, Timestamp, WorktreeId, WorktreeLabel};
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::{
    DaemonCounters, DaemonStatus, Epoch, EventBody, GithubAuth, GithubStatus, RateLimit,
    WorktreeEntry,
};
use gpui::{px, size};

use super::{HeadlessApp, SHOT_SIZE, expect};
use crate::bridge::{ConnState, DaemonSummary, Update};
use crate::model::{
    DaemonPaths, ExpandDefaults, Model, NodeKey, PrInk, PrefsState, SettingsModel, SettingsSection,
    Snapshot,
};
use crate::prefs::{Locks, Prefs};
use crate::theme::ThemeMode;
use crate::ui::IconName;

const WORKTREE_COUNT: usize = 6;
const DETAIL_HEIGHT: f32 = 1_400.0;
/// In a depth-one row, the real glyph hitbox follows the 16px chevron slot and
/// row gap; this point is inside the sidebar's actual PR glyph hit target.
const PR_GLYPH_X: f32 = 56.0;
const TOOLTIP_AWAY: (f32, f32) = (760.0, 320.0);
const DEMO_HOME: &str = "/Users/example/.fleet";

struct Fixture {
    project: ProjectId,
    worktrees: Vec<WorktreeId>,
    pull_requests: Vec<(WorktreeId, PullRequest)>,
}

struct PullRequestSeed<'a> {
    number: u32,
    title: &'a str,
    state: PullRequestState,
    checks: Option<ChecksState>,
    body: &'a str,
    author: &'a str,
    merge_queue: Option<MergeQueueEntry>,
    updated_at: Timestamp,
}

fn project() -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: "fleet-gui PR status".into(),
        source: ProjectSource::Local {
            path: PathBuf::from("/work/fleet-gui"),
        },
        mirror_path: PathBuf::from("/fleet/repos/fleet-gui.git"),
        default_branch: "main".into(),
        local_repo: Some(PathBuf::from("/work/fleet-gui")),
        state: ProjectState::Ready,
        created_at: Timestamp::now(),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

fn worktree(project: ProjectId, rank: i64, branch: &str, label: &str) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: Some(rank),
        id: WorktreeId::new(),
        project_id: project,
        slug: Slug::generate(),
        branch: branch.into(),
        base_ref: "origin/main".into(),
        path: PathBuf::from(format!("/work/fleet-gui/{}", branch.replace('/', "-"))),
        state: fleet_core::model::WorktreeState::Ready,
        created_at: Timestamp::now(),
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: WorktreeLabel::fit(label),
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn status(branch: &str, index: usize) -> fleet_core::model::WorktreeStatus {
    let offset = u32::try_from(index).unwrap_or(u32::MAX);
    fleet_core::model::WorktreeStatus {
        branch: Some(branch.into()),
        head: Some("5d21a8c3f041".into()),
        upstream: Some("origin/main".into()),
        diff: Some(DiffStats {
            base: "origin/main".into(),
            committed: LineDelta {
                added: offset.saturating_add(3),
                removed: offset.saturating_add(1),
                files: 1,
            },
            uncommitted: LineDelta {
                added: offset.saturating_add(2),
                removed: offset.saturating_add(2),
                files: 1,
            },
            untracked_capped: false,
        }),
        ..fleet_core::model::WorktreeStatus::default()
    }
}

fn pull_request(seed: &PullRequestSeed<'_>) -> PullRequest {
    PullRequest {
        number: seed.number,
        url: format!("https://github.com/acme/fleet-gui/pull/{}", seed.number),
        title: seed.title.to_owned(),
        state: seed.state,
        merge_queue: seed.merge_queue,
        checks: seed.checks,
        body_preview: seed.body.to_owned(),
        author: Some(CompactString::from(seed.author)),
        updated_at: seed.updated_at,
        base_ref: "main".into(),
    }
}

fn fixture() -> (Model, Fixture) {
    let project = project();
    let now = Timestamp::now();
    let queued_body = "Waits for the merge group to finish validating this branch, then merges the reviewed worktree into main with the latest status.";
    let cases = [
        ("pr/no-pr", "Without a PR", None),
        (
            "pr/open",
            "Open",
            Some(pull_request(&PullRequestSeed {
                number: 101,
                title: "Open pull request with pending checks",
                state: PullRequestState::Open,
                checks: Some(ChecksState::Pending),
                body: "Adds safe caching for pull request details.",
                author: "sam",
                merge_queue: None,
                updated_at: Timestamp(now.0.saturating_sub(4 * 60_000)),
            })),
        ),
        (
            "pr/draft",
            "Draft",
            Some(pull_request(&PullRequestSeed {
                number: 102,
                title: "Draft the new worktree settings flow",
                state: PullRequestState::Draft,
                checks: None,
                body: "Explores the settings layout; review is not requested yet.",
                author: "casey",
                merge_queue: None,
                updated_at: Timestamp(now.0.saturating_sub(30 * 60_000)),
            })),
        ),
        (
            "pr/queued",
            "Queued #2",
            Some(pull_request(&PullRequestSeed {
                number: 103,
                title: "Queue the worktree status update after verification",
                state: PullRequestState::Open,
                checks: Some(ChecksState::Pending),
                body: queued_body,
                author: "tay",
                merge_queue: Some(MergeQueueEntry {
                    position: Some(2),
                    phase: MergeQueuePhase::AwaitingChecks,
                    eta_secs: Some(1_200),
                    enqueued_at: Some(Timestamp(now.0.saturating_sub(5 * 60_000))),
                }),
                updated_at: Timestamp(now.0.saturating_sub(2 * 60_000)),
            })),
        ),
        (
            "pr/merged",
            "Merged",
            Some(pull_request(&PullRequestSeed {
                number: 104,
                title: "Cache formatted PR state for each worktree",
                state: PullRequestState::Merged,
                checks: Some(ChecksState::Passing),
                body: "Merged after all required checks passed and the review was approved.",
                author: "jules",
                merge_queue: None,
                updated_at: Timestamp(now.0.saturating_sub(62 * 60_000)),
            })),
        ),
        (
            "pr/closed",
            "Closed",
            Some(pull_request(&PullRequestSeed {
                number: 105,
                title: "Close the worktree status experiment",
                state: PullRequestState::Closed,
                checks: Some(ChecksState::Failing),
                body: "Closed after the required integration check failed.",
                author: "ren",
                merge_queue: None,
                updated_at: Timestamp(now.0.saturating_sub(2 * 60 * 60_000)),
            })),
        ),
    ];

    let mut worktrees = Vec::with_capacity(WORKTREE_COUNT);
    let mut pull_requests = Vec::with_capacity(WORKTREE_COUNT - 1);
    let entries: Vec<WorktreeEntry> = cases
        .into_iter()
        .enumerate()
        .map(|(index, (branch, label, pr))| {
            let worktree = worktree(
                project.id,
                i64::try_from(index).unwrap_or(i64::MAX),
                branch,
                label,
            );
            worktrees.push(worktree.id);
            if let Some(pr) = pr {
                pull_requests.push((worktree.id, pr));
            }
            WorktreeEntry {
                worktree,
                status: Some(status(branch, index)),
                pull_request: None,
                diff_provenance: None,
            }
        })
        .collect();
    let project_id = project.id;
    let model = Model::from_snapshot(
        Snapshot {
            projects: vec![project],
            worktrees: entries,
            sessions: Vec::new(),
        },
        ExpandDefaults::default(),
    );
    (
        model,
        Fixture {
            project: project_id,
            worktrees,
            pull_requests,
        },
    )
}

fn app_with_events(viewport: (f32, f32), theme: ThemeMode) -> Result<(HeadlessApp, Fixture)> {
    let (model, fixture) = fixture();
    let mut app = HeadlessApp::new(size(px(viewport.0), px(viewport.1)), theme, model)?;
    let mut updates: Vec<Update> = fixture
        .pull_requests
        .iter()
        .map(|(id, pr)| {
            Update::Event(EventBody::WorktreePullRequest {
                id: *id,
                project: fixture.project,
                pull_request: Some(Box::new(pr.clone())),
            })
        })
        .collect();
    app.push(&mut updates);
    app.settle();
    verify_fixture(&mut app, &fixture)?;
    Ok((app, fixture))
}

fn verify_fixture(app: &mut HeadlessApp, fixture: &Fixture) -> Result<()> {
    let applied = app.with_state(|state, _| state.events_applied);
    expect(
        applied == u64::try_from(WORKTREE_COUNT - 1).unwrap_or(u64::MAX),
        &format!("the five PR update events applied; got {applied}"),
    )?;
    expect(
        app.rows() == WORKTREE_COUNT + 1,
        "the overview contains its project and all six worktree rows",
    )?;

    let no_pr = app.with_state(|state, _| {
        state
            .model
            .worktree(fixture.worktrees[0])
            .is_some_and(|node| {
                node.pull_request.is_none()
                    && node.pr_mark.is_none()
                    && node
                        .diff_mark
                        .as_ref()
                        .is_some_and(|mark| mark.added.is_some() && mark.removed.is_some())
            })
    });
    expect(
        no_pr,
        "the no-PR row keeps its diff mark without a PR glyph",
    )?;

    let queued_body_chars = fixture.pull_requests[2].1.body_preview.chars().count();
    expect(
        (110..=140).contains(&queued_body_chars),
        "the queued PR fixture includes a roughly 120-character body preview",
    )?;

    let expected_marks = [
        (1, IconName::GitPullRequest, PrInk::Success),
        (2, IconName::GitPullRequestDraft, PrInk::Draft),
        (3, IconName::GitMergeQueue, PrInk::Warning),
        (4, IconName::GitMerge, PrInk::Special),
        (5, IconName::GitPullRequestClosed, PrInk::Destructive),
    ];
    for (index, icon, ink) in expected_marks {
        let id = fixture.worktrees[index];
        let (pull_request, mark, diff) = app
            .with_state(|state, _| {
                state.model.worktree(id).map(|node| {
                    (
                        node.pull_request.as_deref().cloned(),
                        node.pr_mark.clone(),
                        node.diff_mark.clone(),
                    )
                })
            })
            .ok_or_else(|| anyhow!("worktree {index} is missing from the model"))?;
        let expected = fixture
            .pull_requests
            .iter()
            .find(|(worktree, _)| *worktree == id)
            .map(|(_, pr)| pr);
        expect(
            pull_request.as_ref() == expected,
            &format!("the PR event populated worktree {index}"),
        )?;
        let mark = mark.ok_or_else(|| anyhow!("worktree {index} has no cached PR mark"))?;
        expect(
            mark.icon == icon && mark.ink == ink,
            &format!("worktree {index} has the expected cached glyph and color role"),
        )?;
        expect(
            !mark.tooltip_title.is_empty() && !mark.tooltip_body.is_empty(),
            &format!("worktree {index} has cached tooltip strings"),
        )?;
        expect(
            diff.as_ref()
                .is_some_and(|mark| mark.added.is_some() && mark.removed.is_some()),
            &format!("worktree {index} keeps both diff marks beside its PR glyph"),
        )?;
    }

    let queued = app.with_state(|state, _| {
        state
            .model
            .worktree(fixture.worktrees[3])
            .and_then(|node| node.pr_mark.clone())
    });
    let queued = queued.ok_or_else(|| anyhow!("the queued PR's cached mark is missing"))?;
    for part in [
        "In merge queue (#2)",
        "Awaiting queue checks",
        "Checks running",
        "Description:",
        "@tay",
    ] {
        expect(
            queued.tooltip_body.contains(part),
            &format!("the queued PR cache includes {part:?}"),
        )?;
    }
    let merged = app.with_state(|state, _| {
        state
            .model
            .worktree(fixture.worktrees[4])
            .and_then(|node| node.pr_mark.clone())
    });
    let merged = merged.ok_or_else(|| anyhow!("the merged PR's cached mark is missing"))?;
    expect(
        merged.tooltip_body.contains("Checks passing")
            && merged.tooltip_body.contains("Description:")
            && merged.tooltip_body.contains("@jules"),
        "the merged PR cache includes its checks, description and author",
    )
}

fn theme_name(app: &mut HeadlessApp) -> &'static str {
    if app.is_light() { "light" } else { "dark" }
}

fn capture_overview(
    app: &mut HeadlessApp,
    fixture: &Fixture,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    let selected = app.select_first(|_, key| key == NodeKey::Project(fixture.project));
    expect(
        selected,
        "the project row can be selected for the sidebar overview",
    )?;
    expect(
        app.rich_tip_at(TOOLTIP_AWAY.0, TOOLTIP_AWAY.1).is_none(),
        "the overview capture has no PR tooltip left open",
    )?;
    let path = dir.join(format!("pr-status-overview-{}.png", theme_name(app)));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

fn capture_pr_tooltip(
    app: &mut HeadlessApp,
    worktree: WorktreeId,
    name: &str,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    let cached = app.with_state(|state, _| {
        state
            .model
            .worktree(worktree)
            .and_then(|node| node.pr_mark.clone())
    });
    let cached = cached.ok_or_else(|| anyhow!("the {name} worktree has no cached PR mark"))?;
    let y = app.mark_row_y(NodeKey::Worktree(worktree))?;
    let shown = app
        .rich_tip_at(PR_GLYPH_X, y)
        .ok_or_else(|| anyhow!("hovering the {name} glyph did not open its real tooltip"))?;
    expect(
        shown.title() == Some(&cached.tooltip_title),
        &format!("the {name} glyph shows its cached title through the real tooltip handler"),
    )?;
    expect(
        shown.body() == &cached.tooltip_body,
        &format!("the {name} glyph shows its cached body through the real tooltip handler"),
    )?;
    let path = dir.join(format!("pr-status-tip-{name}-{}.png", theme_name(app)));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

fn select_worktree(app: &mut HeadlessApp, worktree: WorktreeId) -> Result<()> {
    let y = app.mark_row_y(NodeKey::Worktree(worktree))?;
    app.click_at(160.0, y);
    let (selected, settings_open) =
        app.with_state(|state, _| (state.model.selected_worktree(), state.settings_page_open()));
    expect(
        selected == Some(worktree) && !settings_open,
        "clicking the worktree row opens its detail page and closes Settings",
    )
}

fn configure_daemon(app: &mut HeadlessApp) -> Timestamp {
    let now = Timestamp::now();
    let started_at = Timestamp(now.0.saturating_sub(3_625_000));
    app.with_state(|state, _| {
        state.demo = false;
        state.dev_harnesses = false;
        state.settings = SettingsModel::new(
            PrefsState::new(Prefs::default(), Locks::default(), ThemeMode::Dark, None),
            Some(DaemonPaths::under(Path::new(DEMO_HOME))),
        );
        state.settings.config_exists = Some(true);
    });
    let mut updates = vec![
        Update::Conn(ConnState::Connected(DaemonSummary {
            pid: 41_234,
            version: "0.1.0".into(),
            started_at,
            build: BuildMatch::Same,
            reorder: false,
            pins: false,
            fork: false,
            dismiss_plan: false,
            created_by: false,
            created_by_session: false,
            focus: false,
            panel: false,
            connection: 0,
            session_endpoint: false,
            usage_limited: false,
            canopy_telemetry: false,
            canopy_ingest: false,
            canopy_web: false,
            mcp: crate::model::McpFeatures::default(),
        })),
        status_update(GithubAuth::Ready, started_at),
    ];
    app.push(&mut updates);
    app.settle();
    started_at
}

fn status_update(auth: GithubAuth, started_at: Timestamp) -> Update {
    let now = Timestamp::now();
    let (tracked, core, graphql) = match auth {
        GithubAuth::Ready => (
            6,
            Some(RateLimit {
                limit: 5_000,
                remaining: 4_872,
                reset_at: Timestamp(now.0.saturating_add(15 * 60_000)),
            }),
            Some(RateLimit {
                limit: 5_000,
                remaining: 4_961,
                reset_at: Timestamp(now.0.saturating_add(15 * 60_000)),
            }),
        ),
        GithubAuth::NoToken | GithubAuth::Rejected => (0, None, None),
    };
    Update::Status {
        at: Instant::now(),
        status: Box::new(DaemonStatus {
            daemon: DaemonInfo {
                pid: 41_234,
                version: "0.1.0".into(),
                started_at,
                build: Some("9fb64c6".into()),
            },
            epoch: Epoch(3),
            uptime_ms: 3_625_000,
            caller: None,
            shared_sessions: None,
            earlier_children: Vec::new(),
            earlier_children_total: 0,
            outside_callers_limited: false,
            earlier_registry_problem: None,
            codex_threads_problem: None,
            agent_build_error: None,
            store_copy: None,
            in_job: false,
            rss_bytes: Some(63 * 1024 * 1024),
            counters: DaemonCounters::default(),
            mcp_http: None,
            github: Some(GithubStatus {
                auth,
                tracked,
                core,
                graphql,
                paused_until: None,
            }),
        }),
    }
}

fn github_line(auth: GithubAuth) -> &'static str {
    match auth {
        GithubAuth::Ready => "ready · tracking 6 branches · REST 4,872/5,000 · GraphQL 4,961/5,000",
        GithubAuth::NoToken => "off: no token (run gh auth login)",
        GithubAuth::Rejected => "token rejected",
    }
}

fn capture_github_status(
    app: &mut HeadlessApp,
    auth: GithubAuth,
    started_at: Timestamp,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    let expected = github_line(auth);
    let mut updates = vec![status_update(auth, started_at)];
    app.push(&mut updates);
    app.settle();
    let (open, section, line) = app.with_state(|state, _| {
        (
            state.settings_page_open(),
            state.settings.section,
            state
                .daemon
                .as_ref()
                .and_then(|daemon| daemon.github.as_ref().map(ToString::to_string)),
        )
    });
    expect(
        open && section == SettingsSection::Daemon,
        "the Settings > Daemon page is showing",
    )?;
    expect(
        line.as_deref() == Some(expected),
        &format!("the status poll caches the expected GitHub line: {expected}"),
    )?;
    let auth_name = match auth {
        GithubAuth::Ready => "ready",
        GithubAuth::NoToken => "no-token",
        GithubAuth::Rejected => "rejected",
    };
    let path = dir.join(format!(
        "pr-status-github-{auth_name}-{}.png",
        theme_name(app)
    ));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

fn capture_detail(
    app: &mut HeadlessApp,
    worktree: WorktreeId,
    dir: &Path,
    written: &mut Vec<PathBuf>,
) -> Result<()> {
    select_worktree(app, worktree)?;
    let path = dir.join(format!("pr-status-detail-queued-{}.png", theme_name(app)));
    app.screenshot(&path)?;
    written.push(path);
    Ok(())
}

/// Renders real PR status views and checks their mailbox events, cached marks,
/// glyph tooltips and GitHub daemon readouts in both themes.
///
/// The sidebar uses the standard 1360×860 shot size. Detail and Settings use
/// a taller capture so all PR facts remain visible; the workspace keeps its
/// default sidebar width in both windows.
///
/// # Errors
///
/// Returns an error if the headless renderer cannot start, an expected event
/// or tooltip is missing, the readout differs, or a screenshot cannot be
/// written.
pub fn render_pr_status_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut written = Vec::with_capacity(14);

    let (mut sidebar, sidebar_fixture) = app_with_events(SHOT_SIZE, ThemeMode::Dark)?;
    capture_overview(&mut sidebar, &sidebar_fixture, dir, &mut written)?;
    capture_pr_tooltip(
        &mut sidebar,
        sidebar_fixture.worktrees[3],
        "queued",
        dir,
        &mut written,
    )?;
    capture_pr_tooltip(
        &mut sidebar,
        sidebar_fixture.worktrees[4],
        "merged",
        dir,
        &mut written,
    )?;
    sidebar.toggle_theme();
    capture_overview(&mut sidebar, &sidebar_fixture, dir, &mut written)?;
    capture_pr_tooltip(
        &mut sidebar,
        sidebar_fixture.worktrees[3],
        "queued",
        dir,
        &mut written,
    )?;
    capture_pr_tooltip(
        &mut sidebar,
        sidebar_fixture.worktrees[4],
        "merged",
        dir,
        &mut written,
    )?;

    let (mut detail, detail_fixture) =
        app_with_events((SHOT_SIZE.0, DETAIL_HEIGHT), ThemeMode::Dark)?;
    let started_at = configure_daemon(&mut detail);
    capture_detail(&mut detail, detail_fixture.worktrees[3], dir, &mut written)?;
    detail.press(crate::primary_key!(","))?;
    detail.with_state(|state, cx| state.show_settings_section(SettingsSection::Daemon, cx));
    expect(
        detail.rich_tip_at(TOOLTIP_AWAY.0, TOOLTIP_AWAY.1).is_none(),
        "the Settings captures have no sidebar tooltip left open",
    )?;
    for auth in [GithubAuth::Ready, GithubAuth::NoToken, GithubAuth::Rejected] {
        capture_github_status(&mut detail, auth, started_at, dir, &mut written)?;
    }

    detail.toggle_theme();
    for auth in [GithubAuth::Ready, GithubAuth::NoToken, GithubAuth::Rejected] {
        capture_github_status(&mut detail, auth, started_at, dir, &mut written)?;
    }
    capture_detail(&mut detail, detail_fixture.worktrees[3], dir, &mut written)?;

    expect(
        written.len() == 14,
        "the full dark and light shot matrix was written",
    )?;
    Ok(written)
}
