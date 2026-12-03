//! Screenshots of abbreviated worktree diff stats and their detail-page totals.
//!
//! Rendered by the same [`crate::headless::HeadlessApp`] as the app, through
//! GPUI's headless context and renderer. No window is ever opened.
//!
//! [`render_diff_stats_shots`] writes a sidebar matrix and two worktree detail
//! pages in dark and light appearances into the requested directory.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use fleet_core::model::{
    DiffStats, LineDelta, Project, ProjectSource, ProjectState, Worktree, WorktreeOrigin,
    WorktreeState, WorktreeStatus,
};
use fleet_core::{ProjectId, Slug, Timestamp, WorktreeId, WorktreeLabel};
use fleet_protocol::WorktreeEntry;
use gpui::{px, size};

use crate::headless::{HeadlessApp, SHOT_SIZE, expect};
use crate::model::{DiffMark, ExpandDefaults, Model, NodeKey, Snapshot};
use crate::theme::ThemeMode;

/// A sidebar row plus the formatted mark expected from its status.
struct SidebarCase {
    entry: WorktreeEntry,
    label: &'static str,
    added: Option<&'static str>,
    removed: Option<&'static str>,
}

fn project() -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: "fleet".into(),
        source: ProjectSource::Local {
            path: PathBuf::from("/tmp/fleet"),
        },
        mirror_path: PathBuf::from("/tmp/fleet.git"),
        default_branch: "main".into(),
        local_repo: None,
        state: ProjectState::Ready,
        created_at: Timestamp(0),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

fn worktree(project: ProjectId, rank: i64, branch: &str, title: Option<&str>) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: Some(rank),
        id: WorktreeId::new(),
        project_id: project,
        slug: Slug::generate(),
        branch: branch.into(),
        base_ref: "origin/main".into(),
        path: PathBuf::from(format!("/tmp/fleet/worktrees/{}", branch.replace('/', "-"))),
        state: WorktreeState::Ready,
        created_at: Timestamp(0),
        origin: WorktreeOrigin::Owned,
        label: title.and_then(WorktreeLabel::fit),
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn status(branch: &str, diff: Option<DiffStats>) -> WorktreeStatus {
    WorktreeStatus {
        branch: Some(branch.into()),
        upstream: Some("origin/main".into()),
        diff,
        ..WorktreeStatus::default()
    }
}

fn lines(added: u32, removed: u32, files: u32) -> LineDelta {
    LineDelta {
        added,
        removed,
        files,
    }
}

fn diff(
    base: &str,
    committed: LineDelta,
    uncommitted: LineDelta,
    untracked_capped: bool,
) -> DiffStats {
    DiffStats {
        base: base.into(),
        committed,
        uncommitted,
        untracked_capped,
    }
}

fn sidebar_cases(project_id: ProjectId) -> Vec<SidebarCase> {
    let mut cases = Vec::with_capacity(11);
    let mut add = |branch: &'static str,
                   title: &'static str,
                   status: WorktreeStatus,
                   added: Option<&'static str>,
                   removed: Option<&'static str>| {
        let rank = i64::try_from(cases.len()).unwrap_or(i64::MAX);
        let worktree = worktree(project_id, rank, branch, Some(title));
        cases.push(SidebarCase {
            entry: WorktreeEntry {
                worktree,
                status: Some(status),
                pull_request: None,
                diff_provenance: None,
            },
            label: title,
            added,
            removed,
        });
    };

    add(
        "diff/no-stats",
        "No diff stats",
        status("diff/no-stats", None),
        None,
        None,
    );
    add(
        "diff/zero",
        "All zero",
        status(
            "diff/zero",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                LineDelta::default(),
                false,
            )),
        ),
        None,
        None,
    );
    add(
        "diff/added-only",
        "Added only",
        status(
            "diff/added-only",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                lines(12, 0, 1),
                false,
            )),
        ),
        Some("+12"),
        None,
    );
    add(
        "diff/removed-only",
        "Removed only",
        status(
            "diff/removed-only",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                lines(0, 87, 1),
                false,
            )),
        ),
        None,
        Some("\u{2212}87"),
    );
    add(
        "diff/both",
        "Both sides",
        status(
            "diff/both",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                lines(340, 56, 4),
                false,
            )),
        ),
        Some("+340"),
        Some("\u{2212}56"),
    );
    add(
        "diff/thousands",
        "Large: +1.2k \u{2212}87",
        status(
            "diff/thousands",
            Some(diff(
                "origin/main",
                lines(1_200, 87, 3),
                LineDelta::default(),
                false,
            )),
        ),
        Some("+1.2k"),
        Some("\u{2212}87"),
    );
    add(
        "diff/tens-of-thousands",
        "Large: +12k \u{2212}1.9k",
        status(
            "diff/tens-of-thousands",
            Some(diff(
                "origin/main",
                lines(12_345, 1_999, 8),
                LineDelta::default(),
                false,
            )),
        ),
        Some("+12k"),
        Some("\u{2212}1.9k"),
    );
    add(
        "diff/millions",
        "Large: +1.2M",
        status(
            "diff/millions",
            Some(diff(
                "origin/main",
                lines(1_234_567, 0, 21),
                LineDelta::default(),
                false,
            )),
        ),
        Some("+1.2M"),
        None,
    );
    add(
        "diff/long-title",
        "This deliberately very long worktree title should truncate before the diff statistics",
        status(
            "diff/long-title",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                lines(12, 0, 1),
                false,
            )),
        ),
        Some("+12"),
        None,
    );

    let mut ahead_dirty = status(
        "diff/ahead-behind-dirty",
        Some(diff(
            "origin/main",
            lines(340, 56, 4),
            LineDelta::default(),
            false,
        )),
    );
    ahead_dirty.upstream = Some("origin/feature".into());
    ahead_dirty.ahead = 2;
    ahead_dirty.behind = 1;
    ahead_dirty.staged = 1;
    ahead_dirty.unstaged = 2;
    ahead_dirty.untracked = 3;
    add(
        "diff/ahead-behind-dirty",
        "Ahead + behind + dirty",
        ahead_dirty,
        Some("+340"),
        Some("\u{2212}56"),
    );
    add(
        "diff/selected",
        "Selected row",
        status(
            "diff/selected",
            Some(diff(
                "origin/main",
                LineDelta::default(),
                lines(7, 2, 1),
                false,
            )),
        ),
        Some("+7"),
        Some("\u{2212}2"),
    );
    cases
}

fn mark_text(mark: Option<&DiffMark>) -> (Option<String>, Option<String>) {
    mark.map_or((None, None), |mark| {
        (
            mark.added.as_ref().map(ToString::to_string),
            mark.removed.as_ref().map(ToString::to_string),
        )
    })
}

fn check_mark(
    model: &Model,
    id: WorktreeId,
    label: &str,
    expected: (Option<&str>, Option<&str>),
) -> Result<()> {
    let actual = model
        .worktree(id)
        .map(|node| mark_text(node.diff_mark.as_ref()));
    let expected = (expected.0.map(str::to_owned), expected.1.map(str::to_owned));
    expect(
        actual.as_ref() == Some(&expected),
        &format!("{label} has sidebar diff mark {actual:?}, expected {expected:?}"),
    )
}

fn model_for(project: Project, worktrees: Vec<WorktreeEntry>) -> Model {
    Model::from_snapshot(
        Snapshot {
            projects: vec![project],
            worktrees,
            sessions: Vec::new(),
        },
        ExpandDefaults::default(),
    )
}

fn save_theme_pair(app: &mut HeadlessApp, dir: &Path, stem: &str) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::with_capacity(2);
    for (appearance, theme) in [("dark", ThemeMode::Dark), ("light", ThemeMode::Light)] {
        expect(
            app.is_light() == (theme == ThemeMode::Light),
            "the screenshot appearance matches its filename",
        )?;
        let path = dir.join(format!("{stem}-{appearance}.png"));
        app.screenshot(&path)?;
        paths.push(path);
        if theme == ThemeMode::Dark {
            app.toggle_theme();
        }
    }
    Ok(paths)
}

fn detail_entry(project_id: ProjectId, branch: &str, rank: i64, diff: DiffStats) -> WorktreeEntry {
    let worktree = worktree(project_id, rank, branch, None);
    let uncommitted = diff.uncommitted;
    let mut observed_status = status(branch, Some(diff));
    if uncommitted.removed > 0 {
        observed_status.unstaged = uncommitted.files;
    } else {
        observed_status.untracked = uncommitted.files;
    }
    WorktreeEntry {
        status: Some(observed_status),
        worktree,
        pull_request: None,
        diff_provenance: None,
    }
}

fn render_detail_shots(
    dir: &Path,
    stem: &str,
    branch: &str,
    stats: DiffStats,
    expected_mark: (Option<&str>, Option<&str>),
) -> Result<Vec<PathBuf>> {
    let project = project();
    let entry = detail_entry(project.id, branch, 0, stats);
    let id = entry.worktree.id;
    let model = model_for(project, vec![entry]);
    check_mark(&model, id, stem, expected_mark)?;

    let mut app = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        model,
    )?;
    expect(
        app.select_first(|_, key| key == NodeKey::Worktree(id)),
        "selecting the detail-page worktree",
    )?;
    save_theme_pair(&mut app, dir, stem)
}

/// Writes sidebar and worktree detail diff-stat screenshots in dark and light.
///
/// The sidebar shows missing stats, all-zero stats, one-sided and two-sided
/// changes, abbreviated large counts, a truncating title, status indicators,
/// and a selected row. The detail shots show counted files and the notes for a
/// known base and an unavailable base.
///
/// # Errors
///
/// Fails if a model diff mark differs from the expected formatting, the
/// headless renderer cannot start, or a screenshot cannot be written.
pub fn render_diff_stats_shots(dir: &Path) -> Result<Vec<PathBuf>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;

    let project = project();
    let cases = sidebar_cases(project.id);
    let selected = cases
        .iter()
        .find(|case| case.label == "Selected row")
        .map(|case| case.entry.worktree.id);
    let mut entries = Vec::with_capacity(cases.len());
    for case in &cases {
        entries.push(case.entry.clone());
    }
    let selected = selected.context("selected sidebar case is missing")?;
    let model = model_for(project, entries);
    for case in &cases {
        check_mark(
            &model,
            case.entry.worktree.id,
            case.label,
            (case.added, case.removed),
        )?;
    }

    let mut app = HeadlessApp::new(
        size(px(SHOT_SIZE.0), px(SHOT_SIZE.1)),
        ThemeMode::Dark,
        model,
    )?;
    expect(
        app.select_first(|_, key| key == NodeKey::Worktree(selected)),
        "selecting the sidebar row used to show selected ink",
    )?;
    let mut paths = save_theme_pair(&mut app, dir, "diff-stats-sidebar")?;

    paths.extend(render_detail_shots(
        dir,
        "diff-stats-detail",
        "feature/diff-stats-detail",
        diff("origin/main", lines(1_234, 87, 9), lines(12, 0, 1), true),
        (Some("+1.2k"), Some("\u{2212}87")),
    )?);
    paths.extend(render_detail_shots(
        dir,
        "diff-stats-detail-nobase",
        "feature/diff-stats-no-base",
        diff("", LineDelta::default(), lines(0, 3, 1), false),
        (None, Some("\u{2212}3")),
    )?);
    Ok(paths)
}
