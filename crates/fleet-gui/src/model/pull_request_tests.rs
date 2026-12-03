use std::path::PathBuf;

use fleet_core::model::{Worktree, WorktreeOrigin, WorktreeState};
use fleet_core::pull_request::{
    ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
};
use fleet_core::{ProjectId, Slug, Timestamp, WorktreeId};
use fleet_protocol::{EventBody, WorktreeEntry};

use super::{Applied, ExpandDefaults, Model, PrInk, PrMark, Snapshot, WorktreeNode};

fn worktree() -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: ProjectId::new(),
        slug: Slug::generate(),
        branch: "feature".into(),
        base_ref: "main".into(),
        path: PathBuf::from("/tmp/worktree"),
        state: WorktreeState::Ready,
        created_at: Timestamp(0),
        origin: WorktreeOrigin::Owned,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

fn pull_request(state: PullRequestState, phase: Option<MergeQueuePhase>) -> PullRequest {
    PullRequest {
        number: 42,
        url: "https://github.com/example/repo/pull/42".into(),
        title: "Improve the sidebar".into(),
        state,
        merge_queue: phase.map(|phase| MergeQueueEntry {
            position: Some(3),
            phase,
            eta_secs: None,
            enqueued_at: None,
        }),
        checks: None,
        body_preview: String::new(),
        author: None,
        updated_at: Timestamp(0),
        base_ref: "main".into(),
    }
}

fn event(worktree: WorktreeId, pull_request: Option<PullRequest>) -> EventBody {
    EventBody::WorktreePullRequest {
        id: worktree,
        project: ProjectId::new(),
        pull_request: pull_request.map(Box::new),
    }
}

#[test]
fn glyph_and_ink_follow_all_five_pr_kinds_and_none_keeps_the_branch_icon() {
    let cases = [
        (
            pull_request(PullRequestState::Open, None),
            Some((crate::ui::IconName::GitPullRequest, PrInk::Success)),
        ),
        (
            pull_request(PullRequestState::Draft, None),
            Some((crate::ui::IconName::GitPullRequestDraft, PrInk::Draft)),
        ),
        (
            pull_request(PullRequestState::Open, Some(MergeQueuePhase::Queued)),
            Some((crate::ui::IconName::GitMergeQueue, PrInk::Warning)),
        ),
        (
            pull_request(PullRequestState::Merged, None),
            Some((crate::ui::IconName::GitMerge, PrInk::Special)),
        ),
        (
            pull_request(PullRequestState::Closed, None),
            Some((
                crate::ui::IconName::GitPullRequestClosed,
                PrInk::Destructive,
            )),
        ),
    ];

    for (pr, expected) in cases {
        let mark = PrMark::of(&pr, Timestamp(0));
        assert_eq!(Some((mark.icon, mark.ink)), expected);
        let expected_state = match pr.glyph() {
            fleet_core::pull_request::PrGlyph::Open => "Open",
            fleet_core::pull_request::PrGlyph::Draft => "Draft",
            fleet_core::pull_request::PrGlyph::MergeQueue => "In merge queue",
            fleet_core::pull_request::PrGlyph::Merged => "Merged",
            fleet_core::pull_request::PrGlyph::Closed => "Closed",
        };
        assert!(mark.accessible_label.starts_with(expected_state));
        assert!(mark.accessible_label.contains("Improve the sidebar · #42"));
    }

    let mut node = WorktreeNode::new(worktree(), None);
    assert_eq!(node.pull_request, None);
    assert_eq!(node.pr_mark, None);
    node.set_pull_request(None);
    assert_eq!(node.pr_mark, None);
}

#[test]
fn queue_phases_have_their_display_words_and_unknown_is_absent() {
    for (phase, expected) in [
        (MergeQueuePhase::Queued, "Waiting in queue"),
        (MergeQueuePhase::AwaitingChecks, "Awaiting queue checks"),
        (MergeQueuePhase::Mergeable, "Queue checks passed"),
        (MergeQueuePhase::Locked, "Locked for merge"),
        (MergeQueuePhase::Unmergeable, "Can't merge from queue"),
    ] {
        let pr = pull_request(PullRequestState::Open, Some(phase));
        let mark = PrMark::of(&pr, Timestamp(0));
        assert!(mark.tooltip_body.contains(expected), "phase: {phase:?}");
    }

    let mut unknown = pull_request(PullRequestState::Open, Some(MergeQueuePhase::Unknown));
    if let Some(entry) = &mut unknown.merge_queue {
        entry.position = None;
    }
    let mark = PrMark::of(&unknown, Timestamp(0));
    assert_eq!(
        mark.tooltip_body.as_ref(),
        "In merge queue · Updated just now"
    );
}

#[test]
fn tooltip_names_every_pr_state_and_each_present_check_rollup() {
    for (state, expected) in [
        (PullRequestState::Open, "Open"),
        (PullRequestState::Draft, "Draft"),
        (PullRequestState::Merged, "Merged"),
        (PullRequestState::Closed, "Closed"),
    ] {
        let pr = pull_request(state, None);
        let mark = PrMark::of(&pr, Timestamp(0));
        assert!(mark.tooltip_body.starts_with(expected), "state: {state:?}");
    }

    for (checks, expected) in [
        (ChecksState::Passing, "Checks passing"),
        (ChecksState::Failing, "Checks failing"),
        (ChecksState::Pending, "Checks running"),
    ] {
        let mut pr = pull_request(PullRequestState::Open, None);
        pr.checks = Some(checks);
        let mark = PrMark::of(&pr, Timestamp(0));
        assert!(mark.tooltip_body.contains(expected), "checks: {checks:?}");
    }
}

#[test]
fn title_and_description_collapse_whitespace_and_truncate_on_unicode_boundaries() {
    let mut pr = pull_request(PullRequestState::Open, None);
    pr.title = "  Fix\t the\n title  ".into();
    pr.body_preview = "  remove\t duplicate\n  spaces  ".into();
    let mark = PrMark::of(&pr, Timestamp(0));
    assert_eq!(mark.tooltip_title.as_ref(), "Fix the title · #42");
    assert!(
        mark.tooltip_body
            .contains("Description: remove duplicate spaces")
    );

    pr.title = "🦀".repeat(51);
    pr.body_preview = "🙂".repeat(121);
    let mark = PrMark::of(&pr, Timestamp(0));
    let expected_title = format!("{}… · #42", "🦀".repeat(50));
    assert_eq!(mark.tooltip_title.as_ref(), expected_title.as_str());
    assert!(
        mark.tooltip_body
            .contains(&format!("Description: {}…", "🙂".repeat(120)))
    );
}

#[test]
fn optional_author_and_checks_are_omitted_when_absent_and_present_when_known() {
    let pr = pull_request(PullRequestState::Open, None);
    let mark = PrMark::of(&pr, Timestamp(0));
    assert!(!mark.tooltip_body.contains("Checks"));
    assert!(!mark.tooltip_body.contains('@'));

    let mut pr = pr;
    pr.checks = Some(ChecksState::Pending);
    pr.author = Some("octocat".into());
    let mark = PrMark::of(&pr, Timestamp(0));
    assert!(mark.tooltip_body.contains("Checks running"));
    assert!(mark.tooltip_body.contains("@octocat"));
}

#[test]
fn snapshots_set_raw_pull_request_and_its_cached_mark() {
    let worktree = worktree();
    let pr = pull_request(PullRequestState::Draft, None);
    let model = Model::from_snapshot(
        Snapshot {
            worktrees: vec![WorktreeEntry {
                worktree: worktree.clone(),
                status: None,
                pull_request: Some(Box::new(pr.clone())),
                diff_provenance: None,
            }],
            ..Snapshot::default()
        },
        ExpandDefaults::default(),
    );

    let node = model.worktree(worktree.id).expect("listed worktree");
    assert_eq!(node.pull_request.as_deref(), Some(&pr));
    assert_eq!(
        node.pr_mark.as_ref().map(|mark| mark.icon),
        Some(crate::ui::IconName::GitPullRequestDraft)
    );
}

#[test]
fn pull_request_events_apply_content_changes_ignore_duplicates_and_ignore_unknown_ids() {
    let worktree = worktree();
    let id = worktree.id;
    let mut model = Model::default();
    model.apply(EventBody::WorktreeUpserted(worktree.clone()));
    let rows = model.rows().to_vec();
    let pr = pull_request(PullRequestState::Open, None);

    assert_eq!(model.apply(event(id, Some(pr.clone()))), Applied::Content);
    assert_eq!(
        model
            .worktree(id)
            .and_then(|node| node.pull_request.as_deref()),
        Some(&pr)
    );
    assert_eq!(model.rows(), rows.as_slice());
    assert_eq!(model.apply(event(id, Some(pr.clone()))), Applied::Ignored);

    let draft = pull_request(PullRequestState::Draft, None);
    assert_eq!(
        model.apply(event(id, Some(draft.clone()))),
        Applied::Content
    );
    let node = model.worktree(id).expect("worktree remains listed");
    assert_eq!(node.pull_request.as_deref(), Some(&draft));
    let mark = node.pr_mark.as_ref().expect("draft mark is cached");
    assert_eq!(mark.icon, crate::ui::IconName::GitPullRequestDraft);
    assert!(mark.tooltip_body.starts_with("Draft"));
    assert!(mark.accessible_label.starts_with("Draft:"));
    assert_eq!(
        model.apply(event(id, Some(draft.clone()))),
        Applied::Ignored
    );

    let mut refreshed_worktree = worktree;
    refreshed_worktree.state = WorktreeState::Archived;
    assert_eq!(
        model.apply(EventBody::WorktreeUpserted(refreshed_worktree)),
        Applied::Content
    );
    let node = model.worktree(id).expect("worktree remains listed");
    assert_eq!(node.pull_request.as_deref(), Some(&draft));
    assert_eq!(
        node.pr_mark.as_ref().map(|mark| mark.icon),
        Some(crate::ui::IconName::GitPullRequestDraft)
    );

    assert_eq!(
        model.apply(event(WorktreeId::new(), Some(pr.clone()))),
        Applied::Ignored
    );
    assert_eq!(model.apply(event(id, None)), Applied::Content);
    let node = model.worktree(id).expect("worktree remains listed");
    assert_eq!(node.pull_request, None);
    assert_eq!(node.pr_mark, None);
    assert_eq!(model.apply(event(id, None)), Applied::Ignored);
}
