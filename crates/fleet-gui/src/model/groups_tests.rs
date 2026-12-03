//! Worktree groups in the flattened sidebar: the gate (no listing of groups,
//! no change), the top-level interleave, members, the empty state, collapse,
//! and the explicit group winning over side-worktree nesting.

use fleet_core::group::{GroupColor, GroupLabel, WorktreeGroup};
use fleet_core::model::{CreatedVia, CreationKind, Project, Worktree, WorktreeCreation};
use fleet_core::{Timestamp, WorktreeGroupId};
use fleet_protocol::{EventBody, WorktreeEntry};

use super::tests::{project, worktree};
use super::{ExpandDefaults, Model, NodeKey, Snapshot};
use crate::prefs::SideWorktrees;

fn wt(p: &Project, at: i64) -> Worktree {
    let mut w = worktree(p);
    w.created_at = Timestamp(at);
    w
}

fn group(p: &Project, label: &str, at: i64, retain: bool) -> WorktreeGroup {
    WorktreeGroup {
        id: WorktreeGroupId::new(),
        project_id: p.id,
        label: GroupLabel::parse(label).expect("label"),
        color: GroupColor::Categorical1,
        retain,
        rank: None,
        created_at: Timestamp(at),
    }
}

fn model(p: &Project, worktrees: &[&Worktree]) -> Model {
    Model::from_snapshot(
        Snapshot {
            projects: vec![p.clone()],
            worktrees: worktrees
                .iter()
                .map(|w| WorktreeEntry {
                    worktree: (*w).clone(),
                    status: None,
                    pull_request: None,
                    diff_provenance: None,
                })
                .collect(),
            sessions: Vec::new(),
        },
        ExpandDefaults::default(),
    )
}

/// `(key, indent, in group)` per row.
fn rows(m: &Model) -> Vec<(NodeKey, u8, Option<WorktreeGroupId>)> {
    m.rows()
        .iter()
        .map(|r| (r.key, r.indent(), r.group))
        .collect()
}

#[test]
fn groups_interleave_with_worktrees_and_are_gated_on_the_listing() {
    let proj = project("proj");
    let (first, mut member, last) = (wt(&proj, 10), wt(&proj, 30), wt(&proj, 50));
    let (review, empty) = (
        group(&proj, "Review", 20, false),
        group(&proj, "Later", 60, true),
    );
    member.group = Some(review.id);

    // A daemon without `worktree.groups` lists none: even first worktree that
    // names first group is listed as it always was.
    let mut gated = model(&proj, &[&first, &member, &last]);
    let plain: Vec<NodeKey> = [proj.id.into_key(), first.key(), member.key(), last.key()].into();
    assert_eq!(
        gated.rows().iter().map(|row| row.key).collect::<Vec<_>>(),
        plain
    );
    assert!(gated.rows().iter().all(|row| row.group.is_none()));
    gated.apply_all([EventBody::WorktreeGroupUpserted(review.clone())]);
    assert_eq!(
        gated.rows().iter().map(|row| row.key).collect::<Vec<_>>(),
        plain
    );

    // Loaded: blocks sort by key (first 10, group 20, last 50, empty 60); members
    // carry the group and lose the group's level of indent.
    let mut sidebar = model(&proj, &[&first, &member, &last]);
    sidebar.set_groups([review.clone(), empty.clone()]);
    assert_eq!(
        rows(&sidebar),
        [
            (proj.id.into_key(), 0, None),
            (first.key(), 1, None),
            (NodeKey::Group(review.id), 1, Some(review.id)),
            (member.key(), 1, Some(review.id)),
            (last.key(), 1, None),
            (NodeKey::Group(empty.id), 1, Some(empty.id)),
            (NodeKey::GroupEmpty(empty.id), 1, Some(empty.id)),
        ]
    );
    assert_eq!(sidebar.child_count(NodeKey::Group(review.id)), 1);
    assert_eq!(sidebar.child_count(proj.id.into_key()), 4);

    // A worktree joins by its own upsert; first tie in key puts the group first.
    let mut c2 = last.clone();
    c2.group = Some(empty.id);
    let mut g2 = review.clone();
    g2.rank = Some(10);
    sidebar.apply_all([
        EventBody::WorktreeUpserted(c2),
        EventBody::WorktreeGroupUpserted(g2),
    ]);
    assert_eq!(
        rows(&sidebar)
            .into_iter()
            .map(|row| row.0)
            .collect::<Vec<_>>(),
        [
            proj.id.into_key(),
            NodeKey::Group(review.id),
            member.key(),
            first.key(),
            NodeKey::Group(empty.id),
            last.key(),
        ]
    );

    // Collapsed: the header stays, its members go; the choice is reported.
    sidebar.toggle(NodeKey::Group(review.id));
    assert!(sidebar.take_collapsed_changed());
    assert_eq!(sidebar.collapsed_groups(), [review.id]);
    assert!(!sidebar.rows().iter().any(|row| row.key == member.key()));

    // Removed: its members are listed at the top level, its collapse dropped.
    sidebar.apply_all([EventBody::WorktreeGroupRemoved {
        id: review.id,
        project: proj.id,
    }]);
    assert!(sidebar.take_collapsed_changed());
    assert_eq!(sidebar.collapsed_groups(), []);
    assert_eq!(
        rows(&sidebar)
            .into_iter()
            .map(|row| row.0)
            .collect::<Vec<_>>(),
        [
            proj.id.into_key(),
            first.key(),
            member.key(),
            NodeKey::Group(empty.id),
            last.key(),
        ]
    );
    assert_eq!(sidebar.next_group_label(proj.id), "Group 1");
}

#[test]
fn an_explicit_group_wins_over_side_worktree_nesting() {
    let p = project("p");
    let origin = wt(&p, 10);
    let mut side = wt(&p, 20);
    side.created_by = Some(WorktreeCreation {
        via: CreatedVia::Delegate,
        kind: CreationKind::Create,
        client: None,
        session: None,
        worktree: Some(origin.id),
        agent: false,
        reused_from: None,
        reused_branch: None,
    });
    let g = group(&p, "Mine", 30, false);
    let mut m = model(&p, &[&origin, &side]);
    m.set_side_worktrees(SideWorktrees::Flat);
    m.set_groups([g.clone()]);
    assert_eq!(m.visual_parent(side.key()), Some(origin.key()));

    let mut grouped = side.clone();
    grouped.group = Some(g.id);
    m.apply_all([EventBody::WorktreeUpserted(grouped)]);
    assert_eq!(m.visual_parent(side.key()), Some(NodeKey::Group(g.id)));
    assert_eq!(
        rows(&m).into_iter().map(|r| r.0).collect::<Vec<_>>(),
        [
            p.id.into_key(),
            origin.key(),
            NodeKey::Group(g.id),
            side.key()
        ]
    );
}

trait Key {
    fn key(&self) -> NodeKey;
}

impl Key for Worktree {
    fn key(&self) -> NodeKey {
        NodeKey::Worktree(self.id)
    }
}

trait IntoKey {
    fn into_key(self) -> NodeKey;
}

impl IntoKey for fleet_core::ProjectId {
    fn into_key(self) -> NodeKey {
        NodeKey::Project(self)
    }
}
