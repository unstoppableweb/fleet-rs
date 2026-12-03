//! Ordering and drag-target behavior of the sidebar model.

#![allow(
    clippy::many_single_char_names,
    reason = "p/w/s abbreviate projects, worktrees and sessions in fixtures"
)]

use fleet_core::model::{
    CreatedVia, CreationKind, Project, SessionState, Worktree, WorktreeCreation,
};
use fleet_core::order::Place;
use fleet_core::{ProjectId, SessionId, Timestamp, WorktreeId};
use fleet_protocol::{EventBody, WorktreeEntry};

use super::tests::{child_of, project, running, session, worktree};
use super::{Applied, ExpandDefaults, Model, NodeKey, Snapshot};
use crate::prefs::SideWorktrees;

fn project_with_order(name: &str, rank: Option<i64>, created_at: i64) -> Project {
    let mut p = project(name);
    p.rank = rank;
    p.created_at = Timestamp(created_at);
    p
}

fn worktree_with_order(p: &Project, rank: Option<i64>, created_at: i64) -> Worktree {
    let mut w = worktree(p);
    w.rank = rank;
    w.created_at = Timestamp(created_at);
    w
}

fn keys(m: &Model) -> Vec<NodeKey> {
    m.rows().iter().map(|row| row.key).collect()
}

fn row_index(m: &Model, key: NodeKey) -> usize {
    m.rows()
        .iter()
        .position(|row| row.key == key)
        .unwrap_or_else(|| panic!("missing row {key:?}"))
}

fn before(m: &Model, key: NodeKey) -> usize {
    row_index(m, key)
}

fn created_by(session: SessionId) -> WorktreeCreation {
    WorktreeCreation {
        via: CreatedVia::Delegate,
        kind: CreationKind::Create,
        client: None,
        session: Some(session),
        worktree: None,
        agent: false,
        reused_from: None,
        reused_branch: None,
    }
}

#[test]
fn project_and_worktree_order_upserts_reseat_only_changed_keys() {
    let p1 = project_with_order("p1", Some(10), 100);
    let p2 = project_with_order("p2", Some(20), 200);
    let p3 = project_with_order("p3", Some(30), 300);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p1.clone()),
        EventBody::ProjectUpserted(p2.clone()),
        EventBody::ProjectUpserted(p3.clone()),
    ]);
    assert_eq!(
        keys(&m),
        [
            NodeKey::Project(p1.id),
            NodeKey::Project(p2.id),
            NodeKey::Project(p3.id)
        ]
    );

    let p3_moved = Project {
        rank: Some(5),
        ..p3.clone()
    };
    assert_eq!(
        m.apply(EventBody::ProjectUpserted(p3_moved.clone())),
        Applied::Structure
    );
    m.flush();
    assert_eq!(
        keys(&m),
        [
            NodeKey::Project(p3.id),
            NodeKey::Project(p1.id),
            NodeKey::Project(p2.id)
        ]
    );
    assert_eq!(m.newest_project(), Some(p2.id));

    let p3_renamed = Project {
        name: "renamed".into(),
        ..p3_moved.clone()
    };
    assert_eq!(
        m.apply(EventBody::ProjectUpserted(p3_renamed.clone())),
        Applied::Content
    );
    assert_eq!(
        m.apply(EventBody::ProjectUpserted(p3_renamed)),
        Applied::Ignored
    );

    let parent = project("worktrees");
    let w1 = worktree_with_order(&parent, Some(10), 100);
    let w2 = worktree_with_order(&parent, Some(20), 200);
    let w3 = worktree_with_order(&parent, Some(30), 300);
    m.apply_all([
        EventBody::ProjectUpserted(parent.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::WorktreeUpserted(w3.clone()),
    ]);
    assert_eq!(
        m.project_worktrees(parent.id)
            .map(|node| node.worktree.id)
            .collect::<Vec<_>>(),
        [w1.id, w2.id, w3.id]
    );

    let w3_moved = Worktree {
        rank: Some(5),
        ..w3.clone()
    };
    assert_eq!(
        m.apply(EventBody::WorktreeUpserted(w3_moved.clone())),
        Applied::Structure
    );
    m.flush();
    assert_eq!(
        m.project_worktrees(parent.id)
            .map(|node| node.worktree.id)
            .collect::<Vec<_>>(),
        [w3.id, w1.id, w2.id]
    );
    assert_eq!(
        keys(&m)
            .into_iter()
            .filter(|key| matches!(key, NodeKey::Worktree(_)))
            .collect::<Vec<_>>(),
        [
            NodeKey::Worktree(w3.id),
            NodeKey::Worktree(w1.id),
            NodeKey::Worktree(w2.id)
        ]
    );
    let w3_renamed = Worktree {
        branch: "renamed".into(),
        ..w3_moved.clone()
    };
    assert_eq!(
        m.apply(EventBody::WorktreeUpserted(w3_renamed.clone())),
        Applied::Content
    );
    assert_eq!(
        m.apply(EventBody::WorktreeUpserted(w3_renamed)),
        Applied::Ignored
    );
}

#[test]
fn worktree_order_changes_under_a_collapsed_project_are_content_only() {
    let p = project("p");
    let w1 = worktree_with_order(&p, Some(10), 100);
    let w2 = worktree_with_order(&p, Some(20), 200);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
    ]);
    m.toggle(NodeKey::Project(p.id));
    assert_eq!(keys(&m), [NodeKey::Project(p.id)]);

    let moved = Worktree {
        rank: Some(5),
        ..w2.clone()
    };
    assert_eq!(
        m.apply(EventBody::WorktreeUpserted(moved)),
        Applied::Content
    );
    assert!(!m.flush());

    m.toggle(NodeKey::Project(p.id));
    assert_eq!(
        keys(&m),
        [
            NodeKey::Project(p.id),
            NodeKey::Worktree(w2.id),
            NodeKey::Worktree(w1.id)
        ]
    );
}

#[test]
fn snapshot_projects_and_worktrees_sort_by_rank_or_creation_time_then_id() {
    let p1 = project_with_order("unranked", None, 20);
    let p2 = project_with_order("ranked-before", Some(10), 100);
    let p3 = project_with_order("tie-with-unranked", Some(20), 0);
    let p4 = project_with_order("ranked-after", Some(30), 0);
    let w1 = worktree_with_order(&p1, None, 20);
    let w2 = worktree_with_order(&p1, Some(10), 100);
    let w3 = worktree_with_order(&p1, Some(20), 0);
    let w4 = worktree_with_order(&p1, Some(30), 0);

    let mut expected_projects = [p1.clone(), p2.clone(), p3.clone(), p4.clone()];
    expected_projects.sort_unstable_by_key(Project::order_key);
    let mut expected_worktrees = [w1.clone(), w2.clone(), w3.clone(), w4.clone()];
    expected_worktrees.sort_unstable_by_key(Worktree::order_key);
    let snapshot = Snapshot {
        projects: vec![p4.clone(), p2.clone(), p1.clone(), p3.clone()],
        worktrees: vec![w4, w2, w1, w3]
            .into_iter()
            .map(|worktree| WorktreeEntry {
                worktree,
                status: None,
                pull_request: None,
                diff_provenance: None,
            })
            .collect(),
        sessions: Vec::new(),
    };
    let m = Model::from_snapshot(snapshot, ExpandDefaults::default());

    let mut expected_rows = Vec::new();
    for p in expected_projects {
        expected_rows.push(NodeKey::Project(p.id));
        if p.id == p1.id {
            expected_rows.extend(
                expected_worktrees
                    .iter()
                    .map(|worktree| NodeKey::Worktree(worktree.id)),
            );
        }
    }
    assert_eq!(keys(&m), expected_rows);
    assert_eq!(
        m.newest_project(),
        expected_rows.iter().rev().find_map(|key| match key {
            NodeKey::Project(id) => Some(*id),
            _ => None,
        })
    );
    assert_eq!(
        m.project_worktrees(p1.id)
            .map(|node| node.worktree.id)
            .collect::<Vec<_>>(),
        expected_worktrees
            .iter()
            .map(|worktree| worktree.id)
            .collect::<Vec<_>>()
    );
}

#[test]
fn session_tab_order_upserts_move_rows_and_keep_subtrees_attached() {
    let p = project("p");
    let w = worktree(&p);
    let mut a = session(Some(&p), Some(&w), running());
    let mut b = session(Some(&p), Some(&w), running());
    a.tab_order = 10;
    b.tab_order = 20;
    let child_a = child_of(&a, running());
    let child_b = child_of(&b, running());
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(child_a.clone()),
        EventBody::SessionUpserted(b.clone()),
        EventBody::SessionUpserted(child_b.clone()),
    ]);

    a.tab_order = 30;
    assert_eq!(
        m.apply(EventBody::SessionUpserted(a.clone())),
        Applied::Structure
    );
    m.flush();
    assert_eq!(
        keys(&m),
        [
            NodeKey::Project(p.id),
            NodeKey::Worktree(w.id),
            NodeKey::Session(b.id),
            NodeKey::Session(child_b.id),
            NodeKey::Session(a.id),
            NodeKey::Session(child_a.id),
        ]
    );
}

#[test]
fn session_tab_order_upserts_reseat_active_and_idle_parent_partitions() {
    let p = project("p");
    let w = worktree(&p);
    let root = session(Some(&p), Some(&w), running());
    let mut active_a = child_of(&root, running());
    let mut active_b = child_of(&root, running());
    let mut idle_a = child_of(&root, SessionState::Idle);
    let mut idle_b = child_of(&root, SessionState::Idle);
    active_a.tab_order = 10;
    active_b.tab_order = 20;
    idle_a.tab_order = 10;
    idle_b.tab_order = 20;
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(root.clone()),
        EventBody::SessionUpserted(active_a.clone()),
        EventBody::SessionUpserted(active_b.clone()),
        EventBody::SessionUpserted(idle_a.clone()),
        EventBody::SessionUpserted(idle_b.clone()),
    ]);
    m.toggle(NodeKey::IdleGroup(root.id));

    active_a.tab_order = 30;
    assert_eq!(
        m.apply(EventBody::SessionUpserted(active_a.clone())),
        Applied::Structure
    );
    m.flush();
    idle_a.tab_order = 30;
    assert_eq!(
        m.apply(EventBody::SessionUpserted(idle_a.clone())),
        Applied::Structure
    );
    m.flush();

    let direct_children: Vec<_> = m
        .rows()
        .iter()
        .filter_map(|row| match row.key {
            NodeKey::Session(id)
                if m.session(id)
                    .is_some_and(|session| session.parent == Some(root.id)) =>
            {
                Some(id)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        direct_children,
        [active_b.id, active_a.id, idle_b.id, idle_a.id]
    );
}

#[test]
fn reorder_neighbours_use_visible_siblings_and_keep_partitions_separate() {
    let p = project("p");
    let w = worktree(&p);
    let delegates_worktree = worktree(&p);
    let mut t1 = session(Some(&p), Some(&w), SessionState::Idle);
    let mut hidden_tab = session(Some(&p), Some(&w), SessionState::Idle);
    hidden_tab.hidden = true;
    let mut t2 = session(Some(&p), Some(&w), SessionState::Idle);
    t1.tab_order = 10;
    hidden_tab.tab_order = 15;
    t2.tab_order = 20;
    let root = session(Some(&p), Some(&delegates_worktree), running());
    let mut active_a = child_of(&root, running());
    let mut hidden_active = child_of(&root, running());
    let mut active_b = child_of(&root, running());
    let mut idle_a = child_of(&root, SessionState::Idle);
    let mut hidden_idle = child_of(&root, SessionState::Idle);
    let mut idle_b = child_of(&root, SessionState::Idle);
    for (row, order) in [
        (&mut active_a, 10),
        (&mut hidden_active, 15),
        (&mut active_b, 20),
        (&mut idle_a, 10),
        (&mut hidden_idle, 15),
        (&mut idle_b, 20),
    ] {
        row.tab_order = order;
    }
    hidden_active.hidden = true;
    hidden_idle.hidden = true;

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::WorktreeUpserted(delegates_worktree.clone()),
        EventBody::SessionUpserted(t1.clone()),
        EventBody::SessionUpserted(hidden_tab.clone()),
        EventBody::SessionUpserted(t2.clone()),
        EventBody::SessionUpserted(root.clone()),
        EventBody::SessionUpserted(active_a.clone()),
        EventBody::SessionUpserted(hidden_active.clone()),
        EventBody::SessionUpserted(active_b.clone()),
        EventBody::SessionUpserted(idle_a.clone()),
        EventBody::SessionUpserted(hidden_idle.clone()),
        EventBody::SessionUpserted(idle_b.clone()),
    ]);
    m.toggle(NodeKey::IdleGroup(root.id));

    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(t1.id)),
        Some((None, Some(NodeKey::Session(t2.id))))
    );
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(t2.id)),
        Some((Some(NodeKey::Session(t1.id)), None))
    );
    assert_eq!(m.reorder_neighbours(NodeKey::Session(hidden_tab.id)), None);
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(active_a.id)),
        Some((None, Some(NodeKey::Session(active_b.id))))
    );
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(active_b.id)),
        Some((Some(NodeKey::Session(active_a.id)), None))
    );
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(idle_a.id)),
        Some((None, Some(NodeKey::Session(idle_b.id))))
    );
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(idle_b.id)),
        Some((Some(NodeKey::Session(idle_a.id)), None))
    );
    assert_eq!(
        m.reorder_neighbours(NodeKey::Session(hidden_active.id)),
        None
    );
    assert_eq!(m.reorder_neighbours(NodeKey::Session(hidden_idle.id)), None);
}

#[test]
fn drop_targets_reject_noops_and_allow_after_an_expanded_sibling_subtree() {
    let p = project("p");
    let w1 = worktree_with_order(&p, Some(10), 100);
    let w2 = worktree_with_order(&p, Some(20), 200);
    let mut tab = session(Some(&p), Some(&w2), running());
    tab.tab_order = 10;
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(tab.clone()),
    ]);
    let dragged = NodeKey::Worktree(w1.id);
    let next = NodeKey::Worktree(w2.id);
    assert_eq!(
        m.drop_target(dragged, before(&m, dragged)),
        None,
        "before self"
    );
    assert_eq!(
        m.drop_target(dragged, before(&m, next)),
        None,
        "before next sibling"
    );
    assert_eq!(m.drop_target(next, before(&m, next)), None, "before self");
    assert_eq!(m.drop_target(next, m.rows().len()), None, "after self");

    assert_eq!(
        m.drop_target(dragged, m.rows().len()),
        Some(super::DropTarget {
            anchor: next,
            place: Place::After,
            boundary: m.rows().len(),
            depth: 1,
            join: false,
        }),
        "the end boundary closes the expanded last worktree subtree"
    );
}

#[test]
fn drop_targets_reject_cross_partition_parent_worktree_and_project_moves() {
    let p1 = project("p1");
    let p2 = project("p2");
    let w1 = worktree(&p1);
    let w2 = worktree(&p1);
    let w3 = worktree(&p2);
    let mut root_a = session(Some(&p1), Some(&w1), running());
    let mut root_b = session(Some(&p1), Some(&w1), running());
    let mut tab_w2 = session(Some(&p1), Some(&w2), running());
    let mut tab_w3 = session(Some(&p2), Some(&w3), running());
    root_a.tab_order = 10;
    root_b.tab_order = 20;
    tab_w2.tab_order = 10;
    tab_w3.tab_order = 10;
    let child_a = child_of(&root_a, running());
    let child_b = child_of(&root_b, running());
    let mut active = child_of(&root_a, running());
    let mut idle = child_of(&root_a, SessionState::Idle);
    active.tab_order = 10;
    idle.tab_order = 20;
    let project_session = session(Some(&p1), None, SessionState::Idle);
    let unassigned = session(None, None, SessionState::Idle);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p1.clone()),
        EventBody::ProjectUpserted(p2.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::WorktreeUpserted(w3.clone()),
        EventBody::SessionUpserted(root_a.clone()),
        EventBody::SessionUpserted(child_a.clone()),
        EventBody::SessionUpserted(root_b.clone()),
        EventBody::SessionUpserted(child_b.clone()),
        EventBody::SessionUpserted(active.clone()),
        EventBody::SessionUpserted(idle.clone()),
        EventBody::SessionUpserted(tab_w2.clone()),
        EventBody::SessionUpserted(tab_w3.clone()),
        EventBody::SessionUpserted(project_session.clone()),
        EventBody::SessionUpserted(unassigned.clone()),
    ]);
    m.toggle(NodeKey::IdleGroup(root_a.id));

    assert_eq!(
        m.drop_target(
            NodeKey::Session(child_a.id),
            before(&m, NodeKey::Session(child_b.id))
        ),
        None,
        "delegates from different parents are separate partitions"
    );
    assert_eq!(
        m.drop_target(
            NodeKey::Session(root_a.id),
            before(&m, NodeKey::Session(tab_w2.id))
        ),
        None,
        "tabs from different worktrees are separate partitions"
    );
    assert_eq!(
        m.drop_target(
            NodeKey::Worktree(w1.id),
            before(&m, NodeKey::Session(tab_w3.id))
        ),
        None,
        "worktrees from different projects are separate partitions"
    );
    assert_eq!(
        m.drop_target(
            NodeKey::Session(active.id),
            before(&m, NodeKey::Session(idle.id))
        ),
        None,
        "active and idle delegates are separate partitions"
    );
    assert_eq!(
        m.drop_target(
            NodeKey::Session(idle.id),
            before(&m, NodeKey::Session(active.id))
        ),
        None,
        "idle delegates cannot move into the active partition"
    );

    let group = NodeKey::IdleGroup(root_a.id);
    assert!(!m.can_reorder(group));
    assert_eq!(m.drop_target(group, before(&m, group)), None);
    assert!(!m.can_reorder(NodeKey::Session(project_session.id)));
    assert!(!m.can_reorder(NodeKey::Session(unassigned.id)));

    let mut hidden = session(Some(&p1), Some(&w1), SessionState::Idle);
    hidden.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden.clone()));
    m.flush();
    assert!(!m.can_reorder(NodeKey::Session(hidden.id)));
    assert_eq!(m.reorder_neighbours(NodeKey::Session(hidden.id)), None);
}

#[test]
fn drop_target_does_not_use_idle_group_as_an_anchor() {
    let p = project("p");
    let w = worktree(&p);
    let root = session(Some(&p), Some(&w), running());
    let mut active = child_of(&root, running());
    let mut active_next = child_of(&root, running());
    let mut idle = child_of(&root, SessionState::Idle);
    active.tab_order = 10;
    active_next.tab_order = 20;
    idle.tab_order = 30;
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(root.clone()),
        EventBody::SessionUpserted(active.clone()),
        EventBody::SessionUpserted(active_next.clone()),
        EventBody::SessionUpserted(idle.clone()),
    ]);
    m.toggle(NodeKey::IdleGroup(root.id));

    let group = NodeKey::IdleGroup(root.id);
    let group_boundary = before(&m, group);
    assert_eq!(
        m.drop_target(NodeKey::Session(idle.id), group_boundary),
        None
    );
    assert_eq!(
        m.drop_target(NodeKey::Session(active.id), group_boundary)
            .map(|target| (target.anchor, target.place)),
        Some((NodeKey::Session(active_next.id), Place::After))
    );
}

#[test]
fn reorder_queries_reject_invalid_or_missing_nodes() {
    let p = project("p");
    let w = worktree(&p);
    let project_session = session(Some(&p), None, SessionState::Idle);
    let unassigned = session(None, None, SessionState::Idle);
    let tab = session(Some(&p), Some(&w), SessionState::Idle);
    let mut hidden = session(Some(&p), Some(&w), SessionState::Idle);
    hidden.hidden = true;
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(project_session.clone()),
        EventBody::SessionUpserted(unassigned.clone()),
        EventBody::SessionUpserted(tab.clone()),
        EventBody::SessionUpserted(hidden.clone()),
    ]);

    for key in [
        NodeKey::Session(project_session.id),
        NodeKey::Session(unassigned.id),
        NodeKey::Session(hidden.id),
        NodeKey::IdleGroup(tab.id),
        NodeKey::Unassigned,
        NodeKey::Project(ProjectId::new()),
        NodeKey::Worktree(WorktreeId::new()),
        NodeKey::Session(SessionId::new()),
    ] {
        assert!(!m.can_reorder(key), "{key:?}");
        assert_eq!(m.reorder_neighbours(key), None, "{key:?}");
        assert_eq!(m.drop_target(key, 0), None, "{key:?}");
    }
    assert!(m.can_reorder(NodeKey::Project(p.id)));
    assert!(m.can_reorder(NodeKey::Worktree(w.id)));
    assert!(m.can_reorder(NodeKey::Session(tab.id)));
}

#[test]
fn worktree_reorder_partitions_follow_side_worktree_grouping() {
    let p = project("grouped");
    let root = worktree_with_order(&p, Some(10), 10);
    let mut member = worktree_with_order(&p, Some(20), 20);
    let mut member_next = worktree_with_order(&p, Some(30), 30);
    let top = worktree_with_order(&p, Some(40), 40);
    let root_session = session(Some(&p), Some(&root), running());
    let middle = session(Some(&p), Some(&member), running());
    member.created_by = Some(created_by(root_session.id));
    member_next.created_by = Some(created_by(middle.id));
    let mut elsewhere = child_of(&root_session, running());
    elsewhere.worktree_id = Some(member.id);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(root.clone()),
        EventBody::WorktreeUpserted(member.clone()),
        EventBody::WorktreeUpserted(member_next.clone()),
        EventBody::WorktreeUpserted(top.clone()),
        EventBody::SessionUpserted(root_session.clone()),
        EventBody::SessionUpserted(middle),
        EventBody::SessionUpserted(elsewhere.clone()),
    ]);
    m.set_side_worktrees(SideWorktrees::Flat);

    let root_key = NodeKey::Worktree(root.id);
    let member_key = NodeKey::Worktree(member.id);
    let next_key = NodeKey::Worktree(member_next.id);
    let top_key = NodeKey::Worktree(top.id);
    assert_eq!(
        m.reorder_neighbours(root_key),
        Some((None, Some(top_key))),
        "top-level neighbours skip grouped worktrees"
    );
    assert_eq!(m.reorder_neighbours(top_key), Some((Some(root_key), None)));
    assert_eq!(
        m.reorder_neighbours(member_key),
        Some((None, Some(next_key)))
    );
    assert_eq!(
        m.reorder_neighbours(next_key),
        Some((Some(member_key), None))
    );
    assert_eq!(
        m.drop_target(member_key, before(&m, top_key))
            .map(|target| (target.anchor, target.place, target.depth)),
        Some((next_key, Place::After, 2)),
        "a grouped drop at the end of the group anchors to its last member"
    );
    assert_eq!(m.drop_target(member_key, before(&m, root_key)), None);
    for dragged in [member_key, next_key] {
        for boundary in 0..=m.rows().len() {
            if let Some(target) = m.drop_target(dragged, boundary) {
                assert!(
                    [member_key, next_key].contains(&target.anchor),
                    "group drop anchored outside the group: {target:?}"
                );
            }
        }
    }
    assert_eq!(m.elsewhere_parent(elsewhere.id), Some(root_session.id));
    assert!(!m.can_reorder(NodeKey::Session(elsewhere.id)));

    m.set_side_worktrees(SideWorktrees::Off);
    assert_eq!(
        m.reorder_neighbours(root_key),
        Some((None, Some(member_key)))
    );
    assert_eq!(
        m.reorder_neighbours(member_key),
        Some((Some(root_key), Some(next_key)))
    );
    assert_eq!(
        m.reorder_neighbours(next_key),
        Some((Some(member_key), Some(top_key)))
    );
    assert_eq!(
        m.drop_target(member_key, before(&m, root_key))
            .map(|target| (target.anchor, target.place)),
        Some((root_key, Place::Before)),
        "with grouping off, every project worktree shares one partition"
    );
    assert!(!m.can_reorder(NodeKey::Session(elsewhere.id)));
}
