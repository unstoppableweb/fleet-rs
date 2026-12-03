//! Side-worktree grouping: the sidebar's grouped and flat row contract.

#![allow(
    clippy::many_single_char_names,
    reason = "p/a/b/c/d/s abbreviate projects, worktrees and sessions in fixtures"
)]

use fleet_core::SessionId;
use fleet_core::model::{CreatedVia, CreationKind, Project, Session, Worktree, WorktreeCreation};
use fleet_protocol::EventBody;

use super::tests::{child_of, project, running, session, worktree};
use super::{Model, NodeKey};
use crate::prefs::SideWorktrees;

fn ordered_worktree(p: &Project, rank: i64) -> Worktree {
    Worktree {
        rank: Some(rank),
        ..worktree(p)
    }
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

struct Chain {
    p: Project,
    a: Worktree,
    b: Worktree,
    c: Worktree,
    d: Worktree,
    sa: Session,
    sb: Session,
    sc: Session,
}

fn chain() -> Chain {
    let p = project("chain");
    let a = ordered_worktree(&p, 10);
    let mut b = ordered_worktree(&p, 20);
    let mut c = ordered_worktree(&p, 30);
    let mut d = ordered_worktree(&p, 40);
    let sa = session(Some(&p), Some(&a), running());
    let sb = session(Some(&p), Some(&b), running());
    let sc = session(Some(&p), Some(&c), running());
    b.created_by = Some(created_by(sa.id));
    c.created_by = Some(created_by(sb.id));
    d.created_by = Some(created_by(sc.id));
    Chain {
        p,
        a,
        b,
        c,
        d,
        sa,
        sb,
        sc,
    }
}

fn chain_events(c: &Chain) -> Vec<EventBody> {
    vec![
        EventBody::ProjectUpserted(c.p.clone()),
        EventBody::WorktreeUpserted(c.a.clone()),
        EventBody::WorktreeUpserted(c.b.clone()),
        EventBody::WorktreeUpserted(c.c.clone()),
        EventBody::WorktreeUpserted(c.d.clone()),
        EventBody::SessionUpserted(c.sa.clone()),
        EventBody::SessionUpserted(c.sb.clone()),
        EventBody::SessionUpserted(c.sc.clone()),
    ]
}

fn expected_rows(c: &Chain, grouped: bool) -> Vec<(NodeKey, u8)> {
    let mut rows = vec![
        (NodeKey::Project(c.p.id), 0),
        (NodeKey::Worktree(c.a.id), 1),
        (NodeKey::Session(c.sa.id), 2),
    ];
    if grouped {
        rows.extend([
            (NodeKey::Worktree(c.b.id), 2),
            (NodeKey::Session(c.sb.id), 3),
            (NodeKey::Worktree(c.c.id), 2),
            (NodeKey::Session(c.sc.id), 3),
            (NodeKey::Worktree(c.d.id), 2),
        ]);
    } else {
        rows.extend([
            (NodeKey::Worktree(c.b.id), 1),
            (NodeKey::Session(c.sb.id), 2),
            (NodeKey::Worktree(c.c.id), 1),
            (NodeKey::Session(c.sc.id), 2),
            (NodeKey::Worktree(c.d.id), 1),
        ]);
    }
    rows
}

fn row_keys_and_depths(m: &Model) -> Vec<(NodeKey, u8)> {
    m.rows().iter().map(|row| (row.key, row.depth)).collect()
}

#[test]
fn three_link_creation_chain_groups_flat_and_toggle_restores_flat_order() {
    let c = chain();
    let mut m = Model::default();
    m.apply_all(chain_events(&c));

    assert_eq!(m.side_worktrees(), SideWorktrees::Off);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, false));
    m.set_side_worktrees(SideWorktrees::Flat);
    assert_eq!(m.side_worktrees(), SideWorktrees::Flat);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, true));
    assert_eq!(m.child_count(NodeKey::Worktree(c.a.id)), 4);
    for w in [&c.b, &c.c, &c.d] {
        assert_eq!(
            m.visual_parent(NodeKey::Worktree(w.id)),
            Some(NodeKey::Worktree(c.a.id))
        );
    }

    m.set_side_worktrees(SideWorktrees::Off);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, false));
    m.set_side_worktrees(SideWorktrees::Flat);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, true));
}

#[test]
fn late_intermediate_worktree_regroups_arrived_descendants() {
    let c = chain();
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(c.p.clone()),
        EventBody::WorktreeUpserted(c.a.clone()),
        EventBody::SessionUpserted(c.sa.clone()),
        // C and D, and the sessions that created them, arrive before B.
        EventBody::WorktreeUpserted(c.d.clone()),
        EventBody::WorktreeUpserted(c.c.clone()),
        EventBody::SessionUpserted(c.sc.clone()),
        EventBody::SessionUpserted(c.sb.clone()),
    ]);
    m.set_side_worktrees(SideWorktrees::Flat);
    assert_eq!(
        row_keys_and_depths(&m),
        [
            (NodeKey::Project(c.p.id), 0),
            (NodeKey::Worktree(c.a.id), 1),
            (NodeKey::Session(c.sa.id), 2),
            (NodeKey::Worktree(c.c.id), 1),
            (NodeKey::Session(c.sc.id), 2),
            (NodeKey::Worktree(c.d.id), 1),
        ]
    );

    m.apply_all([EventBody::WorktreeUpserted(c.b.clone())]);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, true));
}

#[test]
fn removing_and_recreating_an_intermediate_worktree_breaks_and_repairs_grouping() {
    let c = chain();
    let mut m = Model::default();
    m.apply_all(chain_events(&c));
    m.set_side_worktrees(SideWorktrees::Flat);

    m.apply_all([EventBody::WorktreeRemoved {
        id: c.c.id,
        project: c.p.id,
    }]);
    assert_eq!(
        row_keys_and_depths(&m),
        [
            (NodeKey::Project(c.p.id), 0),
            (NodeKey::Worktree(c.a.id), 1),
            (NodeKey::Session(c.sa.id), 2),
            (NodeKey::Worktree(c.b.id), 2),
            (NodeKey::Session(c.sb.id), 3),
            (NodeKey::Worktree(c.d.id), 1),
        ]
    );
    assert_eq!(
        m.visual_parent(NodeKey::Worktree(c.d.id)),
        Some(NodeKey::Project(c.p.id))
    );

    m.apply_all([
        EventBody::WorktreeUpserted(c.c.clone()),
        EventBody::SessionUpserted(c.sc.clone()),
    ]);
    assert_eq!(row_keys_and_depths(&m), expected_rows(&c, true));
}

#[test]
fn cycles_and_cross_project_creation_chains_stay_top_level() {
    let p1 = project("cycle");
    let p2 = project("other");
    let mut w1 = ordered_worktree(&p1, 10);
    let mut w2 = ordered_worktree(&p1, 20);
    let s1 = session(Some(&p1), Some(&w1), running());
    let s2 = session(Some(&p1), Some(&w2), running());
    w1.created_by = Some(created_by(s2.id));
    w2.created_by = Some(created_by(s1.id));

    let other_root = ordered_worktree(&p2, 10);
    let foreign_creator = session(Some(&p2), Some(&other_root), running());
    let mut cross_project = ordered_worktree(&p1, 30);
    cross_project.created_by = Some(created_by(foreign_creator.id));

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p1.clone()),
        EventBody::ProjectUpserted(p2.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::WorktreeUpserted(other_root.clone()),
        EventBody::WorktreeUpserted(cross_project.clone()),
        EventBody::SessionUpserted(s1),
        EventBody::SessionUpserted(s2),
        EventBody::SessionUpserted(foreign_creator),
    ]);
    m.set_side_worktrees(SideWorktrees::Flat);

    for (w, p) in [
        (&w1, &p1),
        (&w2, &p1),
        (&other_root, &p2),
        (&cross_project, &p1),
    ] {
        assert_eq!(
            m.visual_parent(NodeKey::Worktree(w.id)),
            Some(NodeKey::Project(p.id))
        );
        assert_eq!(
            m.rows()
                .iter()
                .find(|row| row.key == NodeKey::Worktree(w.id))
                .map(|row| row.depth),
            Some(1)
        );
    }
}

#[test]
fn turning_grouping_on_keeps_a_selection_under_a_collapsed_origin() {
    let c = chain();
    let mut m = Model::default();
    m.apply_all(chain_events(&c));
    m.set_expanded(NodeKey::Worktree(c.a.id), false);
    m.select_key(NodeKey::Session(c.sc.id));

    m.set_side_worktrees(SideWorktrees::Flat);
    assert_eq!(m.selection(), Some(NodeKey::Session(c.sc.id)));
    let ix = m.selected_ix().expect("the selected row stays listed");
    assert_eq!(m.rows()[ix].key, NodeKey::Session(c.sc.id));
}

#[test]
fn a_listing_without_the_closed_creators_still_groups_by_recorded_worktrees() {
    let mut c = chain();
    let (a, b, cc) = (c.a.id, c.b.id, c.c.id);
    for (w, from) in [(&mut c.b, a), (&mut c.c, b), (&mut c.d, cc)] {
        w.created_by
            .as_mut()
            .expect("created by a session")
            .worktree = Some(from);
    }
    // The creators' tabs were closed: a listing leaves their rows out.
    let entry = |w: &Worktree| fleet_protocol::WorktreeEntry {
        worktree: w.clone(),
        status: None,
        pull_request: None,
        diff_provenance: None,
    };
    let snapshot = super::Snapshot {
        projects: vec![c.p.clone()],
        worktrees: [&c.a, &c.b, &c.c, &c.d].map(entry).into(),
        sessions: Vec::new(),
    };
    let mut m = Model::from_snapshot(snapshot, super::ExpandDefaults::default());
    m.set_side_worktrees(SideWorktrees::Flat);
    for w in [&c.b, &c.c, &c.d] {
        assert_eq!(
            m.visual_parent(NodeKey::Worktree(w.id)),
            Some(NodeKey::Worktree(c.a.id))
        );
    }
}

#[test]
fn nested_mode_lists_each_side_worktree_under_the_worktree_that_created_it() {
    let c = chain();
    let mut m = Model::default();
    m.apply_all(chain_events(&c));
    m.set_side_worktrees(SideWorktrees::Nested);
    assert_eq!(
        row_keys_and_depths(&m),
        [
            (NodeKey::Project(c.p.id), 0),
            (NodeKey::Worktree(c.a.id), 1),
            (NodeKey::Session(c.sa.id), 2),
            (NodeKey::Worktree(c.b.id), 2),
            (NodeKey::Session(c.sb.id), 3),
            (NodeKey::Worktree(c.c.id), 3),
            (NodeKey::Session(c.sc.id), 4),
            (NodeKey::Worktree(c.d.id), 4),
        ]
    );
    for (w, parent) in [(&c.b, &c.a), (&c.c, &c.b), (&c.d, &c.c)] {
        assert_eq!(
            m.visual_parent(NodeKey::Worktree(w.id)),
            Some(NodeKey::Worktree(parent.id))
        );
    }
    // Breaking the chain at C lists C and D at the top level, in every mode.
    m.apply(EventBody::WorktreeRemoved {
        id: c.b.id,
        project: c.p.id,
    });
    m.flush();
    for w in [&c.c, &c.d] {
        assert_eq!(
            m.visual_parent(NodeKey::Worktree(w.id)),
            Some(NodeKey::Project(c.p.id))
        );
    }
}

#[test]
fn nesting_side_worktrees_never_hides_a_delegate_chain() {
    // Twelve worktrees each created by a session in the one before (the
    // longest creation chain followed), then ten delegates (the default
    // delegation limit) under a session in the last.
    let p = project("deep");
    let mut events = vec![EventBody::ProjectUpserted(p.clone())];
    let mut creator: Option<SessionId> = None;
    let mut last = None;
    for rank in 0..12 {
        let mut wt = ordered_worktree(&p, rank);
        wt.created_by = creator.map(created_by);
        let s = session(Some(&p), Some(&wt), running());
        creator = Some(s.id);
        events.push(EventBody::WorktreeUpserted(wt));
        last = Some(s.clone());
        events.push(EventBody::SessionUpserted(s));
    }
    let mut parent = last.expect("twelve worktrees");
    for _ in 0..10 {
        let kid = child_of(&parent, running());
        events.push(EventBody::SessionUpserted(kid.clone()));
        parent = kid;
    }
    let deepest = parent.id;
    let mut m = Model::default();
    m.apply_all(events);
    for mode in [
        SideWorktrees::Off,
        SideWorktrees::Nested,
        SideWorktrees::Flat,
    ] {
        m.set_side_worktrees(mode);
        assert!(
            m.rows()
                .iter()
                .any(|row| row.key == NodeKey::Session(deepest)),
            "{mode:?} lists the deepest delegate"
        );
    }
}
