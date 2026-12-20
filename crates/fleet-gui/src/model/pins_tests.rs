//! The pinned section's one membership fact (`Model::pin_shows`), driven
//! through membership, the selection rule and the counts, for each node kind.

#![allow(
    clippy::many_single_char_names,
    reason = "p/w/a..h name the fixture's project, worktrees and sessions"
)]

use fleet_core::model::{Project, Session, SessionState, Worktree};
use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_protocol::EventBody;

use super::tests::{project, running, session, worktree};
use super::{ExpandDefaults, Model, NodeKey, PinPlace};

/// A change to make to the fixture.
type Act = fn(&mut Model, &Fleet);
/// A selection case: its name, the node whose copy is selected, the change,
/// and the key selected after it.
type Case = (
    &'static str,
    fn(&Fleet) -> NodeKey,
    Act,
    fn(&Fleet) -> NodeKey,
);

struct Fleet {
    p: ProjectId,
    /// Pinned, no pinned session; holds `a`.
    w1: WorktreeId,
    /// Holds pinned `b` (with delegates `d`, `e` pinned, and `x` failed and
    /// idle) and unpinned `c`.
    w2: WorktreeId,
    /// Not pinned; holds `h`.
    w3: WorktreeId,
    a: Session,
    b: Session,
    c: SessionId,
    d: SessionId,
    e: SessionId,
    x: SessionId,
    /// The project's own sessions: `f` pinned, `g` not.
    f: Session,
    g: SessionId,
    h: SessionId,
}

fn own(p: &Project, w: Option<&Worktree>, tab: i64) -> Session {
    let mut s = session(Some(p), w, running());
    s.tab_order = tab;
    s
}

fn delegate(p: &Project, w: &Worktree, parent: &Session, tab: i64) -> Session {
    let mut s = own(p, Some(w), tab);
    s.parent = Some(parent.id);
    s.root = parent.id;
    s.depth = 1;
    s
}

fn fleet() -> (Model, Fleet) {
    let p = project("p");
    let (mut w1, w2, w3) = (worktree(&p), worktree(&p), worktree(&p));
    w1.pinned = true;
    let a = own(&p, Some(&w1), 0);
    let mut b = own(&p, Some(&w2), 0);
    b.pinned = true;
    let c = own(&p, Some(&w2), 1);
    let d = delegate(&p, &w2, &b, 2);
    let mut e = delegate(&p, &w2, &b, 3);
    e.pinned = true;
    let mut f = own(&p, None, 0);
    f.pinned = true;
    let g = own(&p, None, 1);
    let h = own(&p, Some(&w3), 0);
    let mut x = delegate(&p, &w2, &b, 4);
    x.state = SessionState::Failed {
        reason: "failed".into(),
    };
    // Sessions in no project: one pinned in one directory, one in another.
    let mut i = session(None, None, running());
    i.cwd = "/tmp/pins-a".into();
    i.pinned = true;
    let mut j = session(None, None, running());
    j.cwd = "/tmp/pins-b".into();
    let mut m = Model::new(ExpandDefaults::default());
    let mut events = vec![EventBody::ProjectUpserted(p.clone())];
    events.extend([&w1, &w2, &w3].map(|w| EventBody::WorktreeUpserted(w.clone())));
    events.extend(
        [&a, &b, &c, &d, &e, &f, &g, &h, &x, &i, &j].map(|s| EventBody::SessionUpserted(s.clone())),
    );
    m.apply_all(events);
    let fleet = Fleet {
        p: p.id,
        w1: w1.id,
        w2: w2.id,
        w3: w3.id,
        c: c.id,
        d: d.id,
        e: e.id,
        x: x.id,
        g: g.id,
        h: h.id,
        a,
        b,
        f,
    };
    (m, fleet)
}

/// Selects the pinned copy of `node`, opening pinned rows until it shows.
fn select_copy(m: &mut Model, node: NodeKey) {
    let copy = node.pinned_copy();
    for _ in 0..8 {
        if let Some(ix) = m.rows().iter().position(|r| r.key == copy) {
            m.select_ix(ix);
            return;
        }
        let closed: Vec<NodeKey> = m
            .rows()
            .iter()
            .map(|r| r.key)
            .filter(|k| k.in_pinned_section() && k.is_container() && !m.is_expanded(*k))
            .collect();
        for key in closed {
            m.set_expanded(key, true);
        }
    }
    panic!("the copy of {node:?} is not listed");
}

#[test]
fn pinned_section_membership_selection_and_counts_per_node_kind() {
    let (m, f) = fleet();
    let others = |place| NodeKey::PinnedOthers(place);

    // Membership and the counts the section shows under each copy.
    let rows: [(&str, NodeKey, bool, Option<usize>); 17] = [
        ("pinned worktree", NodeKey::Worktree(f.w1), true, Some(1)),
        ("holder worktree", NodeKey::Worktree(f.w2), true, Some(3)),
        ("worktree", NodeKey::Worktree(f.w3), false, None),
        (
            "session under a pinned worktree",
            NodeKey::Session(f.a.id),
            true,
            None,
        ),
        ("pinned session", NodeKey::Session(f.b.id), true, Some(2)),
        ("unpinned sibling", NodeKey::Session(f.c), true, None),
        ("delegate", NodeKey::Session(f.d), true, None),
        ("pinned delegate", NodeKey::Session(f.e), true, None),
        ("idle delegate", NodeKey::Session(f.x), true, None),
        (
            "pinned project session",
            NodeKey::Session(f.f.id),
            true,
            None,
        ),
        ("project session", NodeKey::Session(f.g), true, None),
        ("session elsewhere", NodeKey::Session(f.h), false, None),
        (
            "worktree Other Sessions",
            others(PinPlace::Worktree(f.w2)),
            true,
            Some(1),
        ),
        (
            "project Other Sessions",
            others(PinPlace::Project(f.p)),
            true,
            Some(1),
        ),
        ("project", NodeKey::Project(f.p), true, Some(4)),
        ("no-project section", NodeKey::Unassigned, true, Some(1)),
        ("the divider", NodeKey::PinDivider, false, None),
    ];
    for (name, node, member, count) in rows {
        assert_eq!(m.pin_shows(node), member, "membership of {name}");
        if let Some(count) = count {
            let copy = match node {
                NodeKey::PinnedOthers(_) => node,
                node => node.pinned_copy(),
            };
            assert_eq!(m.child_count(copy), count, "rows under {name}");
        }
    }
    // The tree keeps its own counts: two directories in no project.
    assert_eq!(m.child_count(NodeKey::Unassigned), 2, "tree directories");

    // The creator mark: a pinned delegate names its parent in both sections
    // (listed away from it in the pinned section); others as the tree does.
    for (name, id, creator) in [
        ("pinned delegate", f.e, Some(f.b.id)),
        ("delegate", f.d, None),
        ("pinned session", f.b.id, None),
    ] {
        assert_eq!(m.creator_mark(id), creator, "creator mark of {name}");
    }
    // A pinned Idle Agents row has no failure tint; the tree's keeps its own.
    let group = NodeKey::IdleGroup(f.b.id);
    assert_eq!(m.failed_in_group_row(group), 1, "tree Idle Agents tint");
    assert_eq!(
        m.failed_in_group_row(group.pinned_copy()),
        0,
        "pinned Idle Agents tint"
    );

    // The selection rule: a collapse selects the collapsed row; a hidden copy
    // still in the section stays selected; a copy that left the section
    // selects the tree row.
    let collapse_w1: Act = |m, f| {
        m.set_expanded(NodeKey::Worktree(f.w1).pinned_copy(), false);
    };
    let collapse_w2: Act = |m, f| {
        m.set_expanded(NodeKey::Worktree(f.w2).pinned_copy(), false);
    };
    let unpin_b: Act = |m, f| {
        let mut b = f.b.clone();
        b.pinned = false;
        m.apply_all([EventBody::SessionUpserted(b)]);
    };
    let unpin_w1: Act = |m, f| {
        let mut w = m.worktree(f.w1).expect("w1").worktree.clone();
        w.pinned = false;
        m.apply_all([EventBody::WorktreeUpserted(w)]);
    };
    let unpin_f: Act = |m, f| {
        let mut s = f.f.clone();
        s.pinned = false;
        m.apply_all([EventBody::SessionUpserted(s)]);
    };
    let cases: [Case; 5] = [
        (
            "collapse above a session",
            |f| NodeKey::Session(f.a.id),
            collapse_w1,
            |f| NodeKey::Worktree(f.w1).pinned_copy(),
        ),
        (
            "collapse above a delegate",
            |f| NodeKey::Session(f.d),
            collapse_w2,
            |f| NodeKey::Worktree(f.w2).pinned_copy(),
        ),
        (
            "unpin, still in the section",
            |f| NodeKey::Session(f.b.id),
            unpin_b,
            |f| NodeKey::Session(f.b.id).pinned_copy(),
        ),
        (
            "unpin of its worktree",
            |f| NodeKey::Session(f.a.id),
            unpin_w1,
            |f| NodeKey::Session(f.a.id),
        ),
        (
            "unpin of a project session",
            |f| NodeKey::Session(f.f.id),
            unpin_f,
            |f| NodeKey::Session(f.f.id),
        ),
    ];
    for (name, node, act, want) in cases {
        let (mut m, f) = fleet();
        select_copy(&mut m, node(&f));
        act(&mut m, &f);
        assert_eq!(m.selected_key(), Some(want(&f)), "selection after {name}");
        assert!(m.selected_ix().is_some(), "selected row shown after {name}");
    }
}

#[test]
fn selecting_another_filtered_result_clears_pinned_from() {
    let (mut m, f) = fleet();
    select_copy(&mut m, NodeKey::Session(f.b.id));
    m.update_nav_filter(|fl| fl.projects = vec![f.p]);
    m.flush();
    let c_ix = m
        .rows()
        .iter()
        .position(|r| r.key == NodeKey::Session(f.c))
        .expect("filtered row for c");
    m.select_ix(c_ix);
    let b_ix = m
        .rows()
        .iter()
        .position(|r| r.key == NodeKey::Session(f.b.id))
        .expect("filtered row for b");
    m.select_ix(b_ix);
    m.update_nav_filter(|fl| fl.projects.clear());
    m.flush();
    assert_eq!(
        m.selected_key(),
        Some(NodeKey::Session(f.b.id)),
        "clearing the filter must not resurrect stale pinned_from"
    );
    assert!(m.selected_ix().is_some());
}

#[test]
fn pinning_last_unpinned_idle_child_while_filtering_selects_tree_group() {
    let (mut m, f) = fleet();
    select_copy(&mut m, NodeKey::IdleGroup(f.b.id));
    m.update_nav_filter(|fl| fl.query = "zzqqxx".into());
    m.flush();
    let mut x = m.session(f.x).expect("x").clone();
    x.pinned = true;
    m.upsert_session(x);
    m.flush();
    m.update_nav_filter(|fl| fl.query.clear());
    m.flush();
    assert_eq!(
        m.selected_key(),
        Some(NodeKey::IdleGroup(f.b.id)),
        "must land on surviving tree IdleGroup when pinned IdleGroup disappears"
    );
    assert!(m.selected_ix().is_some());
}
