//! The "Idle Agents" row: which delegates it holds, how it opens and closes,
//! and that the incremental tallies behind it match a full recount.

#![allow(
    clippy::many_single_char_names,
    reason = "p/w/m/f name projects, worktrees, models and fixtures in terse tests"
)]

use fleet_core::SessionId;
use fleet_core::TurnId;
use fleet_core::model::{Project, Session, SessionState, Worktree};
use fleet_protocol::{EventBody, WorktreeEntry};

use super::tests::{
    child_of, project, running, session, shell, state_event, unassigned_session, worktree,
};
use super::{Applied, ExpandDefaults, Model, NodeKey, SessionRow, Snapshot, StateKind};

/// Delegations waiting for admission, with the same fixtures.
mod queued;

/// A project and worktree with a model over them; sessions are added one by
/// one, like events arriving.
struct Fam {
    m: Model,
    p: Project,
    w: Worktree,
}

impl Fam {
    fn new() -> Self {
        let p = project("p");
        let w = worktree(&p);
        let mut m = Model::default();
        m.apply_all([
            EventBody::ProjectUpserted(p.clone()),
            EventBody::WorktreeUpserted(w.clone()),
        ]);
        Self { m, p, w }
    }

    /// Upserts `s` and re-flattens, like a batch.
    fn push(&mut self, s: &Session) -> Applied {
        let applied = self.m.apply(EventBody::SessionUpserted(s.clone()));
        self.m.flush();
        applied
    }

    /// A top-level session (a tab).
    fn root(&mut self, title: &str, state: SessionState) -> Session {
        let mut s = session(Some(&self.p), Some(&self.w), state);
        s.title = title.into();
        self.push(&s);
        s
    }

    /// A delegate of `parent`.
    fn kid(&mut self, parent: &Session, title: &str, state: SessionState) -> Session {
        let mut s = child_of(parent, state);
        s.title = title.into();
        self.push(&s);
        s
    }

    /// Changes `s`'s state through a full upsert (so background work is kept
    /// as `s` has it) and re-flattens.
    fn set(&mut self, s: &mut Session, state: SessionState) -> Applied {
        s.state = state;
        self.push(s)
    }
}

fn awaiting() -> SessionState {
    SessionState::AwaitingApproval {
        turn: TurnId::new(),
    }
}

fn failed() -> SessionState {
    SessionState::Failed {
        reason: "boom".into(),
    }
}

fn group(s: &Session) -> NodeKey {
    NodeKey::IdleGroup(s.id)
}

fn node(s: &Session) -> NodeKey {
    NodeKey::Session(s.id)
}

#[test]
fn other_session_directories_hold_delegates_and_idle_groups_at_nested_depths() {
    let mut parent = unassigned_session("/srv/a", running());
    parent.title = "root".into();
    let mut active = child_of(&parent, running());
    active.title = "active".into();
    let mut idle = child_of(&parent, SessionState::Idle);
    idle.title = "idle".into();

    let mut m = Model::default();
    m.apply_all([
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(active.clone()),
        EventBody::SessionUpserted(idle.clone()),
    ]);
    assert_eq!(layout(&m), "root,.active,.G1");
    assert_eq!(
        m.rows().iter().map(|row| row.depth).collect::<Vec<_>>(),
        [0, 1, 2, 3, 3]
    );
    assert_eq!(m.child_count(node(&parent)), 2);
    assert_eq!(m.child_count(group(&parent)), 1);

    m.toggle(group(&parent));
    assert_eq!(layout(&m), "root,.active,.G1,..idle");
    assert_eq!(
        m.rows().iter().map(|row| row.depth).collect::<Vec<_>>(),
        [0, 1, 2, 3, 3, 4]
    );
}

#[test]
fn hiding_the_last_idle_delegate_removes_its_group_for_directories_and_tabs() {
    let parent = unassigned_session("/srv/a", running());
    let mut idle = child_of(&parent, SessionState::Idle);
    idle.title = "idle".into();
    let mut directory_model = Model::default();
    directory_model.apply_all([
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(idle.clone()),
    ]);
    assert_eq!(layout(&directory_model), "title,.G1");
    assert_eq!(directory_model.child_count(node(&parent)), 1);
    assert_eq!(directory_model.child_count(group(&parent)), 1);

    idle.hidden = true;
    directory_model.apply(EventBody::SessionUpserted(idle.clone()));
    directory_model.flush();
    assert_eq!(layout(&directory_model), "title");
    assert_eq!(directory_model.child_count(node(&parent)), 0);
    assert_eq!(directory_model.child_count(group(&parent)), 0);
    assert!(
        !directory_model
            .rows()
            .iter()
            .any(|row| row.key == group(&parent)),
        "the empty Idle Agents row is not shown"
    );

    idle.hidden = false;
    directory_model.apply(EventBody::SessionUpserted(idle));
    directory_model.flush();
    assert_eq!(layout(&directory_model), "title,.G1");
    assert_eq!(directory_model.child_count(group(&parent)), 1);

    let mut f = Fam::new();
    let tab = f.root("tab", running());
    let mut tab_idle = f.kid(&tab, "idle", SessionState::Idle);
    assert_eq!(layout(&f.m), "tab,.G1");
    assert_eq!(f.m.child_count(node(&tab)), 1);
    assert_eq!(f.m.child_count(group(&tab)), 1);

    tab_idle.hidden = true;
    f.push(&tab_idle);
    assert_eq!(layout(&f.m), "tab");
    assert_eq!(f.m.child_count(node(&tab)), 0);
    assert_eq!(f.m.child_count(group(&tab)), 0);
    tab_idle.hidden = false;
    f.push(&tab_idle);
    assert_eq!(layout(&f.m), "tab,.G1");
    assert_eq!(f.m.child_count(group(&tab)), 1);
}

#[derive(Debug, PartialEq, Eq)]
struct TallySnapshot {
    below: (u32, u32, u32),
    work: (u32, u32, u32),
    idle_failed: u32,
    active_credit: Option<u32>,
    failed_credit: Option<u32>,
    children: (usize, usize, usize),
}

#[test]
fn a_session_whose_delegates_are_all_closed_still_has_delegates() {
    // "Stop tree" reads this: a closed delegate may have running children.
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut kid = f.kid(&root, "kid", SessionState::Idle);
    f.kid(&kid, "grandchild", running());
    kid.hidden = true;
    f.push(&kid);
    assert_eq!(
        f.m.children(root.id).count(),
        0,
        "the closed delegate is not listed"
    );
    assert!(
        f.m.has_delegates(root.id),
        "but the root still has delegates"
    );
}

fn tally_snapshot(
    m: &Model,
    parent: SessionId,
    active: SessionId,
    failed: SessionId,
) -> TallySnapshot {
    let below = m.below_of(parent);
    let kids = m.session_children.get(&parent);
    let work = (
        kids.map_or(0, |kids| kids.work.busy),
        kids.map_or(0, |kids| kids.work.failed),
        kids.map_or(0, |kids| kids.work.needs),
    );
    TallySnapshot {
        below: (below.busy, below.failed, below.needs),
        work,
        idle_failed: m.failed_in_group(parent),
        active_credit: m.credited.get(&active).map(|load| load.failed),
        failed_credit: m.credited.get(&failed).map(|load| load.failed),
        children: kids.map_or((0, 0, 0), |kids| {
            (kids.active.len(), kids.idle.len(), kids.closed.len())
        }),
    }
}

#[test]
fn hidden_delegates_leave_and_restore_parent_tallies_across_state_changes() {
    let mut parent = unassigned_session("/srv/a", running());
    parent.title = "root".into();
    let active = child_of(&parent, running());
    let broken = child_of(&parent, failed());
    let mut m = Model::default();
    m.apply_all([
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(active.clone()),
        EventBody::SessionUpserted(broken.clone()),
    ]);
    let before = tally_snapshot(&m, parent.id, active.id, broken.id);
    assert_eq!(before.below, (1, 1, 0));
    assert_eq!(before.work, (1, 1, 0));
    assert_eq!(m.failed_in_group(parent.id), 1);
    assert!(m.has_background_below(parent.id));

    let mut hidden_active = active.clone();
    hidden_active.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden_active.clone()));
    m.flush();
    assert!(!m.has_background_below(parent.id));
    assert_eq!(m.failed_in_group(parent.id), 1);
    assert_eq!(
        tally_snapshot(&m, parent.id, active.id, broken.id),
        TallySnapshot {
            below: (0, 1, 0),
            work: (0, 1, 0),
            idle_failed: 1,
            active_credit: None,
            failed_credit: Some(1),
            children: (0, 1, 1),
        }
    );

    hidden_active.hidden = false;
    m.apply(EventBody::SessionUpserted(hidden_active.clone()));
    m.flush();
    assert!(m.has_background_below(parent.id));
    assert_eq!(tally_snapshot(&m, parent.id, active.id, broken.id), before);

    let mut hidden_broken = broken.clone();
    hidden_broken.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden_broken.clone()));
    m.flush();
    assert_eq!(m.failed_in_group(parent.id), 0);
    assert_eq!(m.child_count(group(&parent)), 0);
    hidden_broken.hidden = false;
    m.apply(EventBody::SessionUpserted(hidden_broken));
    m.flush();
    assert_eq!(m.failed_in_group(parent.id), 1);
    assert_eq!(tally_snapshot(&m, parent.id, active.id, broken.id), before);

    // State events and full upserts while closed update the session itself,
    // but its new load joins the parent only when it is reopened.
    hidden_active.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden_active.clone()));
    m.flush();
    m.apply(state_event(&hidden_active, awaiting()));
    assert!(!m.has_background_below(parent.id));
    hidden_active.state = failed();
    m.apply(EventBody::SessionUpserted(hidden_active.clone()));
    assert!(!m.has_background_below(parent.id));
    assert_eq!(m.failed_in_group(parent.id), 1);
    assert!(m.session(active.id).is_some_and(SessionRow::is_failed));

    hidden_active.hidden = false;
    m.apply(EventBody::SessionUpserted(hidden_active));
    m.flush();
    assert!(!m.has_background_below(parent.id));
    assert_eq!(m.failed_in_group(parent.id), 2);
    assert_eq!(
        tally_snapshot(&m, parent.id, active.id, broken.id),
        TallySnapshot {
            below: (0, 2, 0),
            work: (0, 2, 0),
            idle_failed: 2,
            active_credit: Some(1),
            failed_credit: Some(1),
            children: (0, 2, 0),
        }
    );
}

#[test]
fn other_session_delegate_seen_before_parent_is_nested_under_its_directory() {
    let mut parent = unassigned_session("/srv/a", running());
    parent.title = "root".into();
    let mut child = child_of(&parent, running());
    child.title = "child".into();
    let mut m = Model::default();
    m.apply_all([
        EventBody::SessionUpserted(child.clone()),
        EventBody::SessionUpserted(parent.clone()),
    ]);

    assert_eq!(layout(&m), "root,.child");
    assert_eq!(
        m.rows().iter().map(|row| row.depth).collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert_eq!(m.child_count(node(&parent)), 1);
    assert_eq!(m.session(child.id).unwrap().parent, Some(parent.id));
}

/// The rows below the worktree: a session's title, an "Idle Agents" row as
/// `G<count>`, each prefixed with a dot per level under the top-level tabs.
fn layout(m: &Model) -> String {
    let rows: Vec<String> = m
        .rows()
        .iter()
        .filter_map(|row| {
            let label = match row.key {
                NodeKey::Session(id) => m.session(id)?.title.to_string(),
                NodeKey::IdleGroup(_) => format!("G{}", m.child_count(row.key)),
                NodeKey::Queued(id) => format!("Q:{}", m.queued_delegate(id)?.title),
                NodeKey::Project(_)
                | NodeKey::Worktree(_)
                | NodeKey::Unassigned
                | NodeKey::Directory(_)
                | NodeKey::Group(_)
                | NodeKey::GroupEmpty(_)
                | NodeKey::Pinned(_)
                | NodeKey::PinnedOthers(_)
                | NodeKey::PinDivider => return None,
            };
            Some(format!("{}{label}", ".".repeat(usize::from(row.depth - 2))))
        })
        .collect();
    rows.join(",")
}

// -- which delegates are idle ---------------------------------------------------

#[test]
fn idle_delegates_fold_into_one_row_after_the_active_ones_in_order() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let i1 = f.kid(&root, "i1", SessionState::Idle);
    f.kid(&root, "a1", running());
    f.kid(&root, "i2", SessionState::Parked);
    f.kid(&root, "a2", awaiting());
    f.kid(&root, "i3", SessionState::Stopped);
    f.kid(&root, "a3", SessionState::Starting);

    // Active ones keep their order, then one closed row with a count.
    assert_eq!(layout(&f.m), "root,.a1,.a2,.a3,.G3");
    assert!(!f.m.is_expanded(group(&root)), "closed by default");
    f.m.toggle(group(&root));
    assert_eq!(
        layout(&f.m),
        "root,.a1,.a2,.a3,.G3,..i1,..i2,..i3",
        "members sit one level under the row, in their own order"
    );
    // The parent still counts every delegate, whichever list it is in.
    assert_eq!(f.m.child_count(node(&root)), 6);
    assert_eq!(f.m.child_count(group(&root)), 3);
    let in_order: Vec<_> = f.m.children(root.id).map(|c| c.title.to_string()).collect();
    assert_eq!(in_order, ["i1", "a1", "i2", "a2", "i3", "a3"]);
    // The group row is a child of its session: indented like its delegates.
    let depths: Vec<u8> = f.m.rows().iter().map(|r| r.depth).collect();
    assert_eq!(depths, [0, 1, 2, 3, 3, 3, 3, 4, 4, 4]);
    assert_eq!(
        f.m.session(i1.id).map(SessionRow::is_idle_agent),
        Some(true)
    );
}

#[test]
fn each_list_keeps_tab_order_not_arrival_order() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    for (title, tab, state) in [
        ("x", 2, SessionState::Idle),
        ("y", 1, SessionState::Idle),
        ("z", 3, SessionState::Idle),
        ("q", 5, running()),
        ("r", 4, running()),
    ] {
        let mut s = child_of(&root, state);
        s.title = title.into();
        s.tab_order = tab;
        f.push(&s);
    }
    f.m.toggle(group(&root));
    assert_eq!(layout(&f.m), "root,.r,.q,.G3,..y,..x,..z");
}

#[test]
fn the_rule_applies_at_every_level() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c1 = f.kid(&root, "c1", SessionState::Idle);
    f.kid(&c1, "c1x", running());
    f.kid(&c1, "c1y", SessionState::Idle);
    let c2 = f.kid(&root, "c2", SessionState::Idle);
    f.kid(&c2, "c2z", SessionState::Idle);
    f.kid(&root, "c3", SessionState::Stopped);

    // c1 has something running below it, so it stays out of the root's group,
    // and under it the idle c1y has its own row. c2 and c3 are idle all the
    // way down.
    assert_eq!(layout(&f.m), "root,.c1,..c1x,..G1,.G2");
    f.m.toggle(group(&root));
    assert_eq!(
        layout(&f.m),
        "root,.c1,..c1x,..G1,.G2,..c2,...c2z,..c3",
        "a member's own delegates show directly, not under a second row"
    );
}

#[test]
fn something_active_deep_down_keeps_its_whole_ancestry_out() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    let d = f.kid(&c, "d", SessionState::Idle);
    let mut e = f.kid(&d, "e", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1");

    // e starts working: c, d and e are all outside the idle rows now.
    assert_eq!(f.set(&mut e, running()), Applied::Structure);
    assert_eq!(layout(&f.m), "root,.c,..d,...e");

    // e settles: the whole branch folds back under one row.
    assert_eq!(f.set(&mut e, SessionState::Idle), Applied::Structure);
    assert_eq!(layout(&f.m), "root,.G1");

    // A middle level working takes its ancestors out, and its own idle
    // delegates stay folded under it.
    let mut d = d;
    f.set(&mut d, running());
    assert_eq!(layout(&f.m), "root,.c,..d,...G1");
}

#[test]
fn background_work_is_active_and_failed_is_idle() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut waiting = child_of(&root, SessionState::Idle);
    waiting.title = "waiting".into();
    waiting.background = vec![shell("t1")];
    f.push(&waiting);
    let mut broken = f.kid(&root, "broken", failed());
    f.kid(&root, "quiet", SessionState::Idle);

    // The purple Waiting state counts as active; a failed session is idle
    // like the others, so it folds in (the row flags it).
    assert_eq!(layout(&f.m), "root,.waiting,.G2");
    assert_eq!(f.m.failed_in_group(root.id), 1);

    // The task ends: it settles into the group.
    waiting.background.clear();
    assert_eq!(f.push(&waiting), Applied::Structure);
    assert_eq!(layout(&f.m), "root,.G3");

    // A retry takes the failed session out; when it fails again it folds back.
    f.set(&mut broken, running());
    assert_eq!(layout(&f.m), "root,.broken,.G2");
    assert_eq!(f.m.failed_in_group(root.id), 0);
    f.set(&mut broken, failed());
    assert_eq!(layout(&f.m), "root,.G3");
    assert_eq!(f.m.failed_in_group(root.id), 1);
}

#[test]
fn a_failed_grandchild_folds_in_with_its_ancestry() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    f.kid(&c, "boom", failed());
    assert_eq!(layout(&f.m), "root,.G1");
    assert_eq!(f.m.failed_in_group(root.id), 1);
}

#[test]
fn a_busy_session_below_a_failed_one_keeps_the_branch_out() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", failed());
    f.kid(&c, "d", running());
    // The branch has work in it, so it stays in the list, and its failure is
    // in no row.
    assert_eq!(layout(&f.m), "root,.c,..d");
    assert_eq!(f.m.failed_in_group(root.id), 0);
    // A failed session that still holds background work is busy, not idle.
    let mut e = child_of(&root, failed());
    e.title = "e".into();
    e.background = vec![shell("t")];
    f.push(&e);
    assert_eq!(layout(&f.m), "root,.c,..d,.e");
    assert_eq!(f.m.failed_in_group(root.id), 0);
}

#[test]
fn a_session_with_no_delegates_gets_no_row_and_roots_are_never_grouped() {
    let mut f = Fam::new();
    let a = f.root("a", SessionState::Idle);
    let b = f.root("b", SessionState::Idle);
    assert_eq!(layout(&f.m), "a,b", "top-level sessions are always shown");
    assert_eq!(f.m.child_count(group(&a)), 0);
    assert_eq!(f.m.child_count(group(&b)), 0);
}

// -- opening and closing the row ------------------------------------------------

#[test]
fn an_opened_row_stays_open_as_members_come_and_go() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut i1 = f.kid(&root, "i1", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1");
    f.m.toggle(group(&root));
    assert_eq!(layout(&f.m), "root,.G1,..i1");

    // The only member starts working: the row goes away, nothing to show...
    f.set(&mut i1, running());
    assert_eq!(layout(&f.m), "root,.i1");
    // ...and comes back open when there is something to hold again, with a
    // newcomer joining it.
    f.set(&mut i1, SessionState::Idle);
    f.kid(&root, "i2", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G2,..i1,..i2");

    // Closing it is just as lasting.
    f.m.toggle(group(&root));
    f.kid(&root, "i3", SessionState::Idle);
    f.set(&mut i1, running());
    f.set(&mut i1, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G3");
}

#[test]
fn an_empty_row_disappears() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut a = f.kid(&root, "a", running());
    assert_eq!(layout(&f.m), "root,.a", "nothing idle, no row");
    f.set(&mut a, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1");
    f.set(&mut a, awaiting());
    assert_eq!(layout(&f.m), "root,.a");
    assert!(f.m.rows().iter().all(|r| r.key != group(&root)));
}

#[test]
fn the_selection_is_never_in_a_closed_row() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let i1 = f.kid(&root, "i1", SessionState::Idle);
    f.kid(&root, "i2", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G2");

    // Selecting a member from outside (a tab, a new session) opens the row,
    // and the row stays open when the selection moves on.
    let ix = f.m.select_key(node(&i1));
    assert_eq!(layout(&f.m), "root,.G2,..i1,..i2");
    assert_eq!(ix, Some(4));
    assert!(f.m.is_expanded(group(&root)));
    f.m.select_key(node(&root));
    assert_eq!(layout(&f.m), "root,.G2,..i1,..i2");

    // Closing the row the selection is in selects the row and closes it.
    f.m.select_key(node(&i1));
    f.m.toggle(group(&root));
    assert_eq!(layout(&f.m), "root,.G2");
    assert_eq!(f.m.selection(), Some(group(&root)));
    assert_eq!(f.m.selected_ix(), Some(3));
}

#[test]
fn a_selected_session_that_goes_idle_opens_the_row_it_moves_into() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut a = f.kid(&root, "a", running());
    f.kid(&root, "b", running());
    f.m.select_key(node(&a));
    assert_eq!(layout(&f.m), "root,.a,.b");

    f.set(&mut a, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.b,.G1,..a", "still on screen");
    assert_eq!(f.m.selection(), Some(node(&a)));
    assert_eq!(f.m.selected_ix(), Some(5));
}

#[test]
fn a_selection_deep_inside_opens_the_one_row_on_the_way() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    let d = f.kid(&c, "d", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1");
    f.m.select_key(node(&d));
    assert_eq!(layout(&f.m), "root,.G1,..c,...d");
    assert_eq!(f.m.selected_ix(), Some(5));
    assert_eq!(f.m.active_tab(), Some(root.id));
}

#[test]
fn the_row_navigates_like_any_expandable_row() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    f.kid(&root, "i1", SessionState::Idle);
    f.kid(&root, "i2", SessionState::Idle);
    f.m.select_key(node(&root));

    // Down from the session reaches the row; right opens it, then steps in.
    f.m.move_selection(1);
    assert_eq!(f.m.selection(), Some(group(&root)));
    f.m.expand_or_child();
    assert_eq!(layout(&f.m), "root,.G2,..i1,..i2");
    assert_eq!(f.m.selection(), Some(group(&root)));
    f.m.expand_or_child();
    let first = f.m.selection();
    assert!(
        matches!(first, Some(NodeKey::Session(id)) if f.m.session(id).is_some_and(|s| s.title == "i1"))
    );

    // Left walks back out: to the row, then closes it, then to the session.
    f.m.collapse_or_parent();
    assert_eq!(f.m.selection(), Some(group(&root)));
    f.m.collapse_or_parent();
    assert_eq!(layout(&f.m), "root,.G2");
    assert_eq!(f.m.selection(), Some(group(&root)));
    f.m.collapse_or_parent();
    assert_eq!(f.m.selection(), Some(node(&root)));

    // Enter toggles it.
    f.m.move_selection(1);
    f.m.activate();
    assert_eq!(layout(&f.m), "root,.G2,..i1,..i2");
    f.m.activate();
    assert_eq!(layout(&f.m), "root,.G2");
}

// -- groups do not nest ---------------------------------------------------------------

#[test]
fn below_a_member_the_delegates_show_directly_in_their_normal_order() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    f.kid(&c, "x", SessionState::Idle);
    let y = f.kid(&c, "y", failed());
    f.kid(&c, "z", SessionState::Parked);
    f.kid(&y, "y1", SessionState::Idle);
    f.m.toggle(group(&root));
    // c is a member; x, y, z are listed in order, as plain expandable rows
    // (y with its own delegate, the group row never repeated).
    assert_eq!(layout(&f.m), "root,.G1,..c,...x,...y,....y1,...z");
    assert!(f.m.rows().iter().all(|r| r.key != group(&c)));
    assert_eq!(f.m.child_count(node(&y)), 1);

    // They collapse and expand like any session row.
    f.m.toggle(node(&y));
    assert_eq!(layout(&f.m), "root,.G1,..c,...x,...y,...z");
    f.m.toggle(node(&c));
    assert_eq!(layout(&f.m), "root,.G1,..c");
}

#[test]
fn a_session_outside_every_group_still_splits_its_delegates() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", running());
    f.kid(&c, "i1", SessionState::Idle);
    f.kid(&c, "a1", running());
    f.kid(&c, "i2", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.c,..a1,..G2");
}

#[test]
fn a_group_inside_a_member_returns_when_an_ancestor_turns_busy() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut c = f.kid(&root, "c", SessionState::Idle);
    f.kid(&c, "i", SessionState::Idle);
    let mut a = f.kid(&c, "a", SessionState::Idle);
    f.m.toggle(group(&root));
    assert_eq!(layout(&f.m), "root,.G1,..c,...i,...a");

    // a starts working: c leaves the group, and now c is outside every group
    // and splits its own delegates.
    f.set(&mut a, running());
    assert_eq!(layout(&f.m), "root,.c,..a,..G1");

    // It settles: the group is back, and c's delegates show directly again.
    f.set(&mut a, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1,..c,...i,...a");

    // c itself working takes it out, and its idle delegates fold under it.
    f.set(&mut c, running());
    assert_eq!(layout(&f.m), "root,.c,..G2");
}

#[test]
fn a_deep_selection_opens_only_the_outer_row_and_leaves_no_inner_state() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    let d = f.kid(&c, "d", SessionState::Idle);
    let e = f.kid(&d, "e", SessionState::Idle);
    f.m.select_key(node(&e));
    assert_eq!(layout(&f.m), "root,.G1,..c,...d,....e");
    assert!(f.m.is_expanded(group(&root)));
    assert!(!f.m.expansion.contains_key(&group(&c)));
    assert!(!f.m.expansion.contains_key(&group(&d)));

    // Closing the row with the selection deep inside selects the row.
    f.m.toggle(group(&root));
    assert_eq!(layout(&f.m), "root,.G1");
    assert_eq!(f.m.selection(), Some(group(&root)));
}

#[test]
fn keys_walk_through_a_members_delegates() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let c = f.kid(&root, "c", SessionState::Idle);
    let d = f.kid(&c, "d", SessionState::Idle);
    f.kid(&d, "e", SessionState::Idle);
    f.m.select_key(node(&c));
    assert_eq!(layout(&f.m), "root,.G1,..c,...d,....e");

    // Down and right step through ordinary session rows...
    f.m.move_selection(1);
    assert_eq!(f.m.selection(), Some(node(&d)));
    f.m.expand_or_child();
    assert_eq!(
        f.m.selection().and_then(|k| match k {
            NodeKey::Session(id) => f.m.session(id).map(|s| s.title.to_string()),
            _ => None,
        }),
        Some("e".to_owned())
    );
    // ...and left closes a row with delegates showing, else goes up to the
    // session above: no row in between.
    f.m.collapse_or_parent();
    assert_eq!(f.m.selection(), Some(node(&d)));
    f.m.collapse_or_parent();
    assert_eq!(layout(&f.m), "root,.G1,..c,...d");
    f.m.collapse_or_parent();
    assert_eq!(f.m.selection(), Some(node(&c)));
    f.m.collapse_or_parent();
    assert_eq!(layout(&f.m), "root,.G1,..c");
    f.m.collapse_or_parent();
    assert_eq!(f.m.selection(), Some(group(&root)));
}

// -- the row flags failures folded into it ------------------------------------------------

#[test]
fn the_row_counts_the_failed_sessions_anywhere_inside_it() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    assert_eq!(f.m.failed_in_group(root.id), 0);
    let c = f.kid(&root, "c", SessionState::Idle);
    let d = f.kid(&c, "d", SessionState::Idle);
    let mut e = f.kid(&d, "e", failed());
    f.kid(&root, "f", failed());
    f.kid(&root, "quiet", SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G3");
    // Two deep failures' worth: e (under c, d) and f (a direct member).
    assert_eq!(f.m.failed_in_group(root.id), 2);

    // Another failure deep down counts; a recovery does not.
    let mut g = f.kid(&d, "g", failed());
    assert_eq!(f.m.failed_in_group(root.id), 3);
    f.set(&mut e, SessionState::Idle);
    assert_eq!(f.m.failed_in_group(root.id), 2);

    // Work below a member takes the whole branch (and its failures) out of the
    // row until it settles.
    f.set(&mut g, running());
    assert_eq!(layout(&f.m), "root,.c,..d,...g,...G1,.G2");
    assert_eq!(
        f.m.failed_in_group(root.id),
        1,
        "only f is still in the row"
    );
    f.set(&mut g, failed());
    assert_eq!(layout(&f.m), "root,.G3");
    assert_eq!(f.m.failed_in_group(root.id), 2);
}

#[test]
fn a_failed_session_handed_to_another_parent_moves_its_flag() {
    let mut f = Fam::new();
    let p = f.root("p", running());
    let q = f.root("q", running());
    let mut boom = f.kid(&p, "boom", failed());
    f.kid(&q, "ok", SessionState::Idle);
    assert_eq!(
        (f.m.failed_in_group(p.id), f.m.failed_in_group(q.id)),
        (1, 0)
    );

    boom.parent = Some(q.id);
    f.push(&boom);
    assert_eq!(
        (f.m.failed_in_group(p.id), f.m.failed_in_group(q.id)),
        (0, 1)
    );
}

// -- with the tree auto-collapse -------------------------------------------------

#[test]
fn newly_idle_delegates_fold_away_without_closing_an_active_root() {
    let mut f = Fam::new();
    let mut root = f.root("root", running());
    let mut a = f.kid(&root, "a", running());
    let mut b = f.kid(&root, "b", running());
    assert_eq!(layout(&f.m), "root,.a,.b");

    assert_eq!(f.set(&mut a, SessionState::Idle), Applied::Structure);
    assert_eq!(layout(&f.m), "root,.b,.G1");
    assert_eq!(f.set(&mut b, SessionState::Idle), Applied::Structure);
    assert_eq!(layout(&f.m), "root,.G2", "the root itself still works");
    assert!(f.m.is_expanded(node(&root)));

    // The root finishing is what closes the tree, as before.
    assert_eq!(f.set(&mut root, SessionState::Idle), Applied::Structure);
    assert_eq!(layout(&f.m), "root");
    assert!(!f.m.is_expanded(node(&root)));

    // Opened again it is one row; the row's own state survived underneath.
    f.m.toggle(node(&root));
    assert_eq!(layout(&f.m), "root,.G2");
    f.m.toggle(group(&root));
    f.set(&mut root, running());
    f.set(&mut root, SessionState::Idle);
    assert_eq!(layout(&f.m), "root", "closed again by a new busy-to-idle");
    f.m.toggle(node(&root));
    assert_eq!(layout(&f.m), "root,.G2,..a,..b", "the row stayed open");
}

#[test]
fn a_selected_row_holds_its_tree_open() {
    let mut f = Fam::new();
    let mut root = f.root("root", running());
    f.kid(&root, "a", SessionState::Idle);
    let mut b = f.kid(&root, "b", running());
    f.m.select_key(group(&root));
    assert_eq!(layout(&f.m), "root,.b,.G1");

    f.set(&mut b, SessionState::Idle);
    f.set(&mut root, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G2", "collapsing would hide the row");
    assert_eq!(f.m.selection(), Some(group(&root)));
}

#[test]
fn state_changes_under_a_closed_tree_or_row_leave_the_rows_alone() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut a = f.kid(&root, "a", running());
    f.m.toggle(node(&root));
    assert_eq!(layout(&f.m), "root");
    let before = f.m.structure_generation();
    assert_eq!(f.set(&mut a, SessionState::Idle), Applied::Content);
    assert_eq!(f.set(&mut a, running()), Applied::Content);
    assert!(!f.m.flush());
    assert_eq!(f.m.structure_generation(), before);

    // Back open, the row is where the state says.
    f.set(&mut a, SessionState::Idle);
    f.m.toggle(node(&root));
    assert_eq!(layout(&f.m), "root,.G1");
}

// -- moves, removal and snapshots --------------------------------------------------

#[test]
fn a_delegate_handed_to_another_parent_changes_both_groups() {
    let mut f = Fam::new();
    let a = f.root("a", running());
    let b = f.root("b", running());
    let mut x = f.kid(&a, "x", SessionState::Idle);
    f.kid(&b, "y", SessionState::Idle);
    assert_eq!(layout(&f.m), "a,.G1,b,.G1");

    x.parent = Some(b.id);
    f.push(&x);
    assert_eq!(layout(&f.m), "a,b,.G2");

    // An active delegate carries its ancestry's weight with it.
    let c = f.kid(&a, "c", SessionState::Idle);
    let mut cx = f.kid(&c, "cx", running());
    assert_eq!(layout(&f.m), "a,.c,..cx,b,.G2");
    cx.parent = Some(b.id);
    f.push(&cx);
    assert_eq!(layout(&f.m), "a,.G1,b,.cx,.G2");
}

#[test]
fn a_session_seen_before_its_parent_files_correctly() {
    let mut f = Fam::new();
    let root = session(Some(&f.p), Some(&f.w), running());
    let mut c = child_of(&root, SessionState::Idle);
    c.title = "c".into();
    let mut cx = child_of(&c, running());
    cx.title = "cx".into();
    // Grandchild, then child, then the root.
    f.push(&cx);
    f.push(&c);
    let mut root = root;
    root.title = "root".into();
    f.push(&root);
    assert_eq!(layout(&f.m), "root,.c,..cx");
    f.set(&mut cx, SessionState::Idle);
    assert_eq!(layout(&f.m), "root,.G1");
}

#[test]
fn removing_a_worktree_leaves_no_groups_or_counts() {
    let mut f = Fam::new();
    let root = f.root("root", running());
    f.kid(&root, "a", SessionState::Idle);
    f.m.toggle(group(&root));
    f.m.apply(EventBody::WorktreeRemoved {
        id: f.w.id,
        project: f.p.id,
    });
    f.m.flush();
    assert!(f.m.below.is_empty());
    assert!(f.m.session_children.is_empty());
    assert!(
        !f.m.expansion.contains_key(&group(&root)),
        "no stale view state"
    );
}

// -- the tallies match a recount -------------------------------------------------------

/// Busy and failed sessions strictly below `id`, counted the slow way.
fn recount(m: &Model, id: SessionId) -> (u32, u32) {
    // A delegate queued without a session yet is a busy delegate.
    let queued = u32::try_from(m.pending_of(id).len()).unwrap_or(u32::MAX);
    m.children(id).fold((queued, 0), |(busy, failed), c| {
        let (b, f) = recount(m, c.id);
        (
            busy + b + u32::from(c.is_busy()),
            failed + f + u32::from(c.kind() == StateKind::Failed),
        )
    })
}

/// Silent sessions strictly below `id`, the slow way.
fn silent_below(m: &Model, id: SessionId) -> u32 {
    m.children(id)
        .map(|c| u32::from(c.silent) + silent_below(m, c.id))
        .sum()
}

/// Whether `id` and everything below it is an idle agent, the slow way.
fn idle_all_the_way(m: &Model, id: SessionId) -> bool {
    m.sessions[&id].is_idle_agent() && recount(m, id).0 == 0
}

/// Failed sessions in `id`'s subtree, itself included, the slow way.
fn failed_in(m: &Model, id: SessionId) -> u32 {
    recount(m, id).1 + u32::from(m.sessions[&id].kind() == StateKind::Failed)
}

/// Whether `id` is a member of an "Idle Agents" row or below one: it, or an
/// ancestor that is not top-level, is idle all the way down. The slow way.
/// Groups hold nested delegates only: the walk stops at one listed by its own
/// place.
fn inside_group(m: &Model, id: SessionId) -> bool {
    let mut cur = id;
    while let Some(parent) = m.sessions[&cur]
        .parent
        .filter(|_| m.elsewhere_parent(cur).is_none())
    {
        if idle_all_the_way(m, cur) {
            return true;
        }
        cur = parent;
    }
    false
}

/// Everything the incremental bookkeeping promises, checked against a recount.
fn assert_consistent(m: &Model) {
    let ids: Vec<SessionId> = m.sessions.keys().copied().collect();
    for &id in &ids {
        let (busy, failed) = recount(m, id);
        let below = m.below_of(id);
        assert_eq!(
            (below.busy, below.failed),
            (busy, failed),
            "load below {id}"
        );
        assert_eq!(below.silent, silent_below(m, id), "silent below {id}");
    }
    let mut held = 0;
    let mut credited = 0;
    for (&parent, kids) in &m.session_children {
        let direct = m
            .children(parent)
            .fold(super::Load::default(), |load, child| {
                load.plus(super::Load::of(child))
            });
        assert_eq!(kids.work, direct, "direct work under {parent}");
        for list in [&kids.active, &kids.idle] {
            assert!(list.windows(2).all(|w| w[0] < w[1]), "sorted, no repeats");
        }
        let (mut failed, mut silent) = (0, 0);
        for &(_, id) in &kids.idle {
            assert!(idle_all_the_way(m, id), "{id} under {parent} is busy");
            let own = u32::from(m.sessions[&id].silent);
            let share = (failed_in(m, id), own + silent_below(m, id));
            (failed, silent) = (failed + share.0, silent + share.1);
            let held = m.credited.get(&id).copied().unwrap_or_default();
            let held = (held.failed, held.silent);
            assert_eq!(held, share, "{id}'s share of the group under {parent}");
            credited += usize::from(share != (0, 0));
        }
        for &(_, id) in &kids.active {
            assert!(
                !idle_all_the_way(m, id),
                "{id} under {parent} is idle all the way down"
            );
            assert!(
                !m.credited.contains_key(&id),
                "{id} is credited, not a member"
            );
        }
        assert_eq!(kids.idle_load.failed, failed, "failed in {parent}'s group");
        assert_eq!(kids.idle_load.silent, silent, "silent in {parent}'s group");
        assert_eq!(m.failed_in_group(parent), failed);
        // Nested, or listed by its own place (a delegate seen before its
        // parent): every delegate is held exactly once.
        held += kids.len() + kids.away.len();
    }
    assert_eq!(
        held,
        m.sessions.values().filter(|s| s.parent.is_some()).count()
    );
    assert_eq!(m.credited.len(), credited, "a share nobody is a member for");
    // The row list is well formed: groups are never empty and never inside
    // another, the selection is on a row, every session once, and below a
    // member the delegates show directly in their normal order.
    let mut seen = std::collections::HashSet::new();
    for (ix, row) in m.rows().iter().enumerate() {
        assert!(seen.insert(row.key), "{:?} listed twice", row.key);
        match row.key {
            NodeKey::IdleGroup(parent) => {
                assert!(m.child_count(row.key) > 0, "an empty group row");
                assert!(!inside_group(m, parent), "a group row inside a group");
            }
            NodeKey::Session(id) if inside_group(m, id) => {
                let shown: Vec<NodeKey> = m.rows()[ix + 1..]
                    .iter()
                    .take_while(|r| r.depth > row.depth)
                    .filter(|r| r.depth == row.depth + 1)
                    .map(|r| r.key)
                    .collect();
                let want: Vec<NodeKey> =
                    if row.depth < super::MAX_ROW_DEPTH && m.is_expanded(row.key) {
                        m.children(id).map(|c| NodeKey::Session(c.id)).collect()
                    } else {
                        Vec::new()
                    };
                assert_eq!(shown, want, "the delegates of {id}, a group member");
            }
            _ => {}
        }
    }
    if let Some(key) = m.selection() {
        assert_eq!(m.selected_ix().map(|ix| m.rows()[ix].key), Some(key));
    }
}

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).expect("31 bits fit") % n
    }
}

#[test]
fn tallies_and_groups_survive_random_churn_and_match_a_snapshot() {
    let mut rng = Lcg(0x5eed_1d1e);
    let mut f = Fam::new();
    let states = [
        SessionState::Idle,
        SessionState::Parked,
        SessionState::Stopped,
        running(),
        SessionState::Starting,
        failed(),
    ];

    // A forest of sessions, each under an earlier one or top-level, applied
    // in a shuffled order so delegates arrive before their parents.
    let mut all: Vec<Session> = Vec::new();
    for i in 0..48 {
        let state = states[rng.below(states.len())].clone();
        let s = if i < 4 || rng.below(5) == 0 {
            session(Some(&f.p), Some(&f.w), state)
        } else {
            let parent = all[rng.below(all.len())].clone();
            child_of(&parent, state)
        };
        all.push(s);
    }
    let mut order: Vec<usize> = (0..all.len()).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, rng.below(i + 1));
    }
    for ix in order {
        f.push(&all[ix]);
        assert_consistent(&f.m);
    }
    assert!(
        f.m.below.keys().all(|id| f.m.sessions.contains_key(id)),
        "every counter belongs to a session once all have arrived"
    );

    for step in 0..3000 {
        let ix = rng.below(all.len());
        match rng.below(10) {
            0..=5 => {
                let state = states[rng.below(states.len())].clone();
                f.set(&mut all[ix], state);
            }
            6 => {
                let s = &mut all[ix];
                s.background = if s.background.is_empty() {
                    vec![shell("t")]
                } else {
                    Vec::new()
                };
                let s = s.clone();
                f.push(&s);
            }
            7 if ix > 0 => {
                // Hand it to an earlier session: no cycles.
                let parent = all[rng.below(ix)].id;
                all[ix].parent = Some(parent);
                let s = all[ix].clone();
                f.push(&s);
            }
            8 => {
                let key = f.m.rows()[rng.below(f.m.rows().len())].key;
                f.m.toggle(key);
                if all[ix].parent.is_some() {
                    let mark = queued::silence(&all[ix], rng.below(2) == 0);
                    f.m.apply(EventBody::DelegationUpserted(mark));
                }
            }
            _ => {
                let ix = rng.below(f.m.rows().len());
                f.m.select_ix(ix);
                // Select something hidden now and then: the model opens the
                // rows above it.
                f.m.select_key(NodeKey::Session(all[rng.below(all.len())].id));
            }
        }
        f.m.flush();
        assert_consistent(&f.m);

        if step % 500 == 0 {
            // A fresh listing of the same sessions files the same.
            let listed = Model::from_snapshot(
                Snapshot {
                    projects: vec![f.p.clone()],
                    worktrees: vec![WorktreeEntry {
                        worktree: f.w.clone(),
                        status: None,
                        pull_request: None,
                        diff_provenance: None,
                    }],
                    sessions: f.m.sessions.values().cloned().collect::<Vec<SessionRow>>(),
                },
                ExpandDefaults::default(),
            );
            assert_consistent(&listed);
            assert_eq!(listed.below, f.m.below);
            assert_eq!(listed.credited, f.m.credited);
            // (A parent that lost its last delegate keeps an empty entry.)
            for (parent, kids) in f.m.session_children.iter().filter(|(_, k)| k.len() > 0) {
                let other = &listed.session_children[parent];
                assert_eq!(kids.idle, other.idle);
                assert_eq!(kids.active, other.active);
                assert_eq!(kids.idle_load, other.idle_load);
            }
        }
    }
}

// -- cost ---------------------------------------------------------------------------

#[test]
fn a_wide_tree_flips_and_flattens_in_proportion_to_what_changes() {
    use std::time::Instant;

    // One working session with 5,000 delegates, half of them idle.
    let delegates = 5_000;
    let mut f = Fam::new();
    let root = f.root("root", running());
    let mut kids: Vec<Session> = (0..delegates)
        .map(|i| {
            let state = if i % 2 == 0 {
                SessionState::Idle
            } else {
                running()
            };
            child_of(&root, state)
        })
        .collect();
    for k in &kids {
        f.m.apply(EventBody::SessionUpserted(k.clone()));
    }
    f.m.flush();
    assert_eq!(f.m.child_count(group(&root)), delegates / 2);
    // Closed row: the idle half costs nothing to show.
    assert_eq!(f.m.rows().len(), 2 + 1 + delegates / 2 + 1);

    // Each flip moves one delegate between the lists; a batch re-flattens once.
    let mut rng = Lcg(7);
    let flips = 20_000;
    let started = Instant::now();
    for _ in 0..flips {
        let k = &mut kids[rng.below(delegates)];
        let state = if k.state == SessionState::Idle {
            running()
        } else {
            SessionState::Idle
        };
        k.state = state.clone();
        f.m.apply(super::tests::state_event(k, state));
    }
    let flipped = started.elapsed();
    let started = Instant::now();
    f.m.flush();
    let flattened = started.elapsed();
    eprintln!("{flips} flips in a 5,000-wide tree {flipped:?}, one flatten {flattened:?}");
    assert!(flipped.as_millis() < 1_000, "flips took {flipped:?}");
    assert!(flattened.as_millis() < 50, "flatten took {flattened:?}");
    assert_consistent(&f.m);
}
