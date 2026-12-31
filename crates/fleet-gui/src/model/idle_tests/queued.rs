//! Delegations waiting for admission: a row of their own under the parent
//! until their session row arrives, counted as busy delegates, and replaced
//! wholesale by the read on connect.

use fleet_core::SessionId;
use fleet_core::model::SessionState;
use fleet_core::model::{Delegation, DelegationPhase, DelegationStatus, DelegationWait, Session};
use fleet_protocol::EventBody;

use super::super::tests::{child_of, running, session, state_event};
use super::{
    Applied, ExpandDefaults, Fam, Model, NodeKey, SessionRow, Snapshot, WorktreeEntry,
    assert_consistent, group, layout, node,
};

/// A delegation of `parent` titled `title`, waiting on `wait` (or not).
fn delegation(parent: &Session, title: &str, wait: Option<DelegationWait>) -> Delegation {
    Delegation {
        child: SessionId::new(),
        parent: parent.id,
        root: parent.root,
        depth: parent.depth + 1,
        generation: 1,
        status: if wait.is_some() {
            DelegationStatus::Queued
        } else {
            DelegationStatus::Running
        },
        description: title.into(),
        created_at: fleet_core::Timestamp(0),
        updated_at: fleet_core::Timestamp(0),
        project: parent.project_id,
        phase: DelegationPhase::Queued,
        tool_item: None,
        reason: None,
        results: Vec::new(),
        notified: true,
        waiting_on: wait,
        silent: false,
    }
}

/// Applies `d`'s record and re-flattens, like a batch.
fn delegated(f: &mut Fam, d: &Delegation) -> Applied {
    let applied = f.m.apply(EventBody::DelegationUpserted(d.clone()));
    f.m.flush();
    applied
}

#[test]
fn a_queued_delegate_is_listed_under_its_parent_until_its_session_row_arrives() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    f.kid(&root, "done", SessionState::Idle);
    let mut d = delegation(&root, "task", Some(DelegationWait::LiveSessions));
    assert_eq!(delegated(&mut f, &d), Applied::Structure);
    // A busy delegate: after the working ones, before the idle ones.
    assert_eq!(layout(&f.m), "Root,.Q:task,.G1");
    assert_eq!(f.m.child_count(node(&root)), 2, "counted as a delegate");
    assert_eq!(f.m.waiting_on(d.child), Some(DelegationWait::LiveSessions));
    assert_consistent(&f.m);
    // The same record again changes nothing; a new limit is content.
    assert_eq!(delegated(&mut f, &d), Applied::Ignored);
    d.waiting_on = Some(DelegationWait::TreeConcurrency);
    assert_eq!(delegated(&mut f, &d), Applied::Content);

    // The session row arrives (admitted, starting): it replaces the row.
    let mut s = child_of(&root, SessionState::Starting);
    s.id = d.child;
    s.title = "task".into();
    assert_eq!(f.push(&s), Applied::Structure);
    assert_eq!(layout(&f.m), "Root,.task,.G1");
    assert_eq!(f.m.child_count(node(&root)), 2);
    assert_consistent(&f.m);
    // Admitted: it no longer waits.
    d.waiting_on = None;
    d.status = DelegationStatus::Running;
    delegated(&mut f, &d);
    assert_eq!(f.m.waiting_on(d.child), None);
    assert_eq!(layout(&f.m), "Root,.task,.G1");
    assert_consistent(&f.m);
}

#[test]
fn a_parked_delegate_whose_next_run_waits_is_marked_on_its_own_row() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let parked = f.kid(&root, "parked", SessionState::Parked);
    let mut d = delegation(&root, "parked", Some(DelegationWait::LiveSessions));
    d.child = parked.id;
    assert_eq!(delegated(&mut f, &d), Applied::Content, "no row of its own");
    assert_eq!(layout(&f.m), "Root,.G1");
    assert_eq!(
        f.m.waiting_on(parked.id),
        Some(DelegationWait::LiveSessions)
    );
    assert_consistent(&f.m);
}

#[test]
fn a_queued_delegate_keeps_its_tree_open_and_its_parent_out_of_idle_agents() {
    let mut f = Fam::new();
    let mut root = f.root("Root", running());
    let mid = f.kid(&root, "mid", SessionState::Idle);
    let d = delegation(&mid, "leaf", Some(DelegationWait::LiveSessions));
    delegated(&mut f, &d);
    // `mid` has queued work below it: not an idle agent's subtree.
    assert_eq!(layout(&f.m), "Root,.mid,..Q:leaf");
    // The root goes idle: something in the tree still waits, so it stays open.
    f.set(&mut root, SessionState::Idle);
    assert!(
        f.m.is_expanded(node(&root)),
        "queued work keeps the tree open"
    );
    assert_consistent(&f.m);

    // The wait ends without a session (stopped while queued): the row goes,
    // and the tree, now fully idle, closes on that transition.
    let mut gone = d.clone();
    gone.waiting_on = None;
    gone.status = DelegationStatus::Stopped;
    assert_eq!(delegated(&mut f, &gone), Applied::Structure);
    assert_eq!(f.m.waiting_on(d.child), None);
    assert!(!f.m.is_expanded(node(&root)), "fully idle: closed");
    f.m.set_expanded(node(&root), true);
    assert_eq!(layout(&f.m), "Root,.G1");
    assert_consistent(&f.m);
}

#[test]
fn the_read_on_connect_replaces_every_waiting_delegation() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let a = delegation(&root, "a", Some(DelegationWait::LiveSessions));
    let b = delegation(&root, "b", Some(DelegationWait::TreeConcurrency));
    delegated(&mut f, &a);
    delegated(&mut f, &b);
    assert_eq!(layout(&f.m), "Root,.Q:a,.Q:b");
    // A settled one in the read is not listed.
    let c = delegation(&root, "c", Some(DelegationWait::LiveSessions));
    let mut settled = delegation(&root, "old", Some(DelegationWait::LiveSessions));
    settled.status = DelegationStatus::Completed;
    f.m.set_queued(&[b.clone(), c, settled]);
    assert_eq!(layout(&f.m), "Root,.Q:b,.Q:c");
    assert_eq!(f.m.waiting_on(a.child), None);
    assert_consistent(&f.m);
    f.m.set_queued(&[]);
    assert_eq!(layout(&f.m), "Root");
    assert_eq!(f.m.child_count(node(&root)), 0);
    assert_consistent(&f.m);
}

#[test]
fn a_queued_delegate_seen_before_its_parent_shows_when_the_parent_arrives() {
    let mut f = Fam::new();
    let mut root = session(Some(&f.p), Some(&f.w), running());
    root.title = "Root".into();
    let d = delegation(&root, "early", Some(DelegationWait::LiveSessions));
    delegated(&mut f, &d);
    assert_eq!(layout(&f.m), "");
    f.push(&root);
    assert_eq!(layout(&f.m), "Root,.Q:early");
    assert_consistent(&f.m);
}

#[test]
fn a_queued_row_is_selectable_and_keeps_its_owners_tab() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let d = delegation(&root, "task", Some(DelegationWait::LiveSessions));
    delegated(&mut f, &d);
    let key = NodeKey::Queued(d.child);
    assert!(!key.is_container());
    assert!(f.m.select_key(key).is_some());
    assert_eq!(f.m.active_tab(), Some(root.id));
    assert_eq!(f.m.selected_worktree(), Some(f.w.id));
    // Its session row replaces it: the selection stays near.
    let mut s = child_of(&root, SessionState::Starting);
    s.id = d.child;
    f.push(&s);
    assert!(f.m.selection().is_some());
}

/// The daemon's record of the running delegate `s`, with the mark or without.
pub(super) fn silence(s: &Session, silent: bool) -> Delegation {
    Delegation {
        child: s.id,
        parent: s.parent.unwrap(),
        silent,
        ..delegation(s, "task", None)
    }
}

/// The rows with the mark "no sign of work", by title (`G`: an "Idle Agents" row).
fn marks(m: &Model) -> String {
    let rows = m.rows().iter().filter(|row| m.shows_silence(row.key));
    let label = |key| match key {
        NodeKey::Session(id) => m.session(id).unwrap().title.to_string(),
        NodeKey::IdleGroup(_) => "G".to_owned(),
        key => format!("{key:?}"),
    };
    rows.map(|row| label(row.key)).collect::<Vec<_>>().join(",")
}

#[test]
fn a_silent_delegate_is_marked_on_its_row_or_on_the_closed_row_above() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let work = f.kid(&root, "work", running());
    let idle = f.kid(&root, "idle", SessionState::Idle);
    let deep = f.kid(&idle, "deep", SessionState::Parked);
    assert_eq!(layout(&f.m), "Root,.work,.G1");
    assert_eq!(delegated(&mut f, &silence(&work, true)), Applied::Content);
    assert_eq!(delegated(&mut f, &silence(&work, true)), Applied::Ignored);
    // It is in the open list, so the closed group below it has no mark.
    assert_eq!(marks(&f.m), "work");
    assert_eq!(layout(&f.m), "Root,.work,.G1", "no row of its own");
    let row = f.m.session(work.id).unwrap();
    assert!(f.m.state_text(row).contains("no sign of work for hours"));
    f.m.set_expanded(node(&root), false);
    assert_eq!(marks(&f.m), "Root", "the closed parent");
    f.m.set_expanded(node(&root), true);
    // One that is idle all the way down is folded into the closed group.
    delegated(&mut f, &silence(&deep, true));
    assert_eq!(marks(&f.m), "work,G", "the closed group");
    f.m.set_expanded(group(&root), true);
    f.m.set_expanded(node(&idle), false);
    assert_eq!(marks(&f.m), "work,idle", "the closed member");
    f.m.set_expanded(node(&idle), true);
    assert_eq!(marks(&f.m), "work,deep");
    assert_consistent(&f.m);
    // The daemon says that it is over.
    assert_eq!(delegated(&mut f, &silence(&deep, false)), Applied::Content);
    assert_eq!(marks(&f.m), "work");
    assert_consistent(&f.m);
}

#[test]
fn the_mark_of_a_silent_delegate_goes_with_a_new_state_and_with_its_session() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let mut kid = f.kid(&root, "kid", running());
    let mark = |f: &mut Fam, kid: &Session| {
        delegated(f, &silence(kid, true));
        assert_eq!(marks(&f.m), "kid");
        assert_consistent(&f.m);
    };
    // A row with the same state says nothing about it.
    mark(&mut f, &kid);
    kid.pinned = true;
    f.push(&kid);
    kid.pinned = false;
    f.push(&kid);
    assert_eq!(marks(&f.m), "kid", "another change of its row");
    // A state event, then a row with a new state.
    f.m.apply_all([state_event(&kid, SessionState::Idle)]);
    assert_eq!(marks(&f.m), "", "a state event");
    assert_consistent(&f.m);
    f.set(&mut kid, running());
    mark(&mut f, &kid);
    f.set(&mut kid, SessionState::Stopped);
    f.m.set_expanded(node(&root), false);
    assert_eq!(marks(&f.m), "", "a row with a new state");
    f.m.set_expanded(node(&root), true);
    // Closed, it leaves the rows above; removed, it takes the mark with it.
    f.set(&mut kid, running());
    mark(&mut f, &kid);
    let grandchild = f.kid(&kid, "grandchild", running());
    delegated(&mut f, &silence(&grandchild, true));
    kid.hidden = true;
    f.push(&kid);
    assert_eq!(f.m.below_of(root.id).silent, 0, "closed");
    assert_eq!(f.m.below_of(kid.id).silent, 1, "the one below keeps it");
    f.m.apply_all([EventBody::WorktreeRemoved {
        id: f.w.id,
        project: f.p.id,
    }]);
    assert_eq!(f.m.below_of(root.id).silent, 0, "removed");
    assert!(f.m.session(kid.id).is_none());
}

#[test]
fn a_new_listing_has_only_the_marks_that_the_read_on_connect_names() {
    let f = Fam::new();
    let root = session(Some(&f.p), Some(&f.w), running());
    let mut kid = child_of(&root, running());
    kid.title = "kid".into();
    let listing = || Snapshot {
        projects: vec![f.p.clone()],
        worktrees: vec![WorktreeEntry {
            worktree: f.w.clone(),
            status: None,
            pull_request: None,
            diff_provenance: None,
        }],
        sessions: [&root, &kid].map(|s| SessionRow::from(s.clone())).into(),
    };
    let mut old = Model::from_snapshot(listing(), ExpandDefaults::default());
    old.set_queued(&[silence(&kid, true)]);
    let row = old.session(kid.id).unwrap();
    assert!(row.silent && old.waiting_on(kid.id).is_none());
    assert_eq!(old.below_of(root.id).silent, 1);
    assert_consistent(&old);
    // The next listing does not name it: an end, a sign or a restart meanwhile.
    let mut new = Model::from_snapshot(listing(), ExpandDefaults::default());
    new.set_queued(&[]);
    new.inherit_view_state(&mut old);
    assert!(!new.session(kid.id).unwrap().silent);
    assert_eq!(new.below_of(root.id).silent, 0);
}

#[test]
fn removing_a_parent_forgets_the_delegates_queued_under_it() {
    let mut f = Fam::new();
    let root = f.root("Root", running());
    let d = delegation(&root, "task", Some(DelegationWait::LiveSessions));
    delegated(&mut f, &d);
    f.m.apply_all([EventBody::WorktreeRemoved {
        id: f.w.id,
        project: f.p.id,
    }]);
    assert_eq!(f.m.waiting_on(d.child), None);
    assert_eq!(f.m.pending_of(root.id), &[] as &[SessionId]);
}
