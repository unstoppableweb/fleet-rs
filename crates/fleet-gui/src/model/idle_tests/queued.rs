//! Delegations waiting for admission: a row of their own under the parent
//! until their session row arrives, counted as busy delegates, and replaced
//! wholesale by the read on connect.

use fleet_core::SessionId;
use fleet_core::model::SessionState;
use fleet_core::model::{Delegation, DelegationPhase, DelegationStatus, DelegationWait, Session};
use fleet_protocol::EventBody;

use super::super::tests::{child_of, running, session};
use super::{Applied, Fam, NodeKey, assert_consistent, layout, node};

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
