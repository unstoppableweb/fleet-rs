//! Model unit tests: events, re-list, flattening, selection, ordering.

#![allow(
    clippy::many_single_char_names,
    reason = "p/w/s/a/b name projects, worktrees and sessions in terse test fixtures"
)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use fleet_core::event::EventKind;
use fleet_core::model::{
    HarnessKind, HarnessRef, NativeRef, PermissionMode, Project, ProjectSource, Session,
    SessionState, Worktree, WorktreeState, WorktreeStatus,
};
use fleet_core::{ProjectId, SessionEvent, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::{EventBody, WorktreeEntry};

use super::{Applied, ExpandDefaults, Model, NodeKey, Snapshot};

pub(super) fn project(name: &str) -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: name.into(),
        source: ProjectSource::Local {
            path: PathBuf::from("/tmp/repo"),
        },
        mirror_path: PathBuf::from("/tmp/mirror.git"),
        default_branch: "main".into(),
        local_repo: None,
        state: fleet_core::model::ProjectState::Ready,
        created_at: Timestamp(0),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

pub(super) fn worktree(p: &Project) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: p.id,
        slug: Slug::generate(),
        branch: "feat".into(),
        base_ref: "main".into(),
        path: PathBuf::from("/tmp/wt"),
        state: WorktreeState::Ready,
        created_at: Timestamp(0),
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

pub(super) fn session(p: Option<&Project>, w: Option<&Worktree>, state: SessionState) -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        background: Vec::new(),
        pending_plan: None,
        mode_before_plan: None,
        authorized_mode: None,
        model_hold: None,
        model_choice: None,
        handoff: None,
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        native_sign_in: None,
        id,
        parent: None,
        root: id,
        depth: 0,
        project_id: p.map(|p| p.id),
        worktree_id: w.map(|w| w.id),
        cwd: PathBuf::from("/tmp/wt"),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "title".into(),
        state,
        native: NativeRef::default(),
        created_at: Timestamp(0),
        last_active_at: Timestamp(0),
        tab_order: 0,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

pub(super) fn state_event(s: &Session, state: SessionState) -> EventBody {
    EventBody::Session {
        project: s.project_id,
        event: SessionEvent {
            session: s.id,
            seq: 1,
            at: Timestamp(5),
            kind: EventKind::State { state },
        },
    }
}

pub(super) fn running() -> SessionState {
    SessionState::Running {
        turn: TurnId::new(),
    }
}

/// `projects` projects, each with `wts` worktrees, each with `sessions`
/// sessions, as events in creation order.
fn tree_events(projects: usize, wts: usize, sessions: usize) -> (Vec<EventBody>, Vec<Session>) {
    let mut events = Vec::new();
    let mut all = Vec::new();
    for i in 0..projects {
        let p = project(&format!("p{i}"));
        events.push(EventBody::ProjectUpserted(p.clone()));
        for _ in 0..wts {
            let w = worktree(&p);
            events.push(EventBody::WorktreeUpserted(w.clone()));
            for _ in 0..sessions {
                let s = session(Some(&p), Some(&w), SessionState::Idle);
                events.push(EventBody::SessionUpserted(s.clone()));
                all.push(s);
            }
        }
    }
    (events, all)
}

fn kinds(m: &Model) -> String {
    m.rows()
        .iter()
        .map(|r| match r.key {
            NodeKey::Project(_) => 'P',
            NodeKey::Worktree(_) => 'W',
            NodeKey::Session(_) => 's',
            NodeKey::Unassigned => 'U',
            NodeKey::Directory(_) => 'D',
            NodeKey::IdleGroup(_) => 'G',
            NodeKey::Queued(_) => 'q',
            NodeKey::Group(_) => 'g',
            NodeKey::GroupEmpty(_) => 'e',
            NodeKey::Pinned(_) => '*',
            NodeKey::PinnedOthers(_) => 'o',
            NodeKey::PinDivider => '-',
        })
        .collect()
}

pub(super) fn unassigned_session(cwd: &str, state: SessionState) -> Session {
    let mut s = session(None, None, state);
    s.cwd = PathBuf::from(cwd);
    s
}

fn row_keys_and_depths(m: &Model) -> Vec<(NodeKey, u8)> {
    m.rows().iter().map(|row| (row.key, row.depth)).collect()
}

fn directory_key(m: &Model, path: &str) -> NodeKey {
    let path = PathBuf::from(path);
    m.rows()
        .iter()
        .find_map(|row| match row.key {
            NodeKey::Directory(id) if m.directory_path(id) == Some(path.as_path()) => Some(row.key),
            _ => None,
        })
        .unwrap_or_else(|| panic!("directory row for {path:?} is missing"))
}

#[test]
fn events_build_the_tree_in_creation_order() {
    let mut m = Model::default();
    let (events, sessions) = tree_events(2, 2, 2);
    m.apply_all(events);
    assert_eq!(m.entity_counts(), (2, 4, 8));
    assert_eq!(kinds(&m), "PWssWssPWssWss");
    let first_sessions: Vec<_> = m
        .rows()
        .iter()
        .filter_map(|r| match r.key {
            NodeKey::Session(id) => Some(id),
            _ => None,
        })
        .collect();
    assert_eq!(
        first_sessions,
        sessions.iter().map(|s| s.id).collect::<Vec<_>>()
    );
    assert_eq!(m.totals().total, 8);
    assert_eq!(m.totals().live, 8);
}

#[test]
fn out_of_order_arrival_converges() {
    let p = project("p");
    let w = worktree(&p);
    let s = session(Some(&p), Some(&w), SessionState::Idle);
    let mut m = Model::default();
    // session, then worktree, then project
    m.apply_all([
        EventBody::SessionUpserted(s.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::ProjectUpserted(p.clone()),
    ]);
    assert_eq!(kinds(&m), "PWs");
    assert_eq!(m.worktree_counts(w.id).total, 1);
    assert_eq!(m.project_counts(p.id).total, 1);
}

#[test]
fn state_events_update_rows_counters_and_skip_reflatten() {
    let mut m = Model::default();
    let (events, sessions) = tree_events(1, 1, 3);
    m.apply_all(events);
    let w = sessions[0].worktree_id.unwrap();
    let structure = m.structure_generation();

    assert_eq!(
        m.apply(state_event(&sessions[0], running())),
        Applied::Content
    );
    assert_eq!(
        m.apply(state_event(
            &sessions[1],
            SessionState::AwaitingApproval {
                turn: TurnId::new()
            }
        )),
        Applied::Content
    );
    assert_eq!(
        m.apply(state_event(&sessions[2], SessionState::Parked)),
        Applied::Content
    );
    assert!(!m.flush(), "state flips must not dirty the row list");
    assert_eq!(m.structure_generation(), structure);

    let c = m.worktree_counts(w);
    assert_eq!((c.total, c.live, c.running, c.attention), (3, 2, 1, 1));
    assert_eq!(m.totals(), c);
    assert_eq!(
        m.session(sessions[0].id).unwrap().last_active_at,
        Timestamp(5)
    );

    // Back to live: counters follow.
    m.apply(state_event(&sessions[2], SessionState::Idle));
    assert_eq!(m.worktree_counts(w).live, 3);
}

#[test]
fn unknown_session_events_are_ignored() {
    let mut m = Model::default();
    let s = session(None, None, SessionState::Idle);
    assert_eq!(m.apply(state_event(&s, running())), Applied::Ignored);
    assert_eq!(m.generation(), 0);
}

#[test]
fn session_upsert_replaces_and_moves() {
    let mut m = Model::default();
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let mut s = session(Some(&p), Some(&w1), running());
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(s.clone()),
    ]);
    assert_eq!(m.worktree_counts(w1.id).running, 1);

    // Same placement, new title and state: content only.
    s.title = "renamed".into();
    s.state = SessionState::Idle;
    assert_eq!(
        m.apply(EventBody::SessionUpserted(s.clone())),
        Applied::Content
    );
    assert_eq!(m.session(s.id).unwrap().title, "renamed");
    assert_eq!(m.worktree_counts(w1.id).running, 0);
    assert_eq!(m.worktree_counts(w1.id).live, 1);

    // Moved to the other worktree.
    s.worktree_id = Some(w2.id);
    assert_eq!(
        m.apply(EventBody::SessionUpserted(s.clone())),
        Applied::Structure
    );
    m.flush();
    assert_eq!(m.worktree_counts(w1.id).total, 0);
    assert_eq!(m.worktree_counts(w2.id).total, 1);
    assert_eq!(kinds(&m), "PWWs");
    assert_eq!(m.totals().total, 1);
}

#[test]
fn sessions_without_worktree_or_project_get_their_own_places() {
    let mut m = Model::default();
    let p = project("p");
    let loose = session(Some(&p), None, SessionState::Idle);
    let orphan = session(None, None, SessionState::Parked);
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::SessionUpserted(loose),
        EventBody::SessionUpserted(orphan.clone()),
    ]);
    assert_eq!(kinds(&m), "PsUDs");
    assert_eq!(m.totals().total, 2);
    assert_eq!(m.totals().live, 1);
    m.toggle(NodeKey::Unassigned);
    assert_eq!(kinds(&m), "PsU");
}

#[test]
fn other_sessions_group_by_cwd_in_label_and_path_order() {
    let path_alpha = "/srv/longrootalpha/common/aaa/worker";
    let path_beta = "/srv/longrootbeta/common/aaa/worker";
    let path_gamma = "/srv/longrootgamma/common/bbb/worker";

    // Directories arrive in reverse label/path order. The first two share a
    // shortened label, so their full paths break the tie.
    let gamma = unassigned_session(path_gamma, SessionState::Idle);
    let beta = unassigned_session(path_beta, SessionState::Idle);
    let mut alpha_later = unassigned_session(path_alpha, SessionState::Idle);
    alpha_later.tab_order = 20;
    let mut alpha_earlier = unassigned_session(path_alpha, SessionState::Idle);
    alpha_earlier.tab_order = 10;
    let arrival = [gamma, beta, alpha_later, alpha_earlier];

    let mut incremental = Model::default();
    incremental.apply_all(arrival.iter().cloned().map(EventBody::SessionUpserted));
    assert_eq!(kinds(&incremental), "UDssDsDs");

    let directory_rows: Vec<_> = incremental
        .rows()
        .iter()
        .filter_map(|row| match row.key {
            NodeKey::Directory(id) => Some((
                id,
                incremental.directory_path(id).unwrap().to_path_buf(),
                incremental.directory_label(id).unwrap().to_string(),
                row.depth,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        directory_rows
            .iter()
            .map(|(_, path, _, _)| path.clone())
            .collect::<Vec<_>>(),
        vec![
            PathBuf::from(path_alpha),
            PathBuf::from(path_beta),
            PathBuf::from(path_gamma),
        ]
    );
    assert_eq!(
        directory_rows
            .iter()
            .map(|(_, _, label, _)| label.as_str())
            .collect::<Vec<_>>(),
        ["…/aaa/worker", "…/aaa/worker", "…/bbb/worker"]
    );
    assert!(directory_rows.iter().all(|(_, _, _, depth)| *depth == 1));
    assert_eq!(incremental.child_count(NodeKey::Unassigned), 3);
    assert_eq!(
        incremental.child_count(NodeKey::Directory(directory_rows[0].0)),
        2
    );
    assert_eq!(
        incremental.child_count(NodeKey::Directory(directory_rows[1].0)),
        1
    );
    assert_eq!(
        incremental.child_count(NodeKey::Directory(directory_rows[2].0)),
        1
    );
    assert_eq!(
        row_keys_and_depths(&incremental),
        vec![
            (NodeKey::Unassigned, 0),
            (NodeKey::Directory(directory_rows[0].0), 1),
            (NodeKey::Session(arrival[3].id), 2),
            (NodeKey::Session(arrival[2].id), 2),
            (NodeKey::Directory(directory_rows[1].0), 1),
            (NodeKey::Session(arrival[1].id), 2),
            (NodeKey::Directory(directory_rows[2].0), 1),
            (NodeKey::Session(arrival[0].id), 2),
        ]
    );

    let snapshot = Model::from_snapshot(
        Snapshot {
            sessions: arrival.iter().cloned().map(Into::into).collect(),
            ..Snapshot::default()
        },
        ExpandDefaults::default(),
    );
    assert_eq!(
        row_keys_and_depths(&snapshot),
        row_keys_and_depths(&incremental)
    );
}

#[test]
fn hiding_and_reopening_other_sessions_removes_and_restores_empty_directories() {
    let first = unassigned_session("/srv/a", SessionState::Idle);
    let second = unassigned_session("/srv/b", SessionState::Parked);
    let mut m = Model::default();
    m.apply_all([
        EventBody::SessionUpserted(first.clone()),
        EventBody::SessionUpserted(second.clone()),
    ]);
    assert_eq!(kinds(&m), "UDsDs");
    assert_eq!(m.child_count(NodeKey::Unassigned), 2);

    let mut hidden_first = first.clone();
    hidden_first.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden_first.clone()));
    m.flush();
    assert_eq!(kinds(&m), "UDs");
    assert_eq!(m.child_count(NodeKey::Unassigned), 1);

    let mut hidden_second = second.clone();
    hidden_second.hidden = true;
    m.apply(EventBody::SessionUpserted(hidden_second.clone()));
    m.flush();
    assert_eq!(kinds(&m), "", "no shown directories means no section row");
    assert_eq!(m.child_count(NodeKey::Unassigned), 0);

    hidden_first.hidden = false;
    m.apply(EventBody::SessionUpserted(hidden_first));
    m.flush();
    assert_eq!(kinds(&m), "UDs");
    hidden_second.hidden = false;
    m.apply(EventBody::SessionUpserted(hidden_second));
    m.flush();
    assert_eq!(kinds(&m), "UDsDs");
    assert_eq!(m.child_count(NodeKey::Unassigned), 2);
}

#[test]
fn changing_an_other_sessions_cwd_moves_it_and_drops_the_empty_directory() {
    let mut moved = unassigned_session("/srv/a", SessionState::Idle);
    let stayed = unassigned_session("/srv/b", SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::SessionUpserted(moved.clone()),
        EventBody::SessionUpserted(stayed.clone()),
    ]);
    let old_dir = match m.rows()[1].key {
        NodeKey::Directory(id) => id,
        key => panic!("expected directory row, found {key:?}"),
    };

    moved.cwd = PathBuf::from("/srv/b");
    m.apply(EventBody::SessionUpserted(moved.clone()));
    m.flush();

    assert_eq!(kinds(&m), "UDss");
    assert_eq!(m.child_count(NodeKey::Unassigned), 1);
    assert_eq!(m.child_count(NodeKey::Directory(old_dir)), 0);
    let NodeKey::Directory(destination) = m.rows()[1].key else {
        panic!("expected destination directory row");
    };
    assert_eq!(m.directory_path(destination), Some(stayed.cwd.as_path()));
    assert_eq!(m.child_count(NodeKey::Directory(destination)), 2);
}

#[test]
fn removals_cascade() {
    let mut m = Model::default();
    let (events, sessions) = tree_events(2, 2, 2);
    m.apply_all(events);
    let w0 = sessions[0].worktree_id.unwrap();
    let p0 = sessions[0].project_id.unwrap();

    m.apply_all([EventBody::WorktreeRemoved {
        id: w0,
        project: p0,
    }]);
    assert_eq!(m.entity_counts(), (2, 3, 6));
    assert_eq!(m.project_counts(p0).total, 2);
    assert_eq!(m.totals().total, 6);
    assert!(m.worktree(w0).is_none());

    m.apply_all([EventBody::ProjectRemoved { id: p0 }]);
    assert_eq!(m.entity_counts(), (1, 2, 4));
    assert_eq!(kinds(&m), "PWssWss");
    assert_eq!(m.totals().total, 4);

    // Removing something unknown is a no-op.
    assert_eq!(
        m.apply(EventBody::ProjectRemoved { id: p0 }),
        Applied::Ignored
    );
}

#[test]
fn worktree_status_is_stored_and_dirtiness_derived() {
    let mut m = Model::default();
    let p = project("p");
    let w = worktree(&p);
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
    ]);
    let status = WorktreeStatus {
        ahead: 2,
        behind: 1,
        unstaged: 3,
        ..WorktreeStatus::default()
    };
    assert_eq!(
        m.apply(EventBody::WorktreeStatus {
            id: w.id,
            project: p.id,
            status: status.clone()
        }),
        Applied::Content
    );
    let node = m.worktree(w.id).unwrap();
    assert_eq!(node.status.as_ref(), Some(&status));
    assert!(node.status.as_ref().unwrap().is_dirty());

    // A worktree upsert keeps the observed status.
    let mut w2 = w.clone();
    w2.branch = "other".into();
    m.apply(EventBody::WorktreeUpserted(w2));
    assert!(m.worktree(w.id).unwrap().status.is_some());
}

/// The daemon re-sending what the model already holds changes nothing shown,
/// so it must not count as a change (that would notify and draw a frame).
#[test]
fn an_unchanged_upsert_or_status_is_ignored() {
    let mut m = Model::default();
    let p = project("p");
    let w = worktree(&p);
    let s = session(Some(&p), Some(&w), SessionState::Idle);
    let status = WorktreeStatus {
        ahead: 1,
        ..WorktreeStatus::default()
    };
    let events = || {
        [
            EventBody::ProjectUpserted(p.clone()),
            EventBody::WorktreeUpserted(w.clone()),
            EventBody::SessionUpserted(s.clone()),
            EventBody::WorktreeStatus {
                id: w.id,
                project: p.id,
                status: status.clone(),
            },
        ]
    };
    for event in events() {
        assert_ne!(m.apply(event), Applied::Ignored);
    }
    let generation = m.generation();
    for event in events() {
        assert_eq!(m.apply(event), Applied::Ignored);
    }
    assert_eq!(m.generation(), generation);

    // A real change still counts.
    let mut renamed = s.clone();
    renamed.title = "renamed".into();
    assert_eq!(
        m.apply(EventBody::SessionUpserted(renamed)),
        Applied::Content
    );
}

#[test]
fn a_label_titles_a_worktree_and_clearing_it_restores_the_branch() {
    let mut m = Model::default();
    let p = project("p");
    let w = worktree(&p);
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::WorktreeStatus {
            id: w.id,
            project: p.id,
            status: WorktreeStatus {
                branch: Some("live-branch".into()),
                ..WorktreeStatus::default()
            },
        },
    ]);
    // No label: the branch git reports is the title, and nothing sits under it.
    let node = m.worktree(w.id).unwrap();
    assert_eq!(
        (node.title(), node.secondary_branch()),
        ("live-branch", None)
    );

    // The daemon's upsert with a label: the label is the title, the branch the
    // secondary line (the live one, as in the sidebar).
    let labelled = Worktree {
        label: fleet_core::WorktreeLabel::parse("Fix login").unwrap(),
        ..w.clone()
    };
    m.apply(EventBody::WorktreeUpserted(labelled));
    let node = m.worktree(w.id).unwrap();
    assert_eq!(node.title(), "Fix login");
    assert_eq!(node.secondary_branch(), Some("live-branch"));
    assert!(node.status.is_some(), "an upsert keeps the observed status");

    // Cleared: the branch is the title again.
    m.apply(EventBody::WorktreeUpserted(w.clone()));
    assert_eq!(m.worktree(w.id).unwrap().title(), "live-branch");
}

/// Mid-rebase HEAD is detached and status has no branch: the branch is the
/// one being rebased, not what the row recorded; detached outside a rebase
/// falls back to the row.
#[test]
fn a_rebase_in_progress_names_the_branch_being_rebased() {
    let mut m = Model::default();
    let p = project("p");
    let w = Worktree {
        branch: "fleet/oak-phyd".into(),
        ..worktree(&p)
    };
    let status = |branch: Option<&str>, rebasing: Option<&str>| EventBody::WorktreeStatus {
        id: w.id,
        project: p.id,
        status: WorktreeStatus {
            branch: branch.map(Into::into),
            rebasing: rebasing.map(Into::into),
            head: Some("3f9c2ab".into()),
            ..WorktreeStatus::default()
        },
    };
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        status(None, Some("permission-mode-switching")),
    ]);
    let node = m.worktree(w.id).unwrap();
    assert_eq!(node.branch(), "permission-mode-switching");
    assert_eq!(node.title(), "permission-mode-switching");
    assert_eq!(node.rebasing(), Some("permission-mode-switching"));

    // Detached for another reason: the row's branch, and no rebase.
    m.apply(status(None, None));
    let node = m.worktree(w.id).unwrap();
    assert_eq!((node.branch(), node.rebasing()), ("fleet/oak-phyd", None));

    // On a branch: that one.
    m.apply(status(Some("main"), None));
    assert_eq!(m.worktree(w.id).unwrap().branch(), "main");
}

#[test]
fn collapsed_ancestors_hide_structure_changes_from_the_row_list() {
    let mut m = Model::default();
    let (events, sessions) = tree_events(1, 2, 2);
    m.apply_all(events);
    let p = sessions[0].project_id.unwrap();
    let w = sessions[0].worktree_id.unwrap();

    m.toggle(NodeKey::Worktree(w));
    assert_eq!(kinds(&m), "PWWss");
    let g = m.structure_generation();

    // A new session in the collapsed worktree changes counts, not rows.
    let s = session(
        Some(&project_with(p)),
        Some(&worktree_with(w, p)),
        SessionState::Idle,
    );
    assert_eq!(m.apply(EventBody::SessionUpserted(s)), Applied::Content);
    assert!(!m.flush());
    assert_eq!(m.structure_generation(), g);
    assert_eq!(m.worktree_counts(w).total, 3);

    // Collapse the project: everything below disappears from the list.
    m.toggle(NodeKey::Project(p));
    assert_eq!(kinds(&m), "P");
    // Adding another worktree under the collapsed project is invisible too.
    let extra = worktree_with(WorktreeId::new(), p);
    assert_eq!(
        m.apply(EventBody::WorktreeUpserted(extra)),
        Applied::Content
    );
    assert!(!m.flush());
    m.toggle(NodeKey::Project(p));
    assert_eq!(kinds(&m), "PWWssW");
}

fn project_with(id: ProjectId) -> Project {
    Project { id, ..project("x") }
}

fn worktree_with(id: WorktreeId, p: ProjectId) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id,
        project_id: p,
        slug: Slug::generate(),
        branch: "b".into(),
        base_ref: "main".into(),
        path: PathBuf::from("/tmp/x"),
        state: WorktreeState::Ready,
        created_at: Timestamp(0),
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

#[test]
fn expand_collapse_all() {
    let mut m = Model::default();
    let (events, _) = tree_events(3, 4, 5);
    m.apply_all(events);
    assert_eq!(m.rows().len(), 3 + 12 + 60);
    m.collapse_all();
    assert_eq!(kinds(&m), "PPP");
    m.expand_all();
    assert_eq!(m.rows().len(), 75);
    let first_project = m.rows()[0].key;
    m.toggle(first_project);
    assert_eq!(m.rows().len(), 75 - 4 - 20);
}

#[test]
fn selection_navigation() {
    let mut m = Model::default();
    let (events, _) = tree_events(1, 2, 2);
    m.apply_all(events);
    assert_eq!(kinds(&m), "PWssWss");
    assert_eq!(m.selected_ix(), None);

    assert_eq!(m.move_selection(1), Some(0));
    assert_eq!(m.move_selection(-1), Some(0), "clamped at the top");
    assert_eq!(m.move_selection(1), Some(1));
    // Right on an expanded container goes to its first child.
    assert_eq!(m.expand_or_child(), Some(2));
    // Left on a session goes to its parent.
    assert_eq!(m.collapse_or_parent(), Some(1));
    // Left on an expanded worktree collapses it...
    assert_eq!(m.collapse_or_parent(), Some(1));
    assert_eq!(kinds(&m), "PWWss");
    assert_eq!(m.selected_ix(), Some(1));
    // ...and again goes to the project.
    assert_eq!(m.collapse_or_parent(), Some(0));
    // Right on collapsed expands; enter toggles.
    m.select_ix(1);
    assert_eq!(m.expand_or_child(), Some(1));
    assert_eq!(kinds(&m), "PWssWss");
    assert_eq!(m.activate(), Some(1));
    assert_eq!(kinds(&m), "PWWss");
    assert_eq!(m.select_last(), Some(m.rows().len() - 1));
    assert_eq!(m.move_selection(10), Some(m.rows().len() - 1));
    assert_eq!(m.select_first(), Some(0));
}

#[test]
fn selecting_a_session_opens_its_directory_and_other_sessions_section() {
    let target = unassigned_session("/srv/a", SessionState::Idle);
    let mut m = Model::default();
    m.apply(EventBody::SessionUpserted(target.clone()));
    m.flush();
    let directory = directory_key(&m, "/srv/a");
    m.toggle(NodeKey::Unassigned);
    m.toggle(directory);
    assert_eq!(kinds(&m), "U");

    assert_eq!(m.select_key(NodeKey::Session(target.id)), Some(2));
    assert_eq!(kinds(&m), "UDs");
    assert!(m.is_expanded(NodeKey::Unassigned));
    assert!(m.is_expanded(directory));
    assert_eq!(m.selection(), Some(NodeKey::Session(target.id)));

    // Left from the session selects its directory; the next left collapses
    // that row, and a third reaches the section above it.
    assert_eq!(m.collapse_or_parent(), Some(1));
    assert_eq!(m.selection(), Some(directory));
    assert_eq!(m.collapse_or_parent(), Some(1));
    assert_eq!(kinds(&m), "UD");
    assert_eq!(m.selection(), Some(directory));
    assert_eq!(m.collapse_or_parent(), Some(0));
    assert_eq!(m.selection(), Some(NodeKey::Unassigned));
}

#[test]
fn other_sessions_rows_and_sessions_cannot_be_reordered() {
    let s = unassigned_session("/srv/a", SessionState::Idle);
    let mut m = Model::default();
    m.apply(EventBody::SessionUpserted(s.clone()));
    m.flush();
    let directory = directory_key(&m, "/srv/a");

    assert!(!m.can_reorder(NodeKey::Unassigned));
    assert!(!m.can_reorder(directory));
    assert!(!m.can_reorder(NodeKey::Session(s.id)));
}

#[test]
fn selection_survives_reflatten_and_moves_when_hidden() {
    let mut m = Model::default();
    let (events, sessions) = tree_events(1, 2, 2);
    m.apply_all(events);
    let target = sessions[3].id; // second worktree, second session
    let ix = m
        .rows()
        .iter()
        .position(|r| r.key == NodeKey::Session(target))
        .unwrap();
    m.select_ix(ix);

    // Insert a new project before everything else? (ids are monotonic, so it
    // sorts last) - selection index is unaffected; add an earlier session.
    let w = sessions[0].worktree_id.unwrap();
    let p = sessions[0].project_id.unwrap();
    let extra = session(
        Some(&project_with(p)),
        Some(&worktree_with(w, p)),
        SessionState::Idle,
    );
    m.apply_all([EventBody::SessionUpserted(extra)]);
    assert_eq!(m.selection(), Some(NodeKey::Session(target)));
    assert_eq!(m.selected_ix(), Some(ix + 1), "index follows the node");

    // Collapse the selected node's worktree from the outside: the selection
    // lands on a row near the old position instead of dangling.
    let w2 = sessions[3].worktree_id.unwrap();
    m.toggle(NodeKey::Worktree(w2));
    let sel = m.selection().unwrap();
    assert_eq!(m.rows()[m.selected_ix().unwrap()].key, sel);
}

#[test]
fn relist_replaces_everything_and_keeps_view_state() {
    let mut old = Model::default();
    let (events, sessions) = tree_events(2, 2, 3);
    old.apply_all(events);
    let p0 = sessions[0].project_id.unwrap();
    old.toggle(NodeKey::Project(p0));
    old.select_ix(1);
    let selected = old.selection();

    // New listing: a subset plus new rows; session states differ.
    let p = project("fresh");
    let w = worktree(&p);
    let snap = Snapshot {
        projects: vec![p.clone()],
        worktrees: vec![WorktreeEntry {
            worktree: w.clone(),
            status: Some(WorktreeStatus::default()),
            pull_request: None,
            diff_provenance: None,
        }],
        sessions: vec![
            session(Some(&p), Some(&w), running()).into(),
            session(Some(&p), Some(&w), SessionState::Stopped).into(),
        ],
    };
    let mut new = Model::from_snapshot(snap, ExpandDefaults::default());
    assert_eq!(kinds(&new), "PWss");
    new.inherit_view_state(&mut old);
    // Selection key from before is gone from the new tree: re-anchored.
    assert!(selected.is_some());
    assert!(new.selected_ix().is_some());
    assert_eq!(new.entity_counts(), (1, 1, 2));
    assert_eq!(new.totals().running, 1);
    assert_eq!(new.totals().live, 1);
    assert_eq!(new.worktree_counts(w.id).total, 2);
}

#[test]
fn relisting_remaps_directory_view_state_by_path() {
    let a = unassigned_session("/srv/a", SessionState::Idle);
    let b = unassigned_session("/srv/b", SessionState::Idle);
    let c = unassigned_session("/srv/c", SessionState::Idle);
    let d = unassigned_session("/srv/d", SessionState::Idle);
    let mut old = Model::default();
    old.apply_all([
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(b.clone()),
        EventBody::SessionUpserted(c.clone()),
    ]);
    let old_a = directory_key(&old, "/srv/a");
    let old_b = directory_key(&old, "/srv/b");
    let old_c = directory_key(&old, "/srv/c");
    old.toggle(old_a);
    old.toggle(old_c);
    old.select_key(old_b);
    assert!(!old.is_expanded(old_a));
    assert!(!old.is_expanded(old_c));

    let snapshot = || Snapshot {
        // Reversing the arrival order changes every retained DirId; /srv/c
        // is replaced by /srv/d, which reuses its old numeric slot.
        sessions: [b.clone(), a.clone(), d.clone()]
            .into_iter()
            .map(Into::into)
            .collect(),
        ..Snapshot::default()
    };
    let mut new = Model::from_snapshot(snapshot(), ExpandDefaults::default());
    let new_a = directory_key(&new, "/srv/a");
    let new_b = directory_key(&new, "/srv/b");
    let new_d = directory_key(&new, "/srv/d");
    assert_ne!(new_a, old_a);
    assert_ne!(new_b, old_b);
    new.inherit_view_state(&mut old);

    assert!(!new.is_expanded(new_a), "the collapse follows /srv/a");
    assert_eq!(new.selection(), Some(new_b), "selection follows /srv/b");
    assert!(
        new.is_expanded(new_d),
        "the removed /srv/c override does not collapse the new /srv/d row"
    );

    let mut removed_old = Model::default();
    removed_old.apply_all([
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(b.clone()),
        EventBody::SessionUpserted(c.clone()),
    ]);
    removed_old.select_key(directory_key(&removed_old, "/srv/c"));
    let mut removed_new = Model::from_snapshot(snapshot(), ExpandDefaults::default());
    let removed_new_d = directory_key(&removed_new, "/srv/d");
    removed_new.inherit_view_state(&mut removed_old);
    assert_ne!(
        removed_new.selection(),
        Some(removed_new_d),
        "a removed directory's selection must not land on a different path"
    );
}

#[test]
fn from_snapshot_sorts_unordered_input() {
    let p1 = project("a");
    let p2 = project("b");
    let w1 = worktree(&p1);
    let w2 = worktree(&p1);
    let s1: super::SessionRow = session(Some(&p1), Some(&w1), SessionState::Idle).into();
    let s2: super::SessionRow = session(Some(&p1), Some(&w1), SessionState::Idle).into();
    let snap = Snapshot {
        projects: vec![p2.clone(), p1.clone()],
        worktrees: vec![
            WorktreeEntry {
                worktree: w2.clone(),
                status: None,
                pull_request: None,
                diff_provenance: None,
            },
            WorktreeEntry {
                worktree: w1.clone(),
                status: None,
                pull_request: None,
                diff_provenance: None,
            },
        ],
        sessions: vec![s2.clone(), s1.clone(), s2.clone()],
    };
    let m = Model::from_snapshot(snap, ExpandDefaults::default());
    let order: Vec<_> = m.rows().iter().map(|r| r.key).collect();
    assert_eq!(
        order,
        vec![
            NodeKey::Project(p1.id),
            NodeKey::Worktree(w1.id),
            NodeKey::Session(s1.id),
            NodeKey::Session(s2.id),
            NodeKey::Worktree(w2.id),
            NodeKey::Project(p2.id),
        ]
    );
}

#[test]
fn defaults_control_initial_expansion() {
    let (events, _) = tree_events(2, 2, 2);
    let mut m = Model::new(ExpandDefaults {
        projects: true,
        worktrees: false,
    });
    m.apply_all(events);
    assert_eq!(kinds(&m), "PWWPWW");
}

#[test]
fn flatten_100k_rows_is_fast() {
    // 100 projects x 50 worktrees x 20 sessions = 100k sessions + 5k worktrees.
    let mut projects = Vec::new();
    let mut worktrees = Vec::new();
    let mut sessions = Vec::new();
    for i in 0..100 {
        let p = project(&format!("p{i}"));
        for _ in 0..50 {
            let w = worktree(&p);
            for _ in 0..20 {
                sessions.push(super::SessionRow::from(session(
                    Some(&p),
                    Some(&w),
                    SessionState::Idle,
                )));
            }
            worktrees.push(WorktreeEntry {
                worktree: w,
                status: None,
                pull_request: None,
                diff_provenance: None,
            });
        }
        projects.push(p);
    }
    let started = Instant::now();
    let mut m = Model::from_snapshot(
        Snapshot {
            projects,
            worktrees,
            sessions,
        },
        ExpandDefaults::default(),
    );
    let build = started.elapsed();
    assert_eq!(m.rows().len(), 100 + 5_000 + 100_000);

    // Re-flatten cost.
    let started = Instant::now();
    let rounds = 20;
    for _ in 0..rounds {
        m.rows_dirty = true;
        m.flush();
    }
    let per_flatten = started.elapsed() / rounds;

    // Content events do not flatten; measure a burst of 100k state flips.
    let ids: Vec<_> = m.sessions.keys().copied().collect();
    let started = Instant::now();
    for id in &ids {
        m.set_session_state(*id, running(), Timestamp(1));
    }
    let flips = started.elapsed();
    assert!(!m.flush());

    eprintln!("100k rows: build {build:?}, flatten {per_flatten:?}, 100k state flips {flips:?}");
    // Coarse bounds tolerate heavy host contention while still catching a
    // second-scale flatten or multi-second state update regression.
    assert!(
        per_flatten < Duration::from_secs(1),
        "100k-row flatten should stay under one second: {per_flatten:?}"
    );
    assert!(
        flips < Duration::from_secs(5),
        "100k state flips should stay under five seconds: {flips:?}"
    );
    assert_eq!(m.totals().running, 100_000);
}

pub(super) fn child_of(parent: &Session, state: SessionState) -> Session {
    let mut s = session(None, None, state);
    s.project_id = parent.project_id;
    s.worktree_id = parent.worktree_id;
    // An inherit delegate works where its parent does.
    s.cwd.clone_from(&parent.cwd);
    s.parent = Some(parent.id);
    s.root = parent.root;
    s.depth = parent.depth + 1;
    s
}

#[test]
fn subagents_nest_under_their_parent_and_are_not_tabs() {
    let p = project("p");
    let w = worktree(&p);
    let a = session(Some(&p), Some(&w), SessionState::Idle);
    let b = session(Some(&p), Some(&w), SessionState::Idle);
    let a1 = child_of(&a, running());
    let a1x = child_of(&a1, SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a1x.clone()), // child before parent
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(a1.clone()),
        EventBody::SessionUpserted(b.clone()),
    ]);
    // a, a1 nested; a1x (idle) sits in a1's collapsed "Idle Agents" row; then b.
    assert_eq!(kinds(&m), "PWssGs");
    let depths: Vec<u8> = m.rows().iter().map(|r| r.depth).collect();
    assert_eq!(depths, vec![0, 1, 2, 3, 4, 2]);
    let tabs: Vec<_> = m.tabs(w.id).map(|s| s.id).collect();
    assert_eq!(tabs, vec![a.id, b.id]);
    assert_eq!(m.tab_root(a1x.id), Some(a.id));
    assert_eq!(m.worktree_counts(w.id).total, 4);

    // Collapse the parent session: its subtree leaves the rows.
    m.toggle(NodeKey::Session(a.id));
    assert_eq!(kinds(&m), "PWss");
    // Selecting a subagent makes its root the active tab.
    m.select_key(NodeKey::Session(a1x.id));
    assert_eq!(m.active_tab(), Some(a.id));
    assert_eq!(m.selected_worktree(), Some(w.id));
    assert_eq!(
        m.rows().len(),
        7,
        "select_key revealed the collapsed subtree and the idle group holding it"
    );
    assert_eq!(m.selected_ix(), Some(5));
}

#[test]
fn tabs_follow_tab_order_and_hidden() {
    let p = project("p");
    let w = worktree(&p);
    let a = session(Some(&p), Some(&w), SessionState::Idle);
    let b = session(Some(&p), Some(&w), SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(b.clone()),
    ]);
    assert_eq!(
        m.tabs(w.id).map(|s| s.id).collect::<Vec<_>>(),
        vec![a.id, b.id]
    );

    // Reordering moves the row (poke the field directly rather than going
    // through a ReorderTabs event).
    let mut row = super::SessionRow::from(a.clone());
    row.tab_order = i64::MAX;
    assert_eq!(m.upsert_session(row), Applied::Structure);
    m.flush();
    assert_eq!(
        m.tabs(w.id).map(|s| s.id).collect::<Vec<_>>(),
        vec![b.id, a.id]
    );

    // Closing a tab hides it from tabs and rows but keeps it in the model.
    let mut row = super::SessionRow::from(b.clone());
    row.hidden = true;
    assert_eq!(m.upsert_session(row), Applied::Structure);
    m.flush();
    assert_eq!(m.tabs(w.id).map(|s| s.id).collect::<Vec<_>>(), vec![a.id]);
    assert_eq!(kinds(&m), "PWs");
    assert!(m.session(b.id).is_some());
}

#[test]
fn a_parent_cycle_does_not_hang_or_overflow_the_stack() {
    let p = project("p");
    let w = worktree(&p);
    let mut a = session(Some(&p), Some(&w), SessionState::Idle);
    let mut b = session(Some(&p), Some(&w), SessionState::Idle);
    // Corrupt data: each is the other's parent.
    a.parent = Some(b.id);
    b.parent = Some(a.id);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(b.clone()),
    ]);
    m.flush();
    // Neither session is reachable from the worktree, so neither is shown;
    // the point is that placing them terminated.
    assert!(m.session(a.id).is_some() && m.session(b.id).is_some());
    assert_eq!(kinds(&m), "PW");
    assert!(m.tab_root(a.id).is_some());
}

#[test]
fn an_ancestor_chain_deeper_than_the_guard_counts_as_closed() {
    let p = project("p");
    let w = worktree(&p);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
    ]);
    let mut parent = session(Some(&p), Some(&w), SessionState::Idle);
    m.apply(EventBody::SessionUpserted(parent.clone()));
    for _ in 0..100 {
        parent = child_of(&parent, SessionState::Idle);
        m.apply(EventBody::SessionUpserted(parent.clone()));
    }
    m.flush();
    assert!(
        m.rows().len() < 20,
        "nesting is capped, not followed to the end ({} rows)",
        m.rows().len()
    );
    assert!(!m.container_open(NodeKey::Session(parent.id)));
}

#[test]
fn every_selection_counts_even_onto_the_selected_node_and_a_relist_keeps_the_count() {
    let mut m = Model::default();
    let (events, _) = tree_events(1, 2, 1);
    m.apply_all(events);
    assert_eq!(m.selection_epoch(), 0);
    m.select_ix(1);
    assert_eq!(m.selection_epoch(), 1);
    // Choosing the node that is already selected is still a choice: a page
    // shown over the selection closes.
    m.select_ix(1);
    assert_eq!(m.selection_epoch(), 2);
    m.move_selection(1);
    assert_eq!(m.selection_epoch(), 3);
    let key = m.rows()[0].key;
    m.select_key(key);
    assert_eq!(m.selection_epoch(), 4);
    // Moving the tree around does not select anything.
    m.collapse_all();
    m.expand_all();
    assert_eq!(m.selection_epoch(), 4);

    // A re-list replaces the model but not what the user chose.
    let mut fresh = Model::default();
    fresh.inherit_view_state(&mut m);
    assert_eq!(fresh.selection_epoch(), 4);
}

pub(super) fn shell(id: &str) -> fleet_core::background::BackgroundTask {
    fleet_core::background::BackgroundTask::new(
        id,
        fleet_core::background::BackgroundKind::Shell,
        "npm run gate",
    )
}

#[test]
fn an_idle_session_with_background_work_is_waiting_not_idle() {
    use crate::ui::GlyphState;
    let mut s = session(None, None, SessionState::Idle);
    let plain = super::SessionRow::from(s.clone());
    assert!(!Model::default().is_waiting(&plain));
    assert_eq!(
        GlyphState::for_session(&Model::default(), &plain),
        GlyphState::Idle
    );
    assert_eq!(Model::default().state_text(&plain), "idle");

    s.background = vec![shell("t1"), shell("t2")];
    let waiting = super::SessionRow::from(s.clone());
    assert!(Model::default().is_waiting(&waiting));
    assert_eq!(
        GlyphState::for_session(&Model::default(), &waiting),
        GlyphState::Waiting
    );
    assert_eq!(
        Model::default().state_text(&waiting),
        "idle · 2 background tasks"
    );
    s.background.truncate(1);
    assert_eq!(
        Model::default().state_text(&super::SessionRow::from(s.clone())),
        "idle · 1 background task"
    );

    // A turn that runs is just running; the work is still counted.
    s.state = running();
    let busy = super::SessionRow::from(s.clone());
    assert!(!Model::default().is_waiting(&busy));
    assert!(busy.has_background());
    assert_eq!(
        GlyphState::for_session(&Model::default(), &busy),
        GlyphState::Running
    );
    // A parked session cannot hold tasks (the daemon clears them), and if one
    // somehow listed some it would not look like it was waiting.
    s.state = SessionState::Parked;
    assert!(!Model::default().is_waiting(&super::SessionRow::from(s)));
}

#[test]
fn needs_you_reveals_a_closed_tab_until_its_plan_is_dismissed() {
    use crate::ui::GlyphState;

    let project = project("plans");
    let tree = worktree(&project);
    let mut tab = session(Some(&project), Some(&tree), SessionState::Stopped);
    tab.hidden = true;
    tab.pending_plan = Some(fleet_core::plan::PendingPlan {
        request: fleet_core::RequestId::new(),
        turn: TurnId::new(),
        item: fleet_core::ItemId::new(),
        implementing: None,
        claim: None,
    });
    let mut other = unassigned_session("/srv/other", SessionState::Stopped);
    other.hidden = true;
    other.pending_plan = tab.pending_plan;
    let mut model = Model::default();
    model.apply_all([
        EventBody::ProjectUpserted(project.clone()),
        EventBody::WorktreeUpserted(tree.clone()),
        EventBody::SessionUpserted(tab.clone()),
        EventBody::SessionUpserted(other.clone()),
    ]);
    let id = tab.id;
    let shown = |model: &Model| {
        model
            .rows()
            .iter()
            .any(|row| row.key == NodeKey::Session(id))
    };
    let glyph = |model: &Model| GlyphState::for_session(model, model.session(id).unwrap());
    assert!(!shown(&model));
    model.update_nav_filter(|filter| filter.states.push(super::StateKind::AwaitingApproval));
    assert_eq!(model.project_counts(project.id).attention, 1);
    assert_eq!(glyph(&model), GlyphState::NeedsYou);
    assert!(shown(&model));
    assert_eq!(model.nav_options().other_attention, 1);
    assert!(
        model
            .rows()
            .iter()
            .any(|row| row.key == NodeKey::Session(other.id))
    );
    assert_eq!(model.tabs(tree.id).count(), 0);
    model.select_key(NodeKey::Session(id));
    assert_eq!(model.selection(), Some(NodeKey::Session(id)));
    tab.pending_plan = None;
    model.apply_all([EventBody::SessionUpserted(tab)]);
    assert_eq!(model.project_counts(project.id).attention, 0);
    assert_ne!(glyph(&model), GlyphState::NeedsYou);
    assert!(!shown(&model));
    assert_eq!(model.totals().attention, 1);
}

#[test]
fn needs_you_counts_projects_and_reveals_the_blocked_delegate() {
    let first = project("first");
    let second = project("second");
    let tree = worktree(&first);
    let mut parent = session(Some(&first), Some(&tree), SessionState::Idle);
    parent.pinned = true;
    let approval = || SessionState::AwaitingApproval {
        turn: TurnId::new(),
    };
    let delegate = child_of(&parent, approval());
    let blocked = session(Some(&second), None, approval());
    let mut stopped = session(Some(&first), Some(&tree), SessionState::Stopped);
    stopped.pending_plan = Some(fleet_core::plan::PendingPlan {
        request: fleet_core::RequestId::new(),
        turn: TurnId::new(),
        item: fleet_core::ItemId::new(),
        implementing: None,
        claim: None,
    });
    let mut other = unassigned_session("/srv/other", SessionState::Parked);
    other.pending_plan = stopped.pending_plan;
    let mut model = Model::default();
    model.apply_all([
        EventBody::ProjectUpserted(first.clone()),
        EventBody::ProjectUpserted(second.clone()),
        EventBody::WorktreeUpserted(tree),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(delegate.clone()),
        EventBody::SessionUpserted(blocked.clone()),
        EventBody::SessionUpserted(stopped.clone()),
        EventBody::SessionUpserted(other.clone()),
    ]);
    assert!(kinds(&model).contains('o'), "folded Other Sessions");
    let needs = super::StateKind::AwaitingApproval;
    let total =
        model.project_counts(first.id).attention + model.project_counts(second.id).attention;
    assert_eq!(total, 3);
    let options = model.nav_options();
    assert!(options.states.contains(&(needs, total as usize)));
    assert!(options.states.contains(&(super::StateKind::Stopped, 1)));
    model.update_nav_filter(|filter| filter.states.push(needs));
    assert_eq!(model.nav_counts(), Some((4, 5)));
    let rows = || model.rows().iter().map(|row| row.key);
    for id in [parent.id, delegate.id, blocked.id, stopped.id, other.id] {
        assert_eq!(rows().filter(|key| *key == NodeKey::Session(id)).count(), 1);
    }
    model.update_nav_filter(|filter| filter.projects.push(first.id));
    assert_eq!(model.nav_counts(), Some((2, 5)));
    model.apply_all([state_event(&delegate, SessionState::Idle)]);
    assert_eq!(model.nav_counts(), Some((1, 5)));
    assert_eq!(model.project_counts(first.id).attention, 1);
    let parent_key = NodeKey::Session(parent.id);
    assert!(!model.rows().iter().any(|row| row.key == parent_key));
}

/// A plan waiting for review needs the user (the attention count) but is no
/// turn in flight: the restart-daemon dialog does not count it as one.
#[test]
fn a_plan_to_review_needs_the_user_but_is_no_turn_in_flight() {
    let p = project("p");
    let w = worktree(&p);
    let mut planned = session(Some(&p), Some(&w), SessionState::Idle);
    planned.pending_plan = Some(fleet_core::plan::PendingPlan {
        request: fleet_core::RequestId::new(),
        turn: TurnId::new(),
        item: fleet_core::ItemId::new(),
        implementing: None,
        claim: None,
    });
    let blocked = session(
        Some(&p),
        Some(&w),
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    );
    let busy = session(Some(&p), Some(&w), running());
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(planned.clone()),
        EventBody::SessionUpserted(blocked),
        EventBody::SessionUpserted(busy),
    ]);
    for counts in [m.totals(), m.worktree_counts(w.id), m.project_counts(p.id)] {
        assert_eq!(counts.attention, 2, "the plan and the approval");
        assert_eq!(counts.blocked, 1, "only the approval");
        assert_eq!(
            counts.turns_in_flight(),
            2,
            "the running and the blocked one"
        );
    }

    // Parked with its plan: still needs the user, still no turn.
    m.apply(state_event(&planned, SessionState::Parked));
    let totals = m.totals();
    assert_eq!((totals.attention, totals.blocked), (2, 1));
    assert_eq!(totals.turns_in_flight(), 2);

    // The plan answered: nothing of it is counted.
    planned.state = SessionState::Parked;
    planned.pending_plan = None;
    m.apply(EventBody::SessionUpserted(planned));
    assert_eq!((m.totals().attention, m.totals().blocked), (1, 1));
}

#[test]
fn background_work_is_counted_per_worktree_project_and_fleet_and_follows_changes() {
    let p = project("p");
    let w = worktree(&p);
    let mut a = session(Some(&p), Some(&w), SessionState::Idle);
    let b = session(Some(&p), Some(&w), SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(b.clone()),
    ]);
    assert_eq!(m.totals().background, 0);

    // The daemon says session `a` waits on two tasks.
    a.background = vec![shell("t1"), shell("t2")];
    assert_eq!(
        m.apply(EventBody::SessionUpserted(a.clone())),
        Applied::Content
    );
    for counts in [m.totals(), m.worktree_counts(w.id), m.project_counts(p.id)] {
        assert_eq!(counts.background, 1, "sessions, not tasks");
        assert_eq!(counts.live, 2);
    }

    // A state event keeps the work (it rides on the row, not on the state).
    m.apply(state_event(&a, running()));
    assert_eq!(m.totals().background, 1);
    assert_eq!(m.totals().running, 1);

    // The tasks end.
    a.background.clear();
    m.apply(EventBody::SessionUpserted(a.clone()));
    assert_eq!(m.totals().background, 0);
    assert_eq!(m.worktree_counts(w.id).background, 0);

    // A re-list counts it too.
    a.background = vec![shell("t3")];
    let relisted = Model::from_snapshot(
        Snapshot {
            projects: vec![p],
            worktrees: vec![WorktreeEntry {
                worktree: w,
                status: None,
                pull_request: None,
                diff_provenance: None,
            }],
            sessions: vec![super::SessionRow::from(a), super::SessionRow::from(b)],
        },
        ExpandDefaults::default(),
    );
    assert_eq!(relisted.totals().background, 1);
}

#[test]
fn a_parent_knows_when_any_descendant_has_background_work() {
    let p = project("p");
    let w = worktree(&p);
    let root = session(Some(&p), Some(&w), SessionState::Idle);
    let mut child = child_of(&root, SessionState::Idle);
    let grandchild = child_of(&child, SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w),
        EventBody::SessionUpserted(root.clone()),
        EventBody::SessionUpserted(child.clone()),
        EventBody::SessionUpserted(grandchild.clone()),
    ]);
    assert!(!m.has_background_below(root.id));

    // Work two levels down shows on the root and on the middle session.
    let mut deep = grandchild;
    deep.background = vec![shell("t1")];
    m.apply(EventBody::SessionUpserted(deep.clone()));
    assert!(m.has_background_below(root.id));
    assert!(m.has_background_below(child.id));
    assert!(
        !m.has_background_below(deep.id),
        "its own work is its own glyph"
    );

    // Work on a session itself is not "below" it.
    deep.background.clear();
    m.apply(EventBody::SessionUpserted(deep));
    child.background = vec![shell("t2")];
    m.apply(EventBody::SessionUpserted(child.clone()));
    assert!(m.has_background_below(root.id));
    assert!(!m.has_background_below(child.id));
}

// -- auto-collapse of fully idle session trees ---------------------------------

/// Applies a state event and re-flattens, like the bridge's batch does.
pub(super) fn flip(m: &mut Model, s: &Session, state: SessionState) -> Applied {
    let applied = m.apply(state_event(s, state));
    m.flush();
    applied
}

/// `p / w / a (root) / a1 (delegate) / a1x (its delegate)` plus a sibling
/// tab `b`, with the root and delegate running and the rest idle.
struct Tree {
    m: Model,
    a: Session,
    a1: Session,
    a1x: Session,
    b: Session,
}

fn tree() -> Tree {
    let p = project("p");
    let w = worktree(&p);
    let a = session(Some(&p), Some(&w), running());
    let a1 = child_of(&a, running());
    let a1x = child_of(&a1, SessionState::Idle);
    let b = session(Some(&p), Some(&w), SessionState::Idle);
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(a1.clone()),
        EventBody::SessionUpserted(a1x.clone()),
        EventBody::SessionUpserted(b.clone()),
    ]);
    // a1x is idle under the running a1, so it sits in a1's "Idle Agents" row.
    assert_eq!(kinds(&m), "PWssGs");
    Tree { m, a, a1, a1x, b }
}

#[test]
fn a_listing_collapses_the_trees_that_are_already_fully_idle() {
    let p = project("p");
    let w = worktree(&p);
    let idle = session(Some(&p), Some(&w), SessionState::Parked);
    let idle1 = child_of(&idle, SessionState::Stopped);
    let busy = session(Some(&p), Some(&w), SessionState::Idle);
    let busy1 = child_of(&busy, running());
    let opened = session(Some(&p), Some(&w), SessionState::Idle);
    let opened1 = child_of(&opened, SessionState::Idle);
    let watched = session(Some(&p), Some(&w), SessionState::Idle);
    let watched1 = child_of(&watched, SessionState::Idle);
    let alone = session(Some(&p), Some(&w), SessionState::Idle);
    let snap = || Snapshot {
        projects: vec![p.clone()],
        worktrees: vec![WorktreeEntry {
            worktree: w.clone(),
            status: Some(WorktreeStatus::default()),
            pull_request: None,
            diff_provenance: None,
        }],
        sessions: [
            &idle, &idle1, &busy, &busy1, &opened, &opened1, &watched, &watched1, &alone,
        ]
        .map(|s| s.clone().into())
        .into(),
    };
    let mut old = Model::from_snapshot(snap(), ExpandDefaults::default());
    // The user closed this tree and opened it again.
    old.set_expanded(NodeKey::Session(opened.id), false);
    old.set_expanded(NodeKey::Session(opened.id), true);
    old.select_key(NodeKey::Session(watched1.id));

    let mut new = Model::from_snapshot(snap(), ExpandDefaults::default());
    new.inherit_view_state(&mut old);
    let open = |s: &Session| new.is_expanded(NodeKey::Session(s.id));
    assert!(!open(&idle), "parked and stopped are idle: closed");
    assert!(open(&busy), "a running delegate keeps its tree open");
    assert!(open(&opened), "the user's choice stands");
    assert!(open(&watched), "the selected delegate stays visible");
    assert!(open(&alone), "nothing to fold under a lone session");
    // The closed tree hides its delegate; the open idle ones fold theirs under
    // an "Idle Agents" row, open where the selection is.
    assert_eq!(kinds(&new), "PWssssGsGss");
}

#[test]
fn a_tree_collapses_when_its_last_busy_session_goes_idle() {
    let Tree { mut m, a, a1, .. } = tree();
    assert_eq!(kinds(&m), "PWssGs");

    // The root finishing is not enough: its delegate still runs.
    assert_eq!(flip(&mut m, &a, SessionState::Idle), Applied::Content);
    assert_eq!(kinds(&m), "PWssGs");
    assert!(m.is_expanded(NodeKey::Session(a.id)));

    // The last busy session going idle collapses the tree, once, and says the
    // rows changed.
    assert_eq!(flip(&mut m, &a1, SessionState::Idle), Applied::Structure);
    assert_eq!(kinds(&m), "PWss", "root and its sibling remain");
    assert!(!m.is_expanded(NodeKey::Session(a.id)));
    assert!(m.below.is_empty(), "no stale counters");
}

#[test]
fn a_tree_the_user_reopens_stays_open_until_it_is_busy_and_idle_again() {
    let Tree { mut m, a, a1, .. } = tree();
    flip(&mut m, &a, SessionState::Idle);
    flip(&mut m, &a1, SessionState::Idle);
    assert_eq!(kinds(&m), "PWss");

    // The user opens it: everything below is idle, so it is one "Idle Agents"
    // row. Idle-to-idle changes (a parked, stopped delegate, a repeated idle)
    // never close it again.
    m.toggle(NodeKey::Session(a.id));
    assert_eq!(kinds(&m), "PWsGs");
    assert_eq!(flip(&mut m, &a1, SessionState::Idle), Applied::Content);
    assert_eq!(flip(&mut m, &a1, SessionState::Parked), Applied::Content);
    assert_eq!(flip(&mut m, &a1, SessionState::Stopped), Applied::Content);
    assert_eq!(kinds(&m), "PWsGs");

    // Busy again (a1 leaves the group; its own group holds a1x), then idle
    // again: that is a new transition.
    flip(&mut m, &a1, running());
    assert_eq!(kinds(&m), "PWssGs");
    assert_eq!(flip(&mut m, &a1, SessionState::Idle), Applied::Structure);
    assert_eq!(kinds(&m), "PWss");
}

#[test]
fn starting_running_awaiting_approval_and_background_work_are_all_busy() {
    for busy in [
        SessionState::Starting,
        running(),
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    ] {
        let Tree { mut m, a, a1, .. } = tree();
        flip(&mut m, &a, SessionState::Idle);
        flip(&mut m, &a1, busy.clone());
        assert_eq!(kinds(&m), "PWssGs", "{busy:?} keeps the tree open");
    }

    // Idle with background work is waiting, not idle; so is a root with some.
    let Tree { mut m, a, a1, .. } = tree();
    flip(&mut m, &a1, SessionState::Idle);
    let mut waiting = a.clone();
    waiting.state = SessionState::Idle;
    waiting.background = vec![shell("t1")];
    assert_eq!(
        m.apply(EventBody::SessionUpserted(waiting.clone())),
        Applied::Content
    );
    m.flush();
    assert_eq!(kinds(&m), "PWsGs", "the root waits on a task");
    waiting.background.clear();
    assert_eq!(
        m.apply(EventBody::SessionUpserted(waiting)),
        Applied::Structure
    );
    m.flush();
    assert_eq!(kinds(&m), "PWss", "the task ended: fully idle");
}

#[test]
fn background_work_on_a_delegate_holds_the_tree_open() {
    let Tree {
        mut m, a, a1, a1x, ..
    } = tree();
    flip(&mut m, &a, SessionState::Idle);
    let mut job = a1x.clone();
    job.background = vec![shell("t1")];
    m.apply(EventBody::SessionUpserted(job.clone()));
    // The delegate it hangs under stops running; the grandchild still waits.
    flip(&mut m, &a1, SessionState::Idle);
    m.flush();
    assert_eq!(kinds(&m), "PWssss");
    job.background.clear();
    assert_eq!(m.apply(EventBody::SessionUpserted(job)), Applied::Structure);
    m.flush();
    assert_eq!(kinds(&m), "PWss");
}

#[test]
fn ended_sessions_count_as_idle() {
    for end in [
        SessionState::Parked,
        SessionState::Stopped,
        SessionState::Failed {
            reason: "boom".into(),
        },
    ] {
        let Tree { mut m, a, a1, .. } = tree();
        flip(&mut m, &a, SessionState::Idle);
        assert_eq!(flip(&mut m, &a1, end.clone()), Applied::Structure);
        assert_eq!(kinds(&m), "PWss", "{end:?}");
    }
}

#[test]
fn the_tree_holding_the_selection_stays_open_but_the_root_selected_collapses() {
    // Looking at a delegate: collapsing would hide the selected row.
    let Tree {
        mut m, a, a1, a1x, ..
    } = tree();
    m.select_key(NodeKey::Session(a1x.id));
    flip(&mut m, &a, SessionState::Idle);
    // The tree stays open. Its rows still change: a1 is now idle, so it moves
    // into a's "Idle Agents" row, which opens because the selection is in it.
    // Below a1 its delegates show directly: groups do not nest.
    assert_eq!(flip(&mut m, &a1, SessionState::Idle), Applied::Structure);
    assert_eq!(kinds(&m), "PWsGsss");
    assert_eq!(m.selection(), Some(NodeKey::Session(a1x.id)));
    assert!(m.selected_ix().is_some(), "the selected row is still shown");

    // On the root itself the row stays visible, so it collapses.
    let Tree { mut m, a, a1, .. } = tree();
    m.select_key(NodeKey::Session(a.id));
    flip(&mut m, &a, SessionState::Idle);
    flip(&mut m, &a1, SessionState::Idle);
    assert_eq!(kinds(&m), "PWss");
    assert_eq!(m.selection(), Some(NodeKey::Session(a.id)));

    // On another tab: unrelated, so it collapses.
    let Tree {
        mut m, a, a1, b, ..
    } = tree();
    m.select_key(NodeKey::Session(b.id));
    flip(&mut m, &a, SessionState::Idle);
    flip(&mut m, &a1, SessionState::Idle);
    assert_eq!(kinds(&m), "PWss");
    assert_eq!(m.selection(), Some(NodeKey::Session(b.id)));
}

#[test]
fn a_session_without_delegates_is_not_a_tree_and_a_collapsed_tree_stays_put() {
    let Tree {
        mut m, b, a, a1, ..
    } = tree();
    flip(&mut m, &b, running());
    assert_eq!(flip(&mut m, &b, SessionState::Idle), Applied::Content);
    assert!(
        !m.expansion.contains_key(&NodeKey::Session(b.id)),
        "nothing to collapse, so no view state recorded"
    );

    // A tree the user already closed: no rows change when it goes idle.
    m.toggle(NodeKey::Session(a.id));
    assert_eq!(kinds(&m), "PWss");
    flip(&mut m, &a, SessionState::Idle);
    assert_eq!(flip(&mut m, &a1, SessionState::Idle), Applied::Content);
    assert_eq!(kinds(&m), "PWss");
}

#[test]
fn out_of_order_arrival_and_snapshots_count_the_same() {
    let p = project("p");
    let w = worktree(&p);
    let a = session(Some(&p), Some(&w), SessionState::Idle);
    let a1 = child_of(&a, running());
    let a1x = child_of(&a1, running());

    // Delegates first, their parents last.
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a1x.clone()),
        EventBody::SessionUpserted(a1.clone()),
        EventBody::SessionUpserted(a.clone()),
    ]);
    assert_eq!(m.busy_below_of(a.id), 2);
    assert_eq!(m.busy_below_of(a1.id), 1);
    flip(&mut m, &a1, SessionState::Idle);
    assert_eq!(kinds(&m), "PWsss", "the grandchild still runs");
    assert_eq!(flip(&mut m, &a1x, SessionState::Idle), Applied::Structure);
    assert_eq!(kinds(&m), "PWs");

    // A listing builds the same counters whatever its order.
    let rows = [&a1x, &a, &a1].map(|s| {
        let mut row = super::SessionRow::from(s.clone());
        row.state = running();
        row
    });
    let mut listed = Model::from_snapshot(
        Snapshot {
            projects: vec![p],
            worktrees: vec![WorktreeEntry {
                worktree: w,
                status: None,
                pull_request: None,
                diff_provenance: None,
            }],
            sessions: rows.into(),
        },
        ExpandDefaults::default(),
    );
    // `a1` and `a1x` run below `a`.
    assert_eq!(listed.busy_below_of(a.id), 2);
    flip(&mut listed, &a, SessionState::Idle);
    flip(&mut listed, &a1, SessionState::Idle);
    assert_eq!(kinds(&listed), "PWsss");
    assert_eq!(
        flip(&mut listed, &a1x, SessionState::Idle),
        Applied::Structure
    );
    assert_eq!(kinds(&listed), "PWs");
}

#[test]
fn moving_and_removing_sessions_keep_the_busy_counts_right() {
    let p = project("p");
    let w = worktree(&p);
    let a = session(Some(&p), Some(&w), SessionState::Idle);
    let a_other = child_of(&a, SessionState::Idle);
    let b = session(Some(&p), Some(&w), SessionState::Idle);
    let mut b1 = child_of(&b, running());
    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(a.clone()),
        EventBody::SessionUpserted(a_other),
        EventBody::SessionUpserted(b.clone()),
        EventBody::SessionUpserted(b1.clone()),
    ]);
    assert_eq!(m.busy_below_of(b.id), 1);
    assert_eq!(m.busy_below_of(a.id), 0);

    // The busy delegate is handed to `a`: the counts move with it, and the
    // move itself closes nothing.
    b1.parent = Some(a.id);
    m.apply(EventBody::SessionUpserted(b1.clone()));
    m.flush();
    assert_eq!(m.busy_below_of(b.id), 0);
    assert_eq!(m.busy_below_of(a.id), 1);
    assert_eq!(kinds(&m), "PWssGs", "b1 runs under a; a_other is idle");

    // It going idle now closes `a`, not `b`.
    assert_eq!(flip(&mut m, &b1, SessionState::Idle), Applied::Structure);
    assert!(!m.is_expanded(NodeKey::Session(a.id)));
    assert!(m.below.is_empty());

    // Removing a worktree drops its sessions' counts with them.
    flip(&mut m, &b1, running());
    assert_eq!(m.busy_below_of(a.id), 1);
    m.apply(EventBody::WorktreeRemoved {
        id: w.id,
        project: w.project_id,
    });
    assert!(m.below.is_empty());
}

#[test]
fn an_idle_session_after_a_failed_turn_is_flagged_and_counted_as_failed() {
    use crate::ui::GlyphState;
    use fleet_core::event::TurnOutcome;
    use fleet_core::model::LastTurn;
    use fleet_core::{Timestamp, TurnId};

    let last = |outcome: TurnOutcome| Some(LastTurn::new(TurnId::new(), Timestamp(1), &outcome));
    let mut s = session(None, None, SessionState::Idle);
    let plain = super::SessionRow::from(s.clone());
    assert!(!plain.is_failed());

    // Only a failure flags it: an interruption or a limit is not an error,
    // and a completed turn clears an earlier failure.
    for quiet in [
        TurnOutcome::Completed,
        TurnOutcome::Interrupted,
        TurnOutcome::LimitReached {
            limit: "turns".into(),
        },
    ] {
        s.last_turn = last(quiet);
        let row = super::SessionRow::from(s.clone());
        assert!(!row.is_failed());
        assert_eq!(
            GlyphState::for_session(&Model::default(), &row),
            GlyphState::Idle
        );
    }
    s.last_turn = last(TurnOutcome::Failed {
        message: "401".into(),
        retryable: false,
    });
    let failed = super::SessionRow::from(s.clone());
    assert!(failed.is_failed() && failed.is_idle_after_failure());
    assert_eq!(
        GlyphState::for_session(&Model::default(), &failed),
        GlyphState::IdleFailed
    );
    assert_eq!(
        Model::default().state_text(&failed),
        "idle · last turn failed"
    );
    assert_eq!(
        failed.kind(),
        super::StateKind::Idle,
        "the state is unchanged"
    );

    // Background work wins (the agent may yet recover); a session that is
    // running or parked is not "idle after a failure".
    s.background = vec![shell("t1")];
    let waiting = super::SessionRow::from(s.clone());
    assert_eq!(
        GlyphState::for_session(&Model::default(), &waiting),
        GlyphState::Waiting
    );
    assert!(!waiting.is_failed());
    s.background.clear();
    s.state = running();
    assert!(!super::SessionRow::from(s.clone()).is_failed());
    s.state = SessionState::Failed {
        reason: "boom".into(),
    };
    assert!(
        super::SessionRow::from(s).is_failed(),
        "a failed session still is"
    );
}

#[test]
fn idle_parent_with_running_delegate_is_waiting() {
    use crate::ui::GlyphState;
    let parent = session(None, None, SessionState::Idle);
    let child = child_of(&parent, running());
    let mut model = Model::default();
    model.upsert_session(parent.clone().into());
    model.upsert_session(child.into());
    let row = model.session(parent.id).unwrap();
    assert_eq!(GlyphState::for_session(&model, row), GlyphState::Waiting);
}

#[test]
fn delegate_work_keeps_the_chip_glyph_and_header_in_agreement() {
    use crate::ui::GlyphState;
    let mut parent = session(None, None, SessionState::Idle);
    let mut child = child_of(&parent, running());
    let mut model = Model::default();
    model.upsert_session(parent.clone().into());
    for (state, tasks, glyph, count, needs) in [
        (running(), vec![], GlyphState::Waiting, 1, 0),
        (SessionState::Starting, vec![], GlyphState::Waiting, 1, 0),
        (
            SessionState::AwaitingApproval {
                turn: TurnId::new(),
            },
            vec![],
            GlyphState::NeedsYou,
            1,
            1,
        ),
        (SessionState::Stopped, vec![], GlyphState::Idle, 0, 0),
        (SessionState::Idle, vec![], GlyphState::Idle, 0, 0),
        (
            SessionState::Idle,
            vec![shell("delegate-job")],
            GlyphState::Waiting,
            1,
            0,
        ),
    ] {
        child.state = state.clone();
        child.background = tasks;
        model.upsert_session(child.clone().into());
        let row = model.session(parent.id).unwrap();
        let work = model.background_work(row);
        assert_eq!(work.total(), count, "{state:?}");
        assert_eq!(work.needs, needs, "{state:?}");
        assert_eq!(model.working_delegates(row).count(), count, "{state:?}");
        assert_eq!(GlyphState::for_background(work), glyph, "chip: {state:?}");
        assert_eq!(
            GlyphState::for_session(&model, row),
            glyph,
            "dot: {state:?}"
        );
        assert_eq!(model.is_waiting(row), count > 0, "{state:?}");
    }
    let row = model.session(parent.id).unwrap();
    assert_eq!(model.state_text(row), "idle · waiting on 1 delegate");
    parent.background = vec![shell("own-job")];
    model.upsert_session(parent.clone().into());
    let row = model.session(parent.id).unwrap();
    assert_eq!(
        model.state_text(row),
        "idle · 1 background task · 1 delegate"
    );
    assert_eq!(model.background_work(row).running(), 2);
    flip(
        &mut model,
        &child,
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    );
    let row = model.session(parent.id).unwrap();
    assert_eq!(
        model.state_text(row),
        "idle · 1 background task · 1 delegate · 1 needs input"
    );
    assert_eq!(GlyphState::for_session(&model, row), GlyphState::NeedsYou);
    assert_eq!(model.background_work(row).running(), 1);
    flip(&mut model, &parent, running());
    assert_eq!(
        GlyphState::for_session(&model, model.session(parent.id).unwrap()),
        GlyphState::NeedsYou,
        "delegate approval needs the person even during a parent turn"
    );
    flip(&mut model, &child, running());
    assert_eq!(
        GlyphState::for_session(&model, model.session(parent.id).unwrap()),
        GlyphState::Running,
        "ordinary background work does not replace a running turn"
    );
}

#[test]
fn delegate_counts_survive_late_parents_moves_removal_and_relisting() {
    use crate::ui::GlyphState;
    let parent = session(None, None, SessionState::Idle);
    let other = session(None, None, SessionState::Idle);
    let mut child = child_of(&parent, running());
    let deep = child_of(
        &child,
        SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
    );
    let mut model = Model::default();
    for s in [&deep, &child, &other, &parent] {
        model.upsert_session(s.clone().into());
    }
    let root = model.session(parent.id).unwrap();
    assert_eq!(
        model.background_work(root).delegates,
        1,
        "counts direct delegates only"
    );
    assert_eq!(
        model.background_work(root).needs,
        0,
        "approval belongs to the direct parent"
    );
    assert_eq!(GlyphState::for_session(&model, root), GlyphState::Waiting);
    let snapshot = Snapshot {
        sessions: vec![
            deep.clone().into(),
            parent.clone().into(),
            other.clone().into(),
            child.clone().into(),
        ],
        ..Snapshot::default()
    };
    let listed = Model::from_snapshot(snapshot, ExpandDefaults::default());
    assert_eq!(
        listed.background_work(listed.session(parent.id).unwrap()),
        model.background_work(root)
    );
    assert_eq!(
        listed
            .background_work(listed.session(child.id).unwrap())
            .needs,
        1
    );
    child.parent = Some(other.id);
    model.upsert_session(child.clone().into());
    assert_eq!(
        model
            .background_work(model.session(parent.id).unwrap())
            .total(),
        0
    );
    assert_eq!(
        model
            .background_work(model.session(other.id).unwrap())
            .delegates,
        1
    );
    flip(&mut model, &child, SessionState::Idle);
    let row = model.session(other.id).unwrap();
    assert_eq!(model.background_work(row).total(), 0);
    assert!(
        model.has_background_below(other.id),
        "work deeper down must not hide when no agent has own tasks"
    );
    model.remove_session_tree(child.id);
    assert!(!model.has_background_below(other.id));
    assert_eq!(
        model
            .background_work(model.session(other.id).unwrap())
            .total(),
        0
    );
}

#[test]
fn session_admission_and_tooltips_follow_worktree_lifecycle_events() {
    use super::WorktreeNotice;

    let project = project("readiness");
    let mut worktree = worktree(&project);
    let id = worktree.id;
    let mut model = Model::default();
    model.apply(EventBody::ProjectUpserted(project));
    for (state, reason, notice) in [
        (
            WorktreeState::Creating {
                op: fleet_core::OperationId::new(),
            },
            Some("This worktree is still being set up. You can start a session when it is ready."),
            Some(WorktreeNotice::Working {
                title: "Setting up this worktree…",
                body: Some("You can start a session when it is ready."),
            }),
        ),
        (WorktreeState::Ready, None, None),
        (
            WorktreeState::Failed {
                reason: "Base branch does not exist".to_owned(),
            },
            Some("Base branch does not exist"),
            Some(WorktreeNotice::Failed("Base branch does not exist")),
        ),
        (
            WorktreeState::Removing {
                op: fleet_core::OperationId::new(),
            },
            Some("This worktree is being removed"),
            Some(WorktreeNotice::Working {
                title: "This worktree is being removed",
                body: None,
            }),
        ),
        (
            WorktreeState::Archived,
            Some("This worktree is archived"),
            None,
        ),
        (WorktreeState::Ready, None, None),
    ] {
        worktree.state = state;
        model.apply(EventBody::WorktreeUpserted(worktree.clone()));
        assert_eq!(
            model.worktree(id).unwrap().session_disabled_reason(),
            reason,
            "{:?}",
            worktree.state
        );
        assert_eq!(
            model.worktree(id).unwrap().lifecycle_notice(),
            notice,
            "banner for {:?}",
            worktree.state
        );
    }
}

#[test]
fn diff_mark_abbreviates_the_total_and_omits_zero_sides() {
    use super::DiffMark;
    use fleet_core::model::{DiffStats, LineDelta};

    let lines = |added, removed| LineDelta {
        added,
        removed,
        files: 1,
    };
    let status = |committed, uncommitted| WorktreeStatus {
        diff: Some(DiffStats {
            base: "origin/main".into(),
            committed,
            uncommitted,
            untracked_capped: false,
        }),
        ..WorktreeStatus::default()
    };
    let mark = |s: &WorktreeStatus| {
        DiffMark::of(Some(s)).map(|m| {
            (
                m.added.as_ref().map(ToString::to_string),
                m.removed.as_ref().map(ToString::to_string),
            )
        })
    };
    let text = |s: &str| Some(s.to_owned());

    // Committed plus uncommitted, abbreviated; the minus is U+2212.
    assert_eq!(
        mark(&status(lines(1_200, 80), lines(34, 7))),
        Some((text("+1.2k"), text("\u{2212}87")))
    );
    // A zero side is left out; both zero (even with files) is no mark.
    assert_eq!(
        mark(&status(lines(12_345, 0), LineDelta::default())),
        Some((text("+12k"), None))
    );
    assert_eq!(
        mark(&status(LineDelta::default(), lines(0, 1_234_567))),
        Some((None, text("\u{2212}1.2M")))
    );
    assert_eq!(mark(&status(lines(0, 0), lines(0, 0))), None);
    // No diff stats (older daemon, not computed yet), or no status: nothing.
    assert_eq!(mark(&WorktreeStatus::default()), None);
    assert_eq!(DiffMark::of(None), None);

    let missing = WorktreeStatus {
        missing: true,
        ..status(lines(8, 3), LineDelta::default())
    };
    assert_eq!(mark(&missing), None, "stale counts are not shown");
    assert_eq!(DiffMark::of(Some(&missing)), None);

    // The model keeps the mark in step with the status it stores.
    let mut m = Model::default();
    let p = project("p");
    let w = worktree(&p);
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
    ]);
    assert_eq!(m.worktree(w.id).unwrap().diff_mark, None);
    let changed = status(lines(5, 2), LineDelta::default());
    m.apply(EventBody::WorktreeStatus {
        id: w.id,
        project: p.id,
        status: changed.clone(),
    });
    assert_eq!(
        m.worktree(w.id).unwrap().diff_mark,
        DiffMark::of(Some(&changed))
    );
    m.apply(EventBody::WorktreeStatus {
        id: w.id,
        project: p.id,
        status: missing,
    });
    let missing_node = m.worktree(w.id).unwrap();
    assert_eq!(missing_node.diff_mark, None);
    assert_eq!(
        missing_node
            .status
            .as_ref()
            .and_then(|status| status.diff.as_ref()),
        None,
        "the detail page also drops stale counts"
    );
    m.apply(EventBody::WorktreeStatus {
        id: w.id,
        project: p.id,
        status: WorktreeStatus::default(),
    });
    assert_eq!(m.worktree(w.id).unwrap().diff_mark, None);
    // A listing builds the mark too.
    let listed = Model::from_snapshot(
        Snapshot {
            projects: vec![p],
            worktrees: vec![WorktreeEntry {
                worktree: w.clone(),
                status: Some(changed.clone()),
                pull_request: None,
                diff_provenance: None,
            }],
            sessions: vec![],
        },
        ExpandDefaults::default(),
    );
    assert_eq!(
        listed.worktree(w.id).unwrap().diff_mark,
        DiffMark::of(Some(&changed))
    );
}

// -- delegates listed at their own place --------------------------------------

#[test]
fn elsewhere_delegates_follow_their_worktree_after_its_tabs() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let nested = child_of(&parent, running());
    let mut elsewhere = child_of(&parent, running());
    elsewhere.worktree_id = Some(w2.id);
    let tab = session(Some(&p), Some(&w2), SessionState::Idle);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(nested.clone()),
        EventBody::SessionUpserted(elsewhere.clone()),
        EventBody::SessionUpserted(tab.clone()),
    ]);

    assert_eq!(kinds(&m), "PWssWss");
    assert_eq!(m.elsewhere_parent(elsewhere.id), Some(parent.id));
    assert_eq!(m.elsewhere_parent(nested.id), None);
    assert_eq!(
        m.visual_parent(NodeKey::Session(elsewhere.id)),
        Some(NodeKey::Worktree(w2.id))
    );
    assert_eq!(
        m.visual_parent(NodeKey::Session(nested.id)),
        Some(NodeKey::Session(parent.id))
    );

    let rows = row_keys_and_depths(&m);
    let at = |key| rows.iter().position(|(row, _)| *row == key).unwrap();
    assert!(at(NodeKey::Session(tab.id)) < at(NodeKey::Session(elsewhere.id)));
    assert_eq!(rows[at(NodeKey::Session(elsewhere.id))].1, 2);
    assert_eq!(rows[at(NodeKey::Session(parent.id))].1, 2);
    assert_eq!(rows[at(NodeKey::Session(nested.id))].1, 3);
}

#[test]
fn late_parents_adopt_matching_children_and_missing_parents_stay_visible() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let early = child_of(&parent, running());
    let missing_parent = session(Some(&p), Some(&w2), running());
    let missing = child_of(&missing_parent, running());

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(early.clone()),
        EventBody::SessionUpserted(missing.clone()),
    ]);
    assert_eq!(kinds(&m), "PWsWs");
    assert_eq!(m.elsewhere_parent(early.id), Some(parent.id));
    assert_eq!(m.elsewhere_parent(missing.id), Some(missing_parent.id));
    assert_eq!(
        m.visual_parent(NodeKey::Session(early.id)),
        Some(NodeKey::Worktree(w1.id))
    );
    assert_eq!(
        m.visual_parent(NodeKey::Session(missing.id)),
        Some(NodeKey::Worktree(w2.id))
    );

    m.apply(EventBody::SessionUpserted(parent.clone()));
    m.flush();
    assert_eq!(kinds(&m), "PWssWs");
    assert_eq!(m.elsewhere_parent(early.id), None);
    assert_eq!(m.elsewhere_parent(missing.id), Some(missing_parent.id));
    assert_eq!(
        m.visual_parent(NodeKey::Session(early.id)),
        Some(NodeKey::Session(parent.id))
    );
    assert!(row_keys_and_depths(&m).contains(&(NodeKey::Session(missing.id), 2)));
}

#[test]
fn elsewhere_delegates_are_logical_children_but_not_visual_children_or_tabs() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let mut elsewhere = child_of(&parent, running());
    elsewhere.worktree_id = Some(w2.id);
    let nested = child_of(&elsewhere, running());
    let tab = session(Some(&p), Some(&w2), SessionState::Idle);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(elsewhere.clone()),
        EventBody::SessionUpserted(nested.clone()),
        EventBody::SessionUpserted(tab.clone()),
    ]);

    assert_eq!(
        m.tabs(w2.id).map(|row| row.id).collect::<Vec<_>>(),
        [tab.id]
    );
    assert_eq!(m.tab_root(elsewhere.id), Some(elsewhere.id));
    assert_eq!(m.tab_root(nested.id), Some(elsewhere.id));
    assert_eq!(
        m.children(parent.id).map(|row| row.id).collect::<Vec<_>>(),
        [elsewhere.id]
    );
    assert!(m.has_delegates(parent.id));
    assert_eq!(m.direct_delegate_count(parent.id), 1);
    assert_eq!(m.child_count(NodeKey::Session(parent.id)), 0);
    assert_eq!(
        m.background_work(m.session(parent.id).unwrap()).delegates,
        1
    );
    assert_eq!(m.child_count(NodeKey::Session(elsewhere.id)), 1);
}

#[test]
fn failed_elsewhere_delegates_do_not_join_the_parents_idle_group() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let nested_failed = child_of(
        &parent,
        SessionState::Failed {
            reason: "nested failure".into(),
        },
    );
    let mut elsewhere_failed = child_of(
        &parent,
        SessionState::Failed {
            reason: "elsewhere failure".into(),
        },
    );
    elsewhere_failed.worktree_id = Some(w2.id);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(nested_failed),
    ]);
    assert_eq!(m.failed_in_group(parent.id), 1);

    m.apply(EventBody::SessionUpserted(elsewhere_failed.clone()));
    m.flush();

    assert_eq!(m.failed_in_group(parent.id), 1);
    assert_eq!(m.elsewhere_parent(elsewhere_failed.id), Some(parent.id));
    assert_eq!(
        m.visual_parent(NodeKey::Session(elsewhere_failed.id)),
        Some(NodeKey::Worktree(w2.id))
    );
}

#[test]
fn an_elsewhere_delegate_auto_collapses_its_own_idle_subtree() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let mut elsewhere = child_of(&parent, running());
    elsewhere.worktree_id = Some(w2.id);
    let nested = child_of(&elsewhere, running());

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1),
        EventBody::WorktreeUpserted(w2),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(elsewhere.clone()),
        EventBody::SessionUpserted(nested.clone()),
    ]);
    assert_eq!(kinds(&m), "PWsWss");
    assert_eq!(m.tab_root(elsewhere.id), Some(elsewhere.id));

    m.apply(state_event(&nested, SessionState::Idle));
    m.flush();
    assert!(
        row_keys_and_depths(&m)
            .iter()
            .any(|(key, _)| *key == NodeKey::IdleGroup(elsewhere.id))
    );

    m.apply(state_event(&elsewhere, SessionState::Idle));
    m.flush();
    assert_eq!(kinds(&m), "PWsWs");
    assert!(!m.is_expanded(NodeKey::Session(elsewhere.id)));
    assert!(m.is_expanded(NodeKey::Session(parent.id)));
    assert_eq!(m.elsewhere_parent(elsewhere.id), Some(parent.id));
}

#[test]
fn moving_a_delegate_into_and_out_of_its_parents_worktree_reseats_it() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let mut child = child_of(&parent, running());
    child.worktree_id = Some(w2.id);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(child.clone()),
    ]);
    assert_eq!(m.elsewhere_parent(child.id), Some(parent.id));
    assert_eq!(
        m.visual_parent(NodeKey::Session(child.id)),
        Some(NodeKey::Worktree(w2.id))
    );

    child.worktree_id = Some(w1.id);
    m.apply(EventBody::SessionUpserted(child.clone()));
    m.flush();
    assert_eq!(m.elsewhere_parent(child.id), None);
    assert_eq!(
        m.visual_parent(NodeKey::Session(child.id)),
        Some(NodeKey::Session(parent.id))
    );
    assert!(row_keys_and_depths(&m).contains(&(NodeKey::Session(child.id), 3)));

    child.worktree_id = Some(w2.id);
    m.apply(EventBody::SessionUpserted(child.clone()));
    m.flush();
    assert_eq!(m.elsewhere_parent(child.id), Some(parent.id));
    assert_eq!(
        m.visual_parent(NodeKey::Session(child.id)),
        Some(NodeKey::Worktree(w2.id))
    );
}

#[test]
fn elsewhere_delegates_outlive_their_parents_worktree_and_stay_out_of_idle_stats() {
    let p = project("p");
    let w1 = worktree(&p);
    let w2 = worktree(&p);
    let parent = session(Some(&p), Some(&w1), running());
    let member = child_of(&parent, SessionState::Idle);
    let mut elsewhere = child_of(&member, SessionState::Idle);
    elsewhere.worktree_id = Some(w2.id);

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w1.clone()),
        EventBody::WorktreeUpserted(w2.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(member.clone()),
        EventBody::SessionUpserted(elsewhere.clone()),
    ]);
    // The Idle Agents page counts what the group shows: not a delegate of a
    // member that is listed under its own worktree.
    let stats = super::idle_stats(&m, parent.id);
    assert_eq!((stats.members, stats.nested), (1, 0));

    // Removing the parent's worktree leaves the delegate where it works.
    m.apply(EventBody::WorktreeRemoved {
        id: w1.id,
        project: p.id,
    });
    m.flush();
    assert!(m.session(elsewhere.id).is_some());
    assert!(row_keys_and_depths(&m).contains(&(NodeKey::Session(elsewhere.id), 2)));
}

#[test]
fn a_closed_parents_delegates_are_listed_at_their_place_until_it_reopens() {
    let p = project("p");
    let w = worktree(&p);
    let parent = session(Some(&p), Some(&w), SessionState::Idle);
    let child = child_of(&parent, running());

    let mut m = Model::default();
    m.apply_all([
        EventBody::ProjectUpserted(p.clone()),
        EventBody::WorktreeUpserted(w.clone()),
        EventBody::SessionUpserted(parent.clone()),
        EventBody::SessionUpserted(child.clone()),
    ]);
    assert_eq!(
        m.visual_parent(NodeKey::Session(child.id)),
        Some(NodeKey::Session(parent.id))
    );

    // Closing the parent's tab leaves the running delegate listed (a
    // listing without the closed parent would place it the same way).
    let closed = Session {
        hidden: true,
        ..parent.clone()
    };
    m.apply(EventBody::SessionUpserted(closed));
    m.flush();
    assert_eq!(m.elsewhere_parent(child.id), Some(parent.id));
    assert!(row_keys_and_depths(&m).contains(&(NodeKey::Session(child.id), 2)));

    m.apply(EventBody::SessionUpserted(parent.clone()));
    m.flush();
    assert_eq!(m.elsewhere_parent(child.id), None);
    assert_eq!(
        m.visual_parent(NodeKey::Session(child.id)),
        Some(NodeKey::Session(parent.id))
    );
}

fn with_handoff(mut s: Session, rev: u64, pending: bool) -> Session {
    s.handoff = Some(Box::new(fleet_core::handoff::Handoff {
        pending: pending.then(|| fleet_core::handoff::PendingHandoff {
            id: fleet_core::ItemId::new(),
            harness: fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex),
            model: None,
            reasoning_effort: None,
            force: true,
            covers: Vec::new(),
            requested_at: Timestamp(0),
        }),
        rev,
        ..fleet_core::handoff::Handoff::default()
    }));
    s
}

fn listing(sessions: Vec<Session>) -> Model {
    let snap = Snapshot {
        projects: Vec::new(),
        worktrees: Vec::new(),
        sessions: sessions.into_iter().map(Into::into).collect(),
    };
    Model::from_snapshot(snap, ExpandDefaults::default())
}

/// A listing taken before a cancel never brings the cancelled forced
/// handoff back: the record with the higher revision wins, as for rows.
#[test]
fn a_stale_listing_keeps_the_newer_handoff_record() {
    let s = session(None, None, SessionState::Idle);
    let mut old = listing(vec![with_handoff(s.clone(), 2, false)]);
    let mut new = listing(vec![with_handoff(s.clone(), 1, true)]);
    new.inherit_view_state(&mut old);
    let row = new.session(s.id).unwrap();
    assert!(row.pending_handoff().is_none(), "the cancel (rev 2) stays");
}

/// A handoff edit's reply changes only the handoff record: a turn state
/// older than the event stream does not come back with it.
#[test]
fn a_handoff_reply_changes_only_the_handoff_record() {
    let s = session(None, None, SessionState::Idle);
    let mut model = listing(vec![s.clone()]);
    let mut reply = with_handoff(s.clone(), 1, true);
    reply.state = running();
    model.apply_handoff_reply(reply);
    let row = model.session(s.id).unwrap();
    assert!(row.pending_handoff().is_some());
    assert_eq!(row.state, SessionState::Idle, "the newer state stays");
}

/// A cancel that came after the handoff committed answers on the new
/// harness: the row takes the daemon's routing (the composer then shows
/// where the next message goes), while a turn state older than the event
/// stream still stays.
#[test]
fn a_handoff_reply_on_another_harness_takes_its_routing() {
    let s = session(None, None, SessionState::Idle);
    let mut model = listing(vec![s.clone()]);
    let mut reply = with_handoff(s.clone(), 3, false);
    reply.harness = fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex);
    reply.model = Some("gpt-test".into());
    reply.state = running();
    model.apply_handoff_reply(reply.clone());
    let row = model.session(s.id).unwrap();
    assert_eq!(
        (&row.harness, row.model.as_deref()),
        (&reply.harness, Some("gpt-test"))
    );
    assert_eq!(row.state, SessionState::Idle, "the newer state stays");
}

/// A reply for a session that is gone (its worktree was removed) brings
/// nothing back.
#[test]
fn a_handoff_reply_never_restores_a_removed_session() {
    let s = session(None, None, SessionState::Idle);
    let mut model = listing(Vec::new());
    assert_eq!(
        model.apply_handoff_reply(with_handoff(s.clone(), 1, true)),
        Applied::Ignored
    );
    assert!(model.session(s.id).is_none());
}

/// A stale cross-harness reply (a lower handoff revision) after a newer one
/// never rolls the shown route back.
#[test]
fn a_stale_handoff_reply_never_rolls_the_route_back() {
    let s = session(None, None, SessionState::Idle);
    let mut model = listing(vec![s.clone()]);
    let mut newer = with_handoff(s.clone(), 3, false);
    newer.harness = fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex);
    newer.model = Some("gpt-test".into());
    model.apply_handoff_reply(newer.clone());
    let mut stale = with_handoff(s.clone(), 2, false);
    stale.harness = fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Acp);
    model.apply_handoff_reply(stale);
    let row = model.session(s.id).unwrap();
    assert_eq!(
        (&row.harness, row.model.as_deref()),
        (&newer.harness, Some("gpt-test")),
        "the newer route stays"
    );
}

/// A row from the event stream that is older than the shown handoff (a
/// reply raced ahead of it) keeps the newer route too.
#[test]
fn an_older_row_keeps_the_newer_route() {
    let s = session(None, None, SessionState::Idle);
    let mut model = listing(vec![s.clone()]);
    let mut newer = with_handoff(s.clone(), 3, false);
    newer.harness = fleet_core::model::HarnessRef::new(fleet_core::model::HarnessKind::Codex);
    model.apply_handoff_reply(newer.clone());
    model.apply(EventBody::SessionUpserted(with_handoff(
        s.clone(),
        2,
        false,
    )));
    model.flush();
    assert_eq!(model.session(s.id).unwrap().harness, newer.harness);
}
