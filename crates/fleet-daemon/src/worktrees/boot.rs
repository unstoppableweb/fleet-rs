//! Startup: load the index, settle interrupted work, start watching.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::group::WorktreeGroup;
use fleet_core::model::{Project, Worktree, WorktreeOrigin, WorktreeState};
use fleet_core::{ProjectId, Timestamp, WorktreeGroupId, WorktreeId};
use fleet_git::{Priority, attach, worktree};
use fleet_store::worktrees::GitAttachment;
use fleet_store::{MAX_PAGE_LIMIT, Page, WriteCmd, kv, projects, worktrees};
use futures::StreamExt as _;

use super::identity::ResolvedPath;
use super::index::{Attachment, Index, PathMap};
use super::resume::{CHECK_DEADLINE, Scope};
use super::snapshot::{self, Fingerprint, Saved, Snapshot};
use super::status::{WatchKey, WatchTarget, WatchUrgency};
use super::{BASE_RESOLUTION_CONCURRENCY, Inner};

fn clear_orphaned_group_membership(row: &mut Worktree, state: &Index) -> Option<WorktreeGroupId> {
    let group = row.group?;
    if state.group(row.project_id, group).is_some() {
        return None;
    }
    row.group = None;
    Some(group)
}

enum TrackingTarget {
    Owned(ProjectId, PathBuf),
    Attached(PathBuf),
}

/// One project with its rows and the admin directories found on disk.
struct Loaded {
    project: Project,
    admins: PathMap<CompactString>,
    stale: Vec<Worktree>,
    has_owned: bool,
}

/// What the store holds for one project at boot.
struct Stored {
    project: Project,
    rows: Vec<Worktree>,
    snapshot: Option<Vec<u8>>,
    /// Where the attached worktrees keep their git state (no git to find out).
    attachments: Vec<GitAttachment>,
}

pub(super) async fn boot(inner: Arc<Inner>) {
    let started = std::time::Instant::now();
    let boot_data = inner
        .deps
        .store
        .read(|conn| {
            let mut out: Vec<Stored> = Vec::new();
            let groups = fleet_store::worktree_groups::list_all(conn)?;
            let mut project_cursor = None;
            loop {
                let page = projects::list(
                    conn,
                    &Page {
                        after: project_cursor.take(),
                        limit: MAX_PAGE_LIMIT,
                    },
                )?;
                // A project whose mirror is not made has no worktrees to adopt.
                for project in page.rows.into_iter().filter(Project::is_ready) {
                    let mut rows = Vec::new();
                    let mut cursor = None;
                    loop {
                        let page = worktrees::list_by_project(
                            conn,
                            project.id,
                            &Page {
                                after: cursor.take(),
                                limit: MAX_PAGE_LIMIT,
                            },
                            false,
                        )?;
                        rows.extend(page.rows);
                        match page.next {
                            Some(c) => cursor = Some(c),
                            None => break,
                        }
                    }
                    let snapshot = kv::get(conn, &snapshot::key(project.id))?;
                    let attachments = worktrees::git_attachments(conn, project.id)?;
                    out.push(Stored {
                        project,
                        rows,
                        snapshot,
                        attachments,
                    });
                }
                match page.next {
                    Some(c) => project_cursor = Some(c),
                    None => break,
                }
            }
            Ok((out, groups))
        })
        .await;
    let index_complete = boot_data.is_ok();
    let (rows, groups): (Vec<Stored>, Vec<WorktreeGroup>) = boot_data.unwrap_or_else(|e| {
        tracing::error!(error = %e, "could not load worktrees; starting with an empty index");
        (Vec::new(), Vec::new())
    });

    // Groups are loaded independently of worktree rows so retained empty
    // groups, including groups in projects with no worktrees, survive boot.
    {
        let mut state = inner.state.write();
        for group in groups {
            state.upsert_group(group);
        }
    }

    let mut loaded = Vec::new();
    // Worktrees whose status came from the snapshot (no scan needed).
    let mut restored: HashSet<WorktreeId> = HashSet::new();
    // Attached worktrees whose checkout is gone: marked, never scanned.
    let mut vanished: HashSet<WorktreeId> = HashSet::new();
    let mut group_repairs: Vec<(WorktreeId, Option<WorktreeGroupId>)> = Vec::new();
    let now = Timestamp::now();
    for Stored {
        project,
        rows,
        snapshot,
        attachments,
    } in rows
    {
        if rows.is_empty() {
            continue;
        }
        let has_owned = rows.iter().any(|row| row.origin == WorktreeOrigin::Owned);
        // Registered checkouts straight from `<mirror>/worktrees/*/gitdir`:
        // one readdir, no git process. Only owned worktrees live there.
        let admins: PathMap<CompactString> = if rows
            .iter()
            .any(|r| r.origin == WorktreeOrigin::Owned)
        {
            match worktree::list_admin_dirs(&project.mirror_path).await {
                Ok(list) => {
                    let (names, paths): (Vec<_>, Vec<_>) = list.into_iter().unzip();
                    let resolved = ResolvedPath::resolve_batch_async(paths, CHECK_DEADLINE).await;
                    let mut map = PathMap::new();
                    for (resolved, name) in resolved.into_iter().zip(names) {
                        map.insert(&resolved, name);
                    }
                    map
                }
                Err(e) => {
                    tracing::warn!(project = %project.id, error = %e, "could not list admin dirs");
                    PathMap::new()
                }
            }
        } else {
            PathMap::new()
        };
        let attach_commons: Vec<PathBuf> = attachments.iter().map(|a| a.common.clone()).collect();
        let attach_resolved =
            ResolvedPath::resolve_batch_async(attach_commons, CHECK_DEADLINE).await;
        let mut git: HashMap<WorktreeId, Attachment> = attachments
            .into_iter()
            .zip(attach_resolved)
            .map(|(a, common_resolved)| {
                (
                    a.id,
                    Attachment::new(common_resolved, CompactString::from(a.admin)),
                )
            })
            .collect();
        let row_paths: Vec<PathBuf> = rows.iter().map(|r| r.path.clone()).collect();
        let row_resolved = ResolvedPath::resolve_batch_async(row_paths, CHECK_DEADLINE).await;
        let mut stale = Vec::new();
        let mut saved = snapshot
            .as_deref()
            .map(Snapshot::decode)
            .map_or_else(HashMap::new, Snapshot::into_map);
        let current = if saved.is_empty() {
            HashMap::new()
        } else {
            let items = rows
                .iter()
                .zip(&row_resolved)
                .filter(|(r, _)| matches!(r.state, WorktreeState::Ready))
                .filter_map(|(r, resolved)| {
                    // Where the worktree's git state lives: recorded for an
                    // attached one, found in the mirror for an owned one.
                    let admin_dir = if r.origin.is_attached() {
                        let a = git.get(&r.id)?;
                        attach::admin_dir(&a.common, &a.admin)
                    } else {
                        worktree::admin_dir(&project.mirror_path, admins.get(resolved)?)
                    };
                    Some((r.id, admin_dir, r.path.clone()))
                })
                .collect();
            snapshot::read_many(items)
                .await
                .into_iter()
                .collect::<HashMap<_, _>>()
        };
        {
            let mut st = inner.state.write();
            for (mut row, resolved_path) in rows.into_iter().zip(row_resolved) {
                if let Some(group) = clear_orphaned_group_membership(&mut row, &st) {
                    tracing::warn!(
                        worktree = %row.id,
                        group = %group,
                        "worktree refers to a group that was not loaded; clearing membership"
                    );
                    group_repairs.push((row.id, None));
                    row.group = None;
                }
                if matches!(
                    row.state,
                    WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
                ) {
                    stale.push(row.clone());
                }
                let attached = row.origin.is_attached();
                let admin = if attached {
                    None
                } else {
                    admins.get(&resolved_path).cloned()
                };
                let id = row.id;
                let ready = matches!(row.state, WorktreeState::Ready);
                st.insert_resolved(row, resolved_path, admin);
                if attached && let Some(a) = git.remove(&id) {
                    st.set_attachment(id, a);
                }
                let kept = if ready { saved.remove(&id) } else { None };
                let mut adopted = false;
                if let Some(kept) = &kept
                    && let Some((fp, status)) = kept.adopt(current.get(&id).copied(), now)
                    && let Some(entry) = st.get_mut(id)
                {
                    entry.status = Some(status);
                    entry.fingerprint = Some(fp);
                    restored.insert(id);
                    adopted = true;
                }
                // The diff cache is keyed by (HEAD, base oid) and checked at
                // scan time, so a worktree that changed while we were down
                // still reuses its committed part when its HEAD did not move.
                if let Some(kept) = &kept
                    && let Some(entry) = st.get_mut(id)
                {
                    entry.diff_cache = kept.diff_cache();
                    entry.diff_stale = kept.diff_stale();
                    entry.base_ahead = kept.base_ahead();
                }
                if attached
                    && ready
                    && !adopted
                    && current.get(&id).is_some_and(Fingerprint::checkout_gone)
                {
                    // The checkout is gone: keep what was last known about it
                    // (marked below, once the index is serving) and skip the
                    // scan that could only fail.
                    if let Some(entry) = st.get_mut(id) {
                        entry.status = kept.map(Saved::into_status);
                    }
                    vanished.insert(id);
                }
            }
        }
        loaded.push(Loaded {
            project,
            admins,
            stale,
            has_owned,
        });
    }
    if !group_repairs.is_empty() {
        let repaired = group_repairs.len();
        if let Err(error) = inner
            .deps
            .store
            .write(WriteCmd::ApplyWorktreeGroups {
                upsert: Vec::new(),
                members: group_repairs,
                worktree_ranks: Vec::new(),
                delete: Vec::new(),
            })
            .await
        {
            tracing::error!(
                worktrees = repaired,
                error = %error,
                "could not repair dangling worktree group memberships"
            );
        }
    }
    // Leftovers of projects and repositories that no longer exist, swept before
    // anything is served (a create accepted after readiness may be probing).
    let attached_commons: Vec<PathBuf> = inner
        .state
        .read()
        .attached_commons()
        .map(PathBuf::from)
        .collect();
    let resolved_commons =
        ResolvedPath::resolve_batch_async(attached_commons, CHECK_DEADLINE).await;
    let wanted: Vec<WatchKey> = loaded
        .iter()
        .map(|l| WatchKey::Project(l.project.id))
        .chain(resolved_commons.iter().map(WatchKey::repo_resolved))
        .collect();
    inner.sweep_stale_control_dirs(&wanted).await;
    // Snapshot of stale rows is taken before readiness, so a create accepted
    // right after cannot be mistaken for an interrupted one.
    inner
        .index_complete
        .store(index_complete, std::sync::atomic::Ordering::Release);
    inner.ready.send_replace(true);

    match inner.reaper.sweep_existing().await {
        Ok(0) => {}
        Ok(n) => tracing::info!(entries = n, "reaping leftover trash"),
        Err(e) => tracing::warn!(error = %e, "could not sweep trash"),
    }
    for l in &mut loaded {
        for row in std::mem::take(&mut l.stale) {
            let resolved = ResolvedPath::resolve_async(&row.path).await;
            let admin = l.admins.get(&resolved).cloned();
            inner.recover_row(&l.project, row.id, admin).await;
        }
    }
    // Every watcher boot needs, the projects' mirrors and the user repositories
    // of attached worktrees (from the recorded locations), is started
    // together: concurrently and behind one deadline, because setting each up
    // takes seconds on a loaded machine and a daemon with hundreds of them
    // must not wait that long for each in turn.
    let mut targets: Vec<WatchTarget> = loaded
        .iter()
        .filter(|l| inner.state.read().has_live_owned(l.project.id))
        .map(|l| WatchTarget::Project(l.project.clone()))
        .collect();
    targets.extend(
        inner
            .state
            .read()
            .attached_commons()
            .map(|common| WatchTarget::Repo(common.to_owned())),
    );
    inner.ensure_watchers(targets, WatchUrgency::Boot).await;

    // Resolve bases after watchers are up so a later fetch cannot fall into
    // a gap between the ref walk and watcher startup. Do this before any
    // status scan is queued. Resolve each repository's comparison base once;
    // the tracking pass is repository-wide, so a thousand worktrees
    // still cost one ref walk per mirror or attached repository.
    let mut tracking_dirty = HashSet::new();
    let commons: Vec<PathBuf> = inner
        .state
        .read()
        .attached_commons()
        .map(PathBuf::from)
        .collect();
    let jobs: Vec<_> = loaded
        .iter()
        .filter(|loaded| loaded.has_owned)
        .map(|loaded| TrackingTarget::Owned(loaded.project.id, loaded.project.mirror_path.clone()))
        .chain(commons.into_iter().map(TrackingTarget::Attached))
        .collect();
    let mut passes = futures::stream::iter(jobs)
        .map(|target| {
            let inner = &inner;
            async move {
                match target {
                    TrackingTarget::Owned(project, mirror) => {
                        inner.refresh_tracking(project, &mirror, false).await
                    }
                    TrackingTarget::Attached(common) => {
                        inner.refresh_user_tracking(&common, false).await
                    }
                }
            }
        })
        .buffer_unordered(BASE_RESOLUTION_CONCURRENCY);
    while let Some(dirty) = passes.next().await {
        tracking_dirty.extend(dirty.into_iter().map(|(id, _)| id));
    }
    drop(passes);
    // Attached worktrees: resolve (and vet) the rows from before their
    // locations were recorded, each with its watcher up before its scan is
    // queued.
    inner.start_attached().await;
    for id in vanished.iter().copied() {
        inner.mark_missing(id).await;
    }
    // Compare every recorded location with its checkout (no git process):
    // checkouts that are gone are marked, ones whose `.git` leads elsewhere
    // are held back from scanning until they are re-resolved and vetted.
    let checked = inner.link_check().await;

    // Every watcher is up now. A status adopted from the snapshot is only as
    // fresh as the fingerprint read before that, so read the fingerprints
    // again and scan the worktrees that moved in between: the watchers own
    // every change from here on, this owns every change before.
    inner.recheck_adopted(&checked.held, &Scope::All).await;
    // An adopted status is never applied, so a row that records another
    // branch than its checkout is on (written before rows followed their
    // branch) follows here; scanned rows follow when their scan lands.
    let drifted: Vec<WorktreeId> = {
        let st = inner.state.read();
        restored
            .iter()
            .copied()
            .filter(|id| st.get(*id).is_some_and(super::status::branch_moved))
            .collect()
    };
    for id in drifted {
        inner.follow_branch(id).await;
    }

    // Initial pass: every ready worktree without a current status/diff result,
    // lowest priority. This also refreshes snapshots written before diff stats.
    // The scheduler bounds concurrency,
    // so this is a queue, not a spawn storm. Not scanned here: checkouts that
    // are gone or being re-resolved, and attached rows still without a vetted
    // location (those are scanned when, and if, they are resolved).
    let targets: Vec<_> = inner
        .state
        .read()
        .iter()
        .filter(|e| {
            let unvetted = e.row.origin.is_attached() && e.attachment.is_none();
            let skip = unvetted
                || (super::status::has_current_diff(e) && !tracking_dirty.contains(&e.row.id))
                || vanished.contains(&e.row.id)
                || checked.held.contains(&e.row.id);
            matches!(e.row.state, WorktreeState::Ready) && !skip
        })
        .map(|e| (e.row.id, e.row.path.clone()))
        .collect();
    let count = targets.len();
    for (id, path) in targets {
        inner.scheduler.mark_dirty(id, path, Priority::Background);
    }
    tracing::info!(
        worktrees = inner.state.read().len(),
        restored_from_snapshot = restored.len(),
        vanished = vanished.len(),
        held_for_resolution = checked.held.len(),
        initial_status = count,
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "worktree index ready"
    );
    // Last: re-resolve the records whose checkout moved (a `rev-parse` each,
    // bounded and in parallel), vetted like an attach request.
    inner.resolve_moved(checked).await;
}
