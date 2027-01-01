//! Startup: load the index, settle interrupted work, start watching.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::group::WorktreeGroup;
use fleet_core::model::{Project, Worktree, WorktreeOrigin, WorktreeState};
use fleet_core::{ProjectId, Timestamp, WorktreeGroupId, WorktreeId};
use fleet_git::{attach, worktree};
use fleet_store::worktrees::GitAttachment;
use fleet_store::{MAX_PAGE_LIMIT, Page, StoreError, WriteCmd, kv, projects, worktrees};
use futures::StreamExt as _;

use super::index::{Attachment, Index};
use super::resume::{CHECK_CONCURRENCY, CHECK_DEADLINE, Scope};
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
    admins: AdminMap,
    admin_error: Option<String>,
    stale: Vec<Worktree>,
    has_owned: bool,
}

pub(super) type AdminMap = HashMap<PathBuf, Option<CompactString>>;

#[cfg(not(windows))]
pub(super) fn admin_path_key(path: &Path) -> PathBuf {
    path.to_path_buf()
}
#[cfg(windows)]
pub(super) fn admin_path_key(path: &Path) -> PathBuf {
    // Lexical lookup key only (never opened); case-sensitive collisions stay unknown.
    let mut key = fleet_core::file_uri::strip_verbatim(&path.to_string_lossy().replace('/', "\\"));
    let root_len = match key.as_bytes() {
        [b'\\', b'\\', ..] => 2,
        [b'A'..=b'Z' | b'a'..=b'z', b':', ..] => 3,
        _ => 1,
    };
    while key.len() > root_len && key.ends_with('\\') {
        key.pop();
    }
    PathBuf::from(key.to_lowercase())
}
#[cfg(not(windows))]
pub(super) fn index_admins(list: Vec<(CompactString, PathBuf)>, _rows: &[Worktree]) -> AdminMap {
    list.into_iter().map(|(n, p)| (p, Some(n))).collect()
}
#[cfg(windows)]
pub(super) fn index_admins(list: Vec<(CompactString, PathBuf)>, rows: &[Worktree]) -> AdminMap {
    let mut map = AdminMap::with_capacity(list.len());
    for (name, path) in list {
        insert_admin(&mut map, &path, name);
    }
    let mut seen = HashMap::new();
    for row in rows.iter().filter(|row| row.origin.is_owned()) {
        let key = admin_path_key(&row.path);
        if let Some(prev) = seen.insert(key.clone(), &row.path)
            && prev != &row.path
        {
            map.insert(key, None);
        }
    }
    map
}
#[cfg(not(windows))]
fn insert_admin(map: &mut AdminMap, path: &Path, name: CompactString) {
    map.insert(path.to_path_buf(), Some(name));
}
#[cfg(windows)]
fn insert_admin(map: &mut AdminMap, path: &Path, name: CompactString) {
    let exact = |n: &str| path.file_name().is_some_and(|b| b.eq_ignore_ascii_case(n));
    map.entry(admin_path_key(path))
        .and_modify(|slot| match slot {
            Some(prev) if exact(prev) && !exact(&name) => {}
            Some(prev) if !exact(prev) && exact(&name) => prev.clone_from(&name),
            _ => *slot = None,
        })
        .or_insert(Some(name));
}

/// What the store holds for one project at boot.
struct Stored {
    project: Project,
    rows: Vec<Worktree>,
    snapshot: Option<Vec<u8>>,
    /// Where the attached worktrees keep their git state (no git to find out).
    attachments: Vec<GitAttachment>,
}

pub(super) async fn link_name(mirror: &Path, row: &Worktree) -> Option<(PathBuf, CompactString)> {
    let path = row.path.clone();
    let read = tokio::task::spawn_blocking(move || attach::resolve_link(&path));
    let Ok(attach::CheckoutLink::GitDir(dir)) = read.await else {
        return None;
    };
    let name = dir.file_name()?.to_str()?;
    let expected = worktree::admin_dir(mirror, name);
    if dir != expected && tokio::fs::canonicalize(expected).await.ok()? != dir {
        return None;
    }
    let raw = String::from_utf8(attach::read_git_file(dir.join("gitdir")).await.ok()?).ok()?;
    let back = dir.join(raw.trim_end_matches(['\r', '\n']));
    if back.file_name()? != ".git" {
        return None;
    }
    let parent = back.parent()?;
    if !tokio::fs::symlink_metadata(parent).await.ok()?.is_dir()
        || !tokio::fs::symlink_metadata(&row.path).await.ok()?.is_dir()
    {
        return None;
    }
    let same = parent == row.path || tokio::fs::canonicalize(parent).await.ok()? == row.path;
    let same = same
        || (parent.file_name()? == row.path.file_name()?
            && tokio::fs::canonicalize(parent.parent()?).await.ok()?
                == tokio::fs::canonicalize(row.path.parent()?).await.ok()?);
    same.then(|| (row.path.clone(), name.into()))
}

#[cfg(windows)]
pub(super) async fn local_commons(commons: Vec<PathBuf>) -> Vec<PathBuf> {
    let keep = |c: &PathBuf| crate::projects::canonicalize_local_sync(c, true).is_ok();
    let f = move || commons.into_iter().filter(keep).collect();
    tokio::task::spawn_blocking(f).await.unwrap_or_default()
}

pub(super) async fn boot(inner: Arc<Inner>) {
    let started = std::time::Instant::now();
    let load = || {
        inner.deps.store.read(|conn| {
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
    };
    let mut pauses = [1, 4, 10].into_iter().map(Duration::from_secs);
    let boot_data = loop {
        let read = load().await;
        // A stop ends the load: the answer of this read is not used.
        if inner.deps.shutdown.is_cancelled() {
            return;
        }
        let pause = match &read {
            // A row that does not decode fails in the same way each time.
            Ok(_) | Err(StoreError::Serde(_) | StoreError::Corrupt(_)) => None,
            Err(error) => pauses.next().inspect(|pause| {
                tracing::warn!(%error, ?pause, "could not load worktrees; trying again");
            }),
        };
        let Some(pause) = pause else { break read };
        tokio::select! {
            biased;
            () = inner.deps.shutdown.cancelled() => return,
            () = tokio::time::sleep(pause) => {}
        }
    };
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
    let mut unnamed = Vec::new();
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
        let mut admin_error = None;
        // Registered checkouts straight from `<mirror>/worktrees/*/gitdir`:
        // one readdir, no git process. Only owned worktrees live there.
        let mut admins = if has_owned {
            match worktree::discover_admin_dirs(&project.mirror_path, &mut admin_error, true).await
            {
                Ok(list) => index_admins(list, &rows),
                Err(e) => {
                    tracing::warn!(project = %project.id, error = %e, "could not list admin dirs");
                    admin_error = Some(format!("cannot list worktree admin directories: {e}"));
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };
        if admin_error.is_some() {
            let mut checks = Vec::new();
            for row in &rows {
                let key = admin_path_key(&row.path);
                if row.origin == WorktreeOrigin::Owned
                    && row.state == WorktreeState::Ready
                    && matches!(admins.get(&key), Some(Some(_)))
                {
                    admins.remove(&key);
                    let check = link_name(&project.mirror_path, row);
                    checks.push(async move { tokio::time::timeout(CHECK_DEADLINE, check).await });
                }
            }
            let mut results = futures::stream::iter(checks).buffer_unordered(CHECK_CONCURRENCY);
            while let Some(result) = results.next().await {
                if let Some((path, name)) = result.ok().flatten() {
                    insert_admin(&mut admins, &path, name);
                }
            }
        }
        let mut git: HashMap<WorktreeId, Attachment> = attachments
            .into_iter()
            .map(|a| {
                (
                    a.id,
                    Attachment {
                        common: a.common,
                        admin: CompactString::from(a.admin),
                    },
                )
            })
            .collect();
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
                .filter(|r| matches!(r.state, WorktreeState::Ready))
                .filter_map(|r| {
                    // Where the worktree's git state lives: recorded for an
                    // attached one, found in the mirror for an owned one.
                    let admin_dir = if r.origin.is_attached() {
                        let a = git.get(&r.id)?;
                        attach::admin_dir(&a.common, &a.admin)
                    } else {
                        let name = admins.get(&admin_path_key(&r.path))?.as_ref()?;
                        worktree::admin_dir(&project.mirror_path, name)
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
            for mut row in rows {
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
                    admins
                        .get(&admin_path_key(&row.path))
                        .and_then(Clone::clone)
                };
                let id = row.id;
                let ready = matches!(row.state, WorktreeState::Ready);
                unnamed.extend((ready && !attached && admin.is_none()).then_some(id));
                st.insert(row, admin);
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
                if let Some(e) = st.get_mut(id) {
                    e.refused = current.get(&id).is_some_and(|fp| fp.refused);
                }
            }
        }
        loaded.push(Loaded {
            project,
            admins,
            admin_error,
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
    let wanted: Vec<WatchKey> = {
        let st = inner.state.read();
        loaded
            .iter()
            .map(|l| WatchKey::Project(l.project.id))
            .chain(st.attached_commons().map(|c| WatchKey::Repo(c.to_owned())))
            .collect()
    };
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
            let admin = match l.admins.get(&admin_path_key(&row.path)) {
                Some(None) => {
                    tracing::warn!(worktree = %row.id, "ambiguous worktree admin path; skipping recovery");
                    continue;
                }
                slot => slot.and_then(Clone::clone),
            };
            let error = l.admin_error.as_ref().filter(|_| admin.is_none());
            let admin = error.cloned().map_or(Ok(admin), Err);
            inner
                .recover_row(&l.project, row.id, admin, l.admin_error.as_deref())
                .await;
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
    let s = &inner.state;
    let commons: Vec<_> = s.read().attached_commons().map(PathBuf::from).collect();
    #[cfg(windows)]
    let commons = local_commons(commons).await;
    targets.extend(commons.iter().cloned().map(WatchTarget::Repo));
    inner.ensure_watchers(targets, WatchUrgency::Boot).await;

    // Resolve bases after watchers are up so a later fetch cannot fall into
    // a gap between the ref walk and watcher startup. Do this before any
    // status scan is queued. Resolve each repository's comparison base once;
    // the tracking pass is repository-wide, so a thousand worktrees
    // still cost one ref walk per mirror or attached repository.
    let mut tracking_dirty = HashSet::new();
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
    tokio::spawn(inner.clone().retry_admins(unnamed));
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
                || e.refused
                || (super::status::has_current_diff(e) && !tracking_dirty.contains(&e.row.id))
                || vanished.contains(&e.row.id)
                || checked.held.contains(&e.row.id);
            matches!(e.row.state, WorktreeState::Ready) && !skip
        })
        .map(|e| (e.row.id, e.row.path.clone()))
        .collect();
    let count = targets.len();
    inner.mark_group("boot", 0, targets);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn link_name_requires_real_dirs_and_allows_ancestor_links() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let p = |s: &str| s.split('/').fold(root.clone(), |acc, c| acc.join(c));
        let mirror = p("repos/prj.git");
        for d in "w/m/kept w/o/rel w/o/abs plain".split(' ') {
            std::fs::create_dir_all(p(d)).unwrap();
        }
        let link = |l: &str, t: &str| {
            #[cfg(unix)]
            std::os::unix::fs::symlink(p(t), p(l)).unwrap();
            #[cfg(windows)]
            fleet_core::win_fs::create_ntfs_junction(&p(l), &p(t)).unwrap();
        };
        link("w/r", "w/m");
        link("w/r/rel", "w/o/rel");
        link("w/r/abs", "w/o/abs");
        let bind = |adm: &str, wt: &str, back: String| {
            let dir = mirror.join("worktrees").join(adm);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(p(wt).join(".git"), format!("gitdir: {}\n", dir.display())).unwrap();
            std::fs::write(dir.join("gitdir"), format!("{back}\n")).unwrap();
        };
        let g = |s: &str| p(s).join(".git").display().to_string();
        bind("rel", "w/o/rel", "../../../../w/r/rel/.git".into());
        bind("abs", "w/o/abs", g("w/r/abs"));
        bind("kept", "w/m/kept", g("w/m/kept"));
        bind("plain", "plain", g("plain"));
        let v = serde_json::json!({"id": WorktreeId::new(), "project_id": ProjectId::new(),
            "slug": "w", "branch": "b", "base_ref": "main", "path": "",
            "state": {"state": "ready"}, "created_at": 0, "origin": "owned"});
        let mut row: Worktree = serde_json::from_value(v).unwrap();
        for spec in "w/r/rel: w/r/abs: w/r/kept:kept plain:plain".split(' ') {
            let (rel, name) = spec.split_once(':').unwrap();
            row.path = p(rel);
            let want = (!name.is_empty()).then(|| (row.path.clone(), name.into()));
            assert_eq!(link_name(&mirror, &row).await, want);
        }
    }
}
