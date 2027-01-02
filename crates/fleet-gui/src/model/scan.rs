//! The project page's "Existing worktrees" scan: what the user asked to find
//! in their own repository, which of it is already tracked, and what they
//! picked to attach. Pure Rust: no GPUI.
//!
//! Nothing here starts a scan. The daemon only scans when asked, so the model
//! only has a result after [`ScanModel::begin`] (the user pressed the scan
//! button), and it keeps that result truthful afterwards from the worktree
//! events the app already receives (a worktree attached from here or from the
//! CLI flips its row to "attached"; a detached one flips back) instead of
//! scanning again.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use fleet_core::model::{Worktree, WorktreeCandidate};
use fleet_core::{ProjectId, WorktreeId};
use fleet_protocol::EventBody;
use fleet_protocol::response::{AttachOutcome, AttachResult};

/// Where the scan of the selected project stands.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ScanPhase {
    /// Never scanned (or the page was left): the page offers the scan.
    #[default]
    Idle,
    /// The request is out.
    Scanning,
    /// The scan failed; the message is the daemon's.
    Failed(String),
    /// What the scan found.
    Found(Found),
}

/// The scan results and the user's picks.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Found {
    candidates: Vec<WorktreeCandidate>,
    /// Picked rows, by checkout path. Only attachable rows can be in here.
    picked: BTreeSet<PathBuf>,
}

/// Whether a scan result can be attached now: not tracked yet, and the
/// checkout is there (git says it is not "prunable").
#[must_use]
pub const fn attachable(candidate: &WorktreeCandidate) -> bool {
    candidate.tracked.is_none() && !candidate.prunable && !candidate.unverified
}

impl Found {
    /// Every result, in the order git listed them (the main checkout first).
    #[must_use]
    pub fn candidates(&self) -> &[WorktreeCandidate] {
        &self.candidates
    }

    /// Whether this row is picked.
    #[must_use]
    pub fn is_picked(&self, path: &Path) -> bool {
        self.picked.contains(path)
    }

    /// How many rows are picked.
    #[must_use]
    pub fn picked_count(&self) -> usize {
        self.picked.len()
    }

    /// The picked rows' paths, in listing order.
    #[must_use]
    pub fn picked_paths(&self) -> Vec<PathBuf> {
        self.candidates
            .iter()
            .filter(|c| self.picked.contains(&c.path))
            .map(|c| c.path.clone())
            .collect()
    }

    /// The paths of every row that could be attached now, in listing order.
    #[must_use]
    pub fn attachable_paths(&self) -> Vec<PathBuf> {
        self.candidates
            .iter()
            .filter(|c| attachable(c))
            .map(|c| c.path.clone())
            .collect()
    }

    /// How many rows could be attached now.
    #[must_use]
    pub fn attachable_count(&self) -> usize {
        self.candidates.iter().filter(|c| attachable(c)).count()
    }

    /// Picks or unpicks a row. A row that is already tracked, missing or not
    /// in the results cannot be picked.
    pub fn toggle(&mut self, path: &Path) {
        if self.picked.remove(path) {
            return;
        }
        if let Some(c) = self.candidates.iter().find(|c| c.path == path)
            && attachable(c)
        {
            self.picked.insert(c.path.clone());
        }
    }

    /// Flags `path` as tracked as worktree `id` and drops it from the picks.
    fn track(&mut self, path: &Path, id: WorktreeId) {
        if let Some(c) = self.candidates.iter_mut().find(|c| c.path == path) {
            c.tracked = Some(id);
        }
        self.picked.remove(path);
    }

    /// Flags the row tracked as worktree `id` (if any) as not tracked.
    fn untrack(&mut self, id: WorktreeId) {
        for c in self.candidates.iter_mut().filter(|c| c.tracked == Some(id)) {
            c.tracked = None;
        }
    }
}

/// Most worktree events remembered while a scan is in flight (a scan is
/// quick; this only bounds a pathological stream).
const MAX_DURING: usize = 1024;

/// A worktree event that arrived while the scan was still out: the answer was
/// computed before it and must be corrected by it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Change {
    /// An attached worktree of the project appeared at `path`.
    Tracked { path: PathBuf, id: WorktreeId },
    /// A worktree was removed (detached).
    Untracked(WorktreeId),
}

/// The scan of one project, the one whose page is showing.
///
/// Every scan has a number. A request carries it and its answer brings it
/// back, so an answer to a scan that was superseded (the page was left and
/// another scan started) is dropped whatever its project, rather than winning
/// by arriving first.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScanModel {
    project: Option<ProjectId>,
    phase: ScanPhase,
    /// The number of the scan the model is waiting for or showing; bumped by
    /// every scan and by leaving the page.
    generation: u64,
    /// Worktree events seen while `phase` is `Scanning`, replayed onto the
    /// answer.
    during: Vec<Change>,
}

impl ScanModel {
    /// The project the state belongs to.
    #[must_use]
    pub const fn project(&self) -> Option<ProjectId> {
        self.project
    }

    /// The number of the current scan (the one an answer must carry).
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// The state for `project`: [`ScanPhase::Idle`] when the model holds
    /// another project's (or nothing).
    #[must_use]
    pub fn phase(&self, project: ProjectId) -> &ScanPhase {
        const IDLE: &ScanPhase = &ScanPhase::Idle;
        if self.project == Some(project) {
            &self.phase
        } else {
            IDLE
        }
    }

    /// The user asked to scan `project`; whatever was held is dropped.
    /// Returns the number to send with the request, or `None` (and changes
    /// nothing) while a scan of it is already out, so a double click sends
    /// one request.
    pub fn begin(&mut self, project: ProjectId) -> Option<u64> {
        if self.project == Some(project) && self.phase == ScanPhase::Scanning {
            return None;
        }
        self.generation += 1;
        self.project = Some(project);
        self.phase = ScanPhase::Scanning;
        self.during.clear();
        Some(self.generation)
    }

    /// The answer to scan number `scan`. It is dropped unless it is the scan
    /// the model is waiting for. Worktree events that arrived while it was out
    /// are applied to it, so an attach made meanwhile shows as attached.
    pub fn finish(
        &mut self,
        project: ProjectId,
        scan: u64,
        result: Result<Vec<WorktreeCandidate>, String>,
    ) {
        if self.project != Some(project)
            || self.generation != scan
            || self.phase != ScanPhase::Scanning
        {
            return;
        }
        let during = std::mem::take(&mut self.during);
        self.phase = match result {
            Ok(candidates) => {
                let mut found = Found {
                    candidates,
                    picked: BTreeSet::new(),
                };
                for change in during {
                    match change {
                        Change::Tracked { path, id } => found.track(&path, id),
                        Change::Untracked(id) => found.untrack(id),
                    }
                }
                ScanPhase::Found(found)
            }
            Err(message) => ScanPhase::Failed(message),
        };
    }

    /// Forgets the results (the page was left): the next visit starts at the
    /// offer to scan, not at a list that may be stale, and an answer still on
    /// its way is dropped.
    pub fn leave(&mut self) {
        self.project = None;
        self.phase = ScanPhase::Idle;
        self.during.clear();
        self.generation += 1;
    }

    /// Picks or unpicks a row of the current results.
    pub fn toggle(&mut self, path: &Path) {
        if let ScanPhase::Found(found) = &mut self.phase {
            found.toggle(path);
        }
    }

    /// The current results, if the scan found something to show.
    #[must_use]
    pub const fn found(&self) -> Option<&Found> {
        match &self.phase {
            ScanPhase::Found(found) => Some(found),
            _ => None,
        }
    }

    /// An `attach_worktrees` answer: the paths that ended up tracked are
    /// flagged (and unpicked); the refused ones stay as they were, still
    /// pickable. Returns what to tell the user about the refused ones, if
    /// any.
    pub fn attached(&mut self, results: &[AttachResult]) -> Option<String> {
        let mut refused: Vec<(&Path, &str)> = Vec::new();
        for result in results {
            match &result.outcome {
                AttachOutcome::Attached(entry) | AttachOutcome::AlreadyAttached(entry) => {
                    self.worktree_tracked(&entry.worktree);
                }
                AttachOutcome::Failed(error) => refused.push((&result.path, &error.message)),
            }
        }
        let (path, why) = *refused.first()?;
        let more = match refused.len() {
            1 => String::new(),
            n => format!(" (and {} more)", n - 1),
        };
        Some(format!("Could not attach {}{more}: {why}", path.display()))
    }

    /// Keeps the results truthful from the event stream: an attached
    /// worktree of the scanned project is flagged as tracked, a removed one
    /// is flagged as not tracked, without scanning again. While a scan is
    /// out the events are remembered and applied to its answer.
    pub fn apply_event(&mut self, event: &EventBody) {
        match event {
            EventBody::WorktreeUpserted(worktree) => self.worktree_tracked(worktree),
            EventBody::WorktreeRemoved { id, project } if self.project == Some(*project) => {
                match &mut self.phase {
                    ScanPhase::Found(found) => found.untrack(*id),
                    ScanPhase::Scanning => self.remember(Change::Untracked(*id)),
                    ScanPhase::Idle | ScanPhase::Failed(_) => {}
                }
            }
            _ => {}
        }
    }

    fn worktree_tracked(&mut self, worktree: &Worktree) {
        if self.project != Some(worktree.project_id) || !worktree.origin.is_attached() {
            return;
        }
        match &mut self.phase {
            ScanPhase::Found(found) => found.track(&worktree.path, worktree.id),
            ScanPhase::Scanning => self.remember(Change::Tracked {
                path: worktree.path.clone(),
                id: worktree.id,
            }),
            ScanPhase::Idle | ScanPhase::Failed(_) => {}
        }
    }

    fn remember(&mut self, change: Change) {
        if self.during.len() < MAX_DURING {
            self.during.push(change);
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::{WorktreeOrigin, WorktreeState};
    use fleet_core::{Slug, Timestamp};
    use fleet_protocol::response::WorktreeEntry;
    use fleet_protocol::{ErrorCode, ProtoError};

    use super::*;

    fn candidate(path: &str) -> WorktreeCandidate {
        WorktreeCandidate {
            path: path.into(),
            branch: Some("feature".into()),
            head: Some("3f9c2ab".into()),
            detached: false,
            locked: false,
            prunable: false,
            unverified: false,
            is_main_checkout: false,
            tracked: None,
        }
    }

    fn worktree(project: ProjectId, path: &str) -> Worktree {
        Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: WorktreeId::new(),
            project_id: project,
            slug: Slug::generate(),
            branch: "feature".into(),
            base_ref: "main".into(),
            path: path.into(),
            state: WorktreeState::Ready,
            created_at: Timestamp(0),
            origin: WorktreeOrigin::Attached,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        }
    }

    /// A scan of `project` with a main checkout, two linked worktrees, one
    /// already tracked, and one whose checkout git says is gone.
    fn scanned(project: ProjectId) -> (ScanModel, WorktreeId) {
        let tracked = WorktreeId::new();
        let mut model = ScanModel::default();
        let scan = model.begin(project).expect("a scan starts");
        model.finish(
            project,
            scan,
            Ok(vec![
                candidate("/work/repo"),
                candidate("/work/repo-a"),
                WorktreeCandidate {
                    tracked: Some(tracked),
                    ..candidate("/work/repo-b")
                },
                WorktreeCandidate {
                    prunable: true,
                    ..candidate("/work/repo-gone")
                },
            ]),
        );
        (model, tracked)
    }

    #[test]
    fn nothing_is_scanned_until_the_user_asks() {
        let project = ProjectId::new();
        let model = ScanModel::default();
        assert_eq!(model.phase(project), &ScanPhase::Idle);
        assert_eq!(model.project(), None);
        assert!(model.found().is_none());
        // Events and picks on an idle model do nothing.
        let mut model = model;
        model.apply_event(&EventBody::WorktreeUpserted(worktree(project, "/work/x")));
        model.toggle(Path::new("/work/x"));
        assert_eq!(model, ScanModel::default());
    }

    #[test]
    fn a_scan_goes_idle_scanning_found_and_one_request_per_click() {
        let project = ProjectId::new();
        let mut model = ScanModel::default();
        let first = model.begin(project).expect("a scan starts");
        assert_eq!(model.phase(project), &ScanPhase::Scanning);
        assert_eq!(model.begin(project), None, "a second click sends nothing");
        model.finish(project, first, Ok(vec![candidate("/work/repo")]));
        let found = model.found().expect("found");
        assert_eq!(found.candidates().len(), 1);
        assert_eq!(found.picked_count(), 0, "nothing is picked for the user");
        // Scanning again starts over, as a new scan.
        let second = model.begin(project).expect("a rescan starts");
        assert_ne!(second, first);
        assert_eq!(model.phase(project), &ScanPhase::Scanning);
        model.finish(project, second, Err("not a repository".into()));
        assert_eq!(
            model.phase(project),
            &ScanPhase::Failed("not a repository".into())
        );
    }

    /// Leave the page while a scan is out, come back and scan again: the old
    /// answer arrives first and must not be taken for the new one's.
    #[test]
    fn a_superseded_answer_never_wins() {
        let project = ProjectId::new();
        let mut model = ScanModel::default();
        let old = model.begin(project).expect("scan");
        model.leave();
        let new = model.begin(project).expect("scan again");
        assert_ne!(old, new);

        model.finish(project, old, Ok(vec![candidate("/old")]));
        assert_eq!(
            model.phase(project),
            &ScanPhase::Scanning,
            "the first answer is not for this scan"
        );
        model.finish(project, new, Ok(vec![candidate("/new")]));
        let found = model.found().expect("the newer answer is taken");
        assert_eq!(found.candidates()[0].path, PathBuf::from("/new"));
        // And once it has landed, a straggler of the older scan changes nothing.
        model.finish(project, old, Ok(vec![candidate("/old")]));
        assert_eq!(
            model.found().expect("found").candidates()[0].path,
            PathBuf::from("/new")
        );
        // An answer that arrives after the page was left lands nowhere.
        model.leave();
        model.finish(project, new, Ok(vec![candidate("/late")]));
        assert_eq!(model.phase(project), &ScanPhase::Idle);
        assert!(model.found().is_none());
    }

    /// An attach (or a detach) that happens while the scan is out is not in
    /// the scan's answer, but it is in the event stream: it is applied to the
    /// answer when it lands.
    #[test]
    fn events_during_a_scan_are_applied_to_its_answer() {
        let project = ProjectId::new();
        let detached = WorktreeId::new();
        let mut model = ScanModel::default();
        let scan = model.begin(project).expect("scan");

        let attached = worktree(project, "/work/repo-a");
        model.apply_event(&EventBody::WorktreeUpserted(attached.clone()));
        model.apply_event(&EventBody::WorktreeRemoved {
            id: detached,
            project,
        });
        // Another project's and an owned worktree's events are none of its
        // business.
        model.apply_event(&EventBody::WorktreeUpserted(worktree(
            ProjectId::new(),
            "/work/repo",
        )));
        let mut owned = worktree(project, "/work/repo");
        owned.origin = WorktreeOrigin::Owned;
        model.apply_event(&EventBody::WorktreeUpserted(owned));

        // The answer was computed before all of that: repo-a looked
        // untracked, repo-b looked tracked as `detached`.
        model.finish(
            project,
            scan,
            Ok(vec![
                candidate("/work/repo"),
                candidate("/work/repo-a"),
                WorktreeCandidate {
                    tracked: Some(detached),
                    ..candidate("/work/repo-b")
                },
            ]),
        );
        let found = model.found().expect("found");
        assert_eq!(found.candidates()[0].tracked, None);
        assert_eq!(found.candidates()[1].tracked, Some(attached.id));
        assert_eq!(found.candidates()[2].tracked, None);
        assert_eq!(found.attachable_count(), 2);
        // Nothing is kept around once it has landed.
        assert_eq!(model.during.len(), 0);
    }

    #[test]
    fn results_belong_to_the_project_that_was_scanned() {
        let (a, b) = (ProjectId::new(), ProjectId::new());
        let (mut model, _) = scanned(a);
        // Another project's page sees an offer to scan, not a's list.
        assert_eq!(model.phase(b), &ScanPhase::Idle);
        // Starting b's scan replaces a's results; a late answer for a is
        // dropped.
        let scan_b = model.begin(b).expect("scan");
        model.finish(a, scan_b, Ok(vec![candidate("/late")]));
        assert_eq!(model.phase(b), &ScanPhase::Scanning);
        model.finish(b, scan_b, Ok(Vec::new()));
        assert!(model.found().is_some_and(|f| f.candidates().is_empty()));
        assert_eq!(model.phase(a), &ScanPhase::Idle);
        // Leaving the page forgets everything.
        model.leave();
        assert_eq!(model.project(), None);
        assert_eq!(model.phase(b), &ScanPhase::Idle);
        // An answer that arrives after that has nothing to land on.
        model.finish(b, scan_b, Ok(vec![candidate("/late")]));
        assert_eq!(model.phase(b), &ScanPhase::Idle);
        assert!(model.found().is_none());
    }

    #[test]
    fn only_attachable_rows_can_be_picked() {
        let project = ProjectId::new();
        let (mut model, _) = scanned(project);
        assert_eq!(model.found().expect("found").attachable_count(), 2);
        for path in [
            "/work/repo-b",    // already tracked
            "/work/repo-gone", // checkout missing
            "/work/elsewhere", // not in the results
        ] {
            model.toggle(Path::new(path));
        }
        assert_eq!(model.found().expect("found").picked_count(), 0);
        let mut u = candidate("/u");
        u.unverified = true;
        assert!(!attachable(&u));

        model.toggle(Path::new("/work/repo-a"));
        model.toggle(Path::new("/work/repo"));
        let found = model.found().expect("found");
        assert!(found.is_picked(Path::new("/work/repo-a")));
        // Picks come back in listing order, whatever order they were made in.
        assert_eq!(
            found.picked_paths(),
            [PathBuf::from("/work/repo"), PathBuf::from("/work/repo-a")]
        );
        // "All" is every attachable row, picked or not.
        assert_eq!(
            found.attachable_paths(),
            [PathBuf::from("/work/repo"), PathBuf::from("/work/repo-a")]
        );
        model.toggle(Path::new("/work/repo"));
        assert_eq!(model.found().expect("found").picked_count(), 1);
    }

    #[test]
    fn worktree_events_keep_the_results_current_without_scanning_again() {
        let project = ProjectId::new();
        let (mut model, tracked) = scanned(project);
        model.toggle(Path::new("/work/repo-a"));

        // Attached from the CLI (or here): the row flips and is unpicked.
        let attached = worktree(project, "/work/repo-a");
        model.apply_event(&EventBody::WorktreeUpserted(attached.clone()));
        let found = model.found().expect("found");
        let row = &found.candidates()[1];
        assert_eq!(row.tracked, Some(attached.id));
        assert!(!found.is_picked(&row.path));
        assert_eq!(found.attachable_count(), 1);

        // An owned worktree, or another project's, is none of its business.
        let mut owned = worktree(project, "/work/repo");
        owned.origin = WorktreeOrigin::Owned;
        model.apply_event(&EventBody::WorktreeUpserted(owned));
        model.apply_event(&EventBody::WorktreeUpserted(worktree(
            ProjectId::new(),
            "/work/repo",
        )));
        assert_eq!(model.found().expect("found").candidates()[0].tracked, None);

        // Detached: it can be attached again.
        model.apply_event(&EventBody::WorktreeRemoved {
            id: tracked,
            project,
        });
        let found = model.found().expect("found");
        assert_eq!(found.candidates()[2].tracked, None);
        assert_eq!(found.attachable_count(), 2);
        // Another project's removal changes nothing here.
        model.apply_event(&EventBody::WorktreeRemoved {
            id: attached.id,
            project: ProjectId::new(),
        });
        assert_eq!(
            model.found().expect("found").candidates()[1].tracked,
            Some(attached.id)
        );
    }

    #[test]
    fn a_bulk_attach_answer_flags_the_attached_and_reports_the_refused() {
        let project = ProjectId::new();
        let (mut model, _) = scanned(project);
        for path in ["/work/repo", "/work/repo-a"] {
            model.toggle(Path::new(path));
        }
        let entry = |path: &str| WorktreeEntry {
            worktree: worktree(project, path),
            status: None,
            pull_request: None,
            diff_provenance: None,
        };
        let results = [
            AttachResult {
                path: "/work/repo".into(),
                outcome: AttachOutcome::Attached(entry("/work/repo")),
            },
            AttachResult {
                path: "/work/repo-a".into(),
                outcome: AttachOutcome::Failed(ProtoError::new(
                    ErrorCode::InvalidRequest,
                    "not a worktree of this project",
                )),
            },
            AttachResult {
                path: "/work/repo-gone".into(),
                outcome: AttachOutcome::Failed(ProtoError::new(ErrorCode::Conflict, "taken")),
            },
        ];
        let message = model.attached(&results).expect("a refusal");
        assert_eq!(
            message,
            "Could not attach /work/repo-a (and 1 more): not a worktree of this project"
        );
        let found = model.found().expect("found");
        assert!(found.candidates()[0].tracked.is_some());
        assert!(!found.is_picked(Path::new("/work/repo")));
        // The refused row is still there, still picked, to try again.
        assert!(found.candidates()[1].tracked.is_none());
        assert!(found.is_picked(Path::new("/work/repo-a")));

        // All attached: nothing to report.
        let ok = [AttachResult {
            path: "/work/repo-a".into(),
            outcome: AttachOutcome::AlreadyAttached(entry("/work/repo-a")),
        }];
        assert_eq!(model.attached(&ok), None);
        assert!(
            model.found().expect("found").candidates()[1]
                .tracked
                .is_some()
        );
    }
}
