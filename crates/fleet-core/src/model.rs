//! Persistent domain entities: projects, worktrees, sessions, delegations.

use std::path::PathBuf;

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::background::BackgroundTask;
use crate::event::TurnOutcome;
use crate::ids::{EndpointId, OperationId, ProjectId, SessionId, TurnId, WorktreeId};
use crate::label::WorktreeLabel;
use crate::slug::Slug;
use crate::time::Timestamp;

/// Where a project's commits come from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProjectSource {
    /// A remote URL fleet clones a bare mirror from.
    Remote {
        /// Git URL (https, ssh, or file).
        url: String,
    },
    /// A repository already on this machine; fleet mirrors it and never
    /// mutates the original checkout.
    Local {
        /// Path to the user's repository.
        path: PathBuf,
    },
}

impl ProjectSource {
    /// Leaves the address as it may be shown.
    pub fn hide_key(&mut self) {
        if let Self::Remote { url } = self {
            *url = crate::address::shown(url);
        }
    }
}

/// How far along fleet is with a project's bare mirror (ARCHITECTURE section
/// 6, "Project add").
///
/// A project added in the background exists, and is announced, the moment the
/// request is accepted; its mirror is cloned afterwards. Older projects, and
/// older daemons' projects, carry no state and are [`ProjectState::Ready`]. A
/// state newer than this build reads as [`ProjectState::Unknown`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ProjectState {
    /// The mirror exists and the project can host worktrees.
    #[default]
    Ready,
    /// The mirror is being created; nothing can be done with the project
    /// except remove it.
    Preparing {
        /// What the daemon is doing right now.
        #[serde(default)]
        step: PrepareStep,
        /// Something the user should know about this preparation, e.g. that
        /// a local clone offered as a seed could not be used and the mirror
        /// is being cloned from the network instead.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    /// Creating the mirror failed (or was interrupted); the project can be
    /// retried or removed.
    Failed {
        /// Human-readable cause.
        reason: String,
    },
    /// A state newer than this build. Treat it as "not ready": the project
    /// is shown, but nothing is done with it.
    #[serde(other)]
    Unknown,
}

impl ProjectState {
    /// Whether this is [`ProjectState::Ready`] (the serde default, left off
    /// the wire).
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

/// What a [`ProjectState::Preparing`] project is doing.
///
/// A leaf enum: a step newer than this build reads as [`PrepareStep::Other`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrepareStep {
    /// Waiting for a free slot (a few mirrors are created at a time).
    #[default]
    Queued,
    /// Building the mirror from a local clone of the repository (no network).
    Seeding,
    /// Copying or downloading the repository's history (and configuring the
    /// mirror, which takes a moment more).
    Cloning,
    /// A step newer than this build.
    #[serde(other)]
    Other,
}

/// A repository fleet manages worktrees for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    /// Identity.
    pub id: ProjectId,
    /// Display/path alias.
    pub slug: Slug,
    /// Display name.
    pub name: CompactString,
    /// Origin of the project's history.
    pub source: ProjectSource,
    /// Fleet-owned bare mirror (`$FLEET_HOME/repos/<id>.git`).
    pub mirror_path: PathBuf,
    /// Branch new worktrees start from unless told otherwise. Empty while the
    /// project is preparing and the branch is still to be detected (or, with
    /// an explicit choice, the branch asked for).
    pub default_branch: CompactString,
    /// The user's own checkout of this repository, whose existing worktrees
    /// can be attached (ARCHITECTURE section 6, "Attached worktrees"). Set
    /// automatically for `Local` sources; settable for `Remote` ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_repo: Option<PathBuf>,
    /// Whether the mirror is usable yet. Absent (= ready) for projects that
    /// predate background adds.
    #[serde(default, skip_serializing_if = "ProjectState::is_ready")]
    pub state: ProjectState,
    /// Creation time.
    pub created_at: Timestamp,
    /// The user's position for this project among all projects, once it was
    /// moved; absent = its creation time ([`Project::order_key`],
    /// [`crate::order`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<i64>,
    /// How this project's finished worktrees are reused (warm pool size,
    /// what survives the reset). Absent = the defaults.
    #[serde(default, skip_serializing_if = "WorktreeReuse::is_default")]
    pub reuse: WorktreeReuse,
}

/// A project's worktree-reuse policy (ARCHITECTURE section 6, "Worktree
/// reuse").
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeReuse {
    /// Most recyclable worktrees the project keeps warm. Fleet never removes
    /// anything for it: the longest-recycled ones beyond it are reported as
    /// `surplus` by `worktree_hints`, for an external pruner to trim.
    /// Absent = no cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_pool: Option<u32>,
    /// Ignored top-level paths kept across the reset besides the always
    /// kept `target/` (e.g. `references/`, `node_modules/`). Everything else
    /// untracked or ignored is deleted, so a reused checkout matches a fresh
    /// one plus its build caches.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keep: Vec<CompactString>,
}

/// Most extra paths a [`WorktreeReuse::keep`] lists.
pub const MAX_REUSE_KEEP: usize = 16;
/// Longest [`WorktreeReuse::keep`] entry, in bytes.
pub const MAX_REUSE_KEEP_LEN: usize = 200;

impl WorktreeReuse {
    /// Whether this is the default policy (serde skip).
    #[must_use]
    pub fn is_default(&self) -> bool {
        self.warm_pool.is_none() && self.keep.is_empty()
    }

    /// Checks the policy a client asked for; the error says what is wrong.
    ///
    /// # Errors
    ///
    /// A message naming the first bad entry: too many entries, an empty or
    /// overlong one, a control character, a leading `-`, `!` or `/`, or a
    /// `..` or `.git` component.
    pub fn validate(&self) -> Result<(), String> {
        if self.keep.len() > MAX_REUSE_KEEP {
            return Err(format!(
                "reuse keep lists at most {MAX_REUSE_KEEP} paths, got {}",
                self.keep.len()
            ));
        }
        for entry in &self.keep {
            let bad = |why: &str| Err(format!("bad reuse keep path {entry:?}: {why}"));
            if entry.is_empty() || entry.len() > MAX_REUSE_KEEP_LEN {
                return bad("must be 1 to 200 bytes");
            }
            if entry.chars().any(char::is_control) {
                return bad("control characters are not allowed");
            }
            if entry.starts_with(['-', '!', '/']) {
                return bad("must be a path relative to the checkout root");
            }
            for part in entry.split('/') {
                if part == ".." {
                    return bad("`..` is not allowed");
                }
                if part == ".git" {
                    return bad("`.git` is never kept");
                }
            }
        }
        Ok(())
    }
}

impl Project {
    /// Sort key among projects: `(rank or creation ms, id)`.
    #[must_use]
    pub fn order_key(&self) -> (i64, ProjectId) {
        (self.rank.unwrap_or(self.created_at.as_millis()), self.id)
    }

    /// Whether the mirror is ready for worktrees.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.state.is_ready()
    }
}

/// Persisted (desired) lifecycle state of a worktree. Observed git status is
/// tracked separately and never stored here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WorktreeState {
    /// Row reserved; checkout being materialized by `op`.
    Creating {
        /// Operation materializing the checkout.
        op: OperationId,
    },
    /// Checkout exists and is usable.
    Ready,
    /// Teardown in progress by `op`.
    Removing {
        /// Operation tearing the checkout down.
        op: OperationId,
    },
    /// Checkout removed; history kept.
    Archived,
    /// Creation or removal failed; needs attention.
    Failed {
        /// Human-readable cause.
        reason: String,
    },
}

/// Something in a project's mirror that no known remote branch has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalWork {
    pub kind: LocalWorkKind,
    /// A branch, tag or stash ref, a commit id, or a staged path.
    pub name: String,
    /// Its commits that no known remote branch has; 0 for a staged file.
    pub commits: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalWorkKind {
    Branch,
    /// Also a tag that came from the remote.
    Tag,
    /// The newest stash. Older ones are not listed.
    Stash,
    /// The detached `HEAD` of a registered worktree.
    DetachedCommit,
    /// Staged in a registered worktree, and in no commit.
    StagedFile,
    #[serde(other)]
    Unknown,
}

/// Who owns a worktree's checkout directory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeOrigin {
    /// Created by fleet from the project's mirror under `$FLEET_HOME`; fleet
    /// may remove it.
    #[default]
    Owned,
    /// Already existed in the user's own repository and was attached; fleet
    /// tracks it and runs sessions in it but never deletes or rewrites it.
    Attached,
}

impl WorktreeOrigin {
    /// Whether this is [`WorktreeOrigin::Attached`].
    #[must_use]
    pub const fn is_attached(self) -> bool {
        matches!(self, Self::Attached)
    }

    /// Whether this is the default, [`WorktreeOrigin::Owned`] (serde skip).
    #[must_use]
    pub const fn is_owned(&self) -> bool {
        matches!(self, Self::Owned)
    }
}

/// Which program or path asked for a worktree (see [`WorktreeCreation`]).
///
/// Forward-compatible: a value this build does not know decodes as
/// [`CreatedVia::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreatedVia {
    /// The desktop app.
    Gui,
    /// The `fleet` command line (by hand, or from a lead or launcher script).
    Cli,
    /// The management MCP (`fleet serve mcp`, stdio or HTTP).
    Mcp,
    /// An agent's `fleet_delegate` tool (`worktree: "new"`);
    /// [`WorktreeCreation::session`] names the delegating session.
    Delegate,
    /// The daemon itself, or a client of a kind it does not name.
    Daemon,
    /// Anything else, including values newer than this build.
    #[serde(other)]
    Unknown,
}

/// What a worktree request did (see [`WorktreeCreation`]).
///
/// Forward-compatible: a value this build does not know decodes as
/// [`CreationKind::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreationKind {
    /// A new checkout from the project's mirror (`create_worktree`).
    Create,
    /// An existing checkout of the user's repository (`attach_worktree`).
    Attach,
    /// Attached by an import from another tool (`fleet-import`).
    Import,
    /// A finished worktree's checkout taken over for a new task
    /// (`reuse_worktree`): same path and warm build output, new row, branch
    /// and identity; [`WorktreeCreation::reused_from`] names the retired row.
    Reuse,
    /// Anything else, including values newer than this build.
    #[serde(other)]
    Unknown,
}

/// How a worktree came to be tracked: recorded once, when the row is first
/// written, and never changed afterwards. The time is
/// [`Worktree::created_at`]. Absent on rows from before it was recorded
/// (clients show "Unknown").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeCreation {
    /// The kind of client or path that asked.
    pub via: CreatedVia,
    /// What it asked for.
    pub kind: CreationKind,
    /// The asking client's self-description (`ClientInfo` name and version,
    /// e.g. `fleet 0.1.0`), when it was a client connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<CompactString>,
    /// The daemon-attributed session that created it. This includes the
    /// delegating session of a [`CreatedVia::Delegate`] worktree and a session
    /// caller using the CLI or MCP; it may since have been closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
    /// The worktree that session worked in when it created this one, so a
    /// client can follow the creation chain without the session's row. The
    /// daemon verifies it from the session row; it is absent when the session
    /// has no worktree or its row is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeId>,
    /// Made by an agent the daemon could not attribute to a session (a pooled
    /// harness, or an orphaned agent process); `session` is then absent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub agent: bool,
    /// For a [`CreationKind::Reuse`] worktree: the row that held this
    /// checkout for the previous task (retired by the reuse).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reused_from: Option<WorktreeId>,
    /// For a [`CreationKind::Reuse`] worktree: the retired row's branch. It
    /// stays in the project mirror (with any commits nobody pushed) after its
    /// row is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reused_branch: Option<CompactString>,
}

/// A git worktree: checked out from a project's mirror (owned) or attached
/// from the user's own repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worktree {
    /// Identity.
    pub id: WorktreeId,
    /// Owning project.
    pub project_id: ProjectId,
    /// Display/path alias.
    pub slug: Slug,
    /// Branch checked out in the worktree.
    pub branch: CompactString,
    /// Ref the branch was created from.
    pub base_ref: CompactString,
    /// Explicit comparison branch/ref. Absent means the project default;
    /// independent of the historical creation ref in `base_ref`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<CompactString>,
    /// Checkout directory.
    pub path: PathBuf,
    /// Lifecycle state.
    pub state: WorktreeState,
    /// Creation time.
    pub created_at: Timestamp,
    /// Who owns the checkout (absent in rows from before attach existed:
    /// owned).
    #[serde(default, skip_serializing_if = "WorktreeOrigin::is_owned")]
    pub origin: WorktreeOrigin,
    /// What the user calls this worktree, when they named it. Fleet metadata
    /// only (the branch and the checkout are never touched, so it works for
    /// attached worktrees too); clients show it as the title, with the branch
    /// as the secondary line, and fall back to the branch when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<WorktreeLabel>,
    /// The user's position for this worktree among its project's worktrees,
    /// once it was moved; absent = its creation time
    /// ([`Worktree::order_key`], [`crate::order`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<i64>,
    /// How the worktree came to be tracked (absent on rows from before it
    /// was recorded). A daemon that records it advertises the
    /// `worktree.created_by` feature; old clients ignore the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<WorktreeCreation>,
    /// Set when the worktree's task is finished and its checkout (with its
    /// warm build output) may be taken over by the next task
    /// (`recycle_worktree`); sessions are refused while it is set. Absent on
    /// live worktrees and from daemons without the `worktree.reuse` feature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recyclable_since: Option<Timestamp>,
    /// The group this worktree is in, if any ([`crate::group`]). Fleet
    /// metadata only; at most one group. Changed only by the daemon's group
    /// operations, never by a full-row write. Absent from daemons without the
    /// `worktree.groups` feature; old clients ignore it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<crate::WorktreeGroupId>,
    /// The person pinned it to the top of the sidebar. Daemon state shared by
    /// every client; changed only by `update_worktree.pinned`. Absent (false)
    /// from daemons without the `pins` feature; old clients ignore it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
}

impl Worktree {
    /// Sort key among the project's worktrees: `(rank or creation ms, id)`.
    #[must_use]
    pub fn order_key(&self) -> (i64, WorktreeId) {
        (self.rank.unwrap_or(self.created_at.as_millis()), self.id)
    }

    /// The label if there is one, else the branch: what a list shows as this
    /// worktree's name.
    #[must_use]
    pub fn title(&self) -> &str {
        self.label
            .as_ref()
            .map_or(&self.branch, WorktreeLabel::as_str)
    }
}

/// A worktree of the user's repository that could be attached to a project
/// (one entry of `git worktree list`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeCandidate {
    /// Canonical checkout directory.
    pub path: PathBuf,
    /// Short branch name; `None` when detached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<CompactString>,
    /// Commit `HEAD` points at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<CompactString>,
    /// `HEAD` is detached.
    #[serde(default)]
    pub detached: bool,
    /// The worktree is locked (`git worktree lock`).
    #[serde(default)]
    pub locked: bool,
    /// Git considers the registration stale (the checkout is gone).
    #[serde(default)]
    pub prunable: bool,
    /// Fleet could not verify the checkout path (for example, an unreachable or non-local volume).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unverified: bool,
    /// The repository's main checkout (not a linked worktree).
    #[serde(default)]
    pub is_main_checkout: bool,
    /// The worktree already tracked by fleet for this project, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracked: Option<WorktreeId>,
}

/// Observed git status of a worktree (in-memory projection, not persisted
/// as identity).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeStatus {
    /// Current branch, or `None` when detached.
    pub branch: Option<CompactString>,
    /// Commit `HEAD` points at.
    pub head: Option<CompactString>,
    /// Upstream tracking ref, if any.
    pub upstream: Option<CompactString>,
    /// Commits ahead of upstream.
    pub ahead: u32,
    /// Commits behind upstream.
    pub behind: u32,
    /// Entries with staged changes.
    pub staged: u32,
    /// Entries with unstaged changes.
    pub unstaged: u32,
    /// Untracked entries.
    pub untracked: u32,
    /// Entries with merge conflicts.
    pub conflicted: u32,
    /// When this status was computed.
    pub observed_at: Option<Timestamp>,
    /// The checkout (or the state behind it) could not be used when last
    /// looked for: an attached worktree whose directory the user deleted or
    /// moved, or that the system does not let Fleet read. The other fields are
    /// from before. Cleared by the next successful scan.
    #[serde(default, skip_serializing_if = "is_false")]
    pub missing: bool,
    /// The branch a rebase in progress is rewriting (short name), from the
    /// worktree's `rebase-merge/head-name` or `rebase-apply/head-name`. Set
    /// only while `HEAD` is detached (`branch` is then `None`): git has left
    /// the branch to replay commits and returns to it when the rebase ends.
    /// Absent from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rebasing: Option<CompactString>,
    /// Lines changed in the worktree: committed since the merge base with
    /// the project's default branch, and uncommitted (staged, unstaged and
    /// an estimate for untracked files). `None` until computed, and from
    /// older daemons (`feature::WORKTREE_DIFF_STATS`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<DiffStats>,
}

/// Lines added and removed, and the files that carry them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineDelta {
    /// Lines added.
    pub added: u32,
    /// Lines removed.
    pub removed: u32,
    /// Files changed (binary files count here, with no lines).
    pub files: u32,
}

/// Abbreviate a line count with truncated `k`, `M` or `B` units.
///
/// Counts below 1,000 stay exact; larger counts may show one decimal below ten
/// of the unit, never rounding up (for example, `1,999` becomes `1.9k`).
#[must_use]
pub fn abbreviate_count(n: u32) -> CompactString {
    let (divisor, unit) = match n {
        0..1_000 => return n.to_string().into(),
        1_000..1_000_000 => (1_000, 'k'),
        1_000_000..1_000_000_000 => (1_000_000, 'M'),
        _ => (1_000_000_000, 'B'),
    };
    let whole = n / divisor;
    let tenth = n % divisor / (divisor / 10);
    if whole < 10 && tenth > 0 {
        format!("{whole}.{tenth}{unit}").into()
    } else {
        format!("{whole}{unit}").into()
    }
}

impl LineDelta {
    /// Whether nothing changed.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.added == 0 && self.removed == 0 && self.files == 0
    }

    /// `self + other`, saturating.
    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            added: self.added.saturating_add(other.added),
            removed: self.removed.saturating_add(other.removed),
            files: self.files.saturating_add(other.files),
        }
    }
}

/// A worktree's diff stats, split by where the change lives.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffStats {
    /// The ref the committed part is measured from (its merge base with
    /// `HEAD`), e.g. `origin/main`. Empty when no base ref was found; the
    /// committed part is then zero.
    pub base: CompactString,
    /// Commits on `HEAD` since the merge base with `base`.
    pub committed: LineDelta,
    /// Staged and unstaged changes against `HEAD`, plus the lines of
    /// untracked files (added only).
    pub uncommitted: LineDelta,
    /// The uncommitted counts are a lower bound: an untracked cap was reached,
    /// or the uncommitted scan failed before any counts were available.
    #[serde(default, skip_serializing_if = "is_false")]
    pub untracked_capped: bool,
}

impl DiffStats {
    /// Committed plus uncommitted.
    #[must_use]
    pub const fn total(&self) -> LineDelta {
        self.committed.saturating_add(self.uncommitted)
    }
}

/// `skip_serializing_if` for a flag whose default is `false`.
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `skip_serializing_if` passes a reference"
)]
const fn is_false(b: &bool) -> bool {
    !*b
}

#[cfg(test)]
mod tests {
    use super::{WorktreeCreation, abbreviate_count};

    /// The usage-limit stop is additive on the `sessions.interrupted` record:
    /// rows written before it decode with no limit, and a cause or kind newer
    /// than this build decodes as `unknown` instead of failing the row.
    #[test]
    fn interruption_records_decode_across_versions() {
        use super::{Interruption, InterruptionCause, UsageLimitKind};
        let old: Interruption =
            serde_json::from_str(r#"{"at":1,"cause":"shutdown","mid_turn":true}"#).unwrap();
        assert_eq!((old.cause, old.limit), (InterruptionCause::Shutdown, None));

        let new: Interruption = serde_json::from_str(
            r#"{"at":2,"cause":"usage_limit","mid_turn":true,"limit":{"resets_at":1700003600,"kind":"account"}}"#,
        )
        .unwrap();
        assert_eq!(new.cause, InterruptionCause::UsageLimit);
        let limit = new.limit.unwrap();
        assert_eq!(
            (limit.resets_at, limit.kind, limit.endpoint),
            (Some(1_700_003_600), UsageLimitKind::Account, None)
        );

        let newer: Interruption =
            serde_json::from_str(r#"{"at":3,"cause":"quota_storm","limit":{"kind":"burst"}}"#)
                .unwrap();
        assert_eq!(newer.cause, InterruptionCause::Unknown);
        assert_eq!(newer.limit.unwrap().kind, UsageLimitKind::Unknown);
    }

    /// `kind` is `ScheduledBy`'s tag, so the limit's kind is `limit_kind`; a
    /// record written before it existed still decodes.
    #[test]
    fn usage_limit_resumes_decode_without_the_new_fields() {
        use crate::scheduled::ScheduledBy;
        let old: ScheduledBy =
            serde_json::from_str(r#"{"kind":"usage_limit","attempt":2,"resets_at":5}"#).unwrap();
        assert_eq!(
            old,
            ScheduledBy::UsageLimit {
                attempt: 2,
                resets_at: Some(5),
                limit_kind: super::UsageLimitKind::Unknown,
                stop_at: None
            }
        );
        let json = serde_json::to_value(ScheduledBy::UsageLimit {
            attempt: 1,
            resets_at: None,
            limit_kind: super::UsageLimitKind::Rate,
            stop_at: Some(crate::time::Timestamp(7)),
        })
        .unwrap();
        assert_eq!(
            json,
            serde_json::json!({"kind":"usage_limit","attempt":1,"limit_kind":"rate","stop_at":7})
        );
    }

    #[test]
    fn abbreviated_counts_truncate_across_all_units() {
        for (count, expected) in [
            (999, "999"),
            (1_000, "1k"),
            (1_234, "1.2k"),
            (1_999, "1.9k"),
            (12_345, "12k"),
            (999_999, "999k"),
            (1_000_000, "1M"),
            (1_234_567, "1.2M"),
            (u32::MAX, "4.2B"),
        ] {
            assert_eq!(abbreviate_count(count), expected, "count: {count}");
        }
    }

    #[test]
    fn old_worktree_creation_defaults_agent_and_omits_false() -> Result<(), serde_json::Error> {
        let old_row = r#"{"via":"cli","kind":"create"}"#;
        let creation: WorktreeCreation = serde_json::from_str(old_row)?;

        assert!(!creation.agent);
        let encoded = serde_json::to_value(creation)?;
        assert!(encoded.get("agent").is_none());
        Ok(())
    }
}

impl WorktreeStatus {
    /// Whether the work tree has any local modification.
    #[must_use]
    pub const fn is_dirty(&self) -> bool {
        self.staged + self.unstaged + self.untracked + self.conflicted > 0
    }

    /// The branch the checkout is on: the one checked out, else the one a
    /// rebase in progress returns to. `None` when `HEAD` is detached for any
    /// other reason.
    #[must_use]
    pub fn checked_out_branch(&self) -> Option<&str> {
        self.branch.as_deref().or(self.rebasing.as_deref())
    }
}

/// Which harness family drives a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    /// Claude Code over stream-json.
    Claude,
    /// Codex over `codex app-server`.
    Codex,
    /// Any Agent Client Protocol agent.
    Acp,
    /// Deterministic scripted harness for tests and benchmarks.
    Fake,
}

/// A concrete harness selection: family plus the agent within it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HarnessRef {
    /// Harness family.
    pub kind: HarnessKind,
    /// Configured agent name within the family (e.g. an ACP registry id such
    /// as `gemini`); `None` uses the family default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<CompactString>,
}

impl HarnessRef {
    /// The family default agent.
    #[must_use]
    pub const fn new(kind: HarnessKind) -> Self {
        Self { kind, agent: None }
    }
}

/// What a harness needs to reattach to an existing conversation after the
/// process was parked or the daemon restarted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeRef {
    /// Provider session/thread id (Claude session id, Codex thread id, ACP
    /// session id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Provider-specific resume data (e.g. Claude message uuid to fork at).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub extra: serde_json::Value,
}

/// Lifecycle state of a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SessionState {
    /// Process/connection being established.
    Starting,
    /// Ready for input; no turn running.
    Idle,
    /// A turn is running.
    Running {
        /// The running turn.
        turn: TurnId,
    },
    /// A turn is blocked on a user decision.
    AwaitingApproval {
        /// The blocked turn.
        turn: TurnId,
    },
    /// Process released to save resources; resumable via its [`NativeRef`].
    Parked,
    /// Ended normally; not resumable without a new turn.
    Stopped,
    /// Ended abnormally.
    Failed {
        /// Human-readable cause.
        reason: String,
    },
}

impl SessionState {
    /// Human-readable lifecycle state, independent of the turn identifier.
    #[must_use]
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Running { .. } => "running",
            Self::AwaitingApproval { .. } => "awaiting approval",
            Self::Parked => "parked",
            Self::Stopped => "stopped",
            Self::Failed { .. } => "failed",
        }
    }

    /// Whether the session holds (or is acquiring) a live harness process.
    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Starting | Self::Idle | Self::Running { .. } | Self::AwaitingApproval { .. }
        )
    }

    /// Whether a turn is in flight.
    #[must_use]
    pub const fn is_busy(&self) -> bool {
        matches!(self, Self::Running { .. } | Self::AwaitingApproval { .. })
    }
}

/// How much autonomy a session's agent has.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    /// Every tool use not covered by a rule asks.
    #[default]
    Ask,
    /// File edits inside the cwd are auto-approved; other tools ask.
    AcceptEdits,
    /// Read-only planning; no edits or commands.
    Plan,
    /// Everything is auto-approved. Unknown tools are still denied.
    FullAccess,
}

impl PermissionMode {
    /// Autonomy rank, lowest first: `Plan` < `Ask` < `AcceptEdits` <
    /// `FullAccess`. A delegated child may never be ranked above its parent.
    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Plan => 0,
            Self::Ask => 1,
            Self::AcceptEdits => 2,
            Self::FullAccess => 3,
        }
    }

    /// Whether `self` grants no more autonomy than `ceiling`.
    #[must_use]
    pub const fn within(self, ceiling: Self) -> bool {
        self.rank() <= ceiling.rank()
    }
}

/// A model fault on a session whose harness confirms the model and effort
/// before every prompt: the agent does not run the pair the session wants,
/// and every prompt is refused until the agent confirms the pair the person
/// chooses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelHold {
    /// Why (at most [`ModelHold::REASON_MAX`] bytes).
    pub reason: String,
    /// The model the agent runs, as its latest reply shows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_model: Option<CompactString>,
    /// The reasoning effort the agent runs, as its latest reply shows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_effort: Option<CompactString>,
    /// The person chose a model or effort while the session was not open;
    /// the next open applies and confirms it, which ends the hold.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub chosen: bool,
}

impl ModelHold {
    /// The longest reason kept.
    pub const REASON_MAX: usize = 300;

    /// A hold with `reason` (no session credential, clipped on a character
    /// boundary): it can quote the agent.
    #[must_use]
    pub fn new(
        reason: &str,
        running_model: Option<CompactString>,
        running_effort: Option<CompactString>,
    ) -> Self {
        let reason = crate::session_credential::display_text(reason);
        let end = reason.floor_char_boundary(Self::REASON_MAX);
        Self {
            reason: reason[..end].to_owned(),
            running_model,
            running_effort,
            chosen: false,
        }
    }
}

/// The exact pair a person can reaffirm after an open or edit was interrupted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelChoiceCandidate {
    /// Identity of this choice, distinct from a process-local report revision.
    pub revision: crate::RequestId,
    /// Wanted model; `None` selects the harness default.
    pub model: Option<CompactString>,
    /// Wanted effort; `None` selects the model default.
    pub reasoning_effort: Option<CompactString>,
}

/// Durable phases of an unresolved model-choice attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelChoicePhase {
    /// The intent is durable but the agent's result is not yet known.
    Consuming,
    /// The agent confirmed the choice; the final store write remains.
    PendingConfirmation,
    /// The attempt was refused and the parked choice awaits restore.
    Restoring,
    /// The confirmation deadline elapsed; the request still needs settlement.
    TimedOut,
    /// The result cannot be used. The person can reaffirm the saved intent.
    Orphaned,
}

/// Durable state of one choice, including any confirmation it may replace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelChoiceAttempt {
    /// Current phase.
    pub phase: ModelChoicePhase,
    /// Daemon epoch that started or observed the attempt.
    #[serde(default)]
    pub owner: u64,
    /// Most recent saved intent and the pair to show on recovery.
    pub intent: ModelChoiceCandidate,
    /// Earlier confirmation retained until a replacement's result is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_confirmation: Option<ModelChoiceCandidate>,
}

/// Revision of the choice fields, retained even after an attempt settles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelChoiceJournal {
    /// Changes with each store transition, to fence stale whole-row writes.
    pub version: crate::RequestId,
    /// An unresolved attempt, absent once it settles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<ModelChoiceAttempt>,
}

/// One agent conversation bound to a harness and a working directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    /// Identity.
    pub id: SessionId,
    /// Delegating parent, if this is a subagent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionId>,
    /// Root of the delegation tree (`id` itself for top-level sessions).
    pub root: SessionId,
    /// Depth in the delegation tree (0 = top level).
    pub depth: u16,
    /// Project the session belongs to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,
    /// Worktree the session works in, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_id: Option<WorktreeId>,
    /// Working directory handed to the harness.
    pub cwd: PathBuf,
    /// Harness driving the session.
    pub harness: HarnessRef,
    /// Requested model (harness-specific id); `None` = harness default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CompactString>,
    /// Requested reasoning effort (harness-specific level such as `low` or
    /// `high`); `None` = the model's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<CompactString>,
    /// Stored ACP select choice or native subagent override; absent inherits the harness default.
    #[serde(
        flatten,
        deserialize_with = "crate::capabilities::HarnessSelection::deserialize_flat"
    )]
    pub select: Option<Box<crate::capabilities::HarnessSelection>>,
    /// Requested inference speed; absent in older rows means normal.
    #[serde(default)]
    pub speed: crate::SessionSpeed,
    /// Autonomy level.
    pub permission_mode: PermissionMode,
    /// Endpoint routing applied at creation (recorded, never re-resolved).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<EndpointId>,
    /// Display title.
    pub title: CompactString,
    /// Current session labels. Absent on older rows and peers.
    #[serde(default)]
    pub labels: crate::session_labels::SessionLabels,
    /// Lifecycle state.
    pub state: SessionState,
    /// Resume handle.
    #[serde(default)]
    pub native: NativeRef,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last turn start/end or user interaction.
    pub last_active_at: Timestamp,
    /// Position among the worktree's tabs (ascending). Defaults to
    /// `created_at` in milliseconds, so tabs open left to right; `ReorderTabs`
    /// rewrites it. Only meaningful for top-level sessions.
    #[serde(default)]
    pub tab_order: i64,
    /// Whether the tab is closed. A hidden session keeps its history and can
    /// be reopened, but is left out of listings unless asked for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
    /// The person pinned it to the top of the sidebar. Daemon state shared by
    /// every client; kept across a stop, a close and a restart; a new session
    /// or a fork starts unpinned. Absent (false) from daemons without the
    /// `pins` feature; old clients ignore it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
    /// The background work the live agent reported (shell jobs, background
    /// subagents), at most [`MAX_BACKGROUND_TASKS`](crate::background::MAX_BACKGROUND_TASKS) and oldest first. Volatile:
    /// only a live session has any, the store never keeps it and it is empty
    /// once the agent process is gone. A session can be `Idle` and still wait
    /// on this work.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<BackgroundTask>,
    /// A plan the agent proposed that nobody has answered yet (see
    /// [`crate::plan`]): the session needs the person even while `Idle`,
    /// `Parked` or `Stopped`. Kept across a park and a daemon restart, and
    /// offered again from the transcript item it names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_plan: Option<crate::plan::PendingPlan>,
    /// The permission mode the session was in before it entered `Plan`:
    /// what implementing a proposed plan restores (capped by a delegating
    /// parent's mode). Absent outside plan mode, and for a session that
    /// started in it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_before_plan: Option<PermissionMode>,
    /// The mode fleet authorized, when a harness report raised the shown
    /// `permission_mode` above it (the agent took a switch back, or raised
    /// itself on a session opened higher). The row then shows what the agent
    /// runs; a reopen uses this mode, never the reported one. Absent when
    /// `permission_mode` is fleet's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorized_mode: Option<PermissionMode>,
    /// How the session's most recent reported turn ended. A native end or
    /// definite start refusal replaces it; other local ends restore the prior
    /// outcome. Empty until a turn ends and while the next turn runs. This is
    /// not the native fork point. Failure messages are clipped ([`LastTurn::new`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn: Option<LastTurn>,
    /// Set when a daemon shutdown (or crash recovery at the next start) cut
    /// this live session off; see [`Interruption`]. Cleared when the session
    /// is resumed (any path), sent a message, stopped, removed or dismissed.
    /// Absent on rows written before this existed (feature
    /// `sessions.interrupted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Boxed: rarely set, and it keeps every `Session`-carrying event small.
    pub interrupted: Option<Box<Interruption>>,
    /// A model fault (see [`ModelHold`]): set while the agent does not run
    /// the model and effort this session wants (`model`, `reasoning_effort`),
    /// on a harness that confirms them before every prompt. Every prompt is
    /// refused until the agent confirms the pair the person chooses. Kept
    /// across a park, a stop and a daemon restart. Absent otherwise, and on
    /// rows from before it existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_hold: Option<Box<ModelHold>>,
    /// Durable choice attempts and their write version. Absent on legacy rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_choice: Option<Box<ModelChoiceJournal>>,
    /// Harness handoff state (see [`crate::handoff`]): a pending handoff,
    /// the context the first turn on a new harness still owes, and the
    /// conversations earlier harnesses left. Boxed: rarely set. Absent on
    /// rows from before it existed (feature `session.handoff`).
    #[serde(default, skip_serializing_if = "crate::handoff::is_absent")]
    pub handoff: Option<Box<crate::handoff::Handoff>>,
    /// Whether the session's sign-in choice is an explicit native one:
    /// `Some(true)` when the person chose native sign-in on purpose (a create
    /// with `no_endpoint` and no profile, `update_session_endpoint` with
    /// `null`, or a fork of such a session); `Some(false)` when they did not
    /// (a profile was chosen, or the create left the default to fleet).
    /// `None` on rows from before it existed: the intent is unknown, and a
    /// harness handoff then keeps native sign-in, so an unknown choice never
    /// moves history to a proxy. A handoff keeps an explicit choice and
    /// resolves the new harness's default only for `Some(false)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_sign_in: Option<bool>,
    /// For a session started by directory (`worktree_id` absent) inside a
    /// fleet-owned checkout: the worktree that checkout belonged to when the
    /// session was admitted. A resume or fork is refused once the checkout
    /// belongs to another row (a later task reused it). Absent otherwise,
    /// and on rows from before it was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<WorktreeId>,
    /// Questions the agent asked that are not answered yet (async and
    /// blocking). The row is published when the set of open questions
    /// changes, also while a turn runs and when one replaces another at the
    /// same count, so a reader of session rows knows when to read them. Zero
    /// once the session exits or a restart recovers it.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub open_questions: u32,
    /// Focus Mode: the person sees only their own messages from the desktop
    /// app and the agent's focused responses, and each input the agent
    /// receives carries a short note that asks it to use
    /// `fleet_send_focused_response`. Set with `update_session` (feature
    /// `session.focus`). Absent (off) on rows from before it existed. A fork
    /// starts with it off.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub focus: bool,
}

/// A live session the daemon ended without the person asking: what the
/// `sessions.interrupted` feature lists, and what the next start resumes when
/// [`OnRestart::AutoResume`] is in force.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interruption {
    /// When the session was cut off (the shutdown, or the recovery that
    /// found it still open).
    pub at: Timestamp,
    /// How the daemon came to cut it off.
    pub cause: InterruptionCause,
    /// A turn was running (or waiting on an approval): resuming it through
    /// `resume_interrupted` sends one continuation turn
    /// ([`crate::event::Provenance::System`]). An idle session comes back
    /// idle with no turn.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub mid_turn: bool,
    /// Approvals that were pending and were cancelled by the cut-off. Only
    /// a clean shutdown knows them (they live in the session's memory); a
    /// [`InterruptionCause::Crash`] record says 0 and sets `mid_turn` for a
    /// session found awaiting an approval.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cancelled_approvals: u32,
    /// The interrupted turn was itself the continuation the daemon sent
    /// after an earlier restart. The automatic resume then brings the
    /// session back without continuing it again (one continuation per
    /// interruption); a person resuming it from the list still may.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub continued: bool,
    /// Why the last attempt to resume it failed (the record stays so the
    /// person can retry or dismiss it). Absent until an attempt fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_error: Option<String>,
    /// The usage limit that stopped it, for [`InterruptionCause::UsageLimit`].
    /// Absent for the other causes and on rows from before it existed
    /// (feature `sessions.usage_limited`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<UsageLimitStop>,
}

/// The usage or rate limit that stopped a session
/// ([`InterruptionCause::UsageLimit`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageLimitStop {
    /// When the limit resets (Unix seconds), from the best source the daemon
    /// had; absent when no source named one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
    /// What kind of limit it was.
    #[serde(default)]
    pub kind: UsageLimitKind,
    /// The endpoint the session's turn went through, when it had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<EndpointId>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub short_retry: bool,
}

/// What kind of limit stopped a turn. Only positive evidence names one; a
/// bare HTTP 429 with nothing else is [`UsageLimitKind::Unknown`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageLimitKind {
    /// An account usage window (five-hour, weekly, a plan's usage): wait
    /// until it resets.
    Account,
    /// A short request or token rate limit: retry soon.
    Rate,
    /// No evidence either way, or a kind newer than this build.
    #[default]
    #[serde(other)]
    Unknown,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if signature"
)]
const fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// How a daemon came to cut a live session off.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InterruptionCause {
    /// A clean shutdown (client `shutdown`, a signal, idle-exit) parked or
    /// stopped it.
    Shutdown,
    /// The previous daemon died with it open; the next start recovered it.
    Crash,
    /// Its turn failed on a usage or rate limit (the session stays idle or
    /// parked; [`Interruption::limit`] says which limit). A daemon restart
    /// keeps this cause.
    UsageLimit,
    /// A cause newer than this build.
    #[serde(other)]
    Unknown,
}

/// What the daemon does at start with the sessions the last shutdown
/// interrupted (`get_on_restart` / `set_on_restart`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnRestart {
    /// Resume every interrupted session through the ordinary resume path
    /// (admission, `max_starting`); a mid-turn one is sent one continuation
    /// turn. The default.
    #[default]
    AutoResume,
    /// Resume nothing; the interrupted sessions are listed for the person to
    /// resume or dismiss.
    Manual,
}

impl OnRestart {
    /// The wire name (`auto_resume`, `manual`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AutoResume => "auto_resume",
            Self::Manual => "manual",
        }
    }
}

/// [`Session::needs_plan_answer`] for a client that keeps the parts apart:
/// a plan is `pending` and nothing else holds the session in `state` (it is
/// idle, parked or stopped).
#[must_use]
pub const fn plan_needs_answer(pending: bool, state: &SessionState) -> bool {
    pending
        && matches!(
            state,
            SessionState::Idle | SessionState::Parked | SessionState::Stopped
        )
}

impl Session {
    /// The model choice that has not completed, if any.
    #[must_use]
    pub fn model_choice_attempt(&self) -> Option<&ModelChoiceAttempt> {
        self.model_choice.as_ref()?.attempt.as_ref()
    }

    /// Whether the session waits on the person without a turn blocked: a
    /// proposed plan nobody answered.
    #[must_use]
    pub const fn awaits_plan(&self) -> bool {
        self.pending_plan.is_some()
    }

    /// Whether the person should be told the session waits on them for a
    /// plan: one is pending and nothing else holds the session (it is idle,
    /// parked or stopped). Every client marks the same sessions.
    #[must_use]
    pub const fn needs_plan_answer(&self) -> bool {
        plan_needs_answer(self.awaits_plan(), &self.state)
    }

    /// Sets the permission mode, remembering the mode it leaves when it
    /// enters plan mode ([`Session::mode_before_plan`]) and forgetting it
    /// when it leaves.
    pub const fn set_permission_mode(&mut self, mode: PermissionMode) {
        let entering = matches!(mode, PermissionMode::Plan)
            && !matches!(self.permission_mode, PermissionMode::Plan);
        if entering {
            // The authorized mode, not a higher one a harness reported:
            // implementing the plan restores only what fleet authorized.
            self.mode_before_plan = Some(self.reopen_mode());
        } else if !matches!(mode, PermissionMode::Plan) {
            self.mode_before_plan = None;
        }
        self.permission_mode = mode;
        // Fleet set it: the shown mode is the authorized one again.
        self.authorized_mode = None;
    }

    /// The mode a reopen runs in: the one fleet authorized, not a higher one
    /// a harness reported.
    #[must_use]
    pub const fn reopen_mode(&self) -> PermissionMode {
        match self.authorized_mode {
            Some(mode) => mode,
            None => self.permission_mode,
        }
    }
}

/// The end reported in `Session.last_turn`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastTurn {
    /// The turn.
    pub turn: TurnId,
    /// When it ended.
    pub ended_at: Timestamp,
    /// How it ended.
    pub outcome: TurnOutcome,
}

impl LastTurn {
    /// A record of `turn` ending with `outcome` at `ended_at`; a long failure
    /// message is clipped so the row stays small.
    #[must_use]
    pub fn new(turn: TurnId, ended_at: Timestamp, outcome: &TurnOutcome) -> Self {
        Self {
            turn,
            ended_at,
            outcome: outcome.clipped(),
        }
    }
}

/// An inspection-only delivery outcome for one child generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationDeliveryOutcome {
    pub parent: SessionId,
    pub child: SessionId,
    pub generation: u32,
    pub outcome: DelegationDeliveryState,
}

/// Delivery status of an exact child generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationDeliveryState {
    ReportUnread,
    ReportAccepted,
    DeliveryUnknown,
    RequiresNewRequest,
    DeliveryUnresolved,
    StorageError,
}

impl DelegationDeliveryState {
    /// Short text for people inspecting a generation.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::ReportUnread => "report unread",
            Self::ReportAccepted => "report accepted",
            Self::DeliveryUnknown => "delivery unknown",
            Self::RequiresNewRequest => "requires a new request",
            Self::DeliveryUnresolved => "delivery unresolved; not retried",
            Self::StorageError => "storage error; no report committed",
        }
    }
}

/// Status of a delegated child run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationStatus {
    /// Accepted, waiting for admission (a slot of its tree, or a live
    /// session of the daemon: [`Delegation::waiting_on`] says which).
    Queued,
    /// Child is working (or waiting for delegates of its own to report).
    Running,
    /// Child finished its task; result available.
    Completed,
    /// Child failed.
    Failed,
    /// Stopped by the parent, a user, or a cap.
    Stopped,
}

impl DelegationStatus {
    /// Whether the run reached a final state.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Stopped)
    }

    /// The wire name (`queued`, `running`, ...).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }
}

/// What a delegated child is doing right now, finer than
/// [`DelegationStatus`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationPhase {
    /// Waiting for admission: in its tree's queue for a slot, or in the
    /// daemon's queue for a live session ([`Delegation::waiting_on`]). A
    /// first run waiting so has no session yet.
    #[default]
    Queued,
    /// Admitted; the child session is being created and its first turn
    /// started.
    Starting,
    /// A turn of the child is in flight.
    Running,
    /// No turn in flight. With status `Running` the child is waiting for
    /// delegates of its own; with a final status it can take a follow-up.
    Idle,
}

impl DelegationPhase {
    /// The wire name (`queued`, `starting`, ...).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Idle => "idle",
        }
    }
}

/// The admission limit a waiting delegation waits on (see
/// [`Delegation::waiting_on`]): what has to free up, or be raised, for it to
/// start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationWait {
    /// A slot of its root tree (`max_tree_concurrency`): it is in the tree's
    /// queue.
    TreeConcurrency,
    /// A live session of the daemon (`max_live_sessions`): it holds its tree
    /// slot and is in the daemon's queue for live sessions.
    LiveSessions,
    /// A limit newer than this build.
    #[serde(other)]
    Other,
}

impl DelegationWait {
    /// The name of the limit it waits on (`max_tree_concurrency`, ...).
    #[must_use]
    pub const fn limit(self) -> &'static str {
        match self {
            Self::TreeConcurrency => "max_tree_concurrency",
            Self::LiveSessions => "max_live_sessions",
            Self::Other => "other",
        }
    }

    /// The wire name (`tree_concurrency`, `live_sessions`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TreeConcurrency => "tree_concurrency",
            Self::LiveSessions => "live_sessions",
            Self::Other => "other",
        }
    }
}

/// Longest [`DelegationResult::excerpt`], in bytes.
pub const MAX_RESULT_EXCERPT: usize = 512;

/// Children that a [`DelegationResult`] names in `unconfirmed_children`.
pub const MAX_UNCONFIRMED_CHILDREN: usize = 8;
/// Result generations a [`Delegation`] retains.
pub const MAX_RESULT_HISTORY: usize = 16;

/// The immutable outcome of one run generation of a delegation. The full
/// answer stays in the child's transcript (`item`); only an excerpt lives in
/// the record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationResult {
    /// The generation this result belongs to.
    pub generation: u32,
    /// How the generation ended (never `Queued`/`Running`).
    pub status: DelegationStatus,
    /// The child's final assistant message of the generation, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<crate::ids::ItemId>,
    /// Start of that message (at most [`MAX_RESULT_EXCERPT`] bytes), or lines of Fleet about it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub excerpt: String,
    /// Children whose reports the completed run may not have read (at most
    /// [`MAX_UNCONFIRMED_CHILDREN`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unconfirmed_children: Vec<SessionId>,
    /// Why the generation did not complete (`stopped_by_parent`,
    /// `ancestor_stopped`, a failure message, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<CompactString>,
    /// When the generation settled.
    pub finished_at: Timestamp,
}

fn default_true() -> bool {
    true
}

/// A parent→child delegation record. Keyed by the child session id, which is
/// allocated when the delegation is accepted: a queued delegation has an id
/// before its session exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delegation {
    /// The child session (also identifies the delegation).
    pub child: SessionId,
    /// The delegating session.
    pub parent: SessionId,
    /// Root of the tree.
    pub root: SessionId,
    /// Child depth.
    pub depth: u16,
    /// Incremented each time the parent gives the child a new task (the
    /// spawn is generation 1); each generation has at most one result.
    pub generation: u32,
    /// Current status of the latest generation.
    pub status: DelegationStatus,
    /// Short task description supplied by the parent.
    pub description: CompactString,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last status change.
    pub updated_at: Timestamp,
    /// Project of the delegating session (for event filtering).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<crate::ids::ProjectId>,
    /// What the child is doing right now.
    #[serde(default)]
    pub phase: DelegationPhase,
    /// The parent's tool-call transcript item that started the delegation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_item: Option<crate::ids::ItemId>,
    /// Why the latest generation ended other than by completing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<CompactString>,
    /// Settled generations, oldest first, at most [`MAX_RESULT_HISTORY`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<DelegationResult>,
    /// Whether the parent has been told about every settled generation.
    /// `false` after a settle until the completion notice is delivered (and
    /// for good when the parent can no longer be told).
    #[serde(default = "default_true")]
    pub notified: bool,
    /// While the delegation waits for admission (status or phase `queued`):
    /// the limit it waits on. Absent when it waits on nothing, and from a
    /// daemon older than the field (`delegation.waiting_on` in the manifest
    /// tells the two apart).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<DelegationWait>,
    /// Fleet saw no sign of work of the child for hours and knows no reason. Only the event of the
    /// change and `list_queued_delegations` carry it: the broker counts it in memory and the store
    /// never has it. Absent when false, and from a daemon older than the field.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub silent: bool,
}

impl Delegation {
    /// The latest settled result, if any.
    #[must_use]
    pub fn latest_result(&self) -> Option<&DelegationResult> {
        self.results.last()
    }

    /// The result of `generation`, if retained.
    #[must_use]
    pub fn result_of(&self, generation: u32) -> Option<&DelegationResult> {
        self.results.iter().find(|r| r.generation == generation)
    }

    /// Appends a settled result, keeping at most [`MAX_RESULT_HISTORY`].
    pub fn push_result(&mut self, result: DelegationResult) {
        self.results.push(result);
        if self.results.len() > MAX_RESULT_HISTORY {
            let excess = self.results.len() - MAX_RESULT_HISTORY;
            self.results.drain(..excess);
        }
    }
}

/// Coarse session state used for filtering (the [`SessionState`] payloads
/// are irrelevant to a filter).
///
/// Forward-compatible: unknown states decode as [`SessionStateKind::Unknown`],
/// which matches no session when used in a filter and never results from
/// [`SessionStateKind::from`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStateKind {
    /// [`SessionState::Starting`].
    Starting,
    /// [`SessionState::Idle`].
    Idle,
    /// [`SessionState::Running`].
    Running,
    /// [`SessionState::AwaitingApproval`].
    AwaitingApproval,
    /// [`SessionState::Parked`].
    Parked,
    /// [`SessionState::Stopped`].
    Stopped,
    /// [`SessionState::Failed`].
    Failed,
    /// A state newer than this build.
    #[serde(other)]
    Unknown,
}

impl From<&SessionState> for SessionStateKind {
    fn from(state: &SessionState) -> Self {
        match state {
            SessionState::Starting => Self::Starting,
            SessionState::Idle => Self::Idle,
            SessionState::Running { .. } => Self::Running,
            SessionState::AwaitingApproval { .. } => Self::AwaitingApproval,
            SessionState::Parked => Self::Parked,
            SessionState::Stopped => Self::Stopped,
            SessionState::Failed { .. } => Self::Failed,
        }
    }
}

/// Optional delivery controls for `send_turn`; omitted fields preserve legacy sends.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SendOptions {
    /// Only deliver in one of these states, checked by the session's owner.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub if_state: Option<Vec<SessionStateKind>>,
    /// Steer an active turn instead of refusing it. Otherwise start a turn.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub steer: bool,
}

impl SendOptions {
    /// Checks the state set before any delivery side effects.
    ///
    /// # Errors
    ///
    /// A message for the caller when the set is empty, too long, names an
    /// unknown state, or asks for a busy state without `steer`.
    pub fn validate(&self) -> Result<(), &'static str> {
        if let Some(states) = &self.if_state {
            if states.is_empty() || states.len() > 7 || states.contains(&SessionStateKind::Unknown)
            {
                return Err("if_state needs 1 to 7 known session states");
            }
            if !self.steer
                && states.iter().any(|s| {
                    matches!(
                        s,
                        SessionStateKind::Running | SessionStateKind::AwaitingApproval
                    )
                })
            {
                return Err(
                    "running or awaiting_approval in if_state requires steer=true (CLI --steer)",
                );
            }
        }
        Ok(())
    }
}
