//! GitHub pull request projections and the fields available for live reads.

use compact_str::CompactString;
use serde::{Deserialize, Serialize};

use crate::Timestamp;

/// Safe refusal shown to session callers whose chat tree has an external root mark.
pub const EXTERNAL_ROOT_GITHUB_REFUSAL: &str = "This chat has input from outside this computer, so Fleet does not lend its GitHub access here. Ask the person to start a new chat in the Fleet app for GitHub work.";

pub const PR_VIEW_FIELDS: &[&str] = &[
    "number",
    "state",
    "isDraft",
    "headRefOid",
    "baseRefName",
    "mergeable",
    "mergeStateStatus",
    "mergeCommit",
    "statusCheckRollup",
    "url",
    "title",
];

pub fn github_repo_parts(repo: &str) -> Option<(&str, &str)> {
    let (owner, name) = repo.split_once('/')?;
    let valid = |part: &str| {
        !matches!(part, "" | "." | "..")
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    };
    (valid(owner) && valid(name)).then_some((owner, name))
}

/// Most characters of a pull request body kept for the tooltip.
pub const BODY_PREVIEW_CHARS: usize = 240;

/// Where a pull request is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullRequestState {
    /// Open and ready for review.
    Open,
    /// Open as a draft.
    Draft,
    /// Merged.
    Merged,
    /// Closed without merging.
    Closed,
}

/// Where a pull request is in its repository's merge queue (GitHub's
/// `MergeQueueEntryState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeQueuePhase {
    /// Waiting for its turn.
    Queued,
    /// Its merge group's checks are running.
    AwaitingChecks,
    /// Checks passed; it will merge.
    Mergeable,
    /// Locked for merging.
    Locked,
    /// It cannot be merged from the queue.
    Unmergeable,
    /// In the queue, phase not reported (or a state this build does not know).
    Unknown,
}

/// A pull request's entry in the merge queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeQueueEntry {
    /// 1-based position, when GitHub reports one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<u32>,
    /// Phase in the queue.
    pub phase: MergeQueuePhase,
    /// GitHub's estimate of the seconds until it merges, when given (0 to 7
    /// days; anything else is dropped).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_secs: Option<u32>,
    /// When it entered the queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enqueued_at: Option<Timestamp>,
}

/// The rollup of the head commit's checks and statuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChecksState {
    /// All passed (GitHub `SUCCESS`).
    Passing,
    /// Something failed (`FAILURE`, `ERROR`).
    Failing,
    /// Still running or expected (`PENDING`, `EXPECTED`).
    Pending,
}

/// The pull request a worktree's branch has on GitHub.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullRequest {
    /// Number in its repository.
    pub number: u32,
    /// Web URL.
    pub url: String,
    /// Title.
    pub title: String,
    /// Open, draft, merged or closed.
    pub state: PullRequestState,
    /// Its merge-queue entry; only while it is open and queued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue: Option<MergeQueueEntry>,
    /// The head commit's checks; `None` when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<ChecksState>,
    /// The start of the body, at most [`BODY_PREVIEW_CHARS`] characters.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub body_preview: String,
    /// Author login; `None` for a deleted account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<CompactString>,
    /// When GitHub last updated it.
    pub updated_at: Timestamp,
    /// The branch it merges into.
    pub base_ref: CompactString,
}

/// What a pull request's glyph shows, in precedence order (Canopy's
/// `prStatusIconKind`, without its checks- and conflict-based kinds: the glyph
/// shows the state only, checks are in the tooltip).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrGlyph {
    /// Open and in the merge queue (orange `git-merge-queue`).
    MergeQueue,
    /// Merged (purple `git-merge`).
    Merged,
    /// Closed without merging (red `git-pull-request-closed`).
    Closed,
    /// Draft (gray `git-pull-request-draft`).
    Draft,
    /// Open (green `git-pull-request`).
    Open,
}

impl PullRequest {
    /// The glyph for this pull request.
    #[must_use]
    pub const fn glyph(&self) -> PrGlyph {
        match self.state {
            PullRequestState::Merged => PrGlyph::Merged,
            PullRequestState::Closed => PrGlyph::Closed,
            PullRequestState::Open | PullRequestState::Draft if self.merge_queue.is_some() => {
                PrGlyph::MergeQueue
            }
            PullRequestState::Draft => PrGlyph::Draft,
            PullRequestState::Open => PrGlyph::Open,
        }
    }

    /// Cuts `body` to at most [`BODY_PREVIEW_CHARS`] characters on a char
    /// boundary.
    #[must_use]
    pub fn preview_of(body: &str) -> String {
        body.chars().take(BODY_PREVIEW_CHARS).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pr(state: PullRequestState, queued: bool) -> PullRequest {
        PullRequest {
            number: 7,
            url: "https://github.com/acme/widgets/pull/7".into(),
            title: "t".into(),
            state,
            merge_queue: queued.then_some(MergeQueueEntry {
                position: Some(2),
                phase: MergeQueuePhase::Queued,
                eta_secs: None,
                enqueued_at: None,
            }),
            checks: None,
            body_preview: String::new(),
            author: None,
            updated_at: Timestamp(0),
            base_ref: "main".into(),
        }
    }

    #[test]
    fn glyph_precedence() {
        use PullRequestState::*;
        assert_eq!(pr(Open, false).glyph(), PrGlyph::Open);
        assert_eq!(pr(Draft, false).glyph(), PrGlyph::Draft);
        assert_eq!(pr(Open, true).glyph(), PrGlyph::MergeQueue);
        assert_eq!(pr(Merged, true).glyph(), PrGlyph::Merged);
        assert_eq!(pr(Closed, false).glyph(), PrGlyph::Closed);
    }

    #[test]
    fn preview_cuts_on_chars() {
        let long = "é".repeat(300);
        assert_eq!(
            PullRequest::preview_of(&long).chars().count(),
            BODY_PREVIEW_CHARS
        );
    }
}
