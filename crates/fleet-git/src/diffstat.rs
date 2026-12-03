//! Diff statistics and cache keys shared with the status scheduler.

use compact_str::CompactString;

pub use fleet_core::model::{DiffStats, LineDelta};

use crate::parse::ParseError;

/// An already-resolved project base. `reference` is displayed to callers;
/// `oid` pins the diff to the commit the daemon resolved for this scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffBase {
    /// Short or full ref name supplied by the caller.
    pub reference: CompactString,
    /// Resolved commit id supplied by the caller.
    pub oid: CompactString,
}

/// Diff inputs for one scheduled worktree scan.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffInputs {
    /// Project base, already resolved by the caller.
    pub base: Option<DiffBase>,
    /// Results cached by the caller from a preceding scan.
    pub cache: DiffCache,
    /// Last published diff, retained when any part of collection fails.
    pub previous_diff: Option<DiffStats>,
}

/// Cache values returned by a diff-aware scan.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffCache {
    /// Committed diff, reusable while `HEAD` and the base oid are unchanged.
    pub committed: Option<CommittedCache>,
    /// Uncommitted diff, reusable while its status and file metadata match.
    pub uncommitted: Option<UncommittedCache>,
}

/// Cached committed diff for one `HEAD` and project base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedCache {
    /// False for a missing merge base in shallow history: deepening can change
    /// the result without moving HEAD or the base. Do not persist or reuse it.
    pub reusable: bool,
    /// `HEAD` when the cached diff was computed.
    pub head: CompactString,
    /// Project base when the cached diff was computed, or `None` without one.
    pub base: Option<DiffBase>,
    /// Cached line counts.
    pub delta: LineDelta,
}

/// Cached uncommitted diff, keyed by `HEAD` and a local status fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UncommittedCache {
    /// `HEAD` when the cached diff was computed (empty for an unborn `HEAD`).
    pub head: CompactString,
    /// Hash of porcelain bytes and changed-path metadata. For a collapsed
    /// untracked directory, this also hashes the complete bounded `ls-files`
    /// path list and records metadata for the first 200 listed paths that
    /// contribute to the estimate.
    pub fingerprint: u64,
    /// Cached line counts, including any bounded untracked estimate.
    pub delta: LineDelta,
    /// Whether an untracked-file cap was reached.
    pub untracked_capped: bool,
}

/// Parses the stable English form of `git diff --shortstat`.
pub(crate) fn parse_shortstat(out: &[u8]) -> Result<LineDelta, ParseError> {
    let text = std::str::from_utf8(out).map_err(|_| ParseError::Malformed {
        what: "git diff --shortstat",
        detail: String::from_utf8_lossy(out).chars().take(120).collect(),
    })?;
    let text = text.trim_ascii();
    if text.is_empty() {
        return Ok(LineDelta::default());
    }

    let mut delta = LineDelta::default();
    let mut saw_files = false;
    let mut saw_added = false;
    let mut saw_removed = false;
    for clause in text.split(',').map(str::trim_ascii) {
        let (number, rest) = clause
            .split_once(' ')
            .ok_or_else(|| malformed_shortstat(out))?;
        let value = number
            .parse::<u32>()
            .map_err(|_| malformed_shortstat(out))?;
        match rest {
            "file changed" | "files changed" if !saw_files => {
                delta.files = value;
                saw_files = true;
            }
            "insertion(+)" | "insertions(+)" if !saw_added => {
                delta.added = value;
                saw_added = true;
            }
            "deletion(-)" | "deletions(-)" if !saw_removed => {
                delta.removed = value;
                saw_removed = true;
            }
            _ => return Err(malformed_shortstat(out)),
        }
    }
    Ok(delta)
}

fn malformed_shortstat(out: &[u8]) -> ParseError {
    ParseError::Malformed {
        what: "git diff --shortstat",
        detail: String::from_utf8_lossy(out).chars().take(120).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shortstat_clauses_are_independently_optional() {
        assert_eq!(
            parse_shortstat(b" 2 insertions(+)\n").unwrap(),
            LineDelta {
                added: 2,
                removed: 0,
                files: 0,
            }
        );
        assert_eq!(
            parse_shortstat(b"1 deletion(-)").unwrap(),
            LineDelta {
                added: 0,
                removed: 1,
                files: 0,
            }
        );
        assert_eq!(
            parse_shortstat(b"3 files changed").unwrap(),
            LineDelta {
                added: 0,
                removed: 0,
                files: 3,
            }
        );
        assert_eq!(parse_shortstat(b"").unwrap(), LineDelta::default());
    }
}
