//! Pure parsers for the git plumbing output fleet consumes.
//!
//! All three work on `&[u8]` (git paths are bytes) and borrow from the input
//! until a value has to be owned.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::model::{LocalWork, LocalWorkKind, WorktreeStatus};
use thiserror::Error;

use crate::error::GitError;

/// Output that did not look like what the command promises.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseError {
    /// A record or header was malformed.
    #[error("malformed {what}: {detail}")]
    Malformed {
        /// Which parser.
        what: &'static str,
        /// The offending record (lossy, truncated).
        detail: String,
    },
}

fn malformed(what: &'static str, rec: &[u8]) -> ParseError {
    let s = String::from_utf8_lossy(rec);
    ParseError::Malformed {
        what,
        detail: s.chars().take(120).collect(),
    }
}

fn text(b: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(b)
}

fn parse_u32(b: &[u8]) -> Option<u32> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

// ---------------------------------------------------------------------------
// git status --porcelain=v2 --branch -z
// ---------------------------------------------------------------------------

/// Parses `git status --porcelain=v2 --branch -z --untracked-files=normal`.
///
/// `observed_at` is left `None`; the caller stamps it.
///
/// Counting rules: an ordinary or renamed entry counts once in `staged` when
/// its index column (`X`) is not `.` and once in `unstaged` when its work-tree
/// column (`Y`) is not `.`; unmerged entries count only in `conflicted`;
/// `?` entries in `untracked`; ignored (`!`) entries are skipped.
pub fn parse_status_v2(out: &[u8]) -> Result<WorktreeStatus, ParseError> {
    const WHAT: &str = "git status";
    let mut st = WorktreeStatus::default();
    let mut records = out.split(|&b| b == 0).filter(|r| !r.is_empty());
    while let Some(rec) = records.next() {
        match rec[0] {
            b'#' => parse_header(rec, &mut st)?,
            b'1' => {
                // 1 XY sub mH mI mW hH hI path   (path may contain spaces)
                count_xy(rec, 9, &mut st).ok_or_else(|| malformed(WHAT, rec))?;
            }
            b'2' => {
                // 2 XY sub mH mI mW hH hI Xscore path NUL origPath
                count_xy(rec, 10, &mut st).ok_or_else(|| malformed(WHAT, rec))?;
                records.next().ok_or_else(|| malformed(WHAT, rec))?;
            }
            b'u' => {
                // u XY sub m1 m2 m3 mW h1 h2 h3 path
                if rec.splitn(11, |&b| b == b' ').count() < 11 {
                    return Err(malformed(WHAT, rec));
                }
                st.conflicted += 1;
            }
            b'?' => st.untracked += 1,
            b'!' => {}
            _ => return Err(malformed(WHAT, rec)),
        }
    }
    Ok(st)
}

/// Paths mentioned by status, preserving non-UTF-8 names. The bounded list
/// is used only for cache validation; a collapsed untracked directory needs
/// its bounded expanded `ls-files` listing because its directory metadata
/// does not reflect edits to files below it.
#[derive(Debug)]
pub(crate) struct StatusPaths {
    pub(crate) paths: Vec<PathBuf>,
    pub(crate) overflow: bool,
    pub(crate) collapsed_untracked_directory: bool,
}

pub(crate) const MAX_STATUS_CACHE_PATHS: usize = 512;

pub(crate) fn status_paths(out: &[u8]) -> Result<StatusPaths, ParseError> {
    const WHAT: &str = "git status paths";
    let mut paths = StatusPaths {
        paths: Vec::new(),
        overflow: false,
        collapsed_untracked_directory: false,
    };
    let mut records = out.split(|&b| b == 0).filter(|record| !record.is_empty());
    while let Some(record) = records.next() {
        let path = match record.first() {
            Some(b'1') => status_path_field(record, 9, WHAT)?,
            Some(b'2') => {
                let path = status_path_field(record, 10, WHAT)?;
                push_status_path(&mut paths, path);
                let original = records.next().ok_or_else(|| malformed(WHAT, record))?;
                push_status_path(&mut paths, original);
                continue;
            }
            Some(b'u') => status_path_field(record, 11, WHAT)?,
            Some(b'?') => {
                let path = record
                    .strip_prefix(b"? ")
                    .ok_or_else(|| malformed(WHAT, record))?;
                paths.collapsed_untracked_directory |= path.ends_with(b"/");
                path
            }
            Some(b'#' | b'!') => continue,
            _ => return Err(malformed(WHAT, record)),
        };
        push_status_path(&mut paths, path);
    }
    Ok(paths)
}

fn status_path_field<'a>(
    record: &'a [u8],
    fields: usize,
    what: &'static str,
) -> Result<&'a [u8], ParseError> {
    let mut parts = record.splitn(fields, |&byte| byte == b' ');
    for _ in 0..fields - 1 {
        parts.next().ok_or_else(|| malformed(what, record))?;
    }
    parts.next().ok_or_else(|| malformed(what, record))
}

fn push_status_path(paths: &mut StatusPaths, path: &[u8]) {
    if paths.paths.len() < MAX_STATUS_CACHE_PATHS {
        paths.paths.push(path_from_bytes(path));
    } else {
        paths.overflow = true;
    }
}

fn count_xy(rec: &[u8], fields: usize, st: &mut WorktreeStatus) -> Option<()> {
    let mut it = rec.splitn(fields, |&b| b == b' ');
    it.next()?; // type
    let xy = it.next()?;
    if xy.len() != 2 || it.count() + 2 < fields {
        return None;
    }
    if xy[0] != b'.' {
        st.staged += 1;
    }
    if xy[1] != b'.' {
        st.unstaged += 1;
    }
    Some(())
}

fn parse_header(rec: &[u8], st: &mut WorktreeStatus) -> Result<(), ParseError> {
    const WHAT: &str = "git status header";
    let rest = rec
        .strip_prefix(b"# ")
        .ok_or_else(|| malformed(WHAT, rec))?;
    let (key, value) = rest
        .iter()
        .position(|&b| b == b' ')
        .map_or((rest, &b""[..]), |i| (&rest[..i], &rest[i + 1..]));
    match key {
        b"branch.oid" => {
            st.head = (value != b"(initial)").then(|| CompactString::from(&*text(value)));
        }
        b"branch.head" => {
            st.branch = (value != b"(detached)").then(|| CompactString::from(&*text(value)));
        }
        b"branch.upstream" => st.upstream = Some(CompactString::from(&*text(value))),
        b"branch.ab" => {
            // "+<ahead> -<behind>"
            let mut it = value.split(|&b| b == b' ');
            let (a, b) = (it.next(), it.next());
            st.ahead = a
                .and_then(|a| a.strip_prefix(b"+"))
                .and_then(parse_u32)
                .ok_or_else(|| malformed(WHAT, rec))?;
            st.behind = b
                .and_then(|b| b.strip_prefix(b"-"))
                .and_then(parse_u32)
                .ok_or_else(|| malformed(WHAT, rec))?;
        }
        // Forward compatibility: unknown headers (e.g. branch.* additions,
        // `stash`) are ignored.
        _ => {}
    }
    Ok(())
}

/// Parses a rebase's `head-name` file (`refs/heads/<name>\n`) into the short
/// branch name. `None` for anything that is not a local branch: a rebase
/// started on a detached `HEAD` records `detached HEAD`.
#[must_use]
pub fn parse_head_name(contents: &[u8]) -> Option<CompactString> {
    let name = contents.trim_ascii().strip_prefix(b"refs/heads/")?;
    (!name.is_empty()).then(|| CompactString::from(&*text(name)))
}

// ---------------------------------------------------------------------------
// git for-each-ref
// ---------------------------------------------------------------------------

pub fn is_full_oid(bytes: &[u8]) -> bool {
    matches!(bytes.len(), 40 | 64) && bytes.iter().all(u8::is_ascii_hexdigit)
}

/// The `--format` for [`parse_tracking`]; pass with `refs/heads`.
pub const TRACKING_FORMAT: &str =
    "--format=%(refname)%00%(upstream)%00%(upstream:track,nobracket)%00%(objectname)";

/// Tracking state of one local branch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tracking {
    /// Full upstream ref (`refs/remotes/origin/main`), if configured.
    pub upstream: Option<CompactString>,
    /// Commits ahead of the upstream.
    pub ahead: u32,
    /// Commits behind the upstream.
    pub behind: u32,
    /// The configured upstream no longer exists.
    pub gone: bool,
    /// Commit the branch points at.
    pub head: CompactString,
}

/// Parses `git for-each-ref` output produced with [`TRACKING_FORMAT`] over
/// `refs/heads` into a map keyed by short branch name (`fleet/otter-k3vq`).
///
/// Records are newline-terminated with four NUL-separated fields: refname,
/// upstream, `upstream:track,nobracket`, objectname.
pub fn parse_tracking(out: &[u8]) -> Result<HashMap<CompactString, Tracking>, ParseError> {
    const WHAT: &str = "git for-each-ref";
    let mut map = HashMap::new();
    for line in out.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            continue;
        }
        let mut f = line.split(|&b| b == 0);
        let (Some(refname), Some(upstream), Some(track), Some(oid), None) =
            (f.next(), f.next(), f.next(), f.next(), f.next())
        else {
            return Err(malformed(WHAT, line));
        };
        if !is_full_oid(oid) {
            return Err(malformed(WHAT, line));
        }
        let refname = text(refname);
        let branch = refname.strip_prefix("refs/heads/").unwrap_or(&refname);
        let (ahead, behind, gone) = parse_track(track).ok_or_else(|| malformed(WHAT, line))?;
        map.insert(
            CompactString::from(branch),
            Tracking {
                upstream: (!upstream.is_empty()).then(|| CompactString::from(&*text(upstream))),
                ahead,
                behind,
                gone,
                head: CompactString::from(&*text(oid)),
            },
        );
    }
    Ok(map)
}

/// `""`, `"gone"`, `"ahead 1"`, `"behind 2"`, `"ahead 1, behind 2"`.
fn parse_track(track: &[u8]) -> Option<(u32, u32, bool)> {
    if track.is_empty() {
        return Some((0, 0, false));
    }
    if track == b"gone" {
        return Some((0, 0, true));
    }
    let (mut ahead, mut behind) = (0, 0);
    for part in track.split(|&b| b == b',') {
        let part = part.trim_ascii();
        if let Some(n) = part.strip_prefix(b"ahead ") {
            ahead = parse_u32(n)?;
        } else {
            behind = parse_u32(part.strip_prefix(b"behind ")?)?;
        }
    }
    Some((ahead, behind, false))
}

// ---------------------------------------------------------------------------
// git worktree list --porcelain -z
// ---------------------------------------------------------------------------

/// One entry of `git worktree list`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorktreeEntry {
    /// Checkout directory (the bare repository itself for the `bare` entry).
    pub path: PathBuf,
    /// Commit checked out.
    pub head: Option<CompactString>,
    /// Full branch ref (`refs/heads/fleet/x`), when on a branch.
    pub branch: Option<CompactString>,
    /// This entry is the bare repository, not a checkout.
    pub bare: bool,
    /// `HEAD` is detached.
    pub detached: bool,
    /// Locked, with the reason (empty when none was given).
    pub locked: Option<String>,
    /// Prunable (checkout missing), with git's explanation.
    pub prunable: Option<String>,
}

impl WorktreeEntry {
    /// Branch short name (without `refs/heads/`).
    #[must_use]
    pub fn branch_short(&self) -> Option<&str> {
        let b = self.branch.as_deref()?;
        Some(b.strip_prefix("refs/heads/").unwrap_or(b))
    }
}

#[cfg(unix)]
pub(crate) fn path_from_bytes(b: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStrExt as _;
    PathBuf::from(std::ffi::OsStr::from_bytes(b))
}

#[cfg(not(unix))]
pub(crate) fn path_from_bytes(b: &[u8]) -> PathBuf {
    PathBuf::from(&*text(b))
}

/// Parses `git worktree list --porcelain -z`.
///
/// Each attribute is one NUL-terminated record; a worktree ends with an
/// empty record.
pub fn parse_worktree_list(out: &[u8]) -> Result<Vec<WorktreeEntry>, ParseError> {
    const WHAT: &str = "git worktree list";
    let mut entries = Vec::new();
    let mut cur: Option<WorktreeEntry> = None;
    for rec in out.split(|&b| b == 0) {
        if rec.is_empty() {
            entries.extend(cur.take());
            continue;
        }
        let (key, value) = rec
            .iter()
            .position(|&b| b == b' ')
            .map_or((rec, &b""[..]), |i| (&rec[..i], &rec[i + 1..]));
        if key == b"worktree" {
            entries.extend(cur.take());
            cur = Some(WorktreeEntry {
                path: path_from_bytes(value),
                ..WorktreeEntry::default()
            });
            continue;
        }
        let e = cur.as_mut().ok_or_else(|| malformed(WHAT, rec))?;
        match key {
            b"HEAD" => e.head = Some(CompactString::from(&*text(value))),
            b"branch" => e.branch = Some(CompactString::from(&*text(value))),
            b"bare" => e.bare = true,
            b"detached" => e.detached = true,
            b"locked" => e.locked = Some(text(value).into_owned()),
            b"prunable" => e.prunable = Some(text(value).into_owned()),
            _ => {}
        }
    }
    entries.extend(cur);
    Ok(entries)
}

/// Parses `git log --decorate=full --format=%H%x00%P%x00%D` over the commits
/// that no remote branch has. Each one is reachable from an entry of the
/// result: a tip without a name is a worktree's detached `HEAD`. Each entry
/// walks its commits again, so the whole count fails after `limit`.
pub fn parse_local_commits(log: &str, limit: Duration) -> Result<Vec<LocalWork>, GitError> {
    let started = Instant::now();
    let mut parents = HashMap::new();
    let mut rows = Vec::new();
    for line in log.lines() {
        let [oid, ups, refs] = line.split('\0').collect::<Vec<_>>()[..] else {
            return Err(malformed("local commit", line.as_bytes()).into());
        };
        parents.insert(oid, ups);
        rows.push((oid, refs));
    }
    let inner: HashSet<_> = parents.values().flat_map(|ups| ups.split(' ')).collect();
    let mut work = Vec::new();
    for (oid, refs) in rows {
        let refs = refs.split(", ").map(|r| r.trim_start_matches("HEAD -> "));
        let mut names: Vec<_> = refs
            .filter_map(|name| {
                if name == "refs/stash" {
                    return Some((LocalWorkKind::Stash, name));
                }
                let branch = name.strip_prefix("refs/heads/");
                let tag = name.strip_prefix("tag: refs/tags/");
                let branch = branch.map(|name| (LocalWorkKind::Branch, name));
                branch.or(tag.map(|name| (LocalWorkKind::Tag, name)))
            })
            .collect();
        if names.is_empty() && !inner.contains(oid) {
            names.push((LocalWorkKind::DetachedCommit, oid));
        }
        for (kind, name) in names {
            if started.elapsed() >= limit {
                return Err(GitError::Timeout {
                    argv: "commit count".to_owned(),
                    timeout: limit,
                });
            }
            let (mut seen, mut next) = (HashSet::new(), vec![oid]);
            while let Some(commit) = next.pop() {
                if let Some(ups) = parents.get(commit)
                    && seen.insert(commit)
                {
                    next.extend(ups.split(' '));
                }
            }
            let (name, commits) = (name.to_owned(), seen.len());
            work.push(LocalWork {
                kind,
                name,
                commits,
            });
        }
    }
    Ok(work)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nul(s: &str) -> Vec<u8> {
        s.replace('|', "\0").into_bytes()
    }

    const OID: &str = "fef20055d7532dfb3c5876994d835d586c809e99";

    #[test]
    fn local_commit_count_has_a_time_limit() {
        let log = format!("{OID}\0\0refs/heads/a");
        let count = |limit| parse_local_commits(&log, limit);
        assert_eq!(count(Duration::MAX).unwrap()[0].commits, 1);
        assert!(count(Duration::ZERO).unwrap_err().is_timeout());
    }

    #[test]
    fn status_clean_with_upstream() {
        let out = nul(&format!(
            "# branch.oid {OID}|# branch.head fleet/x|# branch.upstream origin/main|# branch.ab +0 -0|"
        ));
        let st = parse_status_v2(&out).unwrap();
        assert_eq!(st.branch.as_deref(), Some("fleet/x"));
        assert_eq!(st.head.as_deref(), Some(OID));
        assert_eq!(st.upstream.as_deref(), Some("origin/main"));
        assert_eq!((st.ahead, st.behind), (0, 0));
        assert!(!st.is_dirty());
    }

    #[test]
    fn status_initial_commit_has_no_head() {
        let out = nul("# branch.oid (initial)|# branch.head main|? a.txt|");
        let st = parse_status_v2(&out).unwrap();
        assert_eq!(st.head, None);
        assert_eq!(st.branch.as_deref(), Some("main"));
        assert_eq!(st.untracked, 1);
    }

    #[test]
    fn status_detached_has_no_branch() {
        let out = nul(&format!("# branch.oid {OID}|# branch.head (detached)|"));
        let st = parse_status_v2(&out).unwrap();
        assert_eq!(st.branch, None);
        assert_eq!(st.head.as_deref(), Some(OID));
        assert_eq!(st.upstream, None);
        assert_eq!(st.rebasing, None, "the parser never guesses a rebase");
    }

    #[test]
    fn head_name_is_a_local_branch_or_nothing() {
        assert_eq!(
            parse_head_name(b"refs/heads/permission-mode-switching\n").as_deref(),
            Some("permission-mode-switching")
        );
        assert_eq!(
            parse_head_name(b"refs/heads/fleet/oak-phyd").as_deref(),
            Some("fleet/oak-phyd")
        );
        // A rebase started on a detached HEAD, a remote ref, nothing at all.
        assert_eq!(parse_head_name(b"detached HEAD\n"), None);
        assert_eq!(parse_head_name(b"refs/remotes/origin/main\n"), None);
        assert_eq!(parse_head_name(b"refs/heads/\n"), None);
        assert_eq!(parse_head_name(b""), None);
    }

    #[test]
    fn status_ahead_behind() {
        let out = nul(&format!(
            "# branch.oid {OID}|# branch.head b|# branch.upstream origin/b|# branch.ab +12 -345|"
        ));
        let st = parse_status_v2(&out).unwrap();
        assert_eq!((st.ahead, st.behind), (12, 345));
    }

    #[test]
    fn status_gone_upstream_has_name_but_no_ab() {
        let out = nul(&format!(
            "# branch.oid {OID}|# branch.head b|# branch.upstream origin/gone|"
        ));
        let st = parse_status_v2(&out).unwrap();
        assert_eq!(st.upstream.as_deref(), Some("origin/gone"));
        assert_eq!((st.ahead, st.behind), (0, 0));
    }

    #[test]
    fn status_every_entry_kind() {
        let sha = "1111111111111111111111111111111111111111";
        let out = nul(&format!(
            "# branch.oid {OID}|# branch.head main|\
             1 M. N... 100644 100644 100644 {sha} {sha} staged only.txt|\
             1 .M N... 100644 100644 100644 {sha} {sha} unstaged.txt|\
             1 MM N... 100644 100644 100644 {sha} {sha} both.txt|\
             1 A. N... 000000 100644 100644 {sha} {sha} added.txt|\
             1 .D N... 100644 100644 000000 {sha} {sha} deleted.txt|\
             2 R. N... 100644 100644 100644 {sha} {sha} R100 new name.txt|old name.txt|\
             2 RM N... 100644 100644 100644 {sha} {sha} R90 n2.txt|o2.txt|\
             u UU N... 100644 100644 100644 100644 {sha} {sha} {sha} conflict file.txt|\
             u AA N... 100644 100644 100644 100644 {sha} {sha} {sha} c2.txt|\
             ? untracked one.txt|\
             ? dir/|\
             ! ignored.o|"
        ));
        let st = parse_status_v2(&out).unwrap();
        // staged: staged only, both, added, R., RM = 5
        assert_eq!(st.staged, 5);
        // unstaged: unstaged, both, deleted, RM = 4
        assert_eq!(st.unstaged, 4);
        assert_eq!(st.conflicted, 2);
        assert_eq!(st.untracked, 2);
        assert!(st.is_dirty());
    }

    #[test]
    fn status_rename_consumes_orig_path_record() {
        // The orig path of a rename must not be mis-read as an entry even
        // when it starts like one.
        let sha = "1".repeat(40);
        let out = nul(&format!(
            "2 R. N... 100644 100644 100644 {sha} {sha} R100 new|? looks like untracked|? real|"
        ));
        let st = parse_status_v2(&out).unwrap();
        assert_eq!(st.staged, 1);
        assert_eq!(st.untracked, 1);
    }

    #[cfg(unix)]
    #[test]
    fn status_paths_keep_rename_and_non_utf8_names_as_bytes() {
        use std::os::unix::ffi::OsStrExt as _;

        let sha = "1".repeat(40);
        let mut out = format!(
            "2 R. N... 100644 100644 100644 {sha} {sha} R100 new name.txt\0old name.txt\0? "
        )
        .into_bytes();
        out.extend_from_slice(b"bad-\xff.txt\0");
        let parsed = status_paths(&out).unwrap();
        let paths = parsed
            .paths
            .iter()
            .map(|path| path.as_os_str().as_bytes())
            .collect::<Vec<_>>();
        assert_eq!(
            paths.as_slice(),
            [
                &b"new name.txt"[..],
                &b"old name.txt"[..],
                &b"bad-\xff.txt"[..],
            ]
        );
        assert!(!parsed.collapsed_untracked_directory);
    }

    #[test]
    fn status_empty_and_garbage() {
        assert_eq!(parse_status_v2(b"").unwrap(), WorktreeStatus::default());
        assert!(parse_status_v2(b"x what\0").is_err());
        assert!(parse_status_v2(b"1 M.\0").is_err());
        assert!(parse_status_v2(b"# branch.ab nope\0").is_err());
        assert!(parse_status_v2(b"2 R. a b c d e f g h new\0").is_err()); // missing orig path
    }

    #[test]
    fn status_unknown_header_ignored() {
        let st = parse_status_v2(b"# stash 3\0# branch.head m\0").unwrap();
        assert_eq!(st.branch.as_deref(), Some("m"));
    }

    fn fe(lines: &[&str]) -> Vec<u8> {
        let mut s = lines.join("\n");
        s.push('\n');
        s.replace('|', "\0").into_bytes()
    }

    #[test]
    fn tracking_all_states() {
        let out = fe(&[
            &format!("refs/heads/fleet/a|refs/remotes/origin/main||{OID}"),
            &format!("refs/heads/fleet/b|refs/remotes/origin/main|ahead 2|{OID}"),
            &format!("refs/heads/fleet/c|refs/remotes/origin/main|behind 3|{OID}"),
            &format!("refs/heads/fleet/d|refs/remotes/origin/main|ahead 1, behind 4|{OID}"),
            &format!("refs/heads/fleet/e|refs/remotes/origin/gone|gone|{OID}"),
            &format!("refs/heads/main|||{OID}"),
        ]);
        let m = parse_tracking(&out).unwrap();
        assert_eq!(m.len(), 6);
        assert_eq!(
            m["fleet/a"].upstream.as_deref(),
            Some("refs/remotes/origin/main")
        );
        assert_eq!((m["fleet/a"].ahead, m["fleet/a"].behind), (0, 0));
        assert_eq!((m["fleet/b"].ahead, m["fleet/b"].behind), (2, 0));
        assert_eq!((m["fleet/c"].ahead, m["fleet/c"].behind), (0, 3));
        assert_eq!((m["fleet/d"].ahead, m["fleet/d"].behind), (1, 4));
        assert!(m["fleet/e"].gone);
        assert_eq!(m["main"].upstream, None);
        assert_eq!(m["main"].head, OID);
        assert!(!m["main"].gone);
    }

    #[test]
    fn tracking_rejects_bad_records() {
        assert!(parse_tracking(b"refs/heads/x\0\0\n").is_err());
        assert!(parse_tracking(&fe(&[&format!("refs/heads/x|u|sideways 1|{OID}")])).is_err());
        assert!(parse_tracking(b"").unwrap().is_empty());
        let crlf = format!("refs/heads/main\0refs/remotes/origin/main\0ahead 1\0{OID}\r\n");
        let parsed = parse_tracking(crlf.as_bytes()).unwrap();
        assert_eq!(parsed["main"].head, OID);
        assert_eq!(parsed["main"].ahead, 1);
    }

    #[test]
    fn worktree_list_bare_branch_detached_locked_prunable() {
        let out = nul("worktree /m/mirror.git|bare||\
             worktree /w/a|HEAD aaa|branch refs/heads/fleet/a||\
             worktree /w/b with space|HEAD bbb|detached||\
             worktree /w/c|HEAD ccc|branch refs/heads/fleet/c|locked|prunable gitdir file points to non-existent location||\
             worktree /w/d|HEAD ddd|branch refs/heads/fleet/d|locked busy doing things||");
        let l = parse_worktree_list(&out).unwrap();
        assert_eq!(l.len(), 5);
        assert!(l[0].bare);
        assert_eq!(l[0].path, PathBuf::from("/m/mirror.git"));
        assert_eq!(l[1].branch_short(), Some("fleet/a"));
        assert_eq!(l[1].head.as_deref(), Some("aaa"));
        assert_eq!(l[2].path, PathBuf::from("/w/b with space"));
        assert!(l[2].detached);
        assert_eq!(l[2].branch, None);
        assert_eq!(l[3].locked.as_deref(), Some(""));
        assert_eq!(
            l[3].prunable.as_deref(),
            Some("gitdir file points to non-existent location")
        );
        assert_eq!(l[4].locked.as_deref(), Some("busy doing things"));
    }

    #[test]
    fn worktree_list_without_trailing_blank_and_empty() {
        let l = parse_worktree_list(&nul("worktree /w/a|HEAD aaa|")).unwrap();
        assert_eq!(l.len(), 1);
        assert_eq!(parse_worktree_list(b"").unwrap(), []);
        assert!(parse_worktree_list(&nul("HEAD aaa|")).is_err());
    }
}
