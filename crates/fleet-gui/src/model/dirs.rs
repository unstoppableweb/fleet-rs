//! The "Other Sessions" section: top-level sessions with no project and no
//! worktree, grouped by working directory.
//!
//! Each distinct `cwd` is interned once per model as a [`DirId`] (a dense
//! index), with its sidebar label shortened when interned so no frame formats
//! it. A directory's member list holds its *shown* top-level sessions (closed
//! ones are not members), sorted by [`OrderKey`]; a directory is listed while
//! it has a member. Ids are never reused or freed within a model, so a key
//! held across events stays valid; a relist builds a new model, whose ids
//! differ (`Model::inherit_view_state` remaps the view state by path).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use gpui::SharedString;

use super::session::OrderKey;
use super::{insert_sorted, remove_sorted};

/// A working directory of the "Other Sessions" section, interned per model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DirId(u32);

/// A label longer than this (in chars) keeps only its last two components.
const LONG_LABEL: usize = 32;

/// The sidebar label of `path`: the home directory becomes `~`, and a label
/// still longer than [`LONG_LABEL`] keeps its last two components after
/// `…/`. Pure; the caller passes the home directory.
#[must_use]
pub fn short_path(path: &Path, home: Option<&Path>) -> String {
    #[cfg(windows)]
    let clean = PathBuf::from(fleet_core::win_fs::strip_verbatim(&path.to_string_lossy()));
    #[cfg(windows)]
    let path = clean.as_path();

    #[cfg(windows)]
    let stripped = home.and_then(|h| fleet_core::win_fs::strip_prefix_ci(path, h));
    #[cfg(not(windows))]
    let stripped = home.and_then(|h| path.strip_prefix(h).ok());

    let label = match stripped {
        Some(rest) if rest.as_os_str().is_empty() => "~".to_owned(),
        #[cfg(windows)]
        Some(rest) => format!("~/{}", rest.to_string_lossy().replace('\\', "/")),
        #[cfg(not(windows))]
        Some(rest) => format!("~/{}", rest.display()),
        None => path.display().to_string(),
    };
    if label.chars().count() <= LONG_LABEL {
        return label;
    }
    let mut tail = path.components().rev().take(2);
    match (tail.next(), tail.next()) {
        (Some(last), Some(prev)) => format!(
            "…/{}/{}",
            prev.as_os_str().to_string_lossy(),
            last.as_os_str().to_string_lossy()
        ),
        _ => label,
    }
}

#[derive(Debug)]
struct Dir {
    path: PathBuf,
    label: SharedString,
    /// Shown top-level sessions, in order-key order.
    sessions: Vec<OrderKey>,
    /// Shown delegates working here while their parent is elsewhere (or not
    /// known), in order-key order; listed after `sessions`.
    away: Vec<OrderKey>,
}

impl Dir {
    fn list_mut(&mut self, away: bool) -> &mut Vec<OrderKey> {
        if away {
            &mut self.away
        } else {
            &mut self.sessions
        }
    }

    fn is_empty(&self) -> bool {
        self.sessions.is_empty() && self.away.is_empty()
    }
}

/// The interned directories and the listed ones in sidebar order.
#[derive(Debug, Default)]
pub(super) struct Dirs {
    ids: HashMap<PathBuf, DirId>,
    entries: Vec<Dir>,
    /// Directories with at least one member, ordered by label then path (the
    /// label is what the user reads; the path breaks ties between equal
    /// shortened labels, so the order is deterministic).
    listed: Vec<DirId>,
}

/// The user's home directory, read once per process.
fn home() -> Option<&'static Path> {
    static HOME: OnceLock<Option<PathBuf>> = OnceLock::new();
    HOME.get_or_init(std::env::home_dir).as_deref()
}

impl Dirs {
    /// The id of `path`, interning it on first sight. O(1) expected.
    pub(super) fn intern(&mut self, path: &Path) -> DirId {
        if let Some(&id) = self.ids.get(path) {
            return id;
        }
        let id = DirId(u32::try_from(self.entries.len()).unwrap_or(u32::MAX));
        self.entries.push(Dir {
            path: path.to_owned(),
            label: short_path(path, home()).into(),
            sessions: Vec::new(),
            away: Vec::new(),
        });
        self.ids.insert(path.to_owned(), id);
        id
    }

    /// The id of `path`, if interned.
    pub(super) fn get(&self, path: &Path) -> Option<DirId> {
        self.ids.get(path).copied()
    }

    fn dir(&self, id: DirId) -> Option<&Dir> {
        self.entries.get(id.0 as usize)
    }

    pub(super) fn path(&self, id: DirId) -> Option<&Path> {
        self.dir(id).map(|d| d.path.as_path())
    }

    pub(super) fn label(&self, id: DirId) -> Option<&SharedString> {
        self.dir(id).map(|d| &d.label)
    }

    /// The top-level members of `id`, in order.
    pub(super) fn sessions(&self, id: DirId) -> &[OrderKey] {
        self.dir(id).map_or(&[], |d| &d.sessions)
    }

    /// The delegates listed in `id` away from their parent, in order.
    pub(super) fn away(&self, id: DirId) -> &[OrderKey] {
        self.dir(id).map_or(&[], |d| &d.away)
    }

    /// The listed directories, in sidebar order.
    pub(super) fn listed(&self) -> &[DirId] {
        &self.listed
    }

    /// Adds a member (to the `away` list with `away`). Returns whether the
    /// directory became listed.
    pub(super) fn insert(&mut self, id: DirId, key: OrderKey, away: bool) -> bool {
        let Some(dir) = self.entries.get_mut(id.0 as usize) else {
            return false;
        };
        let was_empty = dir.is_empty();
        insert_sorted(dir.list_mut(away), key);
        if !was_empty {
            return false;
        }
        if let Err(at) = self.listed_at(id) {
            self.listed.insert(at, id);
        }
        true
    }

    /// Drops a member (from the `away` list with `away`). Returns whether
    /// the directory stopped being listed.
    pub(super) fn remove(&mut self, id: DirId, key: OrderKey, away: bool) -> bool {
        let Some(dir) = self.entries.get_mut(id.0 as usize) else {
            return false;
        };
        let had = !dir.is_empty();
        remove_sorted(dir.list_mut(away), key);
        if !had || !dir.is_empty() {
            return false;
        }
        if let Ok(at) = self.listed_at(id) {
            self.listed.remove(at);
        }
        true
    }

    /// Adds a member without keeping order (a fresh listing); call
    /// [`Self::finish`] once all are in.
    pub(super) fn push_unsorted(&mut self, id: DirId, key: OrderKey, away: bool) {
        if let Some(dir) = self.entries.get_mut(id.0 as usize) {
            dir.list_mut(away).push(key);
        }
    }

    /// Sorts the members pushed by [`Self::push_unsorted`] and lists the
    /// directories that have any.
    pub(super) fn finish(&mut self) {
        for dir in &mut self.entries {
            for list in [&mut dir.sessions, &mut dir.away] {
                list.sort_unstable();
                list.dedup();
            }
        }
        self.listed = (0..self.entries.len())
            .filter(|&i| !self.entries[i].is_empty())
            .map(|i| DirId(u32::try_from(i).unwrap_or(u32::MAX)))
            .collect();
        let dirs = &self.entries;
        self.listed
            .sort_unstable_by(|a, b| Self::rank(dirs, *a).cmp(&Self::rank(dirs, *b)));
    }

    fn rank(dirs: &[Dir], id: DirId) -> (&str, &Path) {
        let d = &dirs[id.0 as usize];
        (d.label.as_ref(), d.path.as_path())
    }

    /// Where `id` is (`Ok`) or would be (`Err`) in [`Self::listed`]. O(log n).
    pub(super) fn listed_at(&self, id: DirId) -> Result<usize, usize> {
        let key = Self::rank(&self.entries, id);
        self.listed
            .binary_search_by(|&other| Self::rank(&self.entries, other).cmp(&key))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::short_path;

    #[test]
    fn short_path_replaces_home_and_keeps_the_tail_of_long_paths() {
        let home = Some(Path::new("/Users/ann"));
        assert_eq!(short_path(Path::new("/Users/ann"), home), "~");
        assert_eq!(
            short_path(Path::new("/Users/ann/code/app"), home),
            "~/code/app"
        );
        assert_eq!(short_path(Path::new("/tmp/x"), home), "/tmp/x");
        assert_eq!(short_path(Path::new("/tmp/x"), None), "/tmp/x");
        // Not a home prefix, only a shared string prefix.
        assert_eq!(
            short_path(Path::new("/Users/anna/x"), home),
            "/Users/anna/x"
        );
        assert_eq!(
            short_path(
                Path::new("/Users/ann/work/clients/acme/services/billing-api"),
                home
            ),
            "…/services/billing-api"
        );
        assert_eq!(
            short_path(Path::new("/var/folders/very/long/temporary/dir/proj"), None),
            "…/dir/proj"
        );
    }

    #[cfg(windows)]
    #[test]
    fn short_path_handles_windows_casing_and_verbatim_prefixes() {
        let home = Some(Path::new(r"C:\Users\Ann"));
        assert_eq!(short_path(Path::new(r"c:\users\ann"), home), "~");
        assert_eq!(
            short_path(Path::new(r"c:\users\ann\code\app"), home),
            "~/code/app"
        );
        assert_eq!(
            short_path(Path::new(r"\\?\C:\Users\Ann\code\app"), home),
            "~/code/app"
        );
        assert_eq!(
            short_path(
                Path::new(r"C:\Users\Ann\code\app"),
                Some(Path::new(r"\\?\C:\Users\Ann"))
            ),
            "~/code/app"
        );
        assert_eq!(
            short_path(Path::new(r"\\?\D:\work\repo"), home),
            r"D:\work\repo"
        );
        assert_eq!(
            short_path(Path::new(r"\\?\UNC\srv\share\repo"), home),
            r"\\srv\share\repo"
        );
        assert_eq!(
            short_path(Path::new(r"C:\Users\Anna\x"), home),
            r"C:\Users\Anna\x"
        );
        assert_eq!(
            short_path(Path::new(r"C:\Users\Ann\..\Other"), home),
            r"C:\Users\Ann\..\Other"
        );
        assert_eq!(
            short_path(
                Path::new(r"C:\Users\Ann\work\clients\acme\services\billing-api"),
                home
            ),
            "\u{2026}/services/billing-api"
        );
    }
}
