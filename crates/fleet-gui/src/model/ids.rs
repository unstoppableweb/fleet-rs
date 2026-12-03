//! Fast hashing for fixed-size ids and the keys of the sidebar tree.
//!
//! Entity ids are UUIDs (16 random-ish bytes), so a cheap multiplicative fold
//! is plenty; the default `SipHash` costs several times more per lookup and the
//! model does a handful of lookups per event.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};

use fleet_core::{ProjectId, SessionId, WorktreeGroupId, WorktreeId};

use super::dirs::DirId;

/// A fold-and-multiply hasher for ids and small enum keys.
#[derive(Debug, Default, Clone, Copy)]
pub struct IdHasher(u64);

const K: u64 = 0x517c_c1b7_2722_0a95;

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        // Final avalanche so the low bits (bucket index) and the high bits
        // (control bytes) both depend on every input byte.
        let h = self.0;
        (h ^ (h >> 32)).wrapping_mul(K) ^ (h >> 29)
    }

    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.0 = (self.0.rotate_left(5) ^ u64::from_le_bytes(word)).wrapping_mul(K);
        }
    }

    fn write_u8(&mut self, i: u8) {
        self.0 = (self.0.rotate_left(5) ^ u64::from(i)).wrapping_mul(K);
    }

    fn write_u64(&mut self, i: u64) {
        self.0 = (self.0.rotate_left(5) ^ i).wrapping_mul(K);
    }

    fn write_usize(&mut self, i: usize) {
        self.write_u64(i as u64);
    }

    fn write_isize(&mut self, i: isize) {
        self.write_u64(i.cast_unsigned() as u64);
    }
}

/// Build hasher for [`IdMap`] and [`IdSet`].
pub type IdBuild = BuildHasherDefault<IdHasher>;
/// A hash map keyed by ids.
pub type IdMap<K, V> = HashMap<K, V, IdBuild>;
/// A hash set of ids.
pub type IdSet<K> = HashSet<K, IdBuild>;

/// Identity of one node of the sidebar tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeKey {
    /// A project.
    Project(ProjectId),
    /// A worktree.
    Worktree(WorktreeId),
    /// A session.
    Session(SessionId),
    /// The "Other Sessions" section: sessions that belong to no project or
    /// worktree, grouped by working directory.
    Unassigned,
    /// One working directory under "Other Sessions" (see `model/dirs.rs`).
    Directory(DirId),
    /// The "Idle Agents" row under a session: its delegates whose whole
    /// subtree is idle. Keyed by the session whose delegates it holds.
    IdleGroup(SessionId),
    /// A delegation waiting for admission that has no session yet, listed
    /// under its parent. Keyed by the delegate's (future) session id.
    Queued(SessionId),
    /// A worktree group's header row, at its project's top level (see
    /// `model/groups.rs`). Its members are its children.
    Group(WorktreeGroupId),
    /// The "Nothing in this group." row of an open group with no member.
    GroupEmpty(WorktreeGroupId),
    /// A node's copy in the pinned section at the top (see `model/pins.rs`).
    /// It has its own expansion and selection, so the two copies of a node
    /// never open, close or light up together.
    Pinned(PinnedKey),
    /// The pinned section's "Other Sessions" row: the unpinned sessions of a
    /// place that has pinned ones.
    PinnedOthers(PinPlace),
    /// The divider between the pinned section and the tree.
    PinDivider,
}

/// The nodes the pinned section shows copies of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PinnedKey {
    /// A project.
    Project(ProjectId),
    /// A worktree.
    Worktree(WorktreeId),
    /// A session.
    Session(SessionId),
    /// The "Other Sessions" (no project) section.
    Unassigned,
    /// A working directory under it.
    Directory(DirId),
    /// A session's "Idle Agents" row.
    IdleGroup(SessionId),
    /// A queued delegate with no session yet.
    Queued(SessionId),
}

/// A place that lists sessions directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PinPlace {
    /// A worktree's tabs.
    Worktree(WorktreeId),
    /// A project's own sessions (no worktree).
    Project(ProjectId),
    /// A directory's sessions in "Other Sessions" (no project).
    Directory(DirId),
}

impl NodeKey {
    /// Whether the node can have children (and therefore expand/collapse).
    /// Sessions can: subagents nest under the session that delegated them.
    /// A queued delegate cannot: it has no session, so no delegates yet.
    #[must_use]
    pub const fn is_container(self) -> bool {
        match self {
            Self::Queued(_) | Self::GroupEmpty(_) | Self::PinDivider => false,
            Self::Pinned(key) => key.node().is_container(),
            _ => true,
        }
    }

    /// Whether the row is in the pinned section (a copy, an "Other Sessions"
    /// row of it, or its divider).
    #[must_use]
    pub const fn in_pinned_section(self) -> bool {
        matches!(
            self,
            Self::Pinned(_) | Self::PinnedOthers(_) | Self::PinDivider
        )
    }

    /// The tree node a row stands for: the node itself for a pinned copy.
    #[must_use]
    pub const fn unpinned(self) -> Self {
        match self {
            Self::Pinned(key) => key.node(),
            key => key,
        }
    }

    /// The pinned section's copy of the node; the key itself for a node the
    /// section never copies.
    #[must_use]
    pub const fn pinned_copy(self) -> Self {
        Self::Pinned(match self {
            Self::Project(p) => PinnedKey::Project(p),
            Self::Worktree(w) => PinnedKey::Worktree(w),
            Self::Session(s) => PinnedKey::Session(s),
            Self::Unassigned => PinnedKey::Unassigned,
            Self::Directory(d) => PinnedKey::Directory(d),
            Self::IdleGroup(s) => PinnedKey::IdleGroup(s),
            Self::Queued(s) => PinnedKey::Queued(s),
            key => return key,
        })
    }

    /// The key with its directory replaced by `f` (directory ids are per
    /// model); `None` when `f` finds none.
    pub fn map_dir(self, f: impl FnOnce(DirId) -> Option<DirId>) -> Option<Self> {
        Some(match self {
            Self::Directory(d) => Self::Directory(f(d)?),
            Self::Pinned(PinnedKey::Directory(d)) => Self::Pinned(PinnedKey::Directory(f(d)?)),
            Self::PinnedOthers(PinPlace::Directory(d)) => {
                Self::PinnedOthers(PinPlace::Directory(f(d)?))
            }
            key => key,
        })
    }
}

impl PinnedKey {
    /// The tree node this is a copy of.
    #[must_use]
    pub const fn node(self) -> NodeKey {
        match self {
            Self::Project(p) => NodeKey::Project(p),
            Self::Worktree(w) => NodeKey::Worktree(w),
            Self::Session(s) => NodeKey::Session(s),
            Self::Unassigned => NodeKey::Unassigned,
            Self::Directory(d) => NodeKey::Directory(d),
            Self::IdleGroup(s) => NodeKey::IdleGroup(s),
            Self::Queued(s) => NodeKey::Queued(s),
        }
    }
}

/// One visible row of the flattened tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Row {
    /// The node shown.
    pub key: NodeKey,
    /// Nesting depth (0 = top level).
    pub depth: u8,
    /// The worktree group whose block the row is in (its header, its
    /// members and everything under them): the rail's color comes from it.
    pub group: Option<WorktreeGroupId>,
}

impl Row {
    /// How far the row is indented. A group adds no indent: its members
    /// (and what is under them) sit one level less deep than their depth.
    #[must_use]
    pub fn indent(self) -> u8 {
        let in_block = self.group.is_some() && !matches!(self.key, NodeKey::Group(_));
        self.depth - u8::from(in_block)
    }
}
