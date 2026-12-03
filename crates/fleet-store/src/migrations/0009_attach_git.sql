-- Schema v9: where an attached worktree keeps its git state (ARCHITECTURE
-- section 6, "Attached (existing) worktrees").
--
-- `git_common` is the canonical git common dir of the user's repository and
-- `git_admin` the name of the worktree's admin dir under
-- `<git_common>/worktrees/` (or `.` for the repository's main checkout).
-- They are what a restart used to spend one `git rev-parse` per attached
-- worktree to rediscover; with them the daemon can start watching and adopt
-- the status snapshot without running git.
--
-- NULL for owned worktrees (their admin dir is found in the project's mirror)
-- and for attached rows written before this step; the daemon resolves those
-- once, at the next start, and fills the columns in. The `data` JSON is
-- unchanged: these are daemon bookkeeping, not part of the wire entity.

ALTER TABLE worktrees ADD COLUMN git_common TEXT;
ALTER TABLE worktrees ADD COLUMN git_admin  TEXT;
