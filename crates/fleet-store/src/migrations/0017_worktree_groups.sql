-- Schema v17: project worktree groups and indexed worktree membership.
--
-- `worktree_groups.data` is the full WorktreeGroup JSON. `label_key` mirrors
-- the normalized label for project-local uniqueness, and `sort_key` mirrors
-- its rank or creation time. `worktrees.group_id` mirrors `$.group`; old rows
-- remain ungrouped because both values are NULL.

CREATE TABLE worktree_groups (
    id         TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    label_key  TEXT NOT NULL,
    sort_key   INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    data       TEXT NOT NULL CHECK (json_valid(data))
);
CREATE UNIQUE INDEX worktree_groups_label ON worktree_groups (project_id, label_key);
CREATE INDEX worktree_groups_order ON worktree_groups (project_id, sort_key, id);

ALTER TABLE worktrees ADD COLUMN group_id TEXT;
CREATE INDEX worktrees_group ON worktrees (group_id) WHERE group_id IS NOT NULL;
