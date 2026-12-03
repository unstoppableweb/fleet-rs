-- Schema v11: persisted project and worktree ordering.
--
-- `sort_key` mirrors `$.rank` when set and otherwise `created_at`, so lists
-- stay keyset-pageable in user order without decoding and sorting every row.

ALTER TABLE projects ADD COLUMN sort_key INTEGER NOT NULL DEFAULT 0;
UPDATE projects
   SET sort_key = COALESCE(json_extract(data, '$.rank'), created_at);
CREATE INDEX projects_order ON projects (sort_key, id);

ALTER TABLE worktrees ADD COLUMN sort_key INTEGER NOT NULL DEFAULT 0;
UPDATE worktrees
   SET sort_key = COALESCE(json_extract(data, '$.rank'), created_at);
CREATE INDEX worktrees_project_order ON worktrees (project_id, sort_key, id);

-- Direct children are listed in the same order as tabs, with a keyset seek.
CREATE INDEX sessions_parent_tabs ON sessions (parent_id, tab_order, id);
