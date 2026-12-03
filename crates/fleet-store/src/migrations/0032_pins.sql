-- Schema v32: pinned sessions and worktrees.
--
-- A pin is `$.pinned` in the row's JSON (absent = not pinned), so no column
-- and no backfill. These partial indexes hold only pinned rows, so a
-- `pinned` listing reads only them; their columns follow each listing's
-- order and cursor (sessions by id, a project's worktrees by
-- `(sort_key, id)`).
CREATE INDEX sessions_pinned ON sessions (id)
    WHERE json_extract(data, '$.pinned') = 1;
CREATE INDEX worktrees_pinned ON worktrees (project_id, sort_key, id)
    WHERE json_extract(data, '$.pinned') = 1;
