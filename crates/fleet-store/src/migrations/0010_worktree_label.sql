-- Schema v10: an optional display label on a worktree (ARCHITECTURE section 3,
-- "Worktree").
--
-- `worktrees.label` mirrors `$.label` of the `data` JSON, which is what the
-- daemon reads (like `origin`, the column exists for filtering and for a
-- reader that does not want to decode every row). NULL = no label, which is
-- every row written before this step: nothing to backfill, and the JSON of an
-- old row decodes with `label = None`.

ALTER TABLE worktrees ADD COLUMN label TEXT;
