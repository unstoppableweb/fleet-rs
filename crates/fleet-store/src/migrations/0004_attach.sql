-- Schema v4: attached (existing) worktrees (ARCHITECTURE section 6).
--
-- `projects.local_repo` is the user's own checkout of the repository (the
-- place `git worktree list` is run to discover attachable worktrees);
-- `worktrees.origin` says who owns a checkout: 'owned' (created by fleet
-- under $FLEET_HOME) or 'attached' (the user's, never deleted by fleet).
-- Both also live in the `data` JSON, which is what the daemon reads; the
-- columns exist for filtering.

ALTER TABLE projects  ADD COLUMN local_repo TEXT;
ALTER TABLE worktrees ADD COLUMN origin TEXT NOT NULL DEFAULT 'owned';

-- Backfill: a project added from a local path always had that checkout.
-- (`origin` is absent from the JSON when 'owned', which is what the entity
-- expects.)
UPDATE projects
   SET local_repo = json_extract(data, '$.source.path'),
       data       = json_set(data, '$.local_repo', json_extract(data, '$.source.path'))
 WHERE json_extract(data, '$.source.kind') = 'local'
   AND json_extract(data, '$.source.path') IS NOT NULL;

-- Attached worktrees are few; a partial index finds them without a scan.
CREATE INDEX worktrees_attached ON worktrees (project_id, id) WHERE origin = 'attached';
