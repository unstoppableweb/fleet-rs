-- Schema v2: tabs (ARCHITECTURE §3). A worktree hosts any number of
-- top-level sessions shown as tabs, ordered by `tab_order`; closing a tab
-- sets `hidden`. Both live in the indexed columns (for listing) and in the
-- `data` JSON (the entity the daemon reads).

ALTER TABLE sessions ADD COLUMN tab_order INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN hidden    INTEGER NOT NULL DEFAULT 0;

-- Existing sessions open left to right in creation order. (`hidden` is
-- absent from the JSON when false, which is what the entity expects.)
UPDATE sessions
   SET tab_order = created_at,
       data      = json_set(data, '$.tab_order', created_at);

-- A worktree's visible top-level sessions in tab order, keyset-pageable on
-- (tab_order, id) with no sort step: equality on the first three columns
-- (`parent_id IS NULL` counts as equality), then the order columns.
CREATE INDEX sessions_tabs ON sessions (worktree_id, hidden, parent_id, tab_order, id);
