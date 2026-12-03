-- Schema v6: tab listings that include hidden (closed) tabs.
--
-- `sessions_tabs` (v2) is keyed `(worktree_id, hidden, parent_id, tab_order,
-- id)`, so a listing with `include_hidden` (no `hidden = 0` term) can use it
-- only for the `worktree_id` prefix and has to sort. This index serves that
-- listing in `(tab_order, id)` order with no sort step.

CREATE INDEX sessions_tabs_all ON sessions (worktree_id, parent_id, tab_order, id);
