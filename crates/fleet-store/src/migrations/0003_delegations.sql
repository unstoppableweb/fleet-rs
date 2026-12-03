-- Schema v3: delegation broker (ARCHITECTURE §9).
--
-- `notified` is 0 while a settled delegation's completion notice has not
-- reached the parent (held for a parked parent, or undeliverable); it backs
-- the restart scan for held notices. The other broker fields (phase,
-- generation, results, ...) live in the `data` JSON.
ALTER TABLE delegations ADD COLUMN notified INTEGER NOT NULL DEFAULT 1;

-- Lifetime count per tree and the "everything below this root" walk.
CREATE INDEX delegations_root ON delegations (root_id, child_id);

-- Held notices, found at startup. Partial: almost every row is notified.
CREATE INDEX delegations_unnotified ON delegations (parent_id, child_id) WHERE notified = 0;

-- Delegations still running or queued, settled when the daemon restarts.
CREATE INDEX delegations_active ON delegations (status, child_id) WHERE status IN ('queued', 'running');
