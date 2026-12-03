-- Item times and each turn's user message.
--
-- `items.created_at` is the write time of the item's first insert, in Unix
-- milliseconds, and an update never changes it (`updated_at` does change when
-- a tool finishes). Rows from before this version keep NULL: their creation
-- time is not known, and nothing derives one from `seq` or `updated_at`.
--
-- `turns.user_item` is the id of the user item that started the turn: the id
-- a remote controller names the turn by. It is set in the same transaction as
-- that item's write, only if still NULL (first wins), so a failed write names
-- nothing and a later user item of the turn (a steering message) never names
-- it. Turns from before this version keep NULL.
--
-- `turns.start_recorded` is 1 once the turn's start record was written (an
-- insert or update of the turn while it has no end). Only such a turn can be
-- named: a row that a turn end wrote alone (its start write failed) or an
-- accepted-only row never is. Turns from before this version keep 0.
ALTER TABLE items ADD COLUMN created_at INTEGER;
ALTER TABLE turns ADD COLUMN user_item BLOB;
ALTER TABLE turns ADD COLUMN start_recorded INTEGER NOT NULL DEFAULT 0;
