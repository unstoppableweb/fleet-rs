-- Schema v8: which blob an item's tool output lives in.
--
-- Large tool outputs are content-addressed files under `$FLEET_HOME/blobs`
-- (ARCHITECTURE section 5); the item body holds the reference. The digest is
-- also kept in this column (written with the item, `sha256:` prefix
-- dropped) so the blob garbage collector can ask "does any item still point
-- at this file?" with one index lookup instead of decoding every item.
--
-- Rows written before this step have NULL here whatever their body says, so
-- the collector never deletes a blob older than the moment it first ran on
-- this schema (`kv` key `blobs.gc_since`).

ALTER TABLE items ADD COLUMN blob TEXT;
CREATE INDEX items_blob ON items (blob) WHERE blob IS NOT NULL;
