-- Schema v15: prune final scheduled sends without scanning the table.
--
-- `PruneScheduledSends` deletes the final records that last changed before a
-- time; this partial index holds exactly those rows, by `updated_at`.
CREATE INDEX scheduled_sends_final ON scheduled_sends (updated_at)
    WHERE state IN ('sent', 'failed', 'cancelled');
