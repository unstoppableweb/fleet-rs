-- Schema v34: recurring sends with pending receipts stay open for recovery.
DROP INDEX scheduled_sends_final;
CREATE INDEX scheduled_sends_final ON scheduled_sends (updated_at)
    WHERE state IN ('sent', 'failed', 'outcome_unknown', 'cancelled')
       OR (state = 'sending' AND json_extract(data, '$.error.code') = 'accepted_turn_pending'
                             AND json_extract(data, '$.every_s') IS NULL);
