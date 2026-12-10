DELETE FROM scheduled_sends
WHERE (state IN ('sent', 'failed', 'outcome_unknown', 'cancelled')
  OR (state = 'sending' AND json_extract(data, '$.error.code') = 'accepted_turn_pending'
                        AND json_extract(data, '$.every_s') IS NULL))
  AND updated_at < ?1
  AND NOT EXISTS (
    SELECT 1 FROM sessions
    WHERE sessions.id = scheduled_sends.session_id
      AND sessions.interrupted_at IS NOT NULL
  )
