ALTER TABLE turns ADD COLUMN native_end TEXT;
ALTER TABLE turns ADD COLUMN transcript_seq INTEGER;

WITH first_items AS (
    SELECT session_id, turn_id, MIN(seq) AS first_seq
    FROM items WHERE turn_id IS NOT NULL GROUP BY session_id, turn_id
)
UPDATE turns SET transcript_seq = first_items.first_seq FROM first_items
    WHERE turns.session_id = first_items.session_id AND turns.turn_id = first_items.turn_id;

CREATE INDEX turns_transcript_seq ON turns (session_id, transcript_seq);

CREATE INDEX turns_native_end ON turns (session_id, transcript_seq, turn_id)
    WHERE ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object';
