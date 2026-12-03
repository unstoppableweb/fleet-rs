-- Schema v7: the highest event sequence number a session has published.
--
-- A session actor numbers its events with `max(wall clock in microseconds,
-- event_seq + 1)`, so numbering stays monotonic across park/resume and
-- restarts even if the clock steps back. The column is written by the actor
-- (`WriteCmd::SetSessionEventSeq`) and is not part of the `Session` entity.

ALTER TABLE sessions ADD COLUMN event_seq INTEGER NOT NULL DEFAULT 0;
