-- Schema v22 (0022): fleet's own record of each input a harness accepted (a
-- turn start or a steer), which a harness handoff replays for the user side
-- of the conversation instead of the user items a harness wrote or echoed.
--
-- `after_seq` is the session's event seq when the input was sent: every item
-- written before it has a seq at or below it, so a row sorts after item
-- `after_seq` and before the next one. `n` orders rows with the same
-- `after_seq`. `echo_id` is the id of the harness's own user item for the
-- input, which the record speaks for. `data` is a codec-encoded
-- `fleet_core::handoff::SentInput`. A row goes with its session (a write
-- that arrives after the delete fails); a fork copies the rows of the turns
-- it inherits.
CREATE TABLE turn_inputs (
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    after_seq  INTEGER NOT NULL,
    n          INTEGER NOT NULL,
    turn_id    BLOB NOT NULL,
    echo_id    BLOB NOT NULL,
    data       BLOB NOT NULL,
    PRIMARY KEY (session_id, after_seq, n)
) WITHOUT ROWID;
CREATE INDEX turn_inputs_turn ON turn_inputs (session_id, turn_id);
CREATE UNIQUE INDEX turn_inputs_echo ON turn_inputs (session_id, echo_id);
