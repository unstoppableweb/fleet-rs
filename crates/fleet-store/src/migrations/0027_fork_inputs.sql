CREATE TABLE session_fork_inputs (
    session_id BLOB NOT NULL REFERENCES session_forks(child) ON DELETE CASCADE,
    after_seq  INTEGER NOT NULL,
    n          INTEGER NOT NULL,
    turn_id    BLOB NOT NULL,
    echo_id    BLOB NOT NULL,
    data       BLOB NOT NULL,
    PRIMARY KEY (session_id, after_seq, n)
) WITHOUT ROWID;
