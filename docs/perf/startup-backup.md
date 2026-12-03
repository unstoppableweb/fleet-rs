# Pre-migration backup measurement (2026-11-13)

All inputs and outputs were synthetic files under `/tmp`; no fleet user data
was read. Python's SQLite API created a 1,077,149,696-byte database with
131,073 rows, an integer primary key, a `(session_id, id)` index, and 8,000-byte
blob payloads. The final committed row remained in a 20,632-byte WAL.
Each copy was checked for all 131,073 rows and `PRAGMA integrity_check = ok`.

On the owner's macOS machine, with other builds active, alternating order:

| Round | VACUUM INTO | Online backup (256 pages/step) |
| --- | ---: | ---: |
| VACUUM first | 13.691 s | 18.002 s |
| Online first | 12.199 s | 8.019 s |

These timings show substantial shared-host variability; they do not establish
a reliable speedup or predict the owner's 115-second incident. The online API
copies SQLite pages, includes committed WAL content, and avoids VACUUM's
row/index rebuild. It preserves free pages instead of compacting the file.
The lifecycle fix therefore waits for readiness independently of backup speed.

The production Rust implementation (rusqlite 0.41.1), measured on the same
synthetic database after its final WAL row had checkpointed, gave:

| Round | VACUUM INTO | Production online backup |
| --- | ---: | ---: |
| VACUUM first | 3.851 s | 2.790 s |
| Online first | 2.675 s | 2.679 s |

The production measurement includes file fsync, atomic publication and directory
fsync. Every copy passed the same count and integrity checks. One round improved
and one was effectively equal; these few shared-host samples establish a
consistent copy without rebuilding tables, rather than a guaranteed speedup.

Independent Arrange/Act/Assert validation used a valid fleet v15 fixture with
1,014,738,944 bytes in the main file and 34,039,472 bytes in the WAL (15,872
payload rows). On the loaded shared host, VACUUM INTO took 48.09 s and the
production backup logged 33.134 s. Both preserved every row and the last-row
digest and passed integrity checks; source migrated to v16. A separate attempt
was stopped after copying 201,322,496 bytes and killed: the prior authoritative
backup stayed byte-identical and source data remained intact. A retry completed
in 4.4 s with a warm cache. These are correctness checks and observed timings,
with no performance threshold.
