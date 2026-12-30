//! Read helpers for the `kv` table.

use fleet_core::{ItemId, SessionId, TurnId};
use rusqlite::types::Value;
use rusqlite::{Connection, params};

use crate::error::Result;
use crate::ops::WriteCmd;
use crate::repo::query_opt;

pub fn external_root_key(id: fleet_core::SessionId) -> String {
    format!("remote.external-root/{id}")
}

pub(crate) static BOOT: std::sync::LazyLock<Option<uuid::Uuid>> = std::sync::LazyLock::new(|| {
    let text = if cfg!(target_os = "linux") {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?
    } else if cfg!(target_os = "macos") {
        let output = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "kern.bootsessionuuid"])
            .env_clear()
            .output()
            .ok()?;
        output.status.success().then_some(())?;
        String::from_utf8(output.stdout).ok()?
    } else {
        return None;
    };
    uuid::Uuid::parse_str(text.trim())
        .ok()
        .filter(|id| !id.is_nil())
});

/// The present boot of the computer. `None` on Windows and when it cannot be
/// read. Blocking the first time.
pub fn boot_id() -> Option<String> {
    BOOT.map(|id| id.to_string())
}

/// A line for each job that can still run. An unreadable record counts as one.
/// A database error is returned: it must never look like "there is no record".
pub fn job_warnings(conn: &Connection, pattern: &str) -> Result<Vec<String>> {
    let boot = *BOOT;
    let mut warnings = Vec::new();
    let mut query = conn.prepare_cached(
        "SELECT key,value FROM kv WHERE key GLOB ?1 AND
         CASE WHEN length(value)<>8 AND json_valid(CAST(value AS TEXT))
              THEN json_extract(CAST(value AS TEXT),'$.state') END IS NOT 'finished'",
    )?;
    let mut rows = query.query([pattern])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let bytes: Vec<u8> = row.get(1).unwrap_or_default();
        let data: serde_json::Value = if let Ok(raw) = bytes.as_slice().try_into() {
            let id = key.split(':').nth(1).and_then(|text| text.parse().ok());
            let session = id
                .map(|id| crate::sessions::get(conn, id))
                .transpose()?
                .flatten();
            let tree = session.and_then(|row| row.worktree_id.or(row.checkout));
            serde_json::json!({"since": i64::from_le_bytes(raw), "worktree": tree})
        } else if let Ok(data) = serde_json::from_slice(&bytes) {
            data
        } else {
            warnings.push(format!(
                "Job {key} may still run. Its record is unreadable."
            ));
            continue;
        };
        let saved = data["boot"]
            .as_str()
            .and_then(|id| uuid::Uuid::parse_str(id).ok());
        let advice = match saved.filter(|id| !id.is_nil()).zip(boot) {
            Some((then, now)) if then != now => continue,
            Some(_) => "After a restart of the computer, this job no longer blocks deletion.",
            None => "Fleet cannot confirm a restart because a boot ID is missing.",
        };
        let since = fleet_core::Timestamp(data["since"].as_i64().unwrap_or_default()).utc();
        let tree = data["worktree"].as_str().unwrap_or("unknown");
        let process = match data["pid"].as_u64() {
            Some(pid) => format!(" (PID {pid}, start {})", data["start"]),
            None => String::new(),
        };
        warnings.push(format!("Job {key}{process} in worktree {tree} may still run. Its record starts at {since}. {advice}"));
    }
    Ok(warnings)
}

/// The jobs of `session` that a restart took, so not those of the present `run`: the lines about
/// them, and the writes that mark them as told.
pub fn lost_jobs(
    conn: &Connection,
    session: SessionId,
    run: u64,
) -> Result<(String, Vec<WriteCmd>)> {
    let (mut lines, mut marks) = (String::new(), Vec::new());
    for (key, expected) in entries_with_prefix(conn, &format!("agent-job:{session}:"))? {
        let mut data: serde_json::Value = serde_json::from_slice(&expected).unwrap_or_default();
        let boot = data["boot"].as_str().zip(*BOOT);
        let end = match data["state"].as_str() {
            _ if data["told"] == true || data["run"] == run => continue,
            Some("finished") if data["cause"] == "shutdown" => "Fleet stopped it for a restart.",
            Some("finished") | None => continue,
            _ if boot.is_some_and(|(then, now)| then != now.to_string()) => {
                "The computer restarted, so it has ended."
            }
            _ => "It can still run, and Fleet cannot stop it now. Check this first.",
        };
        let id = key.rsplit(':').next().unwrap_or_default();
        let program = data["program"].as_str().unwrap_or("program unknown");
        let line = format!(
            "A background command ({program}, job {id}) was lost at a restart of Fleet, with its \
             output and its result. {end} Fleet does not start it again.\n"
        );
        lines.push_str(&line);
        data["told"] = true.into();
        let value = data.to_string().into_bytes();
        marks.push(WriteCmd::ReplaceKvValue {
            key,
            expected,
            value,
        });
    }
    let count = marks.len();
    if count > 100 {
        lines = format!(
            "{count} background commands were lost at a restart of Fleet, with their output and \
             results. Check if one still runs. Fleet does not start them again.\n"
        );
    }
    Ok((lines, marks))
}

pub fn hosted_message_key(session: SessionId, turn: TurnId) -> String {
    format!("remote.hosted-message/{session}/{turn}")
}

pub fn hosted_message_owner_key(session: SessionId, message: &str) -> String {
    format!("remote.hosted-message-id/{session}/{message}")
}

pub fn delete_hosted_message(conn: &Connection, session: SessionId, turn: TurnId) -> Result<()> {
    let key = hosted_message_key(session, turn);
    if let Some(msg) = get(conn, &key)?.and_then(|b| String::from_utf8(b).ok()) {
        let owner = hosted_message_owner_key(session, &msg);
        conn.prepare_cached("DELETE FROM kv WHERE key = ?1 AND value = ?2")?
            .execute(params![owner, turn.as_bytes().as_slice()])?;
    }
    conn.prepare_cached("DELETE FROM kv WHERE key = ?1")?
        .execute([key])?;
    Ok(())
}

pub(crate) fn delete_hosted_session(conn: &Connection, session: SessionId) -> Result<()> {
    let a = format!("remote.hosted-message/{session}/");
    let b = format!("remote.hosted-message-id/{session}/");
    let sql = "DELETE FROM kv WHERE (key >= ?1 AND key < ?2) OR (key >= ?3 AND key < ?4)";
    conn.prepare_cached(sql)?.execute((
        &a,
        format!("{a}\u{10ffff}"),
        &b,
        format!("{b}\u{10ffff}"),
    ))?;
    Ok(())
}

fn valid_hosted(bytes: Vec<u8>) -> Option<String> {
    String::from_utf8(bytes)
        .ok()
        .filter(|id| fleet_core::remote::valid_hosted_message_id(id))
}

/// Reads the durable hosted message ID for `(id, turn)`, if any.
pub fn hosted_message(conn: &Connection, id: SessionId, turn: TurnId) -> Result<Option<String>> {
    Ok(get(conn, &hosted_message_key(id, turn))?.and_then(valid_hosted))
}

/// Reads durable hosted message IDs for candidate `(turn, item)` pairs on one page in one query.
pub fn hosted_messages_for_page(
    conn: &Connection,
    id: SessionId,
    candidates: &[(TurnId, ItemId)],
) -> Result<Vec<(ItemId, String)>> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let hex = |u: uuid::Uuid| u.simple().to_string();
    let entries: Vec<_> = candidates
        .iter()
        .map(|&(t, i)| {
            (
                hex(t.as_uuid()),
                hex(i.as_uuid()),
                hosted_message_key(id, t),
            )
        })
        .collect();
    let mut stmt = conn.prepare_cached(
        "SELECT t.user_item, k.value FROM json_each(?2) AS c \
         JOIN turns AS t ON t.session_id = ?1 AND t.turn_id = unhex(json_extract(c.value, '$[0]')) \
           AND t.user_item = unhex(json_extract(c.value, '$[1]')) \
         JOIN kv AS k ON k.key = json_extract(c.value, '$[2]')",
    )?;
    let payload = serde_json::to_string(&entries)?;
    let rows = stmt.query_map(params![id.as_bytes().as_slice(), payload], |row| {
        Ok((ItemId::from_uuid(row.get(0)?), row.get(1)?))
    })?;
    Ok(rows
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter_map(|(item, bytes)| Some((item, valid_hosted(bytes)?)))
        .collect())
}

/// Metadata key for a durable session transcript gap.
pub fn transcript_gap_key(id: fleet_core::SessionId) -> String {
    format!("session-transcript-gap:{id}")
}

/// Whether a known gap has been recorded for a session.
pub fn transcript_gap(conn: &Connection, id: fleet_core::SessionId) -> Result<bool> {
    Ok(get(conn, &transcript_gap_key(id))?.is_some())
}

/// Fetches the value stored under `key`.
pub fn get(conn: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    query_opt(
        conn,
        "SELECT value FROM kv WHERE key = ?1",
        vec![Value::Text(key.to_owned())],
        |row| Ok(row.get::<_, Vec<u8>>(0)?),
    )
}

/// Whether a key starts with `prefix`.
pub fn has_prefix(conn: &Connection, prefix: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM kv WHERE key >= ?1 AND key < ?2)",
        (prefix, format!("{prefix}\u{10ffff}")),
        |row| row.get(0),
    )?)
}

/// Lists keys under `prefix` whose value matches exactly.
pub fn keys_with_value(conn: &Connection, prefix: &str, value: &[u8]) -> Result<Vec<String>> {
    let mut statement = conn.prepare_cached(
        "SELECT key FROM kv WHERE key >= ?1 AND key < ?2 AND value = ?3 ORDER BY key",
    )?;
    Ok(statement
        .query_map((prefix, format!("{prefix}\u{10ffff}"), value), |row| {
            row.get(0)
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Lists keys and values under `prefix`.
pub fn entries_with_prefix(conn: &Connection, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let mut statement =
        conn.prepare_cached("SELECT key, value FROM kv WHERE key >= ?1 AND key < ?2 ORDER BY key")?;
    Ok(statement
        .query_map((prefix, format!("{prefix}\u{10ffff}")), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "kv unit tests")]
mod tests {
    use std::collections::HashMap;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use fleet_core::{ItemId, SessionId, TurnId};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use super::*;

    #[test]
    fn hosted_messages_for_page_runs_one_query_bounded_by_page() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE turns (
                 session_id BLOB NOT NULL,
                 turn_id    BLOB NOT NULL,
                 user_item  BLOB,
                 PRIMARY KEY (session_id, turn_id)
             ) WITHOUT ROWID;
             CREATE TABLE kv (
                 key   TEXT PRIMARY KEY,
                 value BLOB NOT NULL
             );",
        )
        .unwrap();
        let session = SessionId::new();
        let other_session = SessionId::new();
        let (t1, t2, t3, t4, t5, t6) = (
            TurnId::new(),
            TurnId::new(),
            TurnId::new(),
            TurnId::new(),
            TurnId::new(),
            TurnId::new(),
        );
        let (i1, i1_steer, i2, i3, i4, i5, i6) = (
            ItemId::new(),
            ItemId::new(),
            ItemId::new(),
            ItemId::new(),
            ItemId::new(),
            ItemId::new(),
            ItemId::new(),
        );
        for (sess, turn, user_item) in [
            (session, t1, Some(i1)),
            (session, t2, Some(i2)),
            (session, t3, Some(i3)),
            (session, t4, None),
            (other_session, t5, Some(i5)),
            (session, t6, Some(i6)),
        ] {
            conn.execute(
                "INSERT INTO turns (session_id, turn_id, user_item) VALUES (?1, ?2, ?3)",
                rusqlite::params![
                    sess.as_bytes().as_slice(),
                    turn.as_bytes().as_slice(),
                    user_item.map(|id| id.as_bytes().to_vec()),
                ],
            )
            .unwrap();
        }
        let oversized = "x".repeat(fleet_core::remote::MAX_HOSTED_MESSAGE_ID_BYTES + 1);
        for (sess, turn, msg) in [
            (session, t1, "hosted-1"),
            (session, t2, "hosted-2"),
            (session, t4, "hosted-no-user-item"),
            (other_session, t5, "other-chat"),
            (session, t6, oversized.as_str()),
        ] {
            conn.execute(
                "INSERT INTO kv (key, value) VALUES (?1, ?2)",
                rusqlite::params![hosted_message_key(sess, turn), msg.as_bytes()],
            )
            .unwrap();
        }

        // Disable statement caching so every SQL query prepares fresh and invokes the authorizer.
        conn.set_prepared_statement_cache_capacity(0);
        let kv_reads = Arc::new(AtomicUsize::new(0));
        let turns_reads = Arc::new(AtomicUsize::new(0));
        let kv_counter = Arc::clone(&kv_reads);
        let turns_counter = Arc::clone(&turns_reads);
        conn.authorizer(Some(move |ctx: AuthContext<'_>| {
            match ctx.action {
                AuthAction::Read {
                    table_name: "kv", ..
                } => {
                    kv_counter.fetch_add(1, Ordering::Relaxed);
                }
                AuthAction::Read {
                    table_name: "turns",
                    ..
                } => {
                    turns_counter.fetch_add(1, Ordering::Relaxed);
                }
                _ => {}
            }
            Authorization::Allow
        }))
        .unwrap();

        let empty = hosted_messages_for_page(&conn, session, &[]).unwrap();
        assert_eq!(empty.len(), 0);
        assert_eq!(kv_reads.load(Ordering::Relaxed), 0);
        assert_eq!(turns_reads.load(Ordering::Relaxed), 0);

        let one = hosted_messages_for_page(&conn, session, &[(t1, i1)]).unwrap();
        assert_eq!(one, vec![(i1, "hosted-1".into())]);
        let one_kv = kv_reads.swap(0, Ordering::Relaxed);
        let one_turns = turns_reads.swap(0, Ordering::Relaxed);
        assert!(one_kv > 0);
        assert!(one_turns > 0);

        let many: HashMap<_, _> = hosted_messages_for_page(
            &conn,
            session,
            &[
                (t1, i1),
                (t1, i1_steer),
                (t2, i2),
                (t3, i3),
                (t4, i4),
                (t5, i5),
                (t6, i6),
            ],
        )
        .unwrap()
        .into_iter()
        .collect();
        assert_eq!(many.len(), 2);
        assert_eq!(many.get(&i1).map(String::as_str), Some("hosted-1"));
        assert_eq!(many.get(&i2).map(String::as_str), Some("hosted-2"));
        assert_eq!(kv_reads.load(Ordering::Relaxed), one_kv);
        assert_eq!(turns_reads.load(Ordering::Relaxed), one_turns);
    }
}
