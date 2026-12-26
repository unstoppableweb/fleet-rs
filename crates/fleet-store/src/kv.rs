//! Read helpers for the `kv` table.

use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::query_opt;

pub fn external_root_key(id: fleet_core::SessionId) -> String {
    format!("remote.external-root/{id}")
}

/// The untold lines of Fleet for agents: one key each. The session and a v7 UUID follow.
pub const TOLD: &str = "broker.told/";

pub fn told_prefix(id: fleet_core::SessionId) -> String {
    format!("{TOLD}{id}/")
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

pub fn job_warnings(conn: &Connection, pattern: &str) -> Result<Vec<String>> {
    let boot = *BOOT;
    let mut warnings = Vec::new();
    let mut query = conn.prepare_cached(
        "SELECT key,value FROM kv WHERE key GLOB ?1 AND
         CASE WHEN length(value)<>8 THEN json_extract(CAST(value AS TEXT),'$.state') END IS NOT 'finished'",
    )?;
    let mut rows = query.query([pattern])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let bytes: Vec<u8> = row.get(1)?;
        let data: serde_json::Value = if let Ok(raw) = bytes.as_slice().try_into() {
            let id = key.split(':').nth(1).and_then(|text| text.parse().ok());
            let session = id
                .map(|id| crate::sessions::get(conn, id))
                .transpose()?
                .flatten();
            let tree = session.and_then(|row| row.worktree_id.or(row.checkout));
            serde_json::json!({"since": i64::from_le_bytes(raw), "worktree": tree})
        } else {
            serde_json::from_slice(&bytes)?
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
mod tests {
    use super::*;

    /// `entries_with_prefix` runs at each open of a session: it must read the
    /// keys of its prefix, not the table.
    #[test]
    fn a_prefix_is_read_through_the_key_index() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("migrations/0001_init.sql"))
            .unwrap();
        let sql = "SELECT key, value FROM kv WHERE key >= ?1 AND key < ?2 ORDER BY key";
        assert!(include_str!("kv.rs").contains(&format!("prepare_cached(\"{sql}\")")));
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan: Vec<String> = explain
            .query_map(["a", "b"], |row| row.get(3))
            .unwrap()
            .map(rusqlite::Result::unwrap)
            .collect();
        assert_eq!(plan.len(), 1, "{plan:?}");
        let search = "SEARCH kv USING INDEX sqlite_autoindex_kv_1 (key>? AND key<?)";
        assert_eq!(plan[0], search);
    }
}
