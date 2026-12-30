//! Store error type.

use rusqlite::ErrorCode;

/// Everything that can go wrong talking to the store.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// SQLite reported an error.
    #[error("sqlite error: {0}")]
    Sqlite(#[source] rusqlite::Error),
    /// A uniqueness, foreign-key or other integrity constraint was violated.
    #[error("constraint violation: {0}")]
    Constraint(String),
    #[error("plugin selection no longer exists")]
    SelectionMissing,
    #[error("Removing {plugin} deletes {count} saved list{suffix}. Nothing was removed. To delete all lists, run `fleet plugin rm {plugin} --delete-lists`.", suffix = if *count == 1 { "" } else { "s" })]
    SavedLists { plugin: String, count: i64 },
    /// A JSON or `MessagePack` payload could not be encoded or decoded.
    #[error("serialization error: {0}")]
    Serde(String),
    /// Filesystem error (creating the data directory, backups).
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// Backup ownership/capability failure; preserve both binding and namespace.
    #[error("backup {operation} at {path}: {reason}. Remedy: {remedy}")]
    Backup {
        path: std::path::PathBuf,
        operation: &'static str,
        reason: String,
        remedy: &'static str,
    },
    /// The writer has shut down; no further writes are accepted.
    #[error("store is closed")]
    Closed,
    /// The bounded write queue is full (backpressure).
    #[error("write queue is full")]
    Full,
    /// A requested row does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// The database was written by a newer build; refusing to touch it.
    #[error("database schema v{found} is newer than the v{supported} this build supports")]
    SchemaTooNew {
        /// `PRAGMA user_version` found in the file.
        found: u32,
        /// Highest version this build can migrate to and read.
        supported: u32,
    },
    /// The read-only accessor requires the current schema.
    #[error("database schema requires migration")]
    SchemaTooOld,
    /// A migration step failed; the database is unchanged by that step.
    #[error("migration to v{version} failed: {reason}")]
    Migration {
        /// Target version of the failing step.
        version: u32,
        /// What went wrong.
        reason: String,
    },
    /// `COMMIT` of a group-commit batch failed; none of its commands are durable.
    #[error("batch commit failed: {0}")]
    CommitFailed(String),
    /// The volume holding the database is full (`SQLITE_FULL`). Nothing of
    /// the failed command (or batch) was written, and the database is intact;
    /// writes succeed again once space is freed.
    #[error("storage is full: {0}")]
    DiskFull(String),
    /// A command would pass a store-enforced limit (watch admission).
    #[error("{0}")]
    Exhausted(String),
    /// A command's precondition does not hold (a stale or illegal state
    /// change); nothing of it was written.
    #[error("refused: {0}")]
    Refused(String),
    /// One copy of the database at a time.
    #[error("a copy of the store runs")]
    CopyRuns,
    /// The caller's commit check refused the write before it applied.
    #[error("write guard refused the command")]
    GuardRefused,
    /// A pagination cursor could not be decoded.
    #[error("invalid pagination cursor")]
    BadCursor,
    /// A read closure panicked or was cancelled before it finished.
    #[error("read task failed: {0}")]
    ReadTask(String),
    /// A stored value could not be interpreted (corrupt or unexpected row).
    #[error("corrupt row: {0}")]
    Corrupt(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        match &err {
            rusqlite::Error::SqliteFailure(e, msg) if e.code == ErrorCode::ConstraintViolation => {
                Self::Constraint(msg.clone().unwrap_or_else(|| e.to_string()))
            }
            rusqlite::Error::SqliteFailure(e, msg) if e.code == ErrorCode::DiskFull => {
                Self::DiskFull(msg.clone().unwrap_or_else(|| e.to_string()))
            }
            _ => Self::Sqlite(err),
        }
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serde(err.to_string())
    }
}

impl From<rmp_serde::encode::Error> for StoreError {
    fn from(err: rmp_serde::encode::Error) -> Self {
        Self::Serde(err.to_string())
    }
}

impl From<rmp_serde::decode::Error> for StoreError {
    fn from(err: rmp_serde::decode::Error) -> Self {
        Self::Serde(err.to_string())
    }
}

impl StoreError {
    /// Whether this is [`StoreError::DiskFull`].
    #[must_use]
    pub const fn is_disk_full(&self) -> bool {
        matches!(self, Self::DiskFull(_))
    }

    /// Names the table of a row that does not decode. Drops the first text: it can quote
    /// the stored value. A busy, full or broken database stays the error that it is.
    pub(crate) fn in_table(self, table: &str) -> Self {
        use rusqlite::Error as Sql;
        match self {
            Self::Sqlite(Sql::SqliteFailure(_, Some(ref text))) if text != "malformed JSON" => self,
            Self::Serde(_)
            | Self::Corrupt(_)
            | Self::Sqlite(
                Sql::SqliteFailure(_, Some(_))
                | Sql::FromSqlConversionFailure(..)
                | Sql::IntegralValueOutOfRange(..)
                | Sql::InvalidColumnType(..)
                | Sql::Utf8Error(..),
            ) => Self::Corrupt(format!("a row in the table `{table}` is unreadable")),
            other => other,
        }
    }
}

/// Convenience alias.
pub type Result<T, E = StoreError> = std::result::Result<T, E>;

#[test]
fn a_database_failure_is_not_an_unreadable_row() {
    use ErrorCode::{DatabaseBusy, DiskFull, SystemIoFailure};
    for code in [DatabaseBusy, SystemIoFailure, DiskFull] {
        let extended_code = 0;
        let failure = rusqlite::ffi::Error {
            code,
            extended_code,
        };
        let failure = rusqlite::Error::SqliteFailure(failure, Some("failure".into()));
        let error = StoreError::from(failure);
        let before = error.to_string();
        assert_eq!(error.in_table("turns").to_string(), before);
    }
}
