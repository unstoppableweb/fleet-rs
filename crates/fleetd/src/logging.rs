//! Tracing setup: stderr plus a log file under `$FLEET_HOME/logs`.
//!
//! Filter precedence: `--log-level`, then `FLEET_LOG`, then `info`.
//!
//! TODO(logs): the file is append-only with one file per start day
//! (`fleetd-YYYY-MM-DD.log`); a daemon that runs for weeks needs real
//! rotation/retention and a non-blocking writer (`tracing-appender`).

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use fleet_core::session_credential::display_text;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _, fmt};

/// Environment variable holding the default filter directive.
pub(crate) const LOG_ENV: &str = "FLEET_LOG";

/// Installs the global subscriber. Returns the log file path when the file
/// sink could be opened. File problems degrade to stderr-only logging: a
/// daemon should not refuse to start because its log directory is read-only.
pub(crate) fn init(
    level: Option<&str>,
    json: bool,
    logs_dir: &Path,
) -> anyhow::Result<Option<PathBuf>> {
    let filter = match level {
        Some(directives) => EnvFilter::try_new(directives)?,
        None => EnvFilter::try_from_env(LOG_ENV).or_else(|_| EnvFilter::try_new("info"))?,
    };

    let path = logs_dir.join(format!("fleetd-{}.log", utc_date(SystemTime::now())));
    let file = std::fs::create_dir_all(logs_dir)
        .and_then(|()| OpenOptions::new().create(true).append(true).open(&path));
    let (file, file_path) = match file {
        Ok(file) => (Some(Arc::new(file)), Some(path)),
        Err(error) => {
            // The subscriber is not up yet, so stderr is the only channel.
            #[expect(clippy::print_stderr, reason = "logging is not initialised yet")]
            {
                eprintln!("fleetd: cannot open log file {}: {error}", path.display());
            }
            (None, None)
        }
    };

    let stderr = || Clean(io::stderr());
    let stderr_layer = if json {
        fmt::layer().json().with_writer(stderr).boxed()
    } else {
        fmt::layer().with_writer(stderr).boxed()
    };
    let file_layer = file.map(|file| {
        let file = move || Clean(Arc::clone(&file));
        if json {
            fmt::layer()
                .json()
                .with_ansi(false)
                .with_writer(file)
                .boxed()
        } else {
            fmt::layer().with_ansi(false).with_writer(file).boxed()
        }
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(stderr_layer)
        .with(file_layer)
        .try_init()?;
    Ok(file_path)
}

/// Hides session credentials. The formatter writes one whole event at a time,
/// so a value is never split over two writes.
struct Clean<W>(W);

impl<W: Write> Write for Clean<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let clean = std::str::from_utf8(buf).map(display_text);
        self.0
            .write_all(clean.as_deref().map_or(buf, str::as_bytes))?;
        // The length of the input, which can differ from what was written.
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// `YYYY-MM-DD` (UTC) of `time`, without a date-time dependency
/// (Howard Hinnant's `civil_from_days`).
fn utc_date(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0));
    let z = secs.div_euclid(86_400) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[derive(Clone, Default)]
    struct Memory(Arc<parking_lot::Mutex<Vec<String>>>);

    impl Write for Memory {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().push(String::from_utf8(buf.to_vec()).unwrap());
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn events_hide_session_credentials() {
        let id = fleet_core::SessionId::new();
        let value = format!("{id}.{}", "ab".repeat(32));
        let long = "x".repeat(100_000);
        for json in [false, true] {
            let memory = Memory::default();
            let sink = memory.clone();
            let writer = move || Clean(sink.clone());
            let layer = if json {
                fmt::layer().json().with_writer(writer).boxed()
            } else {
                fmt::layer().with_writer(writer).boxed()
            };
            tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
                tracing::warn!(error = %value, "stopped: {long} {value}");
            });
            let writes = memory.0.lock();
            assert_eq!(writes.len(), 1, "one event is one write");
            assert_eq!(writes[0].matches(".[redacted]").count(), 2, "json: {json}");
            assert!(!writes[0].contains("abababab"), "json: {json}");
        }
    }

    #[test]
    fn other_bytes_and_errors_pass_unchanged() {
        let line = format!("{} é ordinary\n", fleet_core::SessionId::new());
        for bytes in [line.as_bytes(), b"ses_\xff\n"] {
            let mut out = Clean(Vec::new());
            out.write_all(bytes).unwrap();
            assert_eq!(out.0, bytes);
        }
        let mut full = [0; 4];
        assert!(Clean(&mut full[..]).write_all(b"too long").is_err());
    }

    #[test]
    fn dates_are_civil_utc() {
        let at = |secs| UNIX_EPOCH + Duration::from_secs(secs);
        assert_eq!(utc_date(at(0)), "1970-01-01");
        assert_eq!(utc_date(at(951_782_400)), "2000-02-29");
        assert_eq!(utc_date(at(1_709_164_800)), "2024-02-29");
        assert_eq!(utc_date(at(1_735_689_599)), "2024-12-31");
        assert_eq!(utc_date(at(1_735_689_600)), "2025-01-01");
    }
}
