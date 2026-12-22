//! Tracing setup: stderr plus a log file under `$FLEET_HOME/logs`.
//!
//! Filter precedence: `--log-level`, then `FLEET_LOG`, then `info`.
//!
//! TODO(logs): the file is append-only with one file per start day
//! (`fleetd-YYYY-MM-DD.log`); a daemon that runs for weeks needs real
//! rotation/retention and a non-blocking writer (`tracing-appender`).

use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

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

    let stderr_layer = if json {
        fmt::layer().json().with_writer(std::io::stderr).boxed()
    } else {
        fmt::layer().with_writer(std::io::stderr).boxed()
    };
    let file_layer = file.map(|file| {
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
        .with(tracing_subscriber::filter::filter_fn(|meta| {
            *meta.level() <= tracing::Level::INFO
                || !meta.target().starts_with("hyper_util::client::legacy")
        }))
        .with(stderr_layer)
        .with(file_layer)
        .try_init()?;
    Ok(file_path)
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
