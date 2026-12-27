//! Makes the daily copy of the store (`[daemon] daily_copy`, ARCHITECTURE §5).

use std::time::Duration;

use fleet_core::Timestamp;
use fleet_store::{Store, StoreError};
use jiff::Zoned;
use jiff::civil::{Date, Time};
use tokio_util::sync::CancellationToken;

/// After its start the daemon opens sessions and needs the disk.
const SETTLE: Duration = Duration::from_mins(30);
/// After a full disk or a large log: these can go away in the same day.
const RETRY: Duration = Duration::from_hours(6);

/// The wall clock decides, because timers stand still while the computer sleeps.
pub(crate) async fn run(store: Store, at: Time, shutdown: CancellationToken) {
    let (mut wait, mut tried) = (SETTLE, None);
    while let Some(()) = shutdown.run_until_cancelled(tokio::time::sleep(wait)).await {
        wait = Duration::from_mins(1);
        let taken = store.copier().status().taken_at.max(tried);
        if due(&Zoned::now(), at, taken) {
            let store = store.clone();
            match tokio::task::spawn_blocking(move || store.copier().copy()).await {
                Ok(Err(StoreError::Refused(_) | StoreError::DiskFull(_))) => wait = RETRY,
                _ => tried = Some(Timestamp::now()),
            }
        }
    }
}

/// Whether no copy was taken since the local clock last showed `at`. One from
/// after `now` does not count: the clock was wrong.
fn due(now: &Zoned, at: Time, taken: Option<Timestamp>) -> bool {
    let on = |day: Date| day.to_datetime(at).to_zoned(now.time_zone().clone()).ok();
    let today = on(now.date()).filter(|time| time <= now);
    let last = today.or_else(|| on(now.date().yesterday().ok()?));
    let millis = |time: &Zoned| Timestamp(time.timestamp().as_millisecond());
    let made = |last| taken.is_some_and(|taken| (last..=millis(now)).contains(&taken));
    last.is_some_and(|last| !made(millis(&last)))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "test setup and assertions")]

    use jiff::civil::{date, time};
    use jiff::tz::TimeZone;

    use super::*;

    #[test]
    fn a_daily_time_gives_one_copy_also_when_it_was_missed_or_the_clock_moved() {
        let read = toml::from_str::<crate::config::DaemonConfig>;
        assert!(read("daily_copy = \"25:00\"").is_err());
        let at = read("daily_copy = \"02:30\"").unwrap().daily_copy.unwrap();
        // Summer time ends on 25 October: 02:30 comes two times.
        let zone = TimeZone::posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
        let clock = |day, hour, minute| {
            let time = date(2026, 10, day).at(hour, minute, 0, 0);
            time.to_zoned(zone.clone()).unwrap()
        };
        let taken = |time: Zoned| Some(Timestamp(time.timestamp().as_millisecond()));
        let noon = clock(24, 12, 0);
        assert!(due(&noon, at, None), "the first one");
        assert!(due(&noon, at, taken(clock(24, 2, 29))), "missed");
        assert!(!due(&noon, at, taken(clock(24, 2, 30))), "made");
        assert!(due(&noon, at, taken(clock(26, 0, 0))), "a wrong clock");
        let night = clock(24, 1, 0);
        assert!(!due(&night, at, taken(clock(23, 2, 31))), "before the time");
        assert!(due(&night, at, taken(clock(23, 2, 29))), "missed yesterday");
        let first = taken(clock(25, 2, 30));
        assert!(!due(&clock(25, 4, 0), at, first), "one of two 02:30");
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_copy_waits_until_the_daemon_has_settled() {
        let dir = tempfile::tempdir().unwrap();
        let config = fleet_store::StoreConfig::default();
        let store = Store::open(dir.path().join("fleet.db"), config).unwrap();
        let (began, stop) = (tokio::time::Instant::now(), CancellationToken::new());
        let daily = tokio::spawn(run(store.clone(), time(0, 0, 0, 0), stop.clone()));
        // Any state will do: a small disk refuses the copy.
        while store.copier().status() == fleet_core::store_copy::StoreCopy::default() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert!(began.elapsed() >= SETTLE, "{:?}", began.elapsed());
        stop.cancel();
        daily.await.unwrap();
        store.close().await.unwrap();
    }
}
