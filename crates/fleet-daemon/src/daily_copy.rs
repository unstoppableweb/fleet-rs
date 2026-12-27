//! Makes the daily copy of the store (`[daemon] daily_copy`, ARCHITECTURE §5).

use std::time::Duration;

use fleet_core::Timestamp;
use fleet_store::{Store, StoreError};
use jiff::Zoned;
use jiff::civil::Time;
use tokio_util::sync::CancellationToken;

use crate::error::{ServiceError, ServiceResult};

/// After its start the daemon opens sessions and needs the disk.
const SETTLE: Duration = Duration::from_mins(30);
/// After a full disk or a large log: these can go away in the same day.
const RETRY: Duration = Duration::from_hours(6);

/// The wall clock decides, because timers stand still while the computer sleeps.
pub(crate) async fn run(store: Store, at: Time, shutdown: CancellationToken) {
    let (mut wait, mut tried) = (SETTLE, None);
    while let Some(()) = shutdown.run_until_cancelled(tokio::time::sleep(wait)).await {
        wait = Duration::from_mins(1);
        if due(&Zoned::now(), at, [store.copier().status().taken_at, tried]) {
            let store = store.clone();
            match tokio::task::spawn_blocking(move || store.copier().copy(|| ())).await {
                Ok(Err(StoreError::CopyRuns)) => {}
                Ok(Err(StoreError::Refused(_) | StoreError::DiskFull(_))) => wait = RETRY,
                _ => tried = Some(Timestamp::now()),
            }
        }
    }
}

/// Starts the copy that the person asks for, and returns when it runs. `up` is
/// the time since the start of the daemon.
pub(crate) async fn ask(store: Store, up: Duration) -> ServiceResult<()> {
    if up < SETTLE {
        let text = "fleetd makes no copy in the first 30 minutes after its start";
        return Err(ServiceError::conflict(text));
    }
    let (tell, mut runs) = tokio::sync::mpsc::channel(1);
    let look = move || tell.try_send(()).unwrap_or_default();
    let copy = tokio::task::spawn_blocking(move || store.copier().copy(look));
    if runs.recv().await.is_none() {
        let made = copy
            .await
            .unwrap_or_else(|e| Err(StoreError::ReadTask(e.to_string())));
        made.map_err(|e| ServiceError::conflict(e.to_string()))?;
    }
    Ok(())
}

/// Whether today's `at` has passed with no copy or try since then. One from after
/// `now` does not count: the clock was wrong.
fn due(now: &Zoned, at: Time, made: [Option<Timestamp>; 2]) -> bool {
    let set = now.date().to_datetime(at).to_zoned(now.time_zone().clone());
    let millis = |time: &Zoned| Timestamp(time.timestamp().as_millisecond());
    let since = |set: &Zoned| millis(set)..=millis(now);
    set.is_ok_and(|set| set <= *now && !made.iter().flatten().any(|at| since(&set).contains(at)))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "test setup and assertions")]

    use jiff::civil::{date, time};
    use jiff::tz::TimeZone;

    use super::*;

    /// October 2026 in a zone where 02:30 comes two times on the 25th.
    fn clock(day: i8, hour: i8, minute: i8) -> Zoned {
        let zone = TimeZone::posix("CET-1CEST,M3.5.0,M10.5.0/3").unwrap();
        let time = date(2026, 10, day).at(hour, minute, 0, 0);
        time.to_zoned(zone).unwrap()
    }

    fn stamp(time: &Zoned) -> Timestamp {
        Timestamp(time.timestamp().as_millisecond())
    }

    /// The copies that a daemon makes which is awake from `now` to `end`.
    fn copies(at: Time, last: &Zoned, mut now: Zoned, end: &Zoned) -> Vec<String> {
        let (mut taken, mut made) = (Some(stamp(last)), Vec::new());
        while now <= *end {
            if due(&now, at, [taken, None]) {
                made.push(now.strftime("%d %H:%M").to_string());
                taken = Some(stamp(&now));
            }
            now = now.checked_add(jiff::Span::new().minutes(1)).unwrap();
        }
        made
    }

    #[test]
    fn a_copy_missed_yesterday_and_the_one_of_today_are_one() {
        let (noon, last) = (time(12, 0, 0, 0), clock(20, 12, 0));
        let made = copies(noon, &last, clock(22, 11, 31), &clock(23, 23, 59));
        assert_eq!(made, ["22 12:00", "23 12:00"]);
    }

    #[test]
    fn a_sleep_of_three_days_gives_one_copy() {
        let (noon, last) = (time(12, 0, 0, 0), clock(20, 12, 0));
        let made = copies(noon, &last, clock(23, 9, 0), &clock(24, 11, 59));
        assert_eq!(made, ["23 12:00"], "up before the time");
        let made = copies(noon, &last, clock(23, 13, 0), &clock(24, 11, 59));
        assert_eq!(made, ["23 13:00"], "up after it");
    }

    #[test]
    fn a_daily_time_holds_when_the_clock_moves() {
        let read = toml::from_str::<crate::config::DaemonConfig>;
        assert!(read("daily_copy = \"25:00\"").is_err());
        let at = read("daily_copy = \"02:30\"").unwrap().daily_copy.unwrap();
        let made = copies(at, &clock(24, 2, 30), clock(24, 2, 31), &clock(26, 2, 30));
        assert_eq!(made, ["25 02:30", "26 02:30"]);
        let (now, later) = (clock(24, 12, 0), Some(stamp(&clock(26, 0, 0))));
        assert!(due(&now, at, [None, None]), "the first one");
        assert!(due(&now, at, [later, None]), "a file from a wrong clock");
        assert!(
            !due(&now, at, [later, Some(stamp(&now))]),
            "it hides no try"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_copy_waits_until_the_daemon_has_settled() {
        let dir = tempfile::tempdir().unwrap();
        let config = fleet_store::StoreConfig::default();
        let store = Store::open(dir.path().join("fleet.db"), config).unwrap();
        let (began, stop) = (tokio::time::Instant::now(), CancellationToken::new());
        let daily = tokio::spawn(run(store.clone(), time(0, 0, 0, 0), stop.clone()));
        changed(&store).await;
        assert!(began.elapsed() >= SETTLE, "{:?}", began.elapsed());
        stop.cancel();
        daily.await.unwrap();
        store.close().await.unwrap();
    }

    /// Waits for any new state: a small disk refuses the copy.
    async fn changed(store: &Store) {
        let (old, began) = (store.copier().status(), tokio::time::Instant::now());
        while store.copier().status() == old {
            assert!(began.elapsed() < SETTLE * 4, "nothing new in two hours");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_daily_try_that_meets_a_running_copy_looks_again_after_a_minute() {
        let dir = tempfile::tempdir().unwrap();
        let config = fleet_store::StoreConfig::default();
        let store = Store::open(dir.path().join("fleet.db"), config).unwrap();
        let both = std::sync::Arc::new(std::sync::Barrier::new(2));
        let (person, end) = (store.clone(), std::sync::Arc::clone(&both));
        let copy = move || {
            end.wait(); // it runs
            end.wait(); // it fails
            Err(StoreError::Full)
        };
        let person = std::thread::spawn(move || person.copier().alone(copy));
        both.wait();
        let (midnight, stop) = (time(0, 0, 0, 0), CancellationToken::new());
        tokio::spawn(run(store.clone(), midnight, stop));
        tokio::time::sleep(SETTLE + Duration::from_secs(30)).await;
        assert_eq!(store.copier().status().failed, None, "no failure");
        both.wait();
        person.join().unwrap().unwrap_err();
        changed(&store).await;
        store.close().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_person_starts_a_copy_but_not_right_after_a_start() {
        let dir = tempfile::tempdir().unwrap();
        let config = fleet_store::StoreConfig::default();
        let store = Store::open(dir.path().join("fleet.db"), config).unwrap();
        let early = ask(store.clone(), SETTLE / 2).await.unwrap_err();
        assert!(
            early.message.contains("30 minutes after its start"),
            "{early:?}"
        );
        assert_eq!(store.copier().status().failed, None, "not a failure");

        let copies = dir.path().join("copies");
        match ask(store.clone(), SETTLE).await {
            // The folder is made before the answer.
            Ok(()) => assert!(copies.is_dir()),
            // A small disk refuses the copy: the request came to the limits.
            Err(error) => assert!(error.message.contains("a copy needs"), "{error:?}"),
        }
        store.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&copies);

        // A failure that each machine has: a link in place of the folder.
        let store = Store::open(
            dir.path().join("fleet.db"),
            fleet_store::StoreConfig::default(),
        );
        let store = store.unwrap();
        std::os::unix::fs::symlink(dir.path(), &copies).unwrap();
        for time in ["first", "again at once"] {
            let failed = ask(store.clone(), SETTLE).await.unwrap_err();
            assert!(failed.message.contains("no link"), "{time}: {failed:?}");
        }
        store.close().await.unwrap();
    }
}
