//! When a scheduled send is due, as people write it: `--at` (RFC 3339, or a
//! local `HH:MM`) and `--in` (`90s`, `15m`, `2h`, `1d`), and due times shown in
//! local time. Shared by the CLI and the app so both accept exactly the same.

use fleet_core::Timestamp;
use jiff::Zoned;
use jiff::civil::Time;
use jiff::tz::{AmbiguousOffset, TimeZone};

/// The due time `text` names, from `now`: an RFC 3339 instant, or a local
/// wall-clock `HH:MM`, today, or tomorrow when that minute has passed. A
/// local time that does not exist (the hour a clock skips forward) is
/// refused; an ambiguous one (the hour it repeats) takes the earlier instant.
///
/// # Errors
///
/// A message for people saying what is accepted.
pub fn at(text: &str, now: &Zoned) -> Result<Timestamp, String> {
    let text = text.trim();
    if let Ok(instant) = text.parse::<jiff::Timestamp>() {
        return Ok(Timestamp(instant.as_millisecond()));
    }
    let clock = clock(text).ok_or_else(|| {
        format!("`{text}` is not a time: use HH:MM (local) or RFC 3339 (2026-11-10T09:00:00-05:00)")
    })?;
    let today = now.date();
    for day in [today, today.tomorrow().unwrap_or(today)] {
        let local = day.to_datetime(clock);
        let ambiguous = now.time_zone().to_ambiguous_timestamp(local);
        let instant = match ambiguous.offset() {
            // In the hour a clock repeats, `earlier` is the first instant.
            AmbiguousOffset::Unambiguous { .. } | AmbiguousOffset::Fold { .. } => {
                ambiguous.earlier().map_err(|e| e.to_string())?
            }
            // Today's skipped hour has gone by: tomorrow has the time.
            AmbiguousOffset::Gap { .. } if local < now.datetime() => continue,
            AmbiguousOffset::Gap { .. } => {
                return Err(format!(
                    "{text} does not exist on {day} here (the clock skips it); pick another time"
                ));
            }
        };
        if instant > now.timestamp() {
            return Ok(Timestamp(instant.as_millisecond()));
        }
    }
    Err(format!("{text} has passed"))
}

/// A wall-clock `HH:MM`: an hour of 0 to 23 and a minute of 0 to 59, each
/// one or two digits.
fn clock(text: &str) -> Option<Time> {
    let (hour, minute) = text.split_once(':')?;
    let field = |digits: &str| {
        ((1..=2).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit()))
            .then(|| digits.parse::<i8>().ok())
            .flatten()
    };
    Time::new(field(hour)?, field(minute)?, 0, 0).ok()
}

/// The due time `text` (`90s`, `15m`, `2h`, `1d`: a whole number and a unit)
/// after `now`.
///
/// # Errors
///
/// A message for people saying what is accepted.
pub fn after(text: &str, now: Timestamp) -> Result<Timestamp, String> {
    let text = text.trim();
    let bad = || format!("`{text}` is not a duration: use a number and s, m, h or d (15m, 2h)");
    let unit = text.chars().last().ok_or_else(bad)?;
    let n: i64 = text[..text.len() - unit.len_utf8()]
        .parse()
        .map_err(|_| bad())?;
    let secs = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => return Err(bad()),
    };
    if n <= 0 {
        return Err(bad());
    }
    n.checked_mul(secs * 1000)
        .and_then(|ms| now.as_millis().checked_add(ms))
        .map(Timestamp)
        .ok_or_else(bad)
}

/// [`at`] on this machine's clock and time zone.
///
/// # Errors
///
/// As [`at`].
pub fn at_local(text: &str) -> Result<Timestamp, String> {
    at(text, &Zoned::now())
}

/// `at` as an RFC 3339 time in this machine's local offset
/// (`2026-11-10T09:00:00-05:00`): what [`at`] reads back to the same instant
/// (to the second), for a field that shows a due time to edit.
#[must_use]
pub fn rfc3339(at: Timestamp) -> String {
    rfc3339_in(at, &TimeZone::system())
}

/// [`rfc3339`] in time zone `zone`; empty for an instant out of range.
fn rfc3339_in(at: Timestamp, zone: &TimeZone) -> String {
    zoned(at, zone).map_or_else(String::new, |t| {
        format!(
            "{}T{:02}:{:02}:{:02}{}",
            date(&t),
            t.hour(),
            t.minute(),
            t.second(),
            offset(&t)
        )
    })
}

/// `at` in this machine's local time, with its offset: `2026-11-10 09:00
/// -05:00`.
#[must_use]
pub fn local(at: Timestamp) -> String {
    local_in(at, &TimeZone::system())
}

/// [`local`] in time zone `zone`.
fn local_in(at: Timestamp, zone: &TimeZone) -> String {
    zoned(at, zone).map_or_else(
        || format!("{} ms", at.as_millis()),
        |t| {
            format!(
                "{} {:02}:{:02} {}",
                date(&t),
                t.hour(),
                t.minute(),
                offset(&t)
            )
        },
    )
}

/// `YYYY-MM-DD`, with a year below 0 as `-0001`: as chrono wrote it before
/// fleet moved to jiff.
fn date(t: &Zoned) -> String {
    let year = i32::from(t.year());
    let year = if year < 0 {
        format!("-{:04}", -year)
    } else {
        format!("{year:04}")
    };
    format!("{year}-{:02}-{:02}", t.month(), t.day())
}

/// `±HH:MM`, with the seconds that a historical local mean time has
/// rounded to the nearest minute (half a minute up): as chrono wrote it
/// before fleet moved to jiff.
fn offset(t: &Zoned) -> String {
    let seconds = t.offset().seconds();
    let sign = if seconds < 0 { '-' } else { '+' };
    let minutes = (seconds.unsigned_abs() + 30) / 60;
    format!("{sign}{:02}:{:02}", minutes / 60, minutes % 60)
}

fn zoned(at: Timestamp, zone: &TimeZone) -> Option<Zoned> {
    jiff::Timestamp::from_millisecond(at.as_millis())
        .ok()
        .map(|t| t.to_zoned(zone.clone()))
}
