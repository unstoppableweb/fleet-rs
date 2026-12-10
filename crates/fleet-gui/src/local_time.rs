//! Absolute local timestamps. No timers: a historical time never ages.

use fleet_core::Timestamp;

/// A timestamp in the user's locale, time zone and preferred hour cycle.
#[must_use]
pub fn format(at: Timestamp, full: bool) -> String {
    #[cfg(target_os = "macos")]
    #[expect(
        clippy::cast_precision_loss,
        reason = "Foundation accepts seconds as f64; contemporary millisecond timestamps fit its mantissa"
    )]
    {
        use objc2_foundation::{NSDate, NSDateFormatter, NSDateFormatterStyle};
        let formatter = NSDateFormatter::new();
        formatter.setTimeStyle(if full {
            NSDateFormatterStyle::LongStyle
        } else {
            NSDateFormatterStyle::ShortStyle
        });
        if full {
            formatter.setDateStyle(NSDateFormatterStyle::LongStyle);
        }
        formatter
            .stringFromDate(&NSDate::dateWithTimeIntervalSince1970(
                at.as_millis() as f64 / 1000.0,
            ))
            .to_string()
    }
    #[cfg(not(target_os = "macos"))]
    {
        // strftime's locale time representation honors the platform's hour cycle.
        // chrono uses the OS local time zone; no daemon-zone assumptions.
        use chrono::{Local, Locale, TimeZone as _};
        let locale = ["LC_ALL", "LC_TIME", "LANG"]
            .into_iter()
            .filter_map(|name| std::env::var(name).ok())
            .find(|s| !s.is_empty())
            .and_then(|s| Locale::try_from(s.split('.').next().unwrap_or("C")).ok())
            .unwrap_or(Locale::POSIX);
        Local
            .timestamp_millis_opt(at.as_millis())
            .single()
            .map_or_else(
                || crate::format::utc(at),
                |at| {
                    at.format_localized(if full { "%x %X %Z" } else { "%X" }, locale)
                        .to_string()
                },
            )
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;

    use super::format;

    #[test]
    fn formats_short_and_full_local_timestamps() {
        let at = Timestamp(1_700_000_000_000);
        let short = format(at, false);
        let full = format(at, true);
        assert!(
            !short.trim().is_empty(),
            "short timestamp should not be empty"
        );
        assert!(
            !full.trim().is_empty(),
            "full timestamp should not be empty"
        );
        assert!(full.len() >= short.len(), "{full:?} vs {short:?}");
    }
}
