//! GitHub's UTC second-resolution RFC 3339 subset, without another dependency.
use fleet_core::Timestamp;

pub(crate) fn parse(value: &str) -> Option<Timestamp> {
    let bytes = value.as_bytes();
    if bytes.len() != 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'Z'
    {
        return None;
    }
    let number = |range: std::ops::Range<usize>| -> Option<i64> {
        bytes[range].iter().try_fold(0_i64, |n, b| {
            b.is_ascii_digit().then(|| n * 10 + i64::from(b - b'0'))
        })
    };
    let year = number(0..4)?;
    let month = number(5..7)?;
    let day = number(8..10)?;
    let hour = number(11..13)?;
    let minute = number(14..16)?;
    let second = number(17..19)?;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if day < 1 || day > days_in_month || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    // Count Gregorian days before this date; the year is four decimal digits.
    let prior_year = year - 1;
    let before_year = 365 * prior_year + prior_year.div_euclid(4) - prior_year.div_euclid(100)
        + prior_year.div_euclid(400);
    let before_month: i64 = (1..month)
        .map(|m| match m {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            2 if leap => 29,
            2 => 28,
            _ => 30,
        })
        .sum();
    let days = before_year + before_month + day - 1 - 719_162;
    Some(Timestamp(
        ((days * 24 + hour) * 60 * 60 + minute * 60 + second) * 1000,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn utc_dates() {
        for (input, expected) in [
            ("1970-01-01T00:00:00Z", 0),
            ("2000-02-29T12:34:56Z", 951_827_696_000),
            ("2024-01-01T00:00:00Z", 1_704_067_200_000),
            ("1969-12-31T23:59:59Z", -1000),
        ] {
            assert_eq!(parse(input), Some(Timestamp(expected)), "{input}");
        }
        for input in [
            "2023-02-29T00:00:00Z",
            "1900-02-29T00:00:00Z",
            "2024-04-31T00:00:00Z",
            "2024-00-01T00:00:00Z",
            "2024-01-00T00:00:00Z",
            "2024-01-01T24:00:00Z",
            "2024-01-01T00:60:00Z",
            "2024-01-01T00:00:60Z",
            "2024-01-01T00:00:00+00:00",
            "2024-01-01T00:00:00.123Z",
            "é000-01-01T00:00:00Z",
        ] {
            assert_eq!(parse(input), None, "{input}");
        }
    }
}
