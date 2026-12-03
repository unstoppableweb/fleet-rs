//! Bounded reconnect delays (wire spec §2.10).

use std::time::Duration;

use ring::rand::{SecureRandom, SystemRandom};

const MIN_DELAY_NANOS: u64 = 500_000_000;
const MAX_DELAY_NANOS: u64 = 30_000_000_000;
const RANDOM_RANGE: u128 = 1_u128 << 32;

/// Returns an exponentially increasing reconnect delay with upper-half jitter.
///
/// Contested identities use the maximum base delay so concurrent holders do
/// not rapidly replace each other's relay sockets. If system randomness is
/// unavailable, the delay is the midpoint of the jitter interval.
pub(super) fn delay(attempt: u32, contested: bool) -> Duration {
    let mut bytes = [0; 4];
    let random = SystemRandom::new()
        .fill(&mut bytes)
        .ok()
        .map(|()| u32::from_be_bytes(bytes));
    delay_with_random(attempt, contested, random)
}

fn delay_with_random(attempt: u32, contested: bool, random: Option<u32>) -> Duration {
    let base = base_delay_nanos(attempt, contested);
    let half = base / 2;
    let jitter = match random {
        Some(random) => {
            let numerator = u128::from(half) * u128::from(random);
            u64::try_from(numerator / RANDOM_RANGE).unwrap_or(u64::MAX)
        }
        None => half / 2,
    };
    Duration::from_nanos(half.saturating_add(jitter))
}

fn base_delay_nanos(attempt: u32, contested: bool) -> u64 {
    if contested {
        return MAX_DELAY_NANOS;
    }

    let mut base = MIN_DELAY_NANOS;
    for _ in 0..attempt {
        if base >= MAX_DELAY_NANOS {
            break;
        }
        base = (base * 3 / 2).min(MAX_DELAY_NANOS);
    }
    base
}
