//! Process resource limits.

#[cfg(unix)]
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// Never ask for more descriptors than this, even if the hard limit allows
/// it: the kernel sizes per-process tables for the soft limit.
pub(crate) const NOFILE_CAP: u64 = 65_536;

/// macOS rejects `RLIMIT_NOFILE` soft limits above `OPEN_MAX` even when the
/// hard limit is "unlimited".
#[cfg(unix)]
const MACOS_OPEN_MAX: u64 = 10_240;

/// What [`raise_nofile`] ended up with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Nofile {
    /// Soft limit before.
    pub(crate) before: Option<u64>,
    /// Soft limit after (equal to `before` when nothing could be done).
    pub(crate) after: Option<u64>,
}

/// Raises the soft `RLIMIT_NOFILE` to `min(hard limit, cap)`.
///
/// 1,000s of sessions each hold pipes, sockets and log descriptors, and the
/// default soft limit (256 on macOS) is exhausted in the low hundreds. This
/// uses rustix's safe wrapper over `setrlimit`, so no `unsafe` is involved.
/// Failure is not fatal: the daemon still runs, with fewer sessions.
#[cfg(unix)]
pub(crate) fn raise_nofile(cap: u64) -> Nofile {
    let current = getrlimit(Resource::Nofile);
    let before = current.current;
    let hard = current.maximum.unwrap_or(u64::MAX);
    let mut target = hard.min(cap);
    if before.is_some_and(|soft| soft >= target) {
        return Nofile {
            before,
            after: before,
        };
    }
    loop {
        let wanted = Rlimit {
            current: Some(target),
            maximum: current.maximum,
        };
        match setrlimit(Resource::Nofile, wanted) {
            Ok(()) => {
                return Nofile {
                    before,
                    after: getrlimit(Resource::Nofile).current,
                };
            }
            Err(error) if cfg!(target_os = "macos") && target > MACOS_OPEN_MAX => {
                tracing::debug!(%error, target, "setrlimit refused; retrying with OPEN_MAX");
                target = MACOS_OPEN_MAX;
            }
            Err(error) => {
                tracing::warn!(%error, target, "could not raise RLIMIT_NOFILE");
                return Nofile {
                    before,
                    after: before,
                };
            }
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn raise_nofile(_cap: u64) -> Nofile {
    Nofile {
        before: None,
        after: None,
    }
}

#[cfg(all(unix, test))]
mod tests {
    use super::*;

    #[test]
    fn raising_never_lowers_the_limit() {
        let before = getrlimit(Resource::Nofile).current;
        let outcome = raise_nofile(NOFILE_CAP);
        assert!(outcome.after >= before, "{outcome:?}");
        // Idempotent.
        assert_eq!(raise_nofile(NOFILE_CAP).after, outcome.after);
    }
}
