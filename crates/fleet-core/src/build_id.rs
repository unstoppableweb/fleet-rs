//! The build identity of this binary, and how peers compare theirs.
//!
//! Every fleet crate shares one version number, so two binaries from
//! different commits report the same `version`. The build id tells them
//! apart: the daemon announces it in its `Welcome`, and a client that finds
//! a different one knows it is talking to a daemon it did not ship with
//! (typically one that was left running while the binaries were rebuilt).
//! The binary entrypoints compute their identity and pass it to libraries at runtime.

/// What a build without a findable commit calls itself.
pub const UNKNOWN: &str = "unknown";

/// How a daemon's build relates to the client's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildMatch {
    /// The same build: nothing to say.
    Same,
    /// A different build.
    Differs,
    /// The daemon announced no build id: it predates the field, so it is older
    /// than any client that has one.
    DaemonPredates,
    /// One side does not know its build (built outside a checkout): no
    /// comparison is possible, so none is made.
    Unknown,
}

impl BuildMatch {
    /// Whether the daemon is, or may be, a different build than the client.
    #[must_use]
    pub const fn is_stale(self) -> bool {
        matches!(self, Self::Differs | Self::DaemonPredates)
    }
}

/// Compares the daemon's announced build id with `mine`.
#[must_use]
pub fn compare(mine: &str, daemon: Option<&str>) -> BuildMatch {
    match daemon {
        _ if mine == UNKNOWN => BuildMatch::Unknown,
        None => BuildMatch::DaemonPredates,
        Some(theirs) if theirs == UNKNOWN => BuildMatch::Unknown,
        Some(theirs) if theirs == mine => BuildMatch::Same,
        Some(_) => BuildMatch::Differs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_build_is_not_stale_and_a_different_or_missing_one_is() {
        assert_eq!(compare("abc", Some("abc")), BuildMatch::Same);
        assert_eq!(compare("abc", Some("def")), BuildMatch::Differs);
        assert_eq!(compare("abc", Some("abc-dirty")), BuildMatch::Differs);
        assert_eq!(compare("abc", None), BuildMatch::DaemonPredates);
        assert!(BuildMatch::Differs.is_stale() && BuildMatch::DaemonPredates.is_stale());
        assert!(!BuildMatch::Same.is_stale());
    }

    #[test]
    fn a_build_that_does_not_know_itself_never_claims_the_other_is_stale() {
        assert_eq!(compare(UNKNOWN, Some("abc")), BuildMatch::Unknown);
        assert_eq!(compare(UNKNOWN, None), BuildMatch::Unknown);
        assert_eq!(compare("abc", Some(UNKNOWN)), BuildMatch::Unknown);
        assert!(!BuildMatch::Unknown.is_stale());
    }
}
