//! Protocol version constants and range negotiation.

use serde::{Deserialize, Serialize};

/// The protocol version this build speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// The oldest protocol version this build still accepts.
pub const MIN_SUPPORTED: u32 = 1;

/// Inclusive range of protocol versions a peer supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProtocolRange {
    /// Oldest supported version.
    pub min: u32,
    /// Newest supported version.
    pub max: u32,
}

impl ProtocolRange {
    /// The range this build supports.
    pub const CURRENT: Self = Self {
        min: MIN_SUPPORTED,
        max: PROTOCOL_VERSION,
    };

    /// Whether `version` lies inside the range.
    #[must_use]
    pub const fn contains(&self, version: u32) -> bool {
        self.min <= version && version <= self.max
    }

    /// The highest version both ranges support, if any.
    #[must_use]
    pub const fn negotiate(&self, other: &Self) -> Option<u32> {
        let min = if self.min > other.min {
            self.min
        } else {
            other.min
        };
        let max = if self.max < other.max {
            self.max
        } else {
            other.max
        };
        if min <= max { Some(max) } else { None }
    }
}

impl Default for ProtocolRange {
    fn default() -> Self {
        Self::CURRENT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiates_highest_common_version() {
        let a = ProtocolRange { min: 1, max: 3 };
        let b = ProtocolRange { min: 2, max: 5 };
        assert_eq!(a.negotiate(&b), Some(3));
        assert_eq!(b.negotiate(&a), Some(3));
        assert_eq!(a.negotiate(&ProtocolRange { min: 4, max: 6 }), None);
        assert!(a.contains(1) && a.contains(3) && !a.contains(4));
    }

    #[test]
    fn current_range_contains_current_version() {
        assert!(ProtocolRange::CURRENT.contains(PROTOCOL_VERSION));
    }
}
