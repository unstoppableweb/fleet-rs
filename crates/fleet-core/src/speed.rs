//! Per-session inference speed, independent of model and reasoning effort.

use serde::{Deserialize, Serialize};

/// Requested inference speed. Availability is advertised by the harness and
/// its account's model catalog; Claude speed support is deferred.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionSpeed {
    /// The regular service tier (also the default for older saved sessions).
    #[default]
    Normal,
    /// Priority inference.
    Fast,
    /// Available only when the account's selected model advertises it.
    Ultrafast,
}

impl SessionSpeed {
    /// Stable wire and CLI spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Fast => "fast",
            Self::Ultrafast => "ultrafast",
        }
    }
}
