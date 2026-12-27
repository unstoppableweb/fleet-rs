//! The state of the daily copy that the daemon makes of its own store.

use serde::{Deserialize, Serialize};

use crate::Timestamp;

/// Payload of `store_copy` in the daemon's status.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StoreCopy {
    /// The finished copy. `None`, like the next two, while there is none.
    pub path: Option<String>,
    /// The copy shows the store at this time.
    pub taken_at: Option<Timestamp>,
    pub bytes: Option<u64>,
    /// Why the last copy since the daemon started was refused or ended early.
    pub failed: Option<String>,
    pub failed_at: Option<Timestamp>,
}
