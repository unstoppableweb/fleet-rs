//! Bounded session metadata shared by requests, rows, and history.

use std::{collections::BTreeMap, fmt};

use compact_str::CompactString;
use serde::{Deserialize, Deserializer, Serialize, de};

const MAX_KEYS: usize = 4;
const MAX_VALUE_BYTES: usize = 128;
const MAX_TOTAL_BYTES: usize = 512;

/// Validated session labels. Serializes as a map with stable key order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct SessionLabels(BTreeMap<CompactString, CompactString>);

impl SessionLabels {
    /// Whether the map contains no labels.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Reads a label by key.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(CompactString::as_str)
    }

    /// The sum of the value lengths in bytes.
    #[must_use]
    pub fn value_bytes(&self) -> usize {
        self.0.values().map(CompactString::len).sum()
    }
}

/// A session label map did not meet the wire limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SessionLabelError {
    /// Only the four defined keys are allowed.
    #[error("session label key must be task, role, phase, or group")]
    Key,
    /// A value did not meet the character or length limit.
    #[error("session label value must have 1 to 128 characters from [A-Za-z0-9._:/#-]")]
    Value,
    /// The map has too many keys.
    #[error("session labels can have at most four keys")]
    Count,
    /// The values are too large in total.
    #[error("session labels can have at most 512 value bytes")]
    Bytes,
    /// The wire map repeats a key.
    #[error("duplicate session label key")]
    Duplicate,
}

impl TryFrom<BTreeMap<CompactString, CompactString>> for SessionLabels {
    type Error = SessionLabelError;

    fn try_from(values: BTreeMap<CompactString, CompactString>) -> Result<Self, Self::Error> {
        let labels = Self(values);
        if labels.0.len() > MAX_KEYS {
            return Err(SessionLabelError::Count);
        }
        if labels.value_bytes() > MAX_TOTAL_BYTES {
            return Err(SessionLabelError::Bytes);
        }
        for (key, value) in &labels.0 {
            if !matches!(key.as_str(), "task" | "role" | "phase" | "group") {
                return Err(SessionLabelError::Key);
            }
            if !(1..=MAX_VALUE_BYTES).contains(&value.len())
                || !value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._:/#-".contains(&byte))
            {
                return Err(SessionLabelError::Value);
            }
        }
        Ok(labels)
    }
}

impl<'de> Deserialize<'de> for SessionLabels {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LabelsVisitor;

        impl<'de> de::Visitor<'de> for LabelsVisitor {
            type Value = SessionLabels;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a session label map")
            }

            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut values = BTreeMap::new();
                while let Some((key, value)) = map.next_entry()? {
                    if values.insert(key, value).is_some() {
                        return Err(de::Error::custom(SessionLabelError::Duplicate));
                    }
                    if values.len() > MAX_KEYS {
                        return Err(de::Error::custom(SessionLabelError::Count));
                    }
                }
                Self::Value::try_from(values).map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_map(LabelsVisitor)
    }
}
