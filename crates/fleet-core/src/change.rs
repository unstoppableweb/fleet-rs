//! A requested change to an optional setting.
//!
//! "Leave it", "go back to the default" and "set it to this" are three
//! different requests for a setting that can also be unset. `Option<T>` has
//! room for two of them and `Option<Option<T>>` is a trap, so a request names
//! all three.
//!
//! On the wire the field is **absent** for [`Change::Keep`], `null` for
//! [`Change::Reset`] and the value itself for [`Change::Set`], so a client that
//! predates the field and one that sends only what it changes both read right.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// What to do with an optional setting.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Change<T> {
    /// Leave it as it is.
    #[default]
    Keep,
    /// Back to the default (unset).
    Reset,
    /// Set it.
    Set(T),
}

impl<T> Change<T> {
    /// Whether this leaves the setting alone (what serde skips).
    #[must_use]
    pub const fn is_keep(&self) -> bool {
        matches!(self, Self::Keep)
    }

    /// `Set(v)` for a value, `Reset` for none: a choice that is made, as
    /// opposed to one that is not.
    #[must_use]
    pub fn of(value: Option<T>) -> Self {
        value.map_or(Self::Reset, Self::Set)
    }

    /// The value, if this sets one.
    #[must_use]
    pub const fn value(&self) -> Option<&T> {
        match self {
            Self::Set(v) => Some(v),
            Self::Keep | Self::Reset => None,
        }
    }

    /// Converts the value with `f`.
    #[must_use]
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Change<U> {
        match self {
            Self::Keep => Change::Keep,
            Self::Reset => Change::Reset,
            Self::Set(v) => Change::Set(f(v)),
        }
    }
}

impl<T: Clone + PartialEq> Change<T> {
    /// Applies this to `current`; whether that changed it.
    pub fn apply_to(&self, current: &mut Option<T>) -> bool {
        match self {
            Self::Keep => false,
            Self::Reset => current.take().is_some(),
            Self::Set(v) if current.as_ref() == Some(v) => false,
            Self::Set(v) => {
                *current = Some(v.clone());
                true
            }
        }
    }
}

impl<T: Serialize> Serialize for Change<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            // A field that is skipped when `Keep` is never serialized as one;
            // `null` is the honest fallback for a caller that does not skip.
            Self::Keep | Self::Reset => serializer.serialize_none(),
            Self::Set(v) => v.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Change<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Option::<T>::deserialize(deserializer).map(Self::of)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Params {
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        model: Change<String>,
    }

    #[test]
    fn absent_null_and_a_value_are_three_requests_in_both_codecs() {
        for (change, json) in [
            (Change::Keep, "{}"),
            (Change::Reset, r#"{"model":null}"#),
            (Change::Set("opus".to_owned()), r#"{"model":"opus"}"#),
        ] {
            let params = Params { model: change };
            assert_eq!(serde_json::to_string(&params).unwrap(), json);
            assert_eq!(serde_json::from_str::<Params>(json).unwrap(), params);
            let packed = rmp_serde::to_vec_named(&params).unwrap();
            assert_eq!(rmp_serde::from_slice::<Params>(&packed).unwrap(), params);
        }
    }

    #[test]
    fn applying_reports_whether_anything_changed() {
        let mut current = Some("a".to_owned());
        assert!(!Change::Keep.apply_to(&mut current));
        assert!(!Change::Set("a".to_owned()).apply_to(&mut current));
        assert!(Change::Set("b".to_owned()).apply_to(&mut current));
        assert_eq!(current.as_deref(), Some("b"));
        assert!(Change::<String>::Reset.apply_to(&mut current));
        assert_eq!(current, None);
        assert!(!Change::<String>::Reset.apply_to(&mut current));
    }
}
