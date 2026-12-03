use std::cmp::Ordering;

use num_bigint::{BigInt, Sign};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NumberLimits {
    minimum: Option<Decimal>,
    maximum: Option<Decimal>,
    exclusive_minimum: Option<Decimal>,
    exclusive_maximum: Option<Decimal>,
    multiple_of: Option<Decimal>,
}

impl NumberLimits {
    pub(crate) fn allows(&self, wire: &str) -> bool {
        Decimal::parse(wire).is_some_and(|value| self.allows_decimal(&value))
    }

    pub(crate) fn allows_round_trip(&self, text: &str, wire: &str) -> bool {
        let (Some(answer), Some(encoded)) = (Decimal::parse(text), Decimal::parse(wire)) else {
            return false;
        };
        answer.compare(&encoded) == Ordering::Equal && self.allows_decimal(&answer)
    }

    fn allows_decimal(&self, value: &Decimal) -> bool {
        self.minimum
            .as_ref()
            .is_none_or(|min| value.compare(min) != Ordering::Less)
            && self
                .maximum
                .as_ref()
                .is_none_or(|max| value.compare(max) != Ordering::Greater)
            && self
                .exclusive_minimum
                .as_ref()
                .is_none_or(|min| value.compare(min) == Ordering::Greater)
            && self
                .exclusive_maximum
                .as_ref()
                .is_none_or(|max| value.compare(max) == Ordering::Less)
            && self
                .multiple_of
                .as_ref()
                .is_none_or(|factor| value.is_multiple_of(factor))
    }
}

/// A bounded decimal coefficient times ten to the power of `exponent`.
struct Decimal {
    coefficient: BigInt,
    exponent: i32,
}

impl Decimal {
    fn parse(number: &str) -> Option<Self> {
        if number.len() > 128 {
            return None;
        }
        let (mantissa, exponent) = match number.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
            None => (number, 0),
        };
        let (coefficient, exponent) = match mantissa.split_once('.') {
            Some((whole, fraction)) => (
                format!("{whole}{fraction}").parse().ok()?,
                exponent.checked_sub(i32::try_from(fraction.len()).ok()?)?,
            ),
            None => (mantissa.parse().ok()?, exponent),
        };
        (exponent.unsigned_abs() <= 1024).then_some(Self {
            coefficient,
            exponent,
        })
    }

    fn at(&self, exponent: i32) -> BigInt {
        &self.coefficient * BigInt::from(10).pow((self.exponent - exponent).unsigned_abs())
    }

    fn compare(&self, other: &Self) -> Ordering {
        let exponent = self.exponent.min(other.exponent);
        self.at(exponent).cmp(&other.at(exponent))
    }

    fn is_multiple_of(&self, factor: &Self) -> bool {
        if factor.coefficient.sign() != Sign::Plus {
            return false;
        }
        let exponent = self.exponent.min(factor.exponent);
        (self.at(exponent) % factor.at(exponent)).sign() == Sign::NoSign
    }
}

impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?;
        Self::parse(raw.get()).ok_or_else(|| serde::de::Error::custom("unsupported numeric bound"))
    }
}
