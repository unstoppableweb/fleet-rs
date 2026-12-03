//! Bounded V8 value serialization for the remote-control wire format.
//!
//! The writer emits format version 15 and the JSON-like value subset. The
//! reader accepts versions 13 through 16 and returns an owned tree. V8 object
//! references are expanded as copies; cycles and expansions over the explicit
//! reader limits are rejected. Wire semantics follow Canopy's relay codec.
//! Reads are capped at
//! 64 MiB of input, 64 MiB of expanded payload, 250,000 produced nodes, and
//! 1,024 levels of nesting. Writes are capped at 256 MiB and 1,024 levels.

mod read;
mod write;

#[cfg(test)]
mod tests;

/// The element type of a read-only V8 typed-array view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedArrayKind {
    /// `Int8Array`.
    Int8,
    /// `Uint8Array`.
    Uint8,
    /// `Uint8ClampedArray`.
    Uint8Clamped,
    /// `Int16Array`.
    Int16,
    /// `Uint16Array`.
    Uint16,
    /// `Int32Array`.
    Int32,
    /// `Uint32Array`.
    Uint32,
    /// `Float16Array`.
    Float16,
    /// `Float32Array`.
    Float32,
    /// `Float64Array`.
    Float64,
    /// `BigInt64Array`.
    BigInt64,
    /// `BigUint64Array`.
    BigUint64,
    /// `DataView`.
    DataView,
}

/// A normalized `BigInt` sign and little-endian magnitude.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigIntValue {
    /// Whether the represented integer is negative. Zero is never negative.
    pub negative: bool,
    /// Little-endian magnitude bytes, with trailing zero bytes removed.
    pub magnitude_le: Vec<u8>,
}

/// A JavaScript value as the codec models it.
///
/// The JSON-like variants (`Undefined` to `Object`) are the values fleet
/// writes. All variants after `Object` are read-only representations of V8
/// values outside that subset. Code outside this module must not match on
/// `Value` exhaustively: the reader may add more read-only variants.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// `undefined`.
    Undefined,
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// A JS number: V8 int32, uint32 and double all read as this.
    Number(f64),
    /// A string. Lone UTF-16 surrogates read as U+FFFD.
    String(String),
    /// A `Uint8Array`, `Uint8ClampedArray` or Node `Buffer`; written as a
    /// `Uint8Array` host object (type 1).
    Bytes(Vec<u8>),
    /// An array; holes read as `Undefined`.
    Array(Vec<Value>),
    /// A plain object, keys in insertion order.
    Object(Vec<(String, Value)>),
    /// A read-only `ArrayBuffer`, including the maximum length of a resizable
    /// buffer when V8 supplied one.
    ArrayBuffer {
        /// The backing bytes.
        bytes: Vec<u8>,
        /// `None` for a fixed buffer, otherwise the declared maximum length.
        max_byte_length: Option<usize>,
    },
    /// A read-only typed-array or `DataView` value.
    ///
    /// `bytes` contains only the view's bytes. `byte_offset` and the backing
    /// lengths describe its position in the source buffer; the owned value
    /// does not preserve aliasing between views.
    TypedArray {
        /// Concrete element kind or `DataView`.
        kind: TypedArrayKind,
        /// Bytes in the view, in wire order.
        bytes: Vec<u8>,
        /// Byte offset in the original backing buffer.
        byte_offset: usize,
        /// Length of the original backing buffer.
        backing_byte_length: usize,
        /// `None` for fixed backing storage, otherwise its maximum length.
        max_byte_length: Option<usize>,
        /// Whether the source view tracked the backing buffer's current length.
        length_tracking: bool,
    },
    /// A read-only JavaScript `Date` value in milliseconds since the epoch.
    Date(f64),
    /// A read-only regular expression. Flags use JavaScript's canonical order.
    RegExp {
        /// Pattern source.
        source: String,
        /// Supported flags in `d`, `g`, `i`, `m`, `s`, `u`, `v`, `y` order.
        flags: String,
    },
    /// A read-only `Map`, preserving insertion order.
    Map(Vec<(Value, Value)>),
    /// A read-only `Set`, preserving iteration order.
    Set(Vec<Value>),
    /// A read-only `BigInt` primitive.
    BigInt(BigIntValue),
    /// A read-only boxed Boolean.
    BooleanObject(bool),
    /// A read-only boxed Number.
    NumberObject(f64),
    /// A read-only boxed String.
    StringObject(String),
    /// A read-only boxed `BigInt`.
    BigIntObject(BigIntValue),
    /// A read-only JavaScript Error and its serialized own data.
    Error {
        /// Error constructor name (`Error`, `TypeError`, and so on).
        name: String,
        /// Optional serialized message.
        message: Option<String>,
        /// Optional serialized stack string.
        stack: Option<String>,
        /// Optional serialized cause.
        cause: Option<Box<Value>>,
    },
    /// A read-only array with named properties that the core array variant
    /// cannot express. `to_json` follows `JSON.stringify` and ignores them.
    ArrayWithProperties {
        /// Positional items, with holes represented as `Undefined`.
        items: Vec<Value>,
        /// Non-index own properties, in wire order.
        properties: Vec<(String, Value)>,
    },
}

/// Why a value could not be read or written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodecError {
    /// The bytes are not a well-formed serialization (Canopy's `malformed`).
    #[error("malformed V8 serialization")]
    Malformed,
    /// The first byte is not the V8 marker, or the marker names a version outside 13 to 16.
    #[error("unsupported V8 serialization version {0}")]
    UnsupportedVersion(u32),
    /// A tag or tagged feature the reader does not support.
    #[error("unsupported V8 tag 0x{0:02x}")]
    UnsupportedTag(u8),
    /// A read-only value cannot be written by the JSON-subset writer.
    #[error("value is outside the writable V8 JSON subset")]
    UnsupportedValue,
    /// A V8 reference points to an object that is still being decoded.
    #[error("cyclic V8 references cannot be represented as an owned tree")]
    Cycle,
    /// An input or declared size exceeds the codec's hard byte bounds.
    #[error("V8 serialization exceeds a byte bound")]
    Bounds,
    /// A nested value exceeds the codec's maximum depth.
    #[error("V8 serialization exceeds the depth limit")]
    DepthLimit,
    /// An expanded value exceeds the codec's node or cloned-payload bound, or
    /// the caller's retained-size limit or budget.
    #[error("V8 serialization exceeds the expanded node limit")]
    NodeLimit,
}

/// Serializes a value using V8 format version 15.
///
/// Output is limited to 256 MiB and 1,024 levels of nesting.
pub fn write(value: &Value) -> Result<Vec<u8>, CodecError> {
    write::write(value)
}

/// Deserializes versions 13 through 16 within the reader bounds.
///
/// Input is limited to 64 MiB; reference expansion is limited to 64 MiB and
/// 250,000 produced nodes. Nesting is limited to 1,024 levels.
pub fn read(bytes: &[u8]) -> Result<Value, CodecError> {
    read::read(bytes)
}

/// Like [`read`], and also refuses (with [`CodecError::NodeLimit`], before
/// materializing anything) a value whose retained size exceeds
/// `max_retained`. Returns the value and that size: its payload bytes plus
/// [`RETAINED_BYTES_PER_NODE`] per node.
pub fn read_bounded(bytes: &[u8], max_retained: usize) -> Result<(Value, usize), CodecError> {
    read::read_bounded(bytes, max_retained)
}

/// Like [`read`], charging a memory budget as it goes: `reserve` is asked for
/// bytes before each allocation the reader makes (payload copies, node
/// slots, item lists) and for the value's retained size (as [`read_bounded`]
/// counts it) before materializing. A refusal is [`CodecError::NodeLimit`].
/// What the parse held is freed when it returns, so the caller can shrink its
/// charge to the retained size.
pub fn read_reserving(
    bytes: &[u8],
    reserve: &mut dyn FnMut(usize) -> bool,
) -> Result<(Value, usize), CodecError> {
    read::read_reserving(bytes, usize::MAX, reserve)
}

/// The per-node overhead [`read_bounded`] counts beyond payload bytes.
pub const RETAINED_BYTES_PER_NODE: usize = read::NODE_BYTES;

impl Value {
    /// Builds an object from `(key, value)` pairs, in order.
    pub fn object<K: Into<String>>(entries: impl IntoIterator<Item = (K, Value)>) -> Self {
        Self::Object(entries.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }

    /// The value of an object's own key (the first, if repeated).
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Self::Object(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// The string, if this is one.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// The number, if this is one.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(n) => Some(*n),
            _ => None,
        }
    }

    /// The boolean, if this is one.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Converts to JSON using the JSON.stringify mapping for the core values.
    ///
    /// Top-level `Undefined` becomes `null` for this API, array `Undefined`
    /// becomes `null`, and object `Undefined` properties are omitted.
    /// Non-finite numbers become `null`, and bytes become arrays of numbers.
    /// Dates become ISO strings or `null`; boxed primitives become their
    /// primitive JSON values; arrays ignore named properties; `Map`, `Set`,
    /// `ArrayBuffer`, `RegExp` and `Error` become empty objects. `BigInt` values
    /// become signed hexadecimal strings because JSON has no exact integer
    /// representation and `serde_json::Value` cannot represent
    /// `JSON.stringify`'s `BigInt` exception. Typed views become objects whose
    /// numeric keys hold their elements; `BigInt` view elements become decimal
    /// strings, and `DataView` values become empty objects.
    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as J;
        match self {
            Self::Undefined | Self::Null => J::Null,
            Self::Bool(b) | Self::BooleanObject(b) => J::Bool(*b),
            Self::Number(n) | Self::NumberObject(n) => number_to_json(*n),
            Self::String(s) | Self::StringObject(s) => J::String(s.clone()),
            Self::Bytes(bytes) => J::Array(bytes.iter().map(|b| J::from(*b)).collect()),
            Self::Array(items) | Self::ArrayWithProperties { items, .. } => {
                J::Array(items.iter().map(Self::to_json).collect())
            }
            Self::Object(entries) => J::Object(
                entries
                    .iter()
                    .filter(|(_, v)| !matches!(v, Self::Undefined))
                    .map(|(k, v)| (k.clone(), v.to_json()))
                    .collect(),
            ),
            Self::ArrayBuffer { .. }
            | Self::RegExp { .. }
            | Self::Map(_)
            | Self::Set(_)
            | Self::Error { .. } => J::Object(serde_json::Map::new()),
            Self::TypedArray { kind, bytes, .. } => typed_array_to_json(*kind, bytes),
            Self::Date(milliseconds) => date_to_json(*milliseconds),
            Self::BigInt(value) | Self::BigIntObject(value) => J::String(bigint_to_hex(value)),
        }
    }
}

/// The largest integer a JS number holds exactly.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

#[expect(
    clippy::cast_possible_truncation,
    reason = "integral and within ±2^53, so exact"
)]
fn number_to_json(n: f64) -> serde_json::Value {
    if !n.is_finite() {
        serde_json::Value::Null
    } else if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER {
        serde_json::Value::from(n as i64)
    } else {
        serde_json::Number::from_f64(n).map_or(serde_json::Value::Null, serde_json::Value::Number)
    }
}

fn bigint_to_hex(value: &BigIntValue) -> String {
    let Some(last_nonzero) = value.magnitude_le.iter().rposition(|byte| *byte != 0) else {
        return "0x0".to_owned();
    };
    let mut output =
        String::with_capacity(2 + (last_nonzero + 1) * 2 + usize::from(value.negative));
    if value.negative {
        output.push('-');
    }
    output.push_str("0x");
    for (index, byte) in value.magnitude_le[..=last_nonzero].iter().rev().enumerate() {
        use std::fmt::Write as _;
        if index == 0 {
            let _ = write!(output, "{byte:x}");
        } else {
            let _ = write!(output, "{byte:02x}");
        }
    }
    output
}

fn typed_array_to_json(kind: TypedArrayKind, bytes: &[u8]) -> serde_json::Value {
    use serde_json::Value as J;
    let width = typed_array_width(kind);
    if kind == TypedArrayKind::DataView || width == 0 || !bytes.len().is_multiple_of(width) {
        return J::Object(serde_json::Map::new());
    }
    let mut entries = serde_json::Map::new();
    for (index, element) in bytes.chunks_exact(width).enumerate() {
        let value = match kind {
            TypedArrayKind::Int8 => number_to_json(f64::from(i8::from_le_bytes([element[0]]))),
            TypedArrayKind::Uint8 | TypedArrayKind::Uint8Clamped => J::from(element[0]),
            TypedArrayKind::Int16 => {
                number_to_json(f64::from(i16::from_le_bytes([element[0], element[1]])))
            }
            TypedArrayKind::Uint16 => J::from(u16::from_le_bytes([element[0], element[1]])),
            TypedArrayKind::Int32 => number_to_json(f64::from(i32::from_le_bytes([
                element[0], element[1], element[2], element[3],
            ]))),
            TypedArrayKind::Uint32 => J::from(u32::from_le_bytes([
                element[0], element[1], element[2], element[3],
            ])),
            TypedArrayKind::Float16 => number_to_json(f64::from(f16_to_f32(u16::from_le_bytes([
                element[0], element[1],
            ])))),
            TypedArrayKind::Float32 => number_to_json(f64::from(f32::from_le_bytes([
                element[0], element[1], element[2], element[3],
            ]))),
            TypedArrayKind::Float64 => number_to_json(f64::from_le_bytes([
                element[0], element[1], element[2], element[3], element[4], element[5], element[6],
                element[7],
            ])),
            TypedArrayKind::BigInt64 => J::String(
                i64::from_le_bytes([
                    element[0], element[1], element[2], element[3], element[4], element[5],
                    element[6], element[7],
                ])
                .to_string(),
            ),
            TypedArrayKind::BigUint64 => J::String(
                u64::from_le_bytes([
                    element[0], element[1], element[2], element[3], element[4], element[5],
                    element[6], element[7],
                ])
                .to_string(),
            ),
            TypedArrayKind::DataView => J::Object(serde_json::Map::new()),
        };
        entries.insert(index.to_string(), value);
    }
    J::Object(entries)
}

const fn typed_array_width(kind: TypedArrayKind) -> usize {
    match kind {
        TypedArrayKind::Int8 | TypedArrayKind::Uint8 | TypedArrayKind::Uint8Clamped => 1,
        TypedArrayKind::Int16 | TypedArrayKind::Uint16 | TypedArrayKind::Float16 => 2,
        TypedArrayKind::Int32 | TypedArrayKind::Uint32 | TypedArrayKind::Float32 => 4,
        TypedArrayKind::Float64 | TypedArrayKind::BigInt64 | TypedArrayKind::BigUint64 => 8,
        TypedArrayKind::DataView => 0,
    }
}

fn f16_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits & 0x8000) << 16;
    let exponent = u32::from((bits >> 10) & 0x1f);
    let fraction = u32::from(bits & 0x03ff);
    let result = match exponent {
        0 if fraction == 0 => sign,
        0 => {
            let shift = fraction.leading_zeros() - 21;
            let normalized = fraction << shift;
            let adjusted_exponent = 127 - 15 - shift + 1;
            sign | (adjusted_exponent << 23) | ((normalized & 0x03ff) << 13)
        }
        0x1f => sign | 0x7f80_0000 | (fraction << 13),
        _ => sign | ((exponent + 112) << 23) | (fraction << 13),
    };
    f32::from_bits(result)
}

fn date_to_json(milliseconds: f64) -> serde_json::Value {
    use serde_json::Value as J;
    if !milliseconds.is_finite() || milliseconds.abs() > 8_640_000_000_000_000.0 {
        return J::Null;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Date TimeClip bounds fit within i64 and truncate by definition"
    )]
    let timestamp = milliseconds.trunc() as i64;
    let days = timestamp.div_euclid(86_400_000);
    let day_millis = timestamp.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let hour = day_millis / 3_600_000;
    let minute = (day_millis / 60_000) % 60;
    let second = (day_millis / 1_000) % 60;
    let millis = day_millis % 1_000;
    let iso = if (0..=9_999).contains(&year) {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
    } else if year < 0 {
        format!(
            "-{abs_year:06}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z",
            abs_year = year.unsigned_abs()
        )
    } else {
        format!("+{year:06}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
    };
    J::String(iso)
}

fn civil_from_days(days_since_epoch: i64) -> (i64, i64, i64) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = march_month + if march_month < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}

impl From<serde_json::Value> for Value {
    /// JSON numbers become JS numbers (integers beyond 2^53 round, as in JS).
    fn from(json: serde_json::Value) -> Self {
        use serde_json::Value as J;
        match json {
            J::Null => Self::Null,
            J::Bool(b) => Self::Bool(b),
            J::Number(n) => Self::Number(n.as_f64().unwrap_or(f64::NAN)),
            J::String(s) => Self::String(s),
            J::Array(items) => Self::Array(items.into_iter().map(Self::from).collect()),
            J::Object(map) => Self::Object(map.into_iter().map(|(k, v)| (k, v.into())).collect()),
        }
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::String(s.to_owned())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<f64> for Value {
    fn from(n: f64) -> Self {
        Self::Number(n)
    }
}

impl From<u32> for Value {
    fn from(n: u32) -> Self {
        Self::Number(f64::from(n))
    }
}
