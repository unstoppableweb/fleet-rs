//! Consumer tests for the recorded Canopy V8 serialization contract.

#![expect(
    clippy::expect_used,
    reason = "fixture helpers must fail loudly when checked-in golden data is invalid"
)]

use fleet_relay::codec::{self, BigIntValue, CodecError, TypedArrayKind, Value};
use serde_json::Value as JsonValue;

const V8_VECTORS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/canopy/v8_vectors.json"
));
const V8_ERRORS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/canopy/v8_errors.json"
));

#[test]
fn fixed_canopy_and_derived_vectors_match_the_public_codec() {
    let fixture: JsonValue = serde_json::from_str(V8_VECTORS).expect("V8 vector fixture is JSON");
    let vectors = fixture
        .get("vectors")
        .and_then(JsonValue::as_array)
        .expect("V8 vector fixture contains a vector array");
    assert_eq!(
        vectors.len(),
        22,
        "all golden and derived records are present"
    );

    for vector in vectors {
        let name = json_string(vector, "name");
        let hex = json_string(vector, "hex");
        let bytes = decode_hex(hex);
        let expected = json_field(vector, "expected");
        let writable = json_field(vector, "writable")
            .as_bool()
            .expect("writable is a boolean");

        if expected.get("error").and_then(JsonValue::as_str) == Some("Cycle") {
            assert!(!writable, "{name}: a cycle is not writable as a tree");
            assert_eq!(codec::read(&bytes), Err(CodecError::Cycle), "{name}");
            continue;
        }

        let expected = decode_expected(expected);
        assert_eq!(codec::read(&bytes), Ok(expected.clone()), "{name}");
        if writable {
            assert_eq!(codec::write(&expected), Ok(bytes), "{name}");
        }
    }
}

#[test]
fn canopy_malformed_and_unsupported_inputs_keep_their_error_kinds() {
    let fixture: JsonValue = serde_json::from_str(V8_ERRORS).expect("V8 error fixture is JSON");
    let errors = fixture
        .get("errors")
        .and_then(JsonValue::as_array)
        .expect("V8 error fixture contains an error array");
    assert_eq!(
        errors.len(),
        18,
        "17 fixed cases and the depth bomb are present"
    );

    for case in errors {
        let name = json_string(case, "name");
        let expected_kind = json_string(case, "expected");
        let bytes = error_input(json_field(case, "input"));
        let Err(actual) = codec::read(&bytes) else {
            panic!("{name}: expected {expected_kind}");
        };
        let matches_expected = match expected_kind {
            "malformed" => matches!(actual, CodecError::Malformed),
            "unsupported_version" => matches!(actual, CodecError::UnsupportedVersion(_)),
            "unsupported_tag" => matches!(actual, CodecError::UnsupportedTag(_)),
            "too_deep" => matches!(actual, CodecError::DepthLimit),
            other => panic!("{name}: unknown Canopy error kind {other}"),
        };
        assert!(
            matches_expected,
            "{name}: expected {expected_kind}, got {actual:?}"
        );
    }
}

fn json_field<'a>(value: &'a JsonValue, key: &str) -> &'a JsonValue {
    value
        .get(key)
        .unwrap_or_else(|| panic!("fixture field {key:?} is missing"))
}

fn json_string<'a>(value: &'a JsonValue, key: &str) -> &'a str {
    json_field(value, key)
        .as_str()
        .unwrap_or_else(|| panic!("fixture field {key:?} is not a string"))
}

fn json_usize(value: &JsonValue, context: &str) -> usize {
    value
        .as_u64()
        .and_then(|number| usize::try_from(number).ok())
        .unwrap_or_else(|| panic!("{context} is not a usize"))
}

fn decode_hex(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0, "fixture hex has an even length");
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let pair = std::str::from_utf8(pair).expect("fixture hex is ASCII");
            u8::from_str_radix(pair, 16).expect("fixture hex contains only hexadecimal digits")
        })
        .collect()
}

fn error_input(input: &JsonValue) -> Vec<u8> {
    if let Some(hex) = input.as_str() {
        return decode_hex(hex);
    }

    let prefix = decode_hex(
        json_field(input, "prefix")
            .as_str()
            .expect("generated input prefix is a string"),
    );
    let segments = json_field(input, "segments")
        .as_array()
        .expect("generated input segments are an array");
    let mut bytes = prefix;
    for segment in segments {
        let chunk = decode_hex(
            json_field(segment, "hex")
                .as_str()
                .expect("generated segment hex is a string"),
        );
        let repeat = json_usize(json_field(segment, "repeat"), "segment repeat");
        for _ in 0..repeat {
            bytes.extend_from_slice(&chunk);
        }
    }
    bytes
}

fn decode_expected(expected: &JsonValue) -> Value {
    match json_string(expected, "tag") {
        "undefined" => Value::Undefined,
        "null" => Value::Null,
        "bool" => Value::Bool(
            json_field(expected, "value")
                .as_bool()
                .expect("boolean value is a boolean"),
        ),
        "number" => Value::Number(
            json_field(expected, "value")
                .as_f64()
                .expect("number value is numeric"),
        ),
        "string" => Value::String(
            json_field(expected, "value")
                .as_str()
                .expect("string value is a string")
                .to_owned(),
        ),
        "bytes" => Value::Bytes(decode_hex(json_string(expected, "hex"))),
        "array" => Value::Array(
            json_field(expected, "items")
                .as_array()
                .expect("array items are an array")
                .iter()
                .map(decode_expected)
                .collect(),
        ),
        "object" => Value::Object(
            json_field(expected, "entries")
                .as_array()
                .expect("object entries are an array")
                .iter()
                .map(|entry| {
                    let pair = entry.as_array().expect("object entry is a pair");
                    assert_eq!(pair.len(), 2, "object entry has a key and value");
                    let key = pair[0].as_str().expect("object key is a string").to_owned();
                    (key, decode_expected(&pair[1]))
                })
                .collect(),
        ),
        "array_buffer" => Value::ArrayBuffer {
            bytes: decode_hex(json_string(expected, "hex")),
            max_byte_length: optional_usize(json_field(expected, "max_byte_length")),
        },
        "typed_array" => Value::TypedArray {
            kind: typed_array_kind(json_string(expected, "kind")),
            bytes: decode_hex(json_string(expected, "hex")),
            byte_offset: json_usize(json_field(expected, "byte_offset"), "byte_offset"),
            backing_byte_length: json_usize(
                json_field(expected, "backing_byte_length"),
                "backing_byte_length",
            ),
            max_byte_length: optional_usize(json_field(expected, "max_byte_length")),
            length_tracking: json_field(expected, "length_tracking")
                .as_bool()
                .expect("length_tracking is a boolean"),
        },
        "date" => Value::Date(
            json_field(expected, "milliseconds")
                .as_f64()
                .expect("date milliseconds are numeric"),
        ),
        "regexp" => Value::RegExp {
            source: json_string(expected, "source").to_owned(),
            flags: json_string(expected, "flags").to_owned(),
        },
        "map" => Value::Map(decode_pairs(json_field(expected, "entries"))),
        "set" => Value::Set(
            json_field(expected, "items")
                .as_array()
                .expect("set items are an array")
                .iter()
                .map(decode_expected)
                .collect(),
        ),
        "bigint" => Value::BigInt(BigIntValue {
            negative: json_field(expected, "negative")
                .as_bool()
                .expect("bigint negative is a boolean"),
            magnitude_le: decode_hex(json_string(expected, "magnitude_le_hex")),
        }),
        "error" => {
            let cause = json_field(expected, "cause");
            Value::Error {
                name: json_string(expected, "name").to_owned(),
                message: optional_string(json_field(expected, "message")),
                stack: optional_string(json_field(expected, "stack")),
                cause: (!cause.is_null()).then(|| Box::new(decode_expected(cause))),
            }
        }
        tag => panic!("unknown expected value tag {tag:?}"),
    }
}

fn decode_pairs(value: &JsonValue) -> Vec<(Value, Value)> {
    value
        .as_array()
        .expect("map entries are an array")
        .iter()
        .map(|entry| {
            let pair = entry.as_array().expect("map entry is a pair");
            assert_eq!(pair.len(), 2, "map entry has a key and value");
            (decode_expected(&pair[0]), decode_expected(&pair[1]))
        })
        .collect()
}

fn optional_usize(value: &JsonValue) -> Option<usize> {
    (!value.is_null()).then(|| json_usize(value, "optional length"))
}

fn optional_string(value: &JsonValue) -> Option<String> {
    value.as_str().map(str::to_owned)
}

fn typed_array_kind(kind: &str) -> TypedArrayKind {
    match kind {
        "int8" => TypedArrayKind::Int8,
        "uint8" => TypedArrayKind::Uint8,
        "uint8_clamped" => TypedArrayKind::Uint8Clamped,
        "int16" => TypedArrayKind::Int16,
        "uint16" => TypedArrayKind::Uint16,
        "int32" => TypedArrayKind::Int32,
        "uint32" => TypedArrayKind::Uint32,
        "float16" => TypedArrayKind::Float16,
        "float32" => TypedArrayKind::Float32,
        "float64" => TypedArrayKind::Float64,
        "bigint64" => TypedArrayKind::BigInt64,
        "biguint64" => TypedArrayKind::BigUint64,
        "data_view" => TypedArrayKind::DataView,
        other => panic!("unknown typed-array kind {other:?}"),
    }
}
