use super::read::{MAX_MESSAGE_BYTES as MAX_READ_BYTES, check_input_size};
use super::write::{MAX_MESSAGE_BYTES as MAX_WRITE_BYTES, check_output_size};
use super::{
    BigIntValue, CodecError, TypedArrayKind, Value, read, read_bounded, read_reserving, write,
};

#[test]
fn writer_uses_int32_bounds_and_preserves_negative_zero() {
    assert_eq!(
        write(&Value::Number(-1_073_741_824.0)),
        Ok(vec![0xff, 0x0f, 0x49, 0xff, 0xff, 0xff, 0xff, 0x07])
    );
    assert_eq!(
        write(&Value::Number(1_073_741_823.0)),
        Ok(vec![0xff, 0x0f, 0x49, 0xfe, 0xff, 0xff, 0xff, 0x07])
    );
    assert_eq!(
        write(&Value::Number(1_073_741_824.0)),
        Ok(vec![
            0xff, 0x0f, 0x4e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xd0, 0x41
        ])
    );
    assert_eq!(
        write(&Value::Number(-0.0)),
        Ok(vec![
            0xff, 0x0f, 0x4e, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80
        ])
    );
}

#[test]
fn writer_uses_latin1_utf16_padding_host_bytes_and_dense_arrays() {
    assert_eq!(
        write(&Value::String("ÿ".to_owned())),
        Ok(vec![0xff, 0x0f, 0x22, 0x01, 0xff])
    );
    assert_eq!(
        write(&Value::Array(vec![
            Value::String("b".to_owned()),
            Value::String("水".to_owned()),
        ])),
        Ok(vec![
            0xff, 0x0f, 0x41, 0x02, 0x22, 0x01, b'b', 0x00, 0x63, 0x02, 0x34, 0x6c, 0x24, 0x00,
            0x02,
        ])
    );
    assert_eq!(
        write(&Value::Bytes(vec![0x07, 0x08])),
        Ok(vec![0xff, 0x0f, 0x5c, 0x01, 0x02, 0x07, 0x08])
    );
    assert_eq!(
        write(&Value::Array(vec![Value::Undefined])),
        Ok(vec![0xff, 0x0f, 0x41, 0x01, 0x5f, 0x24, 0x00, 0x01])
    );
}

#[test]
fn writer_encodes_only_canonical_array_index_keys_as_numbers() {
    assert_eq!(
        write(&Value::object([("0", Value::Bool(true))])),
        Ok(vec![0xff, 0x0f, 0x6f, 0x49, 0x00, 0x54, 0x7b, 0x01])
    );
    assert_eq!(
        write(&Value::object([("01", Value::Bool(true))])),
        Ok(vec![
            0xff, 0x0f, 0x6f, 0x22, 0x02, b'0', b'1', 0x54, 0x7b, 0x01
        ])
    );
    let max_index = write(&Value::object([("4294967294", Value::Null)])).unwrap();
    assert_eq!(max_index.get(3), Some(&0x4e));
    let first_non_index = write(&Value::object([("4294967295", Value::Null)])).unwrap();
    assert_eq!(first_non_index.get(3), Some(&0x22));
}

#[test]
fn reader_handles_legacy_tags_dense_holes_and_sparse_arrays() {
    assert_eq!(
        read(&hex("ff0f5303616263")),
        Ok(Value::String("abc".to_owned()))
    );
    assert_eq!(
        read(&hex("ff0f55ffffffff0f")),
        Ok(Value::Number(4_294_967_295.0))
    );
    assert_eq!(
        read(&hex("ff0f41012d240001")),
        Ok(Value::Array(vec![Value::Undefined]))
    );
    assert_eq!(
        read(&hex("ff0f610249004902400102")),
        Ok(Value::Array(vec![Value::Number(1.0), Value::Undefined]))
    );
    assert_eq!(
        read(&hex("ff0f6f4900547b01")),
        Ok(Value::object([("0", Value::Bool(true))]))
    );
    assert_eq!(read(&hex("ff0f3f7f3f005f")), Ok(Value::Undefined));
    let mut wrapped = vec![0xff, 0x0f];
    for _ in 0..3_000 {
        wrapped.extend_from_slice(&[0x3f, 0x00]);
    }
    wrapped.push(0x5f);
    assert_eq!(read(&wrapped), Ok(Value::Undefined));
}

#[test]
fn reader_covers_v8_receiver_and_host_tags() {
    assert_eq!(read(&hex("ff0f440000000000000000")), Ok(Value::Date(0.0)));
    assert_eq!(read(&hex("ff0f79")), Ok(Value::BooleanObject(true)));
    assert_eq!(read(&hex("ff0f78")), Ok(Value::BooleanObject(false)));
    assert_eq!(
        read(&hex("ff0f6e0000000000000040")),
        Ok(Value::NumberObject(2.0))
    );
    assert_eq!(
        read(&hex("ff0f73220178")),
        Ok(Value::StringObject("x".to_owned()))
    );
    assert_eq!(
        read(&hex("ff0f5a100100000000000000")),
        Ok(Value::BigInt(BigIntValue {
            negative: false,
            magnitude_le: vec![1],
        }))
    );
    assert_eq!(
        read(&hex("ff0f7a100100000000000000")),
        Ok(Value::BigIntObject(BigIntValue {
            negative: false,
            magnitude_le: vec![1],
        }))
    );
    assert_eq!(
        read(&hex("ff0f52220178af03")),
        Ok(Value::RegExp {
            source: "x".to_owned(),
            flags: "dgimsvy".to_owned()
        })
    );
    assert_eq!(
        read(&hex("ff0f3b49022201783a02")),
        Ok(Value::Map(vec![(
            Value::Number(1.0),
            Value::String("x".to_owned())
        )]))
    );
    assert_eq!(
        read(&hex("ff0f2749022c01")),
        Ok(Value::Set(vec![Value::Number(1.0)]))
    );
    assert_eq!(
        read(&hex("ff0f42020102")),
        Ok(Value::ArrayBuffer {
            bytes: vec![1, 2],
            max_byte_length: None
        })
    );
    assert_eq!(
        read(&hex("ff0f7e02040102")),
        Ok(Value::ArrayBuffer {
            bytes: vec![1, 2],
            max_byte_length: Some(4)
        })
    );
    assert_eq!(
        read(&hex("ff0f7e020401025642000203")),
        Ok(Value::TypedArray {
            kind: TypedArrayKind::Uint8,
            bytes: vec![1, 2],
            byte_offset: 0,
            backing_byte_length: 2,
            max_byte_length: Some(4),
            length_tracking: true,
        })
    );
    assert_eq!(read(&hex("ff0f5c01020102")), Ok(Value::Bytes(vec![1, 2])));
    assert_eq!(read(&hex("ff0f5c02020102")), Ok(Value::Bytes(vec![1, 2])));
    assert_eq!(read(&hex("ff0f5c0a020102")), Ok(Value::Bytes(vec![1, 2])));
    assert_eq!(
        read(&hex("ff0f5c04020102")),
        Ok(Value::TypedArray {
            kind: TypedArrayKind::Uint16,
            bytes: vec![1, 2],
            byte_offset: 0,
            backing_byte_length: 2,
            max_byte_length: None,
            length_tracking: false,
        })
    );
    let host_data_view = read(&hex("ff0f5c09020102"));
    assert_eq!(
        host_data_view,
        Ok(Value::TypedArray {
            kind: TypedArrayKind::DataView,
            bytes: vec![1, 2],
            byte_offset: 0,
            backing_byte_length: 2,
            max_byte_length: None,
            length_tracking: false,
        })
    );
    assert_eq!(
        read(&hex("ff0f410142021011563f000200240001")),
        Ok(Value::Array(vec![Value::TypedArray {
            kind: TypedArrayKind::DataView,
            bytes: vec![0x10, 0x11],
            byte_offset: 0,
            backing_byte_length: 2,
            max_byte_length: None,
            length_tracking: false,
        }]))
    );
    assert_eq!(
        read(&hex("ff0f410142021011563f010200240001")),
        Err(CodecError::Malformed)
    );
    assert_eq!(
        read(&hex("ff0f41002203666f6f54240100")),
        Ok(Value::ArrayWithProperties {
            items: Vec::new(),
            properties: vec![("foo".to_owned(), Value::Bool(true))],
        })
    );
    assert_eq!(read(&hex("ff0f5f0000")), Ok(Value::Undefined));
}

#[test]
fn reader_expands_dag_references_and_keeps_native_view_ids_in_order() {
    assert_eq!(
        read(&hex("ff0f41026f7b005e01240002")),
        Ok(Value::Array(vec![
            Value::Object(Vec::new()),
            Value::Object(Vec::new())
        ]))
    );

    let decoded = read(&hex(
        "ff10410342071011121314151656570202005e0156420502005e02240003",
    ));
    assert_eq!(
        decoded,
        Ok(Value::Array(vec![
            Value::TypedArray {
                kind: TypedArrayKind::Uint16,
                bytes: vec![0x12, 0x13],
                byte_offset: 2,
                backing_byte_length: 7,
                max_byte_length: None,
                length_tracking: false,
            },
            Value::TypedArray {
                kind: TypedArrayKind::Uint8,
                bytes: vec![0x15, 0x16],
                byte_offset: 5,
                backing_byte_length: 7,
                max_byte_length: None,
                length_tracking: false,
            },
            Value::TypedArray {
                kind: TypedArrayKind::Uint16,
                bytes: vec![0x12, 0x13],
                byte_offset: 2,
                backing_byte_length: 7,
                max_byte_length: None,
                length_tracking: false,
            },
        ]))
    );
}

#[test]
fn reader_rejects_cycles_depth_bombs_reference_bombs_and_sparse_bounds() {
    assert_eq!(
        read(&hex("ff0f6f220473656c665e007b02")),
        Err(CodecError::Cycle)
    );

    let mut valid_depth = vec![0xff, 0x0f];
    for _ in 0..1_024 {
        valid_depth.extend_from_slice(&[0x41, 0x01]);
    }
    valid_depth.push(0x5f);
    for _ in 0..1_024 {
        valid_depth.extend_from_slice(&[0x24, 0x00, 0x01]);
    }
    assert!(read(&valid_depth).is_ok());

    let mut deep = vec![0xff, 0x0f];
    for _ in 0..=1_024 {
        deep.extend_from_slice(&[0x41, 0x01]);
    }
    deep.push(0x5f);
    for _ in 0..=1_024 {
        deep.extend_from_slice(&[0x24, 0x00, 0x01]);
    }
    assert_eq!(read(&deep), Err(CodecError::DepthLimit));

    let levels = 32_u32;
    let mut bomb = vec![0xff, 0x0f, 0x41];
    push_varint(&mut bomb, levels + 1);
    bomb.extend_from_slice(&[0x41, 0x00, 0x24, 0x00, 0x00]);
    for level in 1..=levels {
        bomb.push(0x41);
        bomb.push(0x02);
        bomb.push(0x5e);
        push_varint(&mut bomb, level);
        bomb.push(0x5e);
        push_varint(&mut bomb, level);
        bomb.extend_from_slice(&[0x24, 0x00, 0x02]);
    }
    bomb.extend_from_slice(&[0x24, 0x00]);
    push_varint(&mut bomb, levels + 1);
    assert_eq!(read(&bomb), Err(CodecError::NodeLimit));

    assert_eq!(read(&hex("ff0f61ffffffff0f")), Err(CodecError::Malformed));
    assert_eq!(read(&hex("ff0f61818004")), Err(CodecError::Malformed));
}

#[test]
fn reader_rejects_mismatched_counts_invalid_views_and_unsupported_regexp_flags() {
    let cases = [
        ("ff0f4100240100", CodecError::Malformed),
        ("ff0f4100240001", CodecError::Malformed),
        ("ff0f6100400100", CodecError::Malformed),
        ("ff0f6100400001", CodecError::Malformed),
        ("ff0f3b3a01", CodecError::Malformed),
        ("ff0f272c01", CodecError::Malformed),
        ("ff0f4101420201025642000204240001", CodecError::Malformed),
        ("ff0f4101420201025657000100240001", CodecError::Malformed),
        ("ff0f410142020102563f020100240001", CodecError::Malformed),
        ("ff0f7e02010102", CodecError::Malformed),
        ("ff0f5222016140", CodecError::UnsupportedTag(0x52)),
        ("ff0f5222009002", CodecError::Malformed),
        ("ff0f5a0201", CodecError::Malformed),
    ];
    for (input, expected) in cases {
        assert_eq!(read(&hex(input)), Err(expected), "input {input}");
    }
}

#[test]
fn codec_byte_limits_accept_the_cap_and_reject_one_byte_over_without_allocating() {
    assert_eq!(check_input_size(MAX_READ_BYTES), Ok(()));
    assert_eq!(
        check_input_size(MAX_READ_BYTES + 1),
        Err(CodecError::Bounds)
    );
    assert_eq!(
        check_output_size(MAX_WRITE_BYTES - 1, 1),
        Ok(MAX_WRITE_BYTES)
    );
    assert_eq!(
        check_output_size(MAX_WRITE_BYTES, 1),
        Err(CodecError::Bounds)
    );
    assert_eq!(check_output_size(usize::MAX, 1), Err(CodecError::Bounds));
}

#[test]
fn numeric_property_keys_use_javascript_number_formatting_thresholds() {
    let cases = [
        (1.0e21, "1e+21"),
        (-1.0e21, "-1e+21"),
        (1.0e-7, "1e-7"),
        (1.0e-6, "0.000001"),
        (1.0e20, "100000000000000000000"),
    ];
    for (number, expected) in cases {
        assert_eq!(super::read::js_number_to_string(number), expected);
    }
}

#[test]
fn writer_refuses_read_only_values() {
    let values = [
        Value::ArrayBuffer {
            bytes: Vec::new(),
            max_byte_length: None,
        },
        Value::TypedArray {
            kind: TypedArrayKind::Uint16,
            bytes: Vec::new(),
            byte_offset: 0,
            backing_byte_length: 0,
            max_byte_length: None,
            length_tracking: false,
        },
        Value::Date(0.0),
        Value::RegExp {
            source: String::new(),
            flags: String::new(),
        },
        Value::Map(Vec::new()),
        Value::Set(Vec::new()),
        Value::BigInt(BigIntValue {
            negative: false,
            magnitude_le: Vec::new(),
        }),
        Value::BooleanObject(true),
        Value::NumberObject(0.0),
        Value::StringObject(String::new()),
        Value::BigIntObject(BigIntValue {
            negative: false,
            magnitude_le: Vec::new(),
        }),
        Value::Error {
            name: "Error".to_owned(),
            message: None,
            stack: None,
            cause: None,
        },
        Value::ArrayWithProperties {
            items: Vec::new(),
            properties: Vec::new(),
        },
    ];
    for value in values {
        assert_eq!(write(&value), Err(CodecError::UnsupportedValue));
    }
}

fn hex(input: &str) -> Vec<u8> {
    assert_eq!(input.len() % 2, 0);
    input
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let digit = |byte: u8| match byte {
                b'0'..=b'9' => byte - b'0',
                b'a'..=b'f' => byte - b'a' + 10,
                b'A'..=b'F' => byte - b'A' + 10,
                _ => panic!("invalid test hex"),
            };
            (digit(pair[0]) << 4) | digit(pair[1])
        })
        .collect()
}

fn push_varint(output: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        output.push(value.to_le_bytes()[0] | 0x80);
        value >>= 7;
    }
    output.push(value.to_le_bytes()[0]);
}

/// `[Uint8Array(len), ^1 × refs]`: a small input whose references expand.
fn referenced_bytes(len: usize, refs: usize) -> Vec<u8> {
    fn varint(mut value: usize, out: &mut Vec<u8>) {
        while value >= 0x80 {
            out.push(u8::try_from(value & 0x7f).unwrap() | 0x80);
            value >>= 7;
        }
        out.push(u8::try_from(value).unwrap());
    }
    let mut bytes = vec![0xff, 0x0f, 0x41];
    varint(refs + 1, &mut bytes);
    bytes.extend([0x5c, 0x01]);
    varint(len, &mut bytes);
    bytes.resize(bytes.len() + len, 0);
    for _ in 0..refs {
        bytes.extend([0x5e, 0x01]);
    }
    bytes.extend([0x24, 0x00]);
    varint(refs + 1, &mut bytes);
    bytes
}

#[test]
fn reference_expansion_is_refused_over_the_budget_and_the_read_cap() {
    const MIB: usize = 1024 * 1024;
    // 1 MiB plus seven references retains 8 MiB: refused under 4 MiB before
    // anything is materialized, accepted (and measured) under 9 MiB.
    let input = referenced_bytes(MIB, 7);
    assert_eq!(read_bounded(&input, 4 * MIB), Err(CodecError::NodeLimit));
    let (value, retained) = read_bounded(&input, 9 * MIB).unwrap();
    assert!(retained >= 8 * MIB, "{retained}");
    assert!(matches!(value, Value::Array(items) if items.len() == 8));
    // Without a budget, expansion still stops at the 64 MiB read cap.
    assert_eq!(
        read(&referenced_bytes(MIB, MAX_READ_BYTES / MIB)),
        Err(CodecError::NodeLimit)
    );
}

#[test]
fn parsing_reserves_before_it_allocates() {
    const BUDGET: usize = 1024 * 1024;
    // 11 bytes: a sparse array of 65,536 holes, about 4 MiB once parsed.
    let input = [
        0xff, 0x0f, 0x61, 0x80, 0x80, 0x04, 0x40, 0x00, 0x80, 0x80, 0x04,
    ];
    assert!(matches!(read(&input), Ok(Value::Array(items)) if items.len() == 65_536));
    // Under 1 MiB the reader is refused partway through the holes: it asks as
    // it allocates (the item list, then each node), not once after parsing
    // the whole 4 MiB.
    let (mut granted, mut requests) = (0_usize, 0_usize);
    let refused = read_reserving(&input, &mut |bytes| {
        requests += 1;
        if granted + bytes > BUDGET {
            return false;
        }
        granted += bytes;
        true
    });
    assert_eq!(refused, Err(CodecError::NodeLimit));
    assert!(granted <= BUDGET);
    assert!(requests > 1_000, "{requests} requests");
}
