use super::{CodecError, Value};

const VERSION: u8 = 15;
pub(super) const MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const MAX_DEPTH: usize = 1_024;

const TAG_UNDEFINED: u8 = 0x5f;
const TAG_NULL: u8 = 0x30;
const TAG_TRUE: u8 = 0x54;
const TAG_FALSE: u8 = 0x46;
const TAG_INT32: u8 = 0x49;
const TAG_DOUBLE: u8 = 0x4e;
const TAG_ONE_BYTE_STRING: u8 = 0x22;
const TAG_TWO_BYTE_STRING: u8 = 0x63;
const TAG_OBJECT: u8 = 0x6f;
const TAG_END_OBJECT: u8 = 0x7b;
const TAG_DENSE_ARRAY: u8 = 0x41;
const TAG_END_DENSE_ARRAY: u8 = 0x24;
const TAG_HOST_OBJECT: u8 = 0x5c;

pub(super) fn write(value: &Value) -> Result<Vec<u8>, CodecError> {
    let mut writer = Writer {
        bytes: Vec::with_capacity(128),
    };
    writer.byte(0xff)?;
    writer.varint(u32::from(VERSION))?;
    writer.value(value, 0)?;
    Ok(writer.bytes)
}

struct Writer {
    bytes: Vec<u8>,
}

impl Writer {
    fn reserve(&mut self, count: usize) -> Result<(), CodecError> {
        check_output_size(self.bytes.len(), count)?;
        self.bytes
            .try_reserve(count)
            .map_err(|_| CodecError::Bounds)
    }

    fn byte(&mut self, byte: u8) -> Result<(), CodecError> {
        self.reserve(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn raw(&mut self, bytes: &[u8]) -> Result<(), CodecError> {
        self.reserve(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn varint(&mut self, mut value: u32) -> Result<(), CodecError> {
        while value >= 0x80 {
            let byte = u8::try_from(value & 0x7f).map_err(|_| CodecError::Bounds)? | 0x80;
            self.byte(byte)?;
            value >>= 7;
        }
        self.byte(u8::try_from(value).map_err(|_| CodecError::Bounds)?)
    }

    fn double(&mut self, value: f64) -> Result<(), CodecError> {
        self.raw(&value.to_le_bytes())
    }

    fn length(&mut self, length: usize) -> Result<(), CodecError> {
        self.varint(u32::try_from(length).map_err(|_| CodecError::Bounds)?)
    }

    fn number(&mut self, number: f64) -> Result<(), CodecError> {
        if number.is_finite()
            && number.fract() == 0.0
            && !is_negative_zero(number)
            && (-1_073_741_824.0..=1_073_741_823.0).contains(&number)
        {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "the value was checked to be integral and in the int32 writer range"
            )]
            let integer = number as i32;
            let magnitude = integer.unsigned_abs();
            let zigzag = if integer < 0 {
                magnitude.wrapping_mul(2).wrapping_sub(1)
            } else {
                magnitude.wrapping_mul(2)
            };
            self.byte(TAG_INT32)?;
            self.varint(zigzag)
        } else {
            self.byte(TAG_DOUBLE)?;
            self.double(number)
        }
    }

    fn string(&mut self, value: &str) -> Result<(), CodecError> {
        let latin1 = value.encode_utf16().all(|unit| unit <= 0xff);
        if latin1 {
            let length =
                u32::try_from(value.encode_utf16().count()).map_err(|_| CodecError::Bounds)?;
            self.byte(TAG_ONE_BYTE_STRING)?;
            self.varint(length)?;
            self.reserve(usize::try_from(length).map_err(|_| CodecError::Bounds)?)?;
            for unit in value.encode_utf16() {
                self.bytes
                    .push(u8::try_from(unit).map_err(|_| CodecError::Malformed)?);
            }
            return Ok(());
        }

        let byte_length = value
            .encode_utf16()
            .count()
            .checked_mul(2)
            .ok_or(CodecError::Bounds)?;
        let byte_length = u32::try_from(byte_length).map_err(|_| CodecError::Bounds)?;
        if (self.bytes.len() + 1 + varint_size(byte_length)) % 2 == 1 {
            self.byte(0)?;
        }
        self.byte(TAG_TWO_BYTE_STRING)?;
        self.varint(byte_length)?;
        self.reserve(usize::try_from(byte_length).map_err(|_| CodecError::Bounds)?)?;
        for unit in value.encode_utf16() {
            self.bytes.extend_from_slice(&unit.to_le_bytes());
        }
        Ok(())
    }

    fn property_key(&mut self, key: &str) -> Result<(), CodecError> {
        if let Some(index) = array_index(key) {
            self.number(f64::from(index))
        } else {
            self.string(key)
        }
    }

    fn value(&mut self, value: &Value, depth: usize) -> Result<(), CodecError> {
        if depth > MAX_DEPTH {
            return Err(CodecError::DepthLimit);
        }
        match value {
            Value::Undefined => self.byte(TAG_UNDEFINED),
            Value::Null => self.byte(TAG_NULL),
            Value::Bool(true) => self.byte(TAG_TRUE),
            Value::Bool(false) => self.byte(TAG_FALSE),
            Value::Number(number) => self.number(*number),
            Value::String(string) => self.string(string),
            Value::Bytes(bytes) => {
                self.byte(TAG_HOST_OBJECT)?;
                self.varint(1)?;
                self.length(bytes.len())?;
                self.raw(bytes)
            }
            Value::Array(items) => self.array(items, depth),
            Value::Object(entries) => self.object(entries, depth),
            Value::ArrayBuffer { .. }
            | Value::TypedArray { .. }
            | Value::Date(_)
            | Value::RegExp { .. }
            | Value::Map(_)
            | Value::Set(_)
            | Value::BigInt(_)
            | Value::BooleanObject(_)
            | Value::NumberObject(_)
            | Value::StringObject(_)
            | Value::BigIntObject(_)
            | Value::Error { .. }
            | Value::ArrayWithProperties { .. } => Err(CodecError::UnsupportedValue),
        }
    }

    fn array(&mut self, items: &[Value], depth: usize) -> Result<(), CodecError> {
        self.byte(TAG_DENSE_ARRAY)?;
        self.length(items.len())?;
        for item in items {
            self.value(item, depth + 1)?;
        }
        self.byte(TAG_END_DENSE_ARRAY)?;
        self.varint(0)?;
        self.length(items.len())
    }

    fn object(&mut self, entries: &[(String, Value)], depth: usize) -> Result<(), CodecError> {
        self.byte(TAG_OBJECT)?;
        for (key, value) in entries {
            self.property_key(key)?;
            self.value(value, depth + 1)?;
        }
        self.byte(TAG_END_OBJECT)?;
        self.length(entries.len())
    }
}

pub(super) fn check_output_size(current: usize, additional: usize) -> Result<usize, CodecError> {
    let required = current.checked_add(additional).ok_or(CodecError::Bounds)?;
    if required > MAX_MESSAGE_BYTES {
        Err(CodecError::Bounds)
    } else {
        Ok(required)
    }
}

fn is_negative_zero(value: f64) -> bool {
    value == 0.0 && value.is_sign_negative()
}

fn array_index(key: &str) -> Option<u32> {
    if key.is_empty()
        || (key.len() > 1 && key.starts_with('0'))
        || !key.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    key.parse::<u32>()
        .ok()
        .filter(|index| *index <= 4_294_967_294)
}

fn varint_size(mut value: u32) -> usize {
    let mut size = 1;
    while value >= 0x80 {
        value >>= 7;
        size += 1;
    }
    size
}
