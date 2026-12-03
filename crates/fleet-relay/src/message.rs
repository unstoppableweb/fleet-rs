//! One RPC message as fragments: V8 bytes, raw DEFLATE from 8 KiB when that is
//! smaller, and 65,470-byte fragments (wire spec §6.2, §6.3).

use std::io::Write;

use flate2::{Compression, Decompress, FlushDecompress, Status, write::DeflateEncoder};

use crate::budget::Charge;
use crate::codec::{self, CodecError, Value};

/// Messages this long or longer (serialized) are deflated when that is smaller.
pub const COMPRESSION_THRESHOLD_BYTES: usize = 8 * 1024;
/// The body of every non-final fragment, and the most a final one carries.
pub const FRAGMENT_BODY_BYTES: usize = 65_470;
/// Fragment flag: the last fragment of a message.
pub const FLAG_FINAL: u8 = 0x01;
/// Fragment flag: the message is raw DEFLATE (set on every fragment).
pub const FLAG_COMPRESSED: u8 = 0x02;
/// The largest message fleet reads, accumulated and inflated (Canopy allows
/// 256 MiB). A larger one ends the session.
pub const MAX_READ_BYTES: usize = 64 * 1024 * 1024;
/// The largest serialized message any Canopy controller reads.
pub const MAX_WRITE_BYTES: usize = 256 * 1024 * 1024;
/// The largest serialized message Canopy mobile reads (phase 08 applies it).
pub const MOBILE_MAX_WRITE_BYTES: usize = 12 * 1024 * 1024;

const KNOWN_FLAGS: u8 = FLAG_FINAL | FLAG_COMPRESSED;
const DEFLATE_OUTPUT_CHUNK_BYTES: usize = 8 * 1024;

/// Why a message could not be encoded or reassembled. Any of these ends the
/// session.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MessageError {
    /// The serialized or reassembled message exceeds the cap.
    #[error("message exceeds {0} bytes")]
    TooLarge(usize),
    /// A fragment broke the framing rules.
    #[error("malformed fragment")]
    BadFragment,
    /// The message would take its session past its memory budget.
    #[error("message exceeds the memory budget")]
    Budget,
    /// The DEFLATE stream is invalid.
    #[error("invalid compressed message")]
    Inflate,
    /// Raw DEFLATE encoding failed.
    #[error("could not deflate message")]
    Deflate,
    /// The value could not be serialized or deserialized.
    #[error(transparent)]
    Codec(#[from] CodecError),
}

/// Serializes `value` and splits it into fragments (`[flags][body]` each).
/// `max_bytes` caps the serialized (uncompressed) size: [`MAX_WRITE_BYTES`],
/// or [`MOBILE_MAX_WRITE_BYTES`] for mobile.
///
/// # Errors
///
/// Returns [`MessageError::TooLarge`] when the serialized value exceeds the
/// cap, or a codec/DEFLATE error if serialization or compression fails.
pub fn encode(value: &Value, max_bytes: usize) -> Result<Vec<Vec<u8>>, MessageError> {
    let serialized = codec::write(value)?;
    if serialized.len() > max_bytes {
        return Err(MessageError::TooLarge(max_bytes));
    }

    let (payload, compressed) = match deflate_if_smaller(&serialized)? {
        Some(deflated) => {
            drop(serialized);
            (deflated, true)
        }
        None => (serialized, false),
    };

    let fragment_count = payload.len().div_ceil(FRAGMENT_BODY_BYTES);
    let mut fragments = Vec::with_capacity(fragment_count);
    for (index, body) in payload.chunks(FRAGMENT_BODY_BYTES).enumerate() {
        let final_fragment = index + 1 == fragment_count;
        let mut flags = if final_fragment { FLAG_FINAL } else { 0 };
        if compressed {
            flags |= FLAG_COMPRESSED;
        }
        let mut fragment = Vec::with_capacity(body.len() + 1);
        fragment.push(flags);
        fragment.extend_from_slice(body);
        fragments.push(fragment);
    }

    Ok(fragments)
}

/// Reassembles one session's incoming fragments, in arrival order.
#[derive(Debug)]
pub struct Assembler {
    max_bytes: usize,
    buffer: Vec<u8>,
    compressed: Option<bool>,
}

impl Assembler {
    /// An assembler that refuses messages over `max_bytes` (normally
    /// [`MAX_READ_BYTES`]).
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            buffer: Vec::new(),
            compressed: None,
        }
    }

    /// Takes the next fragment; returns the message it completes, if any.
    ///
    /// # Errors
    ///
    /// Returns [`MessageError::BadFragment`] for invalid framing,
    /// [`MessageError::TooLarge`] when either accumulated or inflated bytes
    /// exceed the cap, [`MessageError::Inflate`] for an invalid DEFLATE stream,
    /// or a codec error for malformed serialized values.
    pub fn push(&mut self, fragment: &[u8]) -> Result<Option<Value>, MessageError> {
        match self.push_raw(fragment)? {
            Some(completed) => decode(completed, &mut Charge::none()).map(Some),
            None => Ok(None),
        }
    }

    /// Takes the next fragment like [`Assembler::push`], but leaves the
    /// completed message undecoded, so the caller can inflate and decode it
    /// elsewhere ([`decode`]).
    pub fn push_raw(&mut self, fragment: &[u8]) -> Result<Option<Completed>, MessageError> {
        let Some(&flags) = fragment.first() else {
            return Err(MessageError::BadFragment);
        };
        let body = &fragment[1..];
        if body.is_empty() || flags & !KNOWN_FLAGS != 0 || body.len() > FRAGMENT_BODY_BYTES {
            return Err(MessageError::BadFragment);
        }

        let final_fragment = flags & FLAG_FINAL != 0;
        if !final_fragment && body.len() != FRAGMENT_BODY_BYTES {
            return Err(MessageError::BadFragment);
        }

        let compressed = flags & FLAG_COMPRESSED != 0;
        if self
            .compressed
            .is_some_and(|previous| previous != compressed)
        {
            return Err(MessageError::BadFragment);
        }

        let Some(accumulated) = self.buffer.len().checked_add(body.len()) else {
            return Err(MessageError::TooLarge(self.max_bytes));
        };
        if accumulated > self.max_bytes {
            return Err(MessageError::TooLarge(self.max_bytes));
        }

        self.buffer
            .try_reserve(body.len())
            .map_err(|_| MessageError::TooLarge(self.max_bytes))?;
        self.buffer.extend_from_slice(body);
        if !final_fragment {
            self.compressed = Some(compressed);
            return Ok(None);
        }
        self.compressed = None;
        let mut bytes = std::mem::take(&mut self.buffer);
        // Growth left up to half the buffer spare: give it back.
        bytes.shrink_to_fit();
        Ok(Some(Completed {
            bytes,
            compressed,
            max_bytes: self.max_bytes,
        }))
    }

    /// Bytes buffered for an incomplete message (counts toward the
    /// controller's memory bound).
    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    /// The buffer's capacity once `fragment` is pushed: what to charge
    /// before pushing it.
    pub fn capacity_for(&self, fragment: &[u8]) -> usize {
        grown_capacity(&self.buffer, fragment.len().saturating_sub(1))
    }

    /// What the buffer for the incomplete message takes.
    pub fn buffered_capacity(&self) -> usize {
        self.buffer.capacity()
    }
}

/// A reassembled message, not yet inflated or decoded.
#[derive(Debug)]
pub struct Completed {
    bytes: Vec<u8>,
    compressed: bool,
    max_bytes: usize,
}

impl Completed {
    /// The reassembled (possibly compressed) bytes held.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// What the buffer holding them takes.
    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Whether no bytes are held (never true for a real message).
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Inflates (when compressed) and decodes a reassembled message, charging
/// `charge` as it goes: it holds the reassembled bytes on entry, grows by the
/// inflated output as it is produced and by the value's retained size
/// ([`codec::read_reserving`]) as the reader allocates, and holds just the
/// retained size on success. A refused charge is
/// [`MessageError::Budget`].
pub fn decode(completed: Completed, charge: &mut Charge) -> Result<Value, MessageError> {
    let Completed {
        bytes,
        compressed,
        max_bytes,
    } = completed;
    let serialized = if compressed {
        let mut inflated = inflate_raw_bounded(&bytes, max_bytes, &mut |more| {
            charge.resize(charge.bytes() + more)
        })?;
        // Give back the compressed input and the output's spare growth.
        let grown = inflated.capacity();
        inflated.shrink_to_fit();
        let freed = bytes.capacity() + (grown - inflated.capacity());
        drop(bytes);
        charge.resize(charge.bytes().saturating_sub(freed));
        inflated
    } else {
        bytes
    };
    let mut refused = false;
    let decoded = codec::read_reserving(&serialized, &mut |more| {
        refused = !charge.resize(charge.bytes().saturating_add(more));
        !refused
    });
    let (value, retained) = match decoded {
        Ok(decoded) => decoded,
        Err(_) if refused => return Err(MessageError::Budget),
        Err(error) => return Err(error.into()),
    };
    drop(serialized);
    charge.resize(retained);
    Ok(value)
}

/// The capacity a `Vec<u8>` has once `more` bytes are added: unchanged if
/// they fit, else doubled or exactly enough, whichever is larger (at least
/// 8), as `Vec`'s amortized growth does. Callers re-check the real capacity.
fn grown_capacity(buffer: &Vec<u8>, more: usize) -> usize {
    let needed = buffer.len().saturating_add(more);
    if needed <= buffer.capacity() {
        buffer.capacity()
    } else {
        needed.max(buffer.capacity().saturating_mul(2)).max(8)
    }
}

fn deflate_if_smaller(input: &[u8]) -> Result<Option<Vec<u8>>, MessageError> {
    if input.len() < COMPRESSION_THRESHOLD_BYTES {
        return Ok(None);
    }

    let deflated = deflate_raw(input)?;
    Ok((deflated.len() < input.len()).then_some(deflated))
}

fn deflate_raw(input: &[u8]) -> Result<Vec<u8>, MessageError> {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
    encoder
        .write_all(input)
        .map_err(|_| MessageError::Deflate)?;
    encoder.finish().map_err(|_| MessageError::Deflate)
}

/// Inflates raw DEFLATE while retaining at most `max_bytes` output bytes.
/// Inflates raw DEFLATE to at most `max_bytes`, asking `reserve` for the
/// output buffer's growth (its capacity, not just its length) before each
/// chunk is kept.
fn inflate_raw_bounded(
    input: &[u8],
    max_bytes: usize,
    reserve: &mut dyn FnMut(usize) -> bool,
) -> Result<Vec<u8>, MessageError> {
    let mut decompressor = Decompress::new(false);
    let mut output = Vec::new();
    let mut input_offset = 0;
    let mut scratch = [0; DEFLATE_OUTPUT_CHUNK_BYTES];

    loop {
        let remaining = max_bytes - output.len();
        // One extra byte detects an oversized stream without allowing the
        // decompressor to produce an unbounded chunk past the cap.
        let output_limit = remaining.saturating_add(1).min(scratch.len());
        let before_in = decompressor.total_in();
        let before_out = decompressor.total_out();
        let status = decompressor
            .decompress(
                &input[input_offset..],
                &mut scratch[..output_limit],
                FlushDecompress::None,
            )
            .map_err(|_| MessageError::Inflate)?;
        let consumed = usize::try_from(decompressor.total_in() - before_in)
            .map_err(|_| MessageError::Inflate)?;
        let produced = usize::try_from(decompressor.total_out() - before_out)
            .map_err(|_| MessageError::Inflate)?;
        input_offset = input_offset
            .checked_add(consumed)
            .ok_or(MessageError::Inflate)?;
        if input_offset > input.len() {
            return Err(MessageError::Inflate);
        }

        if produced > remaining {
            return Err(MessageError::TooLarge(max_bytes));
        }
        let growth = grown_capacity(&output, produced) - output.capacity();
        if !reserve(growth) {
            return Err(MessageError::Budget);
        }
        let predicted = output.capacity() + growth;
        output
            .try_reserve(produced)
            .map_err(|_| MessageError::TooLarge(max_bytes))?;
        if output.capacity() > predicted && !reserve(output.capacity() - predicted) {
            return Err(MessageError::Budget);
        }
        output.extend_from_slice(&scratch[..produced]);

        if status == Status::StreamEnd {
            return if input_offset == input.len() {
                Ok(output)
            } else {
                Err(MessageError::Inflate)
            };
        }
        if consumed == 0 && produced == 0 {
            // With all input present, a valid stream must reach StreamEnd.
            // No progress means truncated input or an invalid stream.
            return Err(MessageError::Inflate);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_bad_fragment(fragment: &[u8]) {
        assert_eq!(
            Assembler::new(MAX_READ_BYTES).push(fragment),
            Err(MessageError::BadFragment),
            "fragment: {fragment:?}"
        );
    }

    fn random_bytes(length: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(length);
        let mut state = 0x6a09_e667_f3bc_c909_u64;
        while bytes.len() < length {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut mixed = state;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            mixed ^= mixed >> 31;
            bytes.extend_from_slice(&mixed.to_le_bytes());
        }
        bytes.truncate(length);
        bytes
    }

    fn bytes_value_with_serialized_len(target: usize, compressible: bool) -> Value {
        let mut data_len = target;
        for _ in 0..8 {
            let data = if compressible {
                vec![0; data_len]
            } else {
                random_bytes(data_len)
            };
            let value = Value::Bytes(data);
            let serialized = codec::write(&value).expect("test value serializes");
            match serialized.len().cmp(&target) {
                std::cmp::Ordering::Equal => return value,
                std::cmp::Ordering::Greater => data_len -= serialized.len() - target,
                std::cmp::Ordering::Less => {
                    data_len += target - serialized.len();
                }
            }
        }
        panic!("could not construct a {target}-byte serialized value");
    }

    fn fragment(flags: u8, body: &[u8]) -> Vec<u8> {
        let mut fragment = Vec::with_capacity(body.len() + 1);
        fragment.push(flags);
        fragment.extend_from_slice(body);
        fragment
    }

    #[test]
    fn rejects_empty_flag_only_unknown_and_malformed_size_fragments() {
        assert_bad_fragment(&[]);
        assert_bad_fragment(&[FLAG_FINAL]);
        assert_bad_fragment(&[FLAG_FINAL | 0x80, 1]);
        assert_bad_fragment(&[0, 1]);

        let oversized = vec![0; FRAGMENT_BODY_BYTES + 2];
        let oversized_final = fragment(FLAG_FINAL, &oversized[1..]);
        assert_bad_fragment(&oversized_final);
    }

    #[test]
    fn rejects_a_compression_flag_change_mid_message() {
        let body = vec![0; FRAGMENT_BODY_BYTES];
        let first = fragment(FLAG_COMPRESSED, &body);
        let mut assembler = Assembler::new(MAX_READ_BYTES);
        assert_eq!(assembler.push(&first), Ok(None));
        assert_eq!(assembler.buffered_bytes(), FRAGMENT_BODY_BYTES);
        assert_eq!(
            assembler.push(&[FLAG_FINAL, 0]),
            Err(MessageError::BadFragment)
        );
    }

    #[test]
    fn rejects_accumulated_bytes_over_the_cap() {
        let mut assembler = Assembler::new(FRAGMENT_BODY_BYTES);
        let body = vec![0; FRAGMENT_BODY_BYTES];
        let first = fragment(0, &body);
        assert_eq!(assembler.push(&first), Ok(None));
        assert_eq!(
            assembler.push(&[FLAG_FINAL, 0]),
            Err(MessageError::TooLarge(FRAGMENT_BODY_BYTES))
        );
    }

    #[test]
    fn checks_uncompressed_size_before_compressing() {
        let value = Value::Bytes(vec![0; COMPRESSION_THRESHOLD_BYTES * 2]);
        let serialized = codec::write(&value).expect("test value serializes");
        let deflated = deflate_raw(&serialized).expect("compression succeeds");
        assert!(deflated.len() < serialized.len());

        let cap = serialized.len() - 1;
        assert_eq!(encode(&value, cap), Err(MessageError::TooLarge(cap)));
    }

    #[test]
    fn compresses_at_the_threshold_but_not_below_it() {
        let below = bytes_value_with_serialized_len(COMPRESSION_THRESHOLD_BYTES - 1, true);
        let at_threshold = bytes_value_with_serialized_len(COMPRESSION_THRESHOLD_BYTES, true);

        let below_fragments = encode(&below, usize::MAX).expect("encode below threshold");
        let threshold_fragments = encode(&at_threshold, usize::MAX).expect("encode threshold");
        assert_eq!(below_fragments.len(), 1);
        assert_eq!(below_fragments[0][0], FLAG_FINAL);
        assert_eq!(threshold_fragments.len(), 1);
        assert_eq!(threshold_fragments[0][0], FLAG_FINAL | FLAG_COMPRESSED);
    }

    #[test]
    fn leaves_payload_uncompressed_when_deflate_is_not_smaller() {
        let value = bytes_value_with_serialized_len(COMPRESSION_THRESHOLD_BYTES, false);
        let serialized = codec::write(&value).expect("test value serializes");
        let deflated = deflate_raw(&serialized).expect("compression succeeds");
        assert!(deflated.len() >= serialized.len());

        let fragments = encode(&value, usize::MAX).expect("encode incompressible value");
        assert_eq!(fragments.len(), 1);
        assert_eq!(fragments[0][0], FLAG_FINAL);
    }

    #[test]
    fn exact_fragment_multiples_have_no_empty_extra_fragment() {
        for (serialized_len, expected_body_lengths) in [
            (FRAGMENT_BODY_BYTES, vec![FRAGMENT_BODY_BYTES]),
            (
                FRAGMENT_BODY_BYTES * 2,
                vec![FRAGMENT_BODY_BYTES, FRAGMENT_BODY_BYTES],
            ),
        ] {
            let value = bytes_value_with_serialized_len(serialized_len, false);
            assert_eq!(
                codec::write(&value).expect("test value serializes").len(),
                serialized_len
            );

            let fragments = encode(&value, usize::MAX).expect("encode exact fragment multiple");
            let body_lengths: Vec<_> = fragments.iter().map(|part| part.len() - 1).collect();
            assert_eq!(body_lengths, expected_body_lengths);
            assert_eq!(fragments.last().map(|part| part[0]), Some(FLAG_FINAL));
            assert!(
                fragments[..fragments.len() - 1]
                    .iter()
                    .all(|part| part[0] == 0)
            );
        }
    }

    #[test]
    fn a_large_string_decodes_within_three_times_its_size() {
        use crate::budget::{Charge, MemoryBudget};
        const MIB: usize = 1024 * 1024;
        // Its bytes, the parse and the value: about 24 MiB at the peak. A
        // string charged at three times its length took about 40 MiB.
        let text: String = (0..8 * MIB)
            .map(|index| char::from(b'a' + u8::try_from(index * 7 % 26).unwrap_or(0)))
            .collect();
        let value = Value::String(text);
        let mut assembler = Assembler::new(MAX_READ_BYTES);
        let mut completed = None;
        for fragment in encode(&value, MAX_WRITE_BYTES).expect("encode") {
            completed = assembler.push_raw(&fragment).expect("fragment");
        }
        let completed = completed.expect("complete message");
        let session = MemoryBudget::new(30 * MIB);
        let manager = MemoryBudget::new(64 * MIB);
        let mut charge = Charge::new(&session, &manager);
        assert!(charge.resize(completed.len()));
        assert_eq!(decode(completed, &mut charge), Ok(value));
    }

    #[test]
    fn charges_cover_what_growing_buffers_really_hold() {
        // Reassembly: what is charged before each push covers the buffer.
        let value = Value::Bytes(random_bytes(5 * FRAGMENT_BODY_BYTES));
        let mut assembler = Assembler::new(MAX_READ_BYTES);
        for fragment in encode(&value, MAX_WRITE_BYTES).expect("encode") {
            let charged = assembler.capacity_for(&fragment);
            match assembler.push_raw(&fragment).expect("fragment") {
                None => assert!(charged >= assembler.buffered_capacity()),
                Some(completed) => assert!(charged >= completed.capacity()),
            }
        }
        // Inflate: what is granted covers the output buffer.
        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&vec![7; 300_000]).expect("deflate");
        let compressed = encoder.finish().expect("deflate");
        let mut granted = 0;
        let output = inflate_raw_bounded(&compressed, MAX_READ_BYTES, &mut |more| {
            granted += more;
            true
        })
        .expect("inflate");
        assert_eq!(output.len(), 300_000);
        assert!(
            granted >= output.capacity(),
            "{granted} < {}",
            output.capacity()
        );
    }

    #[test]
    fn a_compressed_fragment_larger_than_its_output_still_decodes() {
        // A stored DEFLATE block is larger than what it inflates to.
        let serialized = crate::codec::write(&Value::Null).expect("write");
        let mut encoder = DeflateEncoder::new(Vec::new(), Compression::none());
        encoder.write_all(&serialized).expect("deflate");
        let stored = encoder.finish().expect("deflate");
        assert!(stored.len() > serialized.len());
        let mut fragment = vec![FLAG_FINAL | FLAG_COMPRESSED];
        fragment.extend_from_slice(&stored);
        assert_eq!(
            Assembler::new(MAX_READ_BYTES).push(&fragment),
            Ok(Some(Value::Null))
        );
    }

    #[test]
    fn decode_charges_as_it_expands_and_stops_at_the_budget() {
        use crate::budget::{Charge, MemoryBudget};
        const MIB: usize = 1024 * 1024;
        let value = Value::Bytes(vec![0; 3 * MIB]);
        let completed = || {
            let mut assembler = Assembler::new(MAX_READ_BYTES);
            let mut completed = None;
            for fragment in encode(&value, MAX_WRITE_BYTES).expect("encode") {
                completed = assembler.push_raw(&fragment).expect("fragment");
            }
            completed.expect("complete message")
        };
        // A few KiB on the wire, 3 MiB inflated: refused once the inflated
        // output passes a 2 MiB budget, which it never exceeds.
        let session = MemoryBudget::new(2 * MIB);
        let manager = MemoryBudget::new(64 * MIB);
        let mut charge = Charge::new(&session, &manager);
        let small = completed();
        assert!(charge.resize(small.len()));
        assert_eq!(decode(small, &mut charge), Err(MessageError::Budget));
        assert!(session.used() <= 2 * MIB);
        // With room, the charge ends holding exactly the retained size.
        let session = MemoryBudget::new(16 * MIB);
        let mut charge = Charge::new(&session, &manager);
        let room = completed();
        assert!(charge.resize(room.len()));
        assert_eq!(decode(room, &mut charge), Ok(value.clone()));
        assert!(charge.bytes() >= 3 * MIB);
        assert_eq!(session.used(), charge.bytes());
    }

    #[test]
    fn compressed_flag_is_present_on_every_fragment() {
        let mut data = random_bytes(70_000);
        data.resize(170_000, 0);
        let value = Value::Bytes(data);
        let fragments = encode(&value, usize::MAX).expect("encode partially compressible value");

        assert!(fragments.len() > 1);
        assert_eq!(fragments[0][0], FLAG_COMPRESSED);
        assert_eq!(
            fragments.last().map(|part| part[0]),
            Some(FLAG_FINAL | FLAG_COMPRESSED)
        );
        assert!(fragments.iter().all(|part| part[0] & FLAG_COMPRESSED != 0));
    }

    #[test]
    fn rejects_malformed_and_truncated_compressed_streams() {
        let mut assembler = Assembler::new(1024);
        assert_eq!(
            assembler.push(&[FLAG_FINAL | FLAG_COMPRESSED, 0xff]),
            Err(MessageError::Inflate)
        );

        let input = vec![42; 512];
        let mut valid = deflate_raw(&input).expect("compress test bytes");
        assert!(valid.pop().is_some());
        let truncated = fragment(FLAG_FINAL | FLAG_COMPRESSED, &valid);
        assert_eq!(
            Assembler::new(1024).push(&truncated),
            Err(MessageError::Inflate)
        );
    }

    #[test]
    fn stops_inflation_at_the_uncompressed_cap() {
        let input = vec![0; 100_000];
        let bomb = deflate_raw(&input).expect("compress test bytes");
        assert!(bomb.len() < 1024);
        let bomb_fragment = fragment(FLAG_FINAL | FLAG_COMPRESSED, &bomb);
        assert_eq!(
            Assembler::new(1024).push(&bomb_fragment),
            Err(MessageError::TooLarge(1024))
        );
    }
}
