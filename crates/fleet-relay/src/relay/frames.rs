//! Binary relay data frames (wire spec §2.6).

use crate::device::DeviceId;

use super::{MAX_FRAME_BYTES, RelaySendError};

const HEADER_LENGTH: usize = super::FRAME_HEADER_BYTES;
const MIN_PAYLOAD_LENGTH: usize = 16;

/// Encodes one opaque payload addressed to `to`.
pub(crate) fn encode(to: &DeviceId, payload: Vec<u8>) -> Result<Vec<u8>, RelaySendError> {
    if payload.len() < MIN_PAYLOAD_LENGTH || payload.len() > MAX_FRAME_BYTES - HEADER_LENGTH {
        return Err(RelaySendError::InvalidFrame);
    }

    let mut frame = Vec::with_capacity(HEADER_LENGTH + payload.len());
    frame.extend_from_slice(&[0x01, 22]);
    frame.extend_from_slice(to.as_str().as_bytes());
    frame.extend(payload);
    Ok(frame)
}

/// Decodes a relay data frame into its rewritten source id and borrowed payload.
pub(crate) fn decode(frame: &[u8]) -> Option<(DeviceId, &[u8])> {
    if frame.len() < HEADER_LENGTH + MIN_PAYLOAD_LENGTH || frame.len() > MAX_FRAME_BYTES {
        return None;
    }
    if frame[0] != 0x01 || usize::from(frame[1]) != DeviceId::LEN {
        return None;
    }

    let id = std::str::from_utf8(&frame[2..HEADER_LENGTH]).ok()?;
    let id = DeviceId::parse(id).ok()?;
    Some((id, &frame[HEADER_LENGTH..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn device_id() -> DeviceId {
        DeviceId::parse("ZbYGc9btiEvwHCwiLYKtoA").unwrap()
    }

    #[test]
    fn encodes_the_relay_data_header_and_opaque_payload() {
        let id = device_id();
        let payload = vec![0xa5; MIN_PAYLOAD_LENGTH];
        let frame = encode(&id, payload.clone()).unwrap();

        assert_eq!(&frame[..HEADER_LENGTH], b"\x01\x16ZbYGc9btiEvwHCwiLYKtoA");
        assert_eq!(&frame[HEADER_LENGTH..], payload);
        assert_eq!(decode(&frame), Some((id, &frame[HEADER_LENGTH..])));
    }

    #[test]
    fn enforces_minimum_and_maximum_frame_sizes() {
        let id = device_id();
        assert_eq!(
            encode(&id, vec![0; MIN_PAYLOAD_LENGTH - 1]),
            Err(RelaySendError::InvalidFrame)
        );
        let maximum_payload = vec![0; MAX_FRAME_BYTES - HEADER_LENGTH];
        let frame = encode(&id, maximum_payload).unwrap();
        assert_eq!(frame.len(), MAX_FRAME_BYTES);
        assert_eq!(
            decode(&frame).map(|(_, payload)| payload.len()),
            Some(MAX_FRAME_BYTES - HEADER_LENGTH)
        );
        assert_eq!(
            encode(&id, vec![0; MAX_FRAME_BYTES - HEADER_LENGTH + 1]),
            Err(RelaySendError::InvalidFrame)
        );
    }

    #[test]
    fn rejects_malformed_headers_and_truncated_frames() {
        let mut valid = encode(&device_id(), vec![0x7c; MIN_PAYLOAD_LENGTH]).unwrap();
        assert!(decode(&valid).is_some());

        valid[0] = 0x02;
        assert!(decode(&valid).is_none());
        valid[0] = 0x01;
        valid[1] = 21;
        assert!(decode(&valid).is_none());
        valid[1] = 22;
        valid[2] = b'+';
        assert!(decode(&valid).is_none());
        assert!(decode(&valid[..HEADER_LENGTH + MIN_PAYLOAD_LENGTH - 1]).is_none());
        assert!(decode(&valid[..HEADER_LENGTH - 1]).is_none());
    }
}
