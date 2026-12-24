//! Record framing: `len: u32 LE | crc32(len): u32 LE | crc32(payload): u32 LE | payload`.
//! The length has its own CRC, so a corrupt length is never mistaken for a frame that a
//! crash cut short.

use super::WalError;

/// What comes before a payload.
pub const HEADER_LEN: usize = 12;

/// `payload` as one frame.
pub fn wrap(payload: &[u8]) -> Result<Vec<u8>, WalError> {
	let len = frame_len(payload.len())?.to_le_bytes();
	let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
	frame.extend_from_slice(&len);
	frame.extend_from_slice(&crc32fast::hash(&len).to_le_bytes());
	frame.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
	frame.extend_from_slice(payload);
	Ok(frame)
}

/// The length field of a payload of `len` bytes.
fn frame_len(len: usize) -> Result<u32, WalError> {
	u32::try_from(len).map_err(|_| WalError::RecordTooLarge(len))
}

/// The frame at the start of a byte slice.
#[derive(Debug, PartialEq, Eq)]
pub enum Frame<'a> {
	/// Complete, with both CRCs matching. `len` counts the header.
	Valid {
		/// The record's bytes, without the header.
		payload: &'a [u8],
		/// The length of the whole frame.
		len: usize,
	},
	/// The bytes end inside the header, or the header checks out and the bytes end inside
	/// the payload.
	Truncated,
	/// The header is complete but fails its CRC, so its length cannot be trusted.
	BadHeader,
	/// The header checks out and the payload is complete, but the payload fails its CRC.
	/// `len` counts the header.
	BadPayload {
		/// The length of the whole frame.
		len: usize,
	},
}

impl Frame<'_> {
	/// Whether this bad frame is what a crash leaves at the end of the file being written.
	/// `rest` is every byte from the frame on. A torn tail is a partial header, a payload
	/// that runs past the end, a bad payload that ends exactly at the end, or only zeros.
	pub fn is_torn_tail(&self, rest: &[u8]) -> bool {
		match self {
			Frame::Valid { .. } => false,
			Frame::Truncated => true,
			Frame::BadPayload { len } => *len == rest.len(),
			Frame::BadHeader => rest.iter().all(|b| *b == 0),
		}
	}

	/// `is_torn_tail`, for a file whose space was reserved before it was written: part of a frame
	/// then has zeros behind it. So a bad payload with only zeros after it is a torn tail too, and
	/// so is a bad header with only zeros after it.
	pub fn is_torn_tail_reserved(&self, rest: &[u8]) -> bool {
		let zeros_after = |len| rest.iter().skip(len).all(|byte| *byte == 0);
		self.is_torn_tail(rest)
			|| match self {
				Frame::Valid { .. } | Frame::Truncated => false,
				Frame::BadHeader => zeros_after(HEADER_LEN),
				Frame::BadPayload { len } => zeros_after(*len),
			}
	}

	/// What is wrong with a bad frame that is not a torn tail.
	pub fn fault(&self) -> &'static str {
		match self {
			Frame::Valid { .. } => "valid frame",
			Frame::Truncated => "truncated frame",
			Frame::BadHeader => "header crc mismatch",
			Frame::BadPayload { .. } => "payload crc mismatch",
		}
	}
}

/// The frame at the start of `bytes`. Inlined: a replay calls it for every record, from another crate.
#[inline]
pub fn read(bytes: &[u8]) -> Frame<'_> {
	let Some((header, rest)) = bytes.split_first_chunk::<HEADER_LEN>() else {
		return Frame::Truncated;
	};
	let [l0, l1, l2, l3, h0, h1, h2, h3, p0, p1, p2, p3] = *header;
	let len_bytes = [l0, l1, l2, l3];
	if crc32fast::hash(&len_bytes) != u32::from_le_bytes([h0, h1, h2, h3]) {
		return Frame::BadHeader;
	}
	let len = u32::from_le_bytes(len_bytes) as usize;
	let Some(payload) = rest.get(..len) else {
		return Frame::Truncated;
	};
	if crc32fast::hash(payload) == u32::from_le_bytes([p0, p1, p2, p3]) {
		Frame::Valid {
			payload,
			len: HEADER_LEN + len,
		}
	} else {
		Frame::BadPayload {
			len: HEADER_LEN + len,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const PAYLOAD: &[u8] = b"some payload";

	fn frame() -> Vec<u8> {
		wrap(PAYLOAD).unwrap()
	}

	#[test]
	fn roundtrip() {
		let frame = frame();
		assert_eq!(frame.len(), HEADER_LEN + PAYLOAD.len());
		assert_eq!(
			read(&frame),
			Frame::Valid {
				payload: PAYLOAD,
				len: frame.len()
			}
		);
	}

	#[test]
	fn the_format_is_pinned() {
		let expected: [u8; 15] = [
			0x03, 0x00, 0x00, 0x00, // len
			0xf2, 0x70, 0xf1, 0x33, // crc32(len)
			0xc2, 0x41, 0x24, 0x35, // crc32(payload)
			b'a', b'b', b'c',
		];
		assert_eq!(wrap(b"abc").unwrap(), expected);
	}

	#[test]
	fn short_bytes_are_truncated_at_every_cut() {
		let frame = frame();
		for cut in 0..frame.len() {
			assert_eq!(read(&frame[..cut]), Frame::Truncated, "cut at {cut}");
		}
	}

	#[test]
	fn a_flipped_length_byte_fails_the_header_crc() {
		for byte in 0..4 {
			let mut frame = frame();
			frame[byte] ^= 0x40;
			assert_eq!(read(&frame), Frame::BadHeader, "byte {byte}");
		}
	}

	#[test]
	fn a_flipped_payload_byte_fails_the_payload_crc() {
		let mut frame = frame();
		frame[HEADER_LEN] ^= 1;
		assert_eq!(read(&frame), Frame::BadPayload { len: frame.len() });
	}

	#[test]
	fn only_what_a_crash_leaves_is_a_torn_tail() {
		let mut bad_payload = frame();
		bad_payload[HEADER_LEN] ^= 1;
		let mut followed = bad_payload.clone();
		followed.extend_from_slice(&frame());
		let zeros = vec![0; 64];
		let mut zeros_then_byte = zeros.clone();
		zeros_then_byte[63] = 1;
		let cases: [(&str, &[u8], bool); 6] = [
			("valid", &frame(), false),
			("truncated", &frame()[..HEADER_LEN + 1], true),
			("bad payload at the end", &bad_payload, true),
			("bad payload followed by bytes", &followed, false),
			("zeros to the end", &zeros, true),
			("zero header, then a byte", &zeros_then_byte, false),
		];
		for (case, bytes, torn) in cases {
			assert_eq!(read(bytes).is_torn_tail(bytes), torn, "{case}");
		}
	}

	/// `bytes`, then 40 reserved zeros and `last`.
	fn before_zeros(bytes: &[u8], last: u8) -> Vec<u8> {
		[bytes, &[0; 40], &[last]].concat()
	}

	#[test]
	fn in_reserved_space_a_bad_frame_before_zeros_is_torn_too() {
		let mut bad_payload = frame();
		bad_payload[HEADER_LEN] ^= 1;
		let mut cases = vec![
			// The torn tails of the strict rule.
			("truncated", frame()[..HEADER_LEN + 1].to_vec(), true, true),
			("bad payload at the end", bad_payload.clone(), true, true),
			("zeros to the end", vec![0; 64], true, true),
			// The rest are torn in reserved space only, or not at all.
			(
				"bad payload, zeros",
				before_zeros(&bad_payload, 0),
				false,
				true,
			),
			(
				"bad payload, a byte",
				before_zeros(&bad_payload, 1),
				false,
				false,
			),
			(
				"zero header, a byte",
				before_zeros(&[0; HEADER_LEN], 1),
				false,
				false,
			),
			("valid", before_zeros(&frame(), 0), false, false),
		];
		for cut in [1, 4, 8, 11, HEADER_LEN, HEADER_LEN + 3] {
			let part = &frame()[..cut];
			cases.push(("part, zeros", before_zeros(part, 0), false, true));
			cases.push(("part, a byte", before_zeros(part, 1), false, false));
		}
		for (case, bytes, strict, reserved) in cases {
			let frame = read(&bytes);
			assert_eq!(frame.is_torn_tail(&bytes), strict, "{case}: {frame:?}");
			let torn = frame.is_torn_tail_reserved(&bytes);
			assert_eq!(torn, reserved, "{case}: {frame:?}");
		}
	}

	#[test]
	fn a_payload_over_u32_max_is_too_large() {
		let len = u32::MAX as usize;
		assert_eq!(frame_len(len).unwrap(), u32::MAX);
		assert!(matches!(
			frame_len(len + 1),
			Err(WalError::RecordTooLarge(got)) if got == len + 1
		));
	}
}
