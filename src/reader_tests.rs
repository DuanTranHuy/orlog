use super::{frame::HEADER_LEN, test_helpers::*, *};
use std::{
	fs,
	path::{Path, PathBuf},
};

/// A way to damage a whole-frame segment, given the offset of its last frame, with where the
/// torn tail starts and why the same bytes are corrupt once they are not at the end of the log.
struct Damage {
	case: &'static str,
	apply: fn(&mut Vec<u8>, usize),
	/// The torn tail starts at the end of the original bytes, not at its last frame.
	after_the_last_frame: bool,
	reason: &'static str,
}

/// Every kind of torn tail.
const TORN: [Damage; 5] = [
	Damage {
		case: "partial header",
		apply: |bytes, last| bytes.truncate(last + HEADER_LEN - 1),
		after_the_last_frame: false,
		reason: "truncated frame",
	},
	Damage {
		case: "payload past the end",
		apply: |bytes, _| bytes.truncate(bytes.len() - 1),
		after_the_last_frame: false,
		reason: "truncated frame",
	},
	Damage {
		case: "bad payload ending at the end",
		apply: |bytes, _| *bytes.last_mut().unwrap() ^= 0xff,
		after_the_last_frame: false,
		reason: "payload crc mismatch",
	},
	Damage {
		case: "zeros for a whole header and more",
		apply: |bytes, _| bytes.extend([0; 100]),
		after_the_last_frame: true,
		reason: "header crc mismatch",
	},
	Damage {
		case: "zeros in place of the last frame",
		apply: |bytes, last| bytes[last..].fill(0),
		after_the_last_frame: false,
		reason: "header crc mismatch",
	},
];

/// Damages the segment at `path`, whose last record is `last_seq`. Returns the offset of the
/// first bad frame and the file's new length.
fn damage(path: &Path, last_seq: Seq, damage: &Damage) -> (u64, u64) {
	let mut bytes = fs::read(path).unwrap();
	let end = bytes.len();
	let last_frame = end - frames(last_seq..=last_seq).len();
	(damage.apply)(&mut bytes, last_frame);
	fs::write(path, &bytes).unwrap();
	let bad = if damage.after_the_last_frame {
		end
	} else {
		last_frame
	};
	(bad as u64, bytes.len() as u64)
}

fn assert_corrupt(dir: &Path, at: (&Path, u64), why: &'static str, case: &str) {
	let before = files(dir);
	let error = scan(dir, 0, accept).unwrap_err();
	assert!(
		matches!(
			&error,
			WalError::Corrupt { path, offset, reason }
				if path == at.0 && *offset == at.1 && *reason == why
		),
		"{case}: {error:?}"
	);
	assert_eq!(files(dir), before, "{case}");
}

#[test]
fn a_directory_without_segments_holds_no_record() {
	let dir = tempfile::tempdir().unwrap();
	for after in [0, 5, Seq::MAX] {
		let scan = scan(dir.path(), after, accept).unwrap();
		assert_eq!((scan.last_seq, &scan.tail), (0, &None));
		assert_eq!(scan.settle().unwrap(), None);
	}
	assert!(files(dir.path()).is_empty());
}

#[test]
fn each_torn_tail_is_reported_and_settle_cuts_it() {
	for torn in &TORN {
		let dir = tempfile::tempdir().unwrap();
		write(dir.path(), 20);
		let (_, path) = last_segment(dir.path());
		let (valid_len, len) = damage(&path, 20, torn);
		let last_seq = if torn.after_the_last_frame { 20 } else { 19 };
		let before = files(dir.path());

		let mut seen = Vec::new();
		let found = scan(dir.path(), 0, |seq, payload| {
			seen.push((seq, payload.to_vec()));
			Ok(())
		})
		.unwrap();
		assert_eq!(seen, payloads(1..=last_seq), "{}", torn.case);
		assert_eq!(found.last_seq, last_seq, "{}", torn.case);
		let tail = TornTail {
			path: path.clone(),
			valid_len,
			discarded: len - valid_len,
		};
		assert_eq!(found.tail.as_ref(), Some(&tail), "{}", torn.case);
		assert_eq!(files(dir.path()), before, "{}", torn.case);

		// The bytes are gone after it, so it says what it cut.
		assert_eq!(found.settle().unwrap(), Some(tail), "{}", torn.case);
		assert_eq!(file_len(&path), valid_len, "{}", torn.case);
		assert_eq!(files(dir.path()).len(), before.len(), "{}", torn.case);
		assert_eq!(read(dir.path()), payloads(1..=last_seq), "{}", torn.case);
	}
}

#[test]
fn the_same_damage_in_an_earlier_segment_is_corrupt() {
	for torn in &TORN {
		let dir = tempfile::tempdir().unwrap();
		write(dir.path(), 20);
		let segments = segments(dir.path());
		let (path, last_seq) = (&segments[0].1, segments[1].0 - 1);
		let (offset, _) = damage(path, last_seq, torn);
		assert_corrupt(dir.path(), (path, offset), torn.reason, torn.case);
	}
}

#[test]
fn the_same_damage_followed_by_bytes_is_corrupt() {
	for torn in &TORN {
		let dir = tempfile::tempdir().unwrap();
		write(dir.path(), 20);
		let (_, path) = last_segment(dir.path());
		let (offset, _) = damage(&path, 20, torn);
		let mut bytes = fs::read(&path).unwrap();
		bytes.extend(frames(21..=23));
		fs::write(&path, &bytes).unwrap();
		// A frame cut short takes the bytes after it for its own.
		let reason = match torn.case {
			"partial header" | "payload past the end" => "payload crc mismatch",
			_ => torn.reason,
		};
		assert_corrupt(dir.path(), (&path, offset), reason, torn.case);
	}
}

#[test]
fn a_corrupt_length_is_never_a_torn_tail() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (_, path) = last_segment(dir.path());
	let whole = fs::read(&path).unwrap();
	let final_frame = whole.len() - frames(20..=20).len();
	// The length then points far past the end of the file. Without its own CRC this would look
	// like a frame a crash cut short, and `settle` would cut every committed record from it on.
	for offset in [0, final_frame] {
		let mut bytes = whole.clone();
		bytes[offset + 3] ^= 0x40;
		fs::write(&path, &bytes).unwrap();
		let at = (path.as_path(), offset as u64);
		assert_corrupt(dir.path(), at, "header crc mismatch", "corrupt length");
	}
}

#[test]
fn missing_segments_are_reported() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let segments = segments(dir.path());
	fs::remove_file(&segments[1].1).unwrap();
	assert!(matches!(
		scan(dir.path(), 0, accept),
		Err(WalError::Hole { seq, after }) if seq == segments[1].0 && after == segments[0].1
	));
	fs::remove_file(&segments[0].1).unwrap();
	assert!(matches!(
		scan(dir.path(), 0, accept),
		Err(WalError::Missing { seq: 1, .. })
	));
	// The log starts at the third segment, so the record before it is the last one missing.
	let first = segments[2].0;
	assert!(matches!(
		scan(dir.path(), first - 2, accept),
		Err(WalError::Missing { seq, .. }) if seq == first - 1
	));
	assert_eq!(scan(dir.path(), first - 1, accept).unwrap().last_seq, 20);
}

#[test]
fn after_skips_whole_earlier_segments_only() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let segments = segments(dir.path());
	// Nobody reads the first segment once `after` covers it.
	fs::write(&segments[0].1, b"damaged").unwrap();
	let second = segments[1].0;
	assert!(scan(dir.path(), second - 2, accept).is_err());
	for after in 0..=25 {
		let Some((first_read, _)) = segments[1..].iter().rfind(|(first, _)| *first <= after + 1)
		else {
			continue;
		};
		let mut seen = Vec::new();
		let found = scan(dir.path(), after, |seq, payload| {
			seen.push((seq, payload.to_vec()));
			Ok(())
		})
		.unwrap();
		// Records at or below `after` in the first segment read are checked too.
		assert_eq!(seen, payloads(*first_read..=20), "after {after}");
		assert_eq!(found.last_seq, 20);
	}
}

#[test]
fn a_rejected_payload_fails_the_scan() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (first, path): (Seq, PathBuf) = segments(dir.path()).swap_remove(1);
	let bad = first + 1;
	let before = files(dir.path());
	let scan_with = |reject: Reject| {
		let mut calls = 0;
		let result = scan(dir.path(), 0, |seq, _| {
			calls += 1;
			if seq == bad {
				Err(reject)
			} else {
				Ok(())
			}
		});
		assert_eq!(calls, bad, "nothing is checked after a rejection");
		result.unwrap_err()
	};
	let at = frames(first..=first).len() as u64;
	assert!(matches!(
		scan_with(Reject::Corrupt("does not decode")),
		WalError::Corrupt { path: found, offset, reason: "does not decode" }
			if found == path && offset == at
	));
	assert!(matches!(
		scan_with(Reject::SeqGap { got: 99 }),
		WalError::SeqGap { expected, got: 99, .. } if expected == bad
	));
	assert_eq!(files(dir.path()), before);
}

#[test]
fn settle_keeps_a_whole_log_as_it_is() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let before = files(dir.path());
	scan(dir.path(), 0, accept).unwrap().settle().unwrap();
	assert_eq!(files(dir.path()), before);
}

#[test]
fn a_settled_log_reopens_after_its_last_record() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (_, path) = last_segment(dir.path());
	set_len(&path, file_len(&path) - 3);
	scan(dir.path(), 0, accept).unwrap().settle().unwrap();
	append_all(&mut Wal::open(dir.path(), small(), 20).unwrap(), 20..=25);
	assert_eq!(read(dir.path()), payloads(1..=25));
}

#[test]
fn a_segment_cut_to_nothing_still_names_the_next_record() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (first, path) = last_segment(dir.path());
	set_len(&path, 5);
	let found = scan(dir.path(), 0, accept).unwrap();
	assert_eq!(found.last_seq, first - 1);
	assert_eq!(found.tail.as_ref().unwrap().valid_len, 0);
	found.settle().unwrap();
	let mut wal = Wal::open(dir.path(), small(), first).unwrap();
	append_all(&mut wal, first..=20);
	assert_eq!(read(dir.path()), payloads(1..=20));
}

/// No seq follows `Seq::MAX`, so no log holds that record.
#[test]
fn a_record_without_a_next_seq_is_corrupt() {
	let dir = tempfile::tempdir().unwrap();
	let second = frames(1..=1).len() as u64;
	for (first_seq, at) in [(Seq::MAX, 0), (Seq::MAX - 1, second)] {
		let path = dir.path().join(names::segment_name(first_seq));
		fs::write(&path, frames(1..=2)).unwrap();
		let error = scan(dir.path(), first_seq - 1, accept).unwrap_err();
		assert!(
			matches!(&error, WalError::Corrupt { path: bad, offset, .. } if *bad == path && *offset == at),
			"{error:?}"
		);
		fs::remove_file(path).unwrap();
	}
}

#[test]
fn debug_shows_the_length_of_the_last_segment_and_not_its_bytes() {
	let dir = tempfile::tempdir().unwrap();
	append_all(&mut Wal::create(dir.path(), one_segment()).unwrap(), 1..=20);
	let scan = scan(dir.path(), 0, accept).unwrap();
	let shown = format!("{scan:?}");
	let len = frames(1..=20).len();
	assert!(shown.contains("last_seq: 20"), "{shown}");
	assert!(shown.contains(&format!("valid_len: {len}")), "{shown}");
	assert!(shown.len() < len, "{shown}");
}
