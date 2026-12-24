use super::{test_helpers::*, *};
use std::fs;

/// An open log of records `1..=last` in small segments.
fn log(last: Seq) -> (tempfile::TempDir, Wal) {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	append_all(&mut wal, 1..=last);
	(dir, wal)
}

fn run(seqs: std::ops::RangeInclusive<Seq>) -> FrameRun {
	FrameRun {
		first_seq: *seqs.start(),
		last_seq: *seqs.end(),
		bytes: frames(seqs),
	}
}

#[test]
fn reads_every_frame_across_segments_once() {
	let (dir, wal) = log(20);
	assert!(segments(dir.path()).len() > 2);
	let committed = wal.position().unwrap();
	let mut cursor = FrameCursor::at(dir.path(), 1);
	let mut seen = Vec::new();
	let got = cursor.read(committed, usize::MAX, |seq, payload| {
		seen.push((seq, payload.to_vec()));
		Ok(())
	});
	assert_eq!(got.unwrap(), Some(run(1..=20)));
	assert_eq!(seen, payloads(1..=20));
	assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
	assert_eq!(cursor.next_seq(), 21);
}

#[test]
fn starts_at_any_record_and_at_record_1_for_seq_0() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	for from in 1..=20 {
		let mut cursor = FrameCursor::at(dir.path(), from);
		let got = cursor.read(committed, usize::MAX, accept).unwrap();
		assert_eq!(got, Some(run(from..=20)));
	}
	assert_eq!(FrameCursor::at(dir.path(), 0).next_seq(), 1);
}

#[test]
fn reads_in_runs_under_the_byte_bound() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	let mut cursor = FrameCursor::at(dir.path(), 3);
	let mut got = Vec::new();
	let mut checked = Vec::new();
	loop {
		let check = |seq, _: &[u8]| {
			checked.push(seq);
			Ok(())
		};
		let Some(run) = cursor.read(committed, 80, check).unwrap() else {
			break;
		};
		assert!(run.bytes.len() <= 80);
		assert_eq!(
			check_frames(&run.bytes, run.first_seq, accept).unwrap(),
			run.last_seq
		);
		got.extend(run.bytes);
	}
	assert_eq!(got, frames(3..=20));
	// A frame that did not fit is checked by the read that returns it, not before.
	assert_eq!(checked, (3..=20).collect::<Vec<_>>());
}

#[test]
fn a_frame_larger_than_the_bound_still_comes_alone() {
	let (dir, wal) = log(20);
	assert!(segments(dir.path()).len() > 2);
	let committed = wal.position().unwrap();
	for max_bytes in [0, 1] {
		let mut cursor = FrameCursor::at(dir.path(), 1);
		for seq in 1..=20 {
			let got = cursor.read(committed, max_bytes, accept).unwrap();
			assert_eq!(got, Some(run(seq..=seq)), "bound {max_bytes}");
		}
		assert_eq!(cursor.read(committed, max_bytes, accept).unwrap(), None);
	}
}

#[test]
fn stops_at_the_committed_position_and_follows_later_commits() {
	let (dir, mut wal) = log(4);
	let committed = wal.position().unwrap();
	let mut cursor = FrameCursor::at(dir.path(), 1);
	// On disk, but past the committed position it is shown: not read.
	append_all(&mut wal, 5..=8);
	let got = cursor.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(1..=4)));
	assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
	let committed = wal.position().unwrap();
	let got = cursor.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(5..=8)));
	append_all(&mut wal, 9..=20);
	let committed = wal.position().unwrap();
	let got = cursor.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(9..=20)));
}

#[test]
fn a_pruned_start_is_missing() {
	let (dir, wal) = log(20);
	fs::remove_file(&segments(dir.path())[0].1).unwrap();
	let mut cursor = FrameCursor::at(dir.path(), 1);
	assert!(matches!(
		cursor.read(wal.position().unwrap(), usize::MAX, accept),
		Err(WalError::Missing { seq: 1, .. })
	));
}

/// A committed position means that the log had an open segment, so an empty listing is a loss.
/// `None` would tell a follower that it is up to date.
#[test]
fn a_log_whose_segments_are_all_gone_is_missing() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	let mut caught_up = FrameCursor::at(dir.path(), 1);
	let got = caught_up.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(1..=20)));
	assert_eq!(caught_up.read(committed, usize::MAX, accept).unwrap(), None);
	for (_, path) in segments(dir.path()) {
		fs::remove_file(path).unwrap();
	}
	for from in [1, 7, 21] {
		let mut cursor = FrameCursor::at(dir.path(), from);
		for _ in 0..2 {
			assert!(matches!(
				cursor.read(committed, usize::MAX, accept),
				Err(WalError::Missing { seq, .. }) if seq == from
			));
		}
	}
}

#[test]
fn a_missing_middle_segment_is_reported() {
	let (dir, wal) = log(20);
	let segments = segments(dir.path());
	let missing = segments[1].0;
	let before = &segments[0].1;
	fs::remove_file(&segments[1].1).unwrap();
	let committed = wal.position().unwrap();
	// Reached from the segment before it.
	assert!(matches!(
		FrameCursor::at(dir.path(), 1).read(committed, usize::MAX, accept),
		Err(WalError::Hole { seq, after }) if seq == missing && after == *before
	));
	// Started inside it: the segment before it ends too early.
	assert!(matches!(
		FrameCursor::at(dir.path(), missing + 1).read(committed, usize::MAX, accept),
		Err(WalError::Hole { seq, after }) if seq == missing && after == *before
	));
}

/// A record's seq is its position, so nothing in a frame would show that the cursor returns
/// another record than the one it was asked for.
#[test]
fn a_cursor_ahead_of_the_log_never_returns_an_earlier_record() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	append_all(&mut wal, 1..=4);
	let mut cursor = FrameCursor::at(dir.path(), 10);
	let committed = wal.position().unwrap();
	assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
	append_all(&mut wal, 5..=12);
	let committed = wal.position().unwrap();
	assert!(matches!(
		cursor.read(committed, usize::MAX, accept),
		Err(WalError::SeqGap {
			expected: 10,
			got: 5,
			..
		})
	));
	let got = cursor.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(10..=12)));
}

#[test]
fn a_damaged_committed_frame_is_corrupt() {
	let (dir, wal) = log(4);
	let committed = wal.position().unwrap();
	let (_, path) = last_segment(dir.path());
	let whole = fs::read(&path).unwrap();
	let last = frames(1..=3).len();
	for (byte, why) in [
		(last, "header crc mismatch"),
		(whole.len() - 1, "payload crc mismatch"),
	] {
		let mut bytes = whole.clone();
		bytes[byte] ^= 0xff;
		fs::write(&path, &bytes).unwrap();
		let mut cursor = FrameCursor::at(dir.path(), 1);
		assert!(matches!(
			cursor.read(committed, usize::MAX, accept),
			Err(WalError::Corrupt { path: bad, offset, reason })
				if bad == path && offset == last as u64 && reason == why
		));
	}
}

/// Nothing is appended to a sealed segment any more, so a frame cut short there is damage. `None`
/// would tell a follower that it is up to date.
#[test]
fn a_sealed_segment_that_ends_inside_a_frame_is_corrupt() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	let segments = segments(dir.path());
	let (path, last) = (&segments[0].1, segments[1].0 - 1);
	let start = frames(1..=last - 1).len() as u64;
	let assert_cut = |cursor: &mut FrameCursor, max_bytes| {
		let error = cursor.read(committed, max_bytes, accept).unwrap_err();
		assert!(
			matches!(
				&error,
				WalError::Corrupt { path: bad, offset, reason: "truncated frame" }
					if bad == path && *offset == start
			),
			"{error:?}"
		);
	};
	// Inside the payload, then inside the header.
	for len in [file_len(path) - 3, start + 5] {
		set_len(path, len);
		// The read that reaches the cut fails, and so does every later one.
		let mut cursor = FrameCursor::at(dir.path(), 1);
		for _ in 0..3 {
			assert_cut(&mut cursor, usize::MAX);
		}
		// A read looks one frame past its run, so the last one before the cut fails with it.
		let mut cursor = FrameCursor::at(dir.path(), 1);
		for seq in 1..last - 1 {
			let got = cursor.read(committed, 1, accept).unwrap();
			assert_eq!(got, Some(run(seq..=seq)));
		}
		for _ in 0..3 {
			assert_cut(&mut cursor, 1);
		}
	}
	// Also while skipping to a later record, whose own segment is gone.
	fs::remove_file(&segments[1].1).unwrap();
	assert_cut(&mut FrameCursor::at(dir.path(), last + 1), usize::MAX);
}

/// The open segment may still grow, so there a frame that does not end by the committed length is
/// "not yet", never an error.
#[test]
fn a_frame_past_the_committed_length_of_the_open_segment_is_not_yet_there() {
	let (dir, wal) = log(4);
	let whole = wal.position().unwrap();
	for cut in [1, frames(4..=4).len() as u64 - 5] {
		let committed = Position {
			len: whole.len - cut,
			..whole
		};
		let mut cursor = FrameCursor::at(dir.path(), 1);
		let got = cursor.read(committed, usize::MAX, accept).unwrap();
		assert_eq!(got, Some(run(1..=3)));
		assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
		let got = cursor.read(whole, usize::MAX, accept).unwrap();
		assert_eq!(got, Some(run(4..=4)));
	}
}

#[test]
fn a_rejected_payload_fails_the_read() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	let (first, path) = segments(dir.path()).swap_remove(1);
	let bad = first + 1;
	let read_with = |reject: Reject| {
		FrameCursor::at(dir.path(), 1)
			.read(committed, usize::MAX, |seq, _| {
				if seq == bad {
					Err(reject)
				} else {
					Ok(())
				}
			})
			.unwrap_err()
	};
	let at = frames(first..=first).len() as u64;
	assert!(matches!(
		read_with(Reject::Corrupt("does not decode")),
		WalError::Corrupt { path: found, offset, reason: "does not decode" }
			if found == path && offset == at
	));
	assert!(matches!(
		read_with(Reject::SeqGap { got: 99 }),
		WalError::SeqGap { expected, got: 99, .. } if expected == bad
	));
}

/// A follower that keeps its cursor after an error must not skip the frames it never got.
#[test]
fn a_failed_read_leaves_the_cursor_where_it_was() {
	let (dir, wal) = log(20);
	let committed = wal.position().unwrap();
	let bad = segments(dir.path())[1].0 + 1;
	let mut cursor = FrameCursor::at(dir.path(), 1);
	assert_eq!(cursor.read(committed, 1, accept).unwrap(), Some(run(1..=1)));
	for _ in 0..2 {
		let refused = cursor.read(committed, usize::MAX, |seq, _| {
			if seq == bad {
				Err(Reject::Corrupt("refused"))
			} else {
				Ok(())
			}
		});
		assert!(matches!(refused, Err(WalError::Corrupt { .. })));
		assert_eq!(cursor.next_seq(), 2);
	}
	let got = cursor.read(committed, usize::MAX, accept).unwrap();
	assert_eq!(got, Some(run(2..=20)));
}

/// No seq follows `Seq::MAX`, so no log holds that record.
#[test]
fn a_record_without_a_next_seq_is_corrupt() {
	let dir = tempfile::tempdir().unwrap();
	let bytes = frames(1..=2);
	let second = frames(1..=1).len() as u64;
	for (first_seq, at) in [(Seq::MAX, 0), (Seq::MAX - 1, second)] {
		let path = dir.path().join(names::segment_name(first_seq));
		fs::write(&path, &bytes).unwrap();
		let len = bytes.len() as u64;
		let read = FrameCursor::at(dir.path(), first_seq).read(
			Position { first_seq, len },
			usize::MAX,
			accept,
		);
		let checked = check_frames(&bytes, first_seq, accept);
		for error in [read.unwrap_err(), checked.unwrap_err()] {
			assert!(
				matches!(&error, WalError::Corrupt { offset, .. } if *offset == at),
				"{error:?}"
			);
		}
		fs::remove_file(path).unwrap();
	}
}

#[test]
fn check_frames_takes_whole_frames_only() {
	let bytes = frames(4..=6);
	let mut seen = Vec::new();
	let last = check_frames(&bytes, 4, |seq, payload| {
		seen.push((seq, payload.to_vec()));
		Ok(())
	});
	assert_eq!(last.unwrap(), 6);
	assert_eq!(seen, payloads(4..=6));

	let last_frame = frames(4..=5).len();
	let mut flipped = bytes.clone();
	*flipped.last_mut().unwrap() ^= 1;
	let trailing = [&bytes[..], &[0; 20]].concat();
	let cases: [(&[u8], usize, &str); 5] = [
		(&bytes[..bytes.len() - 1], last_frame, "truncated frame"),
		(&bytes[..last_frame + 3], last_frame, "truncated frame"),
		(&flipped, last_frame, "payload crc mismatch"),
		(&trailing, bytes.len(), "header crc mismatch"),
		(&[], 0, "no frame"),
	];
	for (bytes, at, why) in cases {
		let error = check_frames(bytes, 4, accept).unwrap_err();
		assert!(
			matches!(
				&error,
				WalError::Corrupt { path, offset, reason }
					if path.as_os_str() == "<frames>" && *offset == at as u64 && *reason == why
			),
			"{why}: {error:?}"
		);
	}
}

#[test]
fn check_frames_maps_a_rejection() {
	let bytes = frames(4..=6);
	let check = |reject: Reject| {
		check_frames(
			&bytes,
			4,
			|seq, _| if seq == 5 { Err(reject) } else { Ok(()) },
		)
		.unwrap_err()
	};
	let at = frames(4..=4).len() as u64;
	assert!(matches!(
		check(Reject::Corrupt("odd")),
		WalError::Corrupt { offset, reason: "odd", .. } if offset == at
	));
	assert!(matches!(
		check(Reject::SeqGap { got: 9 }),
		WalError::SeqGap {
			expected: 5,
			got: 9,
			..
		}
	));
}
