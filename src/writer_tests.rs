use super::{names::segment_name, test_helpers::*, *};
use std::{fs, io};

#[test]
fn appended_records_come_back_in_order_from_seq_1() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	assert_eq!(wal.next_seq(), 1);
	append_all(&mut wal, 1..=5);
	// An empty payload is a record too.
	assert_eq!(wal.append(b"").unwrap(), 6);
	wal.commit().unwrap();
	assert_eq!(wal.next_seq(), 7);
	let mut expected = payloads(1..=5);
	expected.push((6, Vec::new()));
	assert_eq!(read(dir.path()), expected);
}

#[test]
fn options_default_to_a_lock_and_no_preallocation() {
	assert_eq!(
		WalOptions::new(7),
		WalOptions {
			segment_bytes: 7,
			preallocate: false,
			lock_file: Some("wal.lock"),
		}
	);
}

#[test]
fn create_makes_the_directory_and_refuses_one_with_segments() {
	let parent = tempfile::tempdir().unwrap();
	let dir = parent.path().join("a").join("b");
	write(&dir, 2);
	let before = files(&dir);
	assert!(matches!(
		Wal::create(&dir, small()),
		Err(WalError::NotEmpty(path)) if path == dir
	));
	assert_eq!(files(&dir), before);
}

#[test]
fn a_full_segment_is_closed_and_the_next_is_named_after_its_first_record() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let segments = segments(dir.path());
	assert!(segments.len() > 2, "{segments:?}");
	assert_eq!(segments[0].0, 1);
	let ends = segments[1..].iter().map(|(first, _)| first - 1).chain([20]);
	for ((first, path), end) in segments.iter().zip(ends) {
		assert_eq!(fs::read(path).unwrap(), frames(*first..=end));
		// It closed at the first record that reached the limit, not before and not after.
		let limit = small().segment_bytes;
		assert!(end == 20 || file_len(path) >= limit);
		assert!((frames(*first..=end - 1).len() as u64) < limit);
	}
	assert_eq!(read(dir.path()), payloads(1..=20));
}

#[test]
fn position_is_the_open_segment_after_each_commit() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	assert_eq!(wal.position(), None);
	for seq in 1..=20 {
		let before = wal.position();
		wal.append(&payload(seq)).unwrap();
		let appended = wal.position().unwrap();
		if before.is_some_and(|b| b.len >= small().segment_bytes) {
			// The append after a full segment already moved to the next file, before commit.
			assert_eq!(appended.first_seq, seq);
		}
		wal.commit().unwrap();
		assert_eq!(wal.position(), Some(appended));
		let (first_seq, path) = last_segment(dir.path());
		let len = file_len(&path);
		assert_eq!(appended, Position { first_seq, len });
	}
}

#[test]
fn a_reopened_log_continues_in_its_last_segment() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 6);
	let (first_seq, path) = last_segment(dir.path());
	let len = file_len(&path);
	assert!(first_seq > 1 && len < small().segment_bytes);
	let mut wal = Wal::open(dir.path(), small(), 7).unwrap();
	assert_eq!(wal.next_seq(), 7);
	assert_eq!(wal.position(), Some(Position { first_seq, len }));
	append_all(&mut wal, 7..=7);
	assert_eq!(last_segment(dir.path()), (first_seq, path));
	append_all(&mut wal, 8..=20);
	assert_eq!(read(dir.path()), payloads(1..=20));
}

/// With a limit of 0 every record gets its own segment, and an empty last segment, which a full
/// cut or a crash right after its creation leaves, takes the next record.
#[test]
fn an_empty_last_segment_takes_the_next_record_whatever_the_limit() {
	for segment_bytes in [0, 1] {
		let options = WalOptions::new(segment_bytes);
		for full_cut in [true, false] {
			let dir = tempfile::tempdir().unwrap();
			let dir = dir.path();
			let mut wal = Wal::create(dir, options).unwrap();
			append_all(&mut wal, 1..=3);
			let next = if full_cut {
				wal.truncate_after(0).unwrap();
				append_all(&mut wal, 1..=1);
				wal.truncate_after(0).unwrap();
				1
			} else {
				fs::File::create(dir.join(segment_name(4))).unwrap();
				4
			};
			drop(wal);
			let mut wal = Wal::open(dir, options, next).unwrap();
			append_all(&mut wal, next..=next + 2);
			assert_eq!(read(dir), payloads(1..=next + 2));
			let firsts: Vec<_> = segments(dir).into_iter().map(|(first, _)| first).collect();
			assert_eq!(firsts, (1..=next + 2).collect::<Vec<_>>());
		}
	}
}

#[test]
fn open_refuses_a_wrong_next_seq() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let before = files(dir.path());
	for wrong in [0, 1, 20, 22] {
		assert!(matches!(
			Wal::open(dir.path(), small(), wrong),
			Err(WalError::NextSeqMismatch { expected: 21, got }) if got == wrong
		));
	}
	assert_eq!(files(dir.path()), before);
	// A directory without segments holds no records, so it continues at record 1.
	let empty = tempfile::tempdir().unwrap();
	assert!(matches!(
		Wal::open(empty.path(), small(), 5),
		Err(WalError::NextSeqMismatch {
			expected: 1,
			got: 5
		})
	));
	let mut wal = Wal::open(empty.path(), small(), 1).unwrap();
	assert_eq!(wal.position(), None);
	append_all(&mut wal, 1..=2);
	assert_eq!(read(empty.path()), payloads(1..=2));
}

/// No seq follows `Seq::MAX`, so a record with it could never be read back.
#[test]
fn append_refuses_the_last_seq_before_any_io() {
	// With a limit of 0 the append would also start a new segment.
	for segment_bytes in [0, 1 << 20] {
		for first_seq in [Seq::MAX, Seq::MAX - 1] {
			let dir = tempfile::tempdir().unwrap();
			let dir = dir.path();
			fs::write(dir.join(segment_name(first_seq)), b"").unwrap();
			let mut wal = Wal::open(dir, WalOptions::new(segment_bytes), first_seq).unwrap();
			if first_seq < Seq::MAX {
				assert_eq!(wal.append(&payload(first_seq)).unwrap(), first_seq);
				wal.commit().unwrap();
			}
			let before = files(dir);
			for _ in 0..2 {
				assert!(matches!(
					wal.append(&payload(1)),
					Err(WalError::SeqsExhausted)
				));
				assert_eq!(wal.next_seq(), Seq::MAX);
			}
			assert!(!wal.is_poisoned());
			wal.commit().unwrap();
			assert_eq!(files(dir), before);
			drop(wal);
			let found = scan(dir, first_seq - 1, accept).unwrap();
			assert_eq!((found.last_seq, found.tail), (Seq::MAX - 1, None));
		}
	}
}

#[test]
fn open_refuses_a_torn_tail() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (_, path) = last_segment(dir.path());
	set_len(&path, file_len(&path) - 3);
	let before = files(dir.path());
	// Records appended after it would bury it mid-segment, where it reads as corruption.
	assert!(matches!(
		Wal::open(dir.path(), small(), 20),
		Err(WalError::TailNotCut(torn)) if torn == path
	));
	assert_eq!(files(dir.path()), before);
}

#[test]
fn open_with_checks_the_payloads_of_the_last_segment_only() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (first_seq, path) = last_segment(dir.path());
	let mut seen = Vec::new();
	let wal = Wal::open_with(dir.path(), small(), 21, |seq, payload| {
		seen.push((seq, payload.to_vec()));
		Ok(())
	});
	drop(wal.unwrap());
	assert_eq!(seen, payloads(first_seq..=20));
	assert!(matches!(
		Wal::open_with(dir.path(), small(), 21, |_, _| Err(Reject::Corrupt("odd"))),
		Err(WalError::Corrupt { path: bad, offset: 0, reason: "odd" }) if bad == path
	));
}

#[test]
fn a_failed_create_poisons_the_writer_for_good() {
	let dir = tempfile::tempdir().unwrap();
	// Every record after the first starts a new segment.
	let tiny = WalOptions::new(1);
	let mut wal = Wal::create(dir.path(), tiny).unwrap();
	append_all(&mut wal, 1..=1);
	assert!(!wal.is_poisoned());
	// A directory where record 2's segment must go makes creating that segment fail.
	let blocker = dir.path().join(segment_name(2));
	fs::create_dir(&blocker).unwrap();
	assert!(matches!(wal.append(&payload(2)), Err(WalError::Io { .. })));
	fs::remove_dir(&blocker).unwrap();
	// The cause is gone, but the writer stays stopped: it cannot tell what reached the disk.
	assert!(wal.is_poisoned());
	assert!(matches!(wal.append(&payload(2)), Err(WalError::Poisoned)));
	assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
	assert_eq!((wal.next_seq(), wal.position()), (2, None));
	drop(wal);
	// A new writer continues after what is durable.
	append_all(&mut Wal::open(dir.path(), tiny, 2).unwrap(), 2..=3);
	assert_eq!(read(dir.path()), payloads(1..=3));
}

#[cfg(unix)]
#[test]
fn a_failed_fsync_poisons_the_writer_for_good() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	append_all(&mut wal, 1..=1);
	wal.append(&payload(2)).unwrap();
	disk_model::fail_next_sync();
	assert!(matches!(wal.commit(), Err(WalError::Io { .. })));
	assert!(wal.is_poisoned());
	for _ in 0..2 {
		assert!(matches!(wal.append(&payload(3)), Err(WalError::Poisoned)));
		assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
	}
	assert_eq!(wal.position(), None);
	drop(wal);
	disk_model::power_loss(dir.path());
	assert_eq!(read(dir.path()), payloads(1..=1));
}

#[cfg(unix)]
#[test]
fn a_failed_fsync_of_a_full_segment_poisons_before_the_next_file() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), WalOptions::new(1)).unwrap();
	wal.append(&payload(1)).unwrap();
	disk_model::fail_next_sync();
	assert!(matches!(wal.append(&payload(2)), Err(WalError::Io { .. })));
	assert!(wal.is_poisoned());
	assert_eq!(segments(dir.path()).len(), 1);
}

#[test]
fn bytes_buffered_at_a_failure_are_never_written() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	append_all(&mut wal, 1..=2);
	wal.append(&payload(3)).unwrap();
	// What a failed write does, while record 3 is still in the buffer.
	let failed = wal.poison_on_error(Err(WalError::Io {
		op: "write",
		path: dir.path().join(segment_name(1)),
		source: io::Error::other("injected"),
	}));
	assert!(matches!(failed, Err(WalError::Io { .. })));
	drop(wal);
	assert_eq!(read(dir.path()), payloads(1..=2));
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_payload_too_large_for_a_frame_is_refused_before_any_io() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	// Zeroed pages that are never touched take no memory.
	let len = u32::MAX as usize + 1;
	let large = vec![0; len];
	assert!(matches!(
		wal.append(&large),
		Err(WalError::RecordTooLarge(got)) if got == len
	));
	assert!(!wal.is_poisoned());
	assert!(segments(dir.path()).is_empty());
	append_all(&mut wal, 1..=1);
}

#[test]
fn a_log_has_one_writer_at_a_time() {
	let dir = tempfile::tempdir().unwrap();
	let lock = dir.path().join("wal.lock");
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	append_all(&mut wal, 1..=1);
	for second in [
		Wal::create(dir.path(), small()),
		Wal::open(dir.path(), small(), 2),
	] {
		assert!(matches!(second, Err(WalError::InUse(path)) if path == lock));
	}
	drop(wal);
	let wal = Wal::open(dir.path(), small(), 2).unwrap();
	assert!(matches!(
		Wal::open(dir.path(), small(), 2),
		Err(WalError::InUse(_))
	));
	drop(wal);
}

#[test]
fn without_a_lock_file_no_lock_is_taken() {
	let dir = tempfile::tempdir().unwrap();
	let unlocked = WalOptions {
		lock_file: None,
		..small()
	};
	let _first = Wal::create(dir.path(), unlocked).unwrap();
	assert!(files(dir.path()).is_empty());
	assert!(Wal::create(dir.path(), unlocked).is_ok());
	assert!(Wal::open(dir.path(), unlocked, 1).is_ok());
	assert!(files(dir.path()).is_empty());
}
