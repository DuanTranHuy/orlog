//! `WalOptions::preallocate`: what is on disk while a log is open, once it is closed, and after a
//! crash. The parity scenarios of `store_tests` run with it too.

use super::{
	disk_model::power_loss,
	names::segment_name,
	test_helpers::{
		self, append_all, collect, file_len, frames, last_segment, payload, payloads, segments,
		Records,
	},
	*,
};
use std::{fs, path::Path};

const LIMIT: u64 = 100;

fn small() -> WalOptions {
	assert_eq!(test_helpers::small().segment_bytes, LIMIT);
	WalOptions {
		preallocate: true,
		..test_helpers::small()
	}
}

/// The writer of a log of records `1..=last`, all committed.
fn log(dir: &Path, last: Seq) -> Wal {
	let mut wal = Wal::create(dir, small()).unwrap();
	append_all(&mut wal, 1..=last);
	wal
}

fn scan_records<S: Store>(store: &S) -> Result<(Scan<S>, Records), WalError> {
	collect(|check| scan_in(store, 0, check))
}

#[test]
fn an_open_segment_is_reserved_and_a_sealed_one_ends_with_its_data() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = log(dir.path(), 2);
	let len = frames(1..=2).len() as u64;
	assert_eq!(file_len(&dir.path().join(segment_name(1))), LIMIT);
	assert_eq!(wal.position(), Some(Position { first_seq: 1, len }));

	append_all(&mut wal, 3..=20);
	let segments = segments(dir.path());
	let ((last, open), sealed) = segments.split_last().unwrap();
	assert!(sealed.len() > 2);
	let ends = segments[1..].iter().map(|(first, _)| first - 1);
	for ((first, path), end) in sealed.iter().zip(ends) {
		assert_eq!(fs::read(path).unwrap(), frames(*first..=end));
	}
	let len = frames(*last..=20).len() as u64;
	assert!(len < LIMIT);
	let first_seq = *last;
	assert_eq!(wal.position(), Some(Position { first_seq, len }));
	assert_eq!(file_len(open), LIMIT);
	wal.close().unwrap();
	assert_eq!(fs::read(open).unwrap(), frames(*last..=20));
}

#[test]
fn a_frame_larger_than_the_space_left_lands_whole() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = log(dir.path(), 1);
	let large = vec![7; 500];
	wal.append(&large).unwrap();
	wal.commit().unwrap();
	let mut data = frames(1..=1);
	data.extend(frame::wrap(&large).unwrap());
	let len = data.len() as u64;
	assert_eq!(wal.position(), Some(Position { first_seq: 1, len }));
	assert_eq!(fs::read(last_segment(dir.path()).1).unwrap(), data);
	append_all(&mut wal, 3..=3);
	assert_eq!(wal.position().unwrap().first_seq, 3);
	wal.close().unwrap();
	let (first, path) = segments(dir.path()).remove(0);
	assert_eq!((first, fs::read(path).unwrap()), (1, data));
}

#[test]
fn a_log_that_was_not_closed_has_a_zero_tail_that_settle_cuts() {
	let dir = tempfile::tempdir().unwrap();
	let store = FsStore::new(dir.path());
	let wal = log(dir.path(), 2);
	let path = last_segment(dir.path()).1;
	let data = frames(1..=2);
	let valid_len = data.len() as u64;
	let tail = TornTail {
		path: path.clone(),
		valid_len,
		discarded: LIMIT - valid_len,
	};
	// While it is open too: a reader goes by `position`, not by the file's length.
	let (scan, found) = scan_records(&store).unwrap();
	assert_eq!((found, &scan.tail), (payloads(1..=2), &Some(tail.clone())));
	drop(wal);
	assert!(matches!(
		Wal::open(dir.path(), small(), 3),
		Err(WalError::TailNotCut(torn)) if torn == path
	));
	let (scan, found) = scan_records(&store).unwrap();
	assert_eq!((found, &scan.tail), (payloads(1..=2), &Some(tail)));
	scan.settle().unwrap();
	assert_eq!(fs::read(&path).unwrap(), data);

	let mut wal = Wal::open(dir.path(), small(), 3).unwrap();
	assert_eq!(file_len(&path), LIMIT);
	assert_eq!(wal.position().unwrap().len, valid_len);
	append_all(&mut wal, 3..=3);
	wal.close().unwrap();
	assert_eq!(fs::read(&path).unwrap(), frames(1..=3));
	assert_eq!(scan_records(&store).unwrap().0.tail, None);
}

#[test]
fn a_cut_reserves_the_segment_it_leaves_open() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = log(dir.path(), 20);
	for seq in [19, 17, 7, 0] {
		wal.truncate_after(seq).unwrap();
		let (first_seq, path) = last_segment(dir.path());
		let len = frames(first_seq..=seq).len() as u64;
		assert_eq!(wal.position(), Some(Position { first_seq, len }));
		// A full one has no space to reserve.
		assert_eq!(file_len(&path), len.max(LIMIT));
	}
	append_all(&mut wal, 1..=20);
	wal.close().unwrap();
	assert_eq!(test_helpers::read(dir.path()), payloads(1..=20));
}

/// `disk_model` keeps a length, so it cannot take back bytes written in place: only the committed
/// ones are checked here. `MemStore` models the rest.
#[test]
fn a_commit_is_on_disk_when_it_returns() {
	let dir = tempfile::tempdir().unwrap();
	drop(log(dir.path(), 18));
	power_loss(dir.path());
	let store = FsStore::new(dir.path());
	let (scan, found) = scan_records(&store).unwrap();
	assert_eq!(found, payloads(1..=18));
	scan.settle().unwrap();
	power_loss(dir.path());
	assert_eq!(test_helpers::read(dir.path()), payloads(1..=18));
}

fn mem_log(store: &MemStore, committed: Seq, appended: Seq) {
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	for seq in 1..=appended {
		wal.append(&payload(seq)).unwrap();
		if seq == committed {
			wal.commit().unwrap();
		}
	}
}

#[test]
fn a_power_loss_takes_only_records_that_were_not_committed() {
	for committed in 1..=20 {
		for appended in committed..=20 {
			let store = MemStore::new();
			mem_log(&store, committed, appended);
			store.power_loss();
			let (scan, found) = scan_records(&store).unwrap();
			// A roll makes the segment before it durable without a commit.
			let last = scan.last_seq;
			assert!((committed..=appended).contains(&last));
			assert_eq!(found, payloads(1..=last));
			scan.settle().unwrap();
			let mut wal = Wal::open_in(store.clone(), small(), last + 1, accept).unwrap();
			wal.append(&payload(last + 1)).unwrap();
			wal.commit().unwrap();
			store.power_loss();
			assert_eq!(scan_records(&store).unwrap().1, payloads(1..=last + 1));
		}
	}
}

/// `scan_reserved_in`, with every record it checks.
fn scan_reserved_records<S: Store>(store: &S) -> Result<(Scan<S>, Records), WalError> {
	collect(|check| scan_reserved_in(store, 0, check))
}

fn is_corrupt_at<T>(result: Result<T, WalError>, at: u64) -> bool {
	matches!(result, Err(WalError::Corrupt { offset, .. }) if offset == at)
}

/// Part of a frame with the reserved zeros behind it is damage to the strict rule, and the torn
/// tail it is to the reserved one.
#[test]
fn only_a_reserved_scan_cuts_part_of_a_frame_before_zeros() {
	let valid_len = frames(1..=2).len() as u64;
	for kept in [1, 4, 8, 11, 12, 13, frames(3..=3).len() - 1] {
		let dir = tempfile::tempdir().unwrap();
		let store = FsStore::new(dir.path());
		log(dir.path(), 2).close().unwrap();
		let path = last_segment(dir.path()).1;
		let mut bytes = frames(1..=2);
		bytes.extend_from_slice(&frames(3..=3)[..kept]);
		bytes.resize(LIMIT as usize, 0);
		fs::write(&path, &bytes).unwrap();

		assert!(is_corrupt_at(scan(dir.path(), 0, accept), valid_len));
		assert!(is_corrupt_at(scan_records(&store), valid_len));
		// `open` goes by the option.
		assert!(is_corrupt_at(
			Wal::open(dir.path(), test_helpers::small(), 3),
			valid_len
		));
		assert!(matches!(
			Wal::open(dir.path(), small(), 3),
			Err(WalError::TailNotCut(torn)) if torn == path
		));
		assert_eq!(fs::read(&path).unwrap(), bytes);

		let scan = scan_reserved(dir.path(), 0, accept).unwrap();
		let tail = TornTail {
			path: path.clone(),
			valid_len,
			discarded: LIMIT - valid_len,
		};
		assert_eq!((scan.last_seq, &scan.tail), (2, &Some(tail)));
		assert_eq!(scan_reserved_records(&store).unwrap().1, payloads(1..=2));
		scan.settle().unwrap();
		assert_eq!(test_helpers::read(dir.path()), payloads(1..=2));
	}
}

#[test]
fn the_same_damage_in_an_earlier_segment_is_corrupt_to_both_scans() {
	let dir = tempfile::tempdir().unwrap();
	let store = FsStore::new(dir.path());
	log(dir.path(), 20).close().unwrap();
	let path = &segments(dir.path())[0].1;
	let whole = fs::read(path).unwrap();
	let at = frames(1..=2).len();
	for kept in [0, 1, 8, 13] {
		let mut bytes = whole.clone();
		bytes[at + kept..].fill(0);
		fs::write(path, &bytes).unwrap();
		assert!(is_corrupt_at(scan_records(&store), at as u64), "{kept}");
		assert!(
			is_corrupt_at(scan_reserved_records(&store), at as u64),
			"{kept}"
		);
	}
}

/// Later bytes that came through without the earlier ones are never cut.
#[test]
fn a_hole_is_corrupt_to_a_reserved_scan() {
	let store = MemStore::new();
	mem_log(&store, 2, 4);
	let at = frames(1..=2).len();
	let mut bytes = store.bytes(&segment_name(1)).unwrap();
	bytes[at..at + 12].fill(0);
	store.replace(&segment_name(1), &bytes).unwrap();
	assert!(is_corrupt_at(scan_reserved_records(&store), at as u64));
}

/// A power loss may keep any part of what was written after the last commit: a cut inside a header,
/// inside a payload, and at the end of a frame, in the reserved space and past it.
#[test]
fn a_power_loss_in_the_middle_of_a_write_is_settled() {
	const COMMITTED: Seq = 2;
	// Record 5 runs past the reserved space.
	const APPENDED: Seq = 5;
	let written = frames(COMMITTED + 1..=APPENDED).len() as u64;
	let mut lasts = std::collections::BTreeSet::new();
	for kept in 0..=written {
		let store = MemStore::new();
		mem_log(&store, COMMITTED, APPENDED);
		store.power_loss_keeping(kept);
		let (scan, found) = scan_reserved_records(&store).unwrap();
		let last = scan.last_seq;
		assert!((COMMITTED..=APPENDED).contains(&last), "{kept}");
		assert_eq!(found, payloads(1..=last), "{kept}");
		lasts.insert(last);
		scan.settle().unwrap();
		let mut wal = Wal::open_in(store.clone(), small(), last + 1, accept).unwrap();
		wal.append(&payload(last + 1)).unwrap();
		wal.commit().unwrap();
		wal.close().unwrap();
		store.power_loss();
		let (scan, found) = scan_records(&store).unwrap();
		assert_eq!((found, scan.tail), (payloads(1..=last + 1), None), "{kept}");
	}
	assert_eq!(Vec::from_iter(lasts), [2, 3, 4, 5]);
}
