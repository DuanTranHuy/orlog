//! One set of scenarios, generic over the store, run on every store of this crate.

use super::{
	names::segment_name,
	test_helpers::{self, collect, frames, payload, payloads, Records},
	*,
};
use proptest::prelude::*;
use std::{
	cell::Cell,
	collections::BTreeMap,
	io::{ErrorKind, Read, Seek, SeekFrom, Write},
};

thread_local! {
	/// Whether the scenario on this thread preallocates.
	static PREALLOCATE: Cell<bool> = const { Cell::new(false) };
}

fn options(segment_bytes: u64) -> WalOptions {
	WalOptions {
		preallocate: PREALLOCATE.get(),
		..WalOptions::new(segment_bytes)
	}
}

fn small() -> WalOptions {
	options(test_helpers::small().segment_bytes)
}

/// Every segment's name and bytes, with the space reserved in the open one.
fn raw_segments<S: Store>(store: &S) -> BTreeMap<String, Vec<u8>> {
	let names = store.names().unwrap().into_iter();
	names
		.filter(|name| name.starts_with(names::SEGMENT.0) && name.ends_with(names::SEGMENT.1))
		.map(|name| (name.clone(), store.read(&name).unwrap()))
		.collect()
}

/// Every segment's name and data. Only the last segment may hold reserved space, and only when
/// preallocating.
fn segment_bytes<S: Store>(store: &S) -> BTreeMap<String, Vec<u8>> {
	let mut segments = raw_segments(store);
	if let Some(mut last) = segments.last_entry().filter(|_| PREALLOCATE.get()) {
		let bytes = last.get_mut();
		let mut end = 0;
		while let frame::Frame::Valid { len, .. } = frame::read(&bytes[end..]) {
			end += len;
		}
		if bytes[end..].iter().all(|byte| *byte == 0) {
			bytes.truncate(end);
		}
	}
	segments
}

/// Runs one scenario on an empty `FsStore` and on an empty `MemStore`, first without
/// preallocation and then with it. Both stores must end with the same files, byte for byte, and
/// both ways with the same data.
fn check_parity(on_files: fn(&FsStore), in_memory: fn(&MemStore)) {
	let [without, with] = [false, true].map(|preallocate| {
		PREALLOCATE.set(preallocate);
		let dir = tempfile::tempdir().unwrap();
		let files = FsStore::new(dir.path());
		on_files(&files);
		let memory = MemStore::new();
		in_memory(&memory);
		assert_eq!(segment_bytes(&files), segment_bytes(&memory));
		assert_eq!(raw_segments(&files), raw_segments(&memory));
		segment_bytes(&files)
	});
	assert_eq!(without, with);
}

/// A test for each scenario. One that is missing here is dead code, which clippy refuses.
macro_rules! parity {
	($($scenario:ident),* $(,)?) => {
		mod parity {
			$(#[test]
			fn $scenario() {
				super::check_parity(super::$scenario, super::$scenario);
			})*
		}
	};
}

parity!(
	files_are_made_appended_read_replaced_and_removed,
	files_are_reserved_written_in_place_and_cut,
	appended_records_come_back_whatever_the_segment_size,
	create_refuses_a_store_with_segments,
	a_reopened_log_continues_in_its_last_segment,
	a_closed_log_ends_with_its_last_record,
	an_empty_last_segment_takes_the_next_record,
	open_refuses_a_wrong_next_seq_and_a_rejected_payload,
	a_failed_create_poisons_the_writer_for_good,
	a_log_has_one_writer_at_a_time,
	each_torn_tail_is_reported_and_settle_cuts_it,
	the_same_damage_in_an_earlier_segment_is_corrupt,
	damage_followed_by_a_frame_is_corrupt,
	missing_segments_are_reported,
	after_skips_whole_earlier_segments_only,
	a_cursor_reads_every_frame_and_follows_later_commits,
	a_cursor_reports_missing_and_damaged_segments,
	prune_removes_whole_segments_below_keep_from,
	truncate_cuts_at_every_record,
	a_full_cut_keeps_the_position_of_a_pruned_log,
	a_cut_out_of_range_changes_nothing,
	a_cut_refuses_a_damaged_segment_before_any_removal,
);

fn kind<T>(result: std::io::Result<T>) -> ErrorKind {
	result.err().unwrap().kind()
}

fn files_are_made_appended_read_replaced_and_removed<S: Store>(store: &S) {
	store.create_dir().unwrap();
	store.create_dir().unwrap();
	assert!(store.names().unwrap().is_empty());
	let name = &segment_name(1);
	assert_eq!(kind(store.open_append(name)), ErrorKind::NotFound);
	assert_eq!(kind(store.open_read(name)), ErrorKind::NotFound);
	assert_eq!(kind(store.read(name)), ErrorKind::NotFound);
	assert_eq!(kind(store.len(name)), ErrorKind::NotFound);
	assert_eq!(kind(store.remove(name)), ErrorKind::NotFound);

	let mut file = store.create_new(name).unwrap();
	assert_eq!(kind(store.create_new(name)), ErrorKind::AlreadyExists);
	file.write_all(b"abc").unwrap();
	file.sync_data().unwrap();
	store.sync_dir().unwrap();
	drop(file);
	let mut file = store.open_append(name).unwrap();
	file.write_all(b"def").unwrap();
	file.sync_all().unwrap();
	assert_eq!(store.read(name).unwrap(), b"abcdef");
	assert_eq!(store.len(name).unwrap(), 6);
	assert_eq!(store.names().unwrap(), [name.as_str()]);
	let mut reader = store.open_read(name).unwrap();
	reader.seek(SeekFrom::Start(4)).unwrap();
	let mut rest = Vec::new();
	reader.read_to_end(&mut rest).unwrap();
	assert_eq!(rest, b"ef");

	store.replace(name, b"new").unwrap();
	// The handle is still on the file that was replaced.
	file.write_all(b"lost").unwrap();
	file.sync_data().unwrap();
	assert_eq!(store.read(name).unwrap(), b"new");
	let other = &segment_name(2);
	store.replace(other, b"made").unwrap();
	store.remove(name).unwrap();
	store.sync_dir().unwrap();
	assert_eq!(store.names().unwrap(), [other.as_str()]);
	assert_eq!(store.path(other).file_name().unwrap(), other.as_str());
	assert_eq!(store.path(name).parent(), store.path(other).parent());

	let held = store.lock("wal.lock").unwrap();
	assert!(matches!(
		store.clone().lock("wal.lock"),
		Err(WalError::InUse(path)) if path == store.path("wal.lock")
	));
	drop(held);
	drop(store.lock("wal.lock").unwrap());
}

fn files_are_reserved_written_in_place_and_cut<S: Store>(store: &S) {
	store.create_dir().unwrap();
	let name = &segment_name(1);
	assert_eq!(kind(store.open_at(name, 0)), ErrorKind::NotFound);
	assert!(store.names().unwrap().is_empty());
	drop(store.create_new(name).unwrap());

	let mut file = store.open_at(name, 0).unwrap();
	file.allocate(8).unwrap();
	assert_eq!(store.read(name).unwrap(), [0; 8]);
	file.write_all(b"abc").unwrap();
	file.write_all(b"def").unwrap();
	assert_eq!(store.read(name).unwrap(), b"abcdef\0\0");
	// It only ever extends the file, and leaves the data alone.
	for len in [0, 3, 8] {
		file.allocate(len).unwrap();
		assert_eq!(store.read(name).unwrap(), b"abcdef\0\0");
	}
	file.write_all(b"ghij").unwrap();
	assert_eq!(store.read(name).unwrap(), b"abcdefghij");
	file.sync_data().unwrap();

	let mut file = store.open_at(name, 2).unwrap();
	file.write_all(b"XY").unwrap();
	assert_eq!(store.read(name).unwrap(), b"abXYefghij");
	file.set_len(4).unwrap();
	assert_eq!(store.read(name).unwrap(), b"abXY");
	file.set_len(6).unwrap();
	assert_eq!(store.read(name).unwrap(), b"abXY\0\0");
	file.write_all(b"Z").unwrap();
	file.sync_all().unwrap();
	assert_eq!(store.read(name).unwrap(), b"abXYZ\0");
	// A handle in append mode still writes to the end.
	store.open_append(name).unwrap().write_all(b"end").unwrap();
	assert_eq!(store.read(name).unwrap(), b"abXYZ\0end");
}

/// What `scan_in` finds after record `after`, with every record it checks.
fn scan_records<S: Store>(store: &S, after: Seq) -> Result<(Scan<S>, Records), WalError> {
	collect(|check| scan_in(store, after, check))
}

/// What the scan for `options` finds in the whole log.
fn scan_all(store: &MemStore, options: WalOptions) -> Result<(Scan<MemStore>, Records), WalError> {
	if !options.preallocate {
		return scan_records(store, 0);
	}
	collect(|check| scan_reserved_in(store, 0, check))
}

/// Checks that the log is exactly the records `first..=last`, without a torn tail. The reserved
/// space of a log that is open, or was not closed, is none.
fn assert_log<S: Store>(store: &S, first: Seq, last: Seq) {
	let (mut scan, found) = scan_records(store, first - 1).unwrap();
	if PREALLOCATE.get() {
		scan.tail = scan.tail.filter(|tail| {
			let name = tail.path.file_name().unwrap().to_str().unwrap();
			let bytes = store.read(name).unwrap();
			bytes[tail.valid_len as usize..].iter().any(|b| *b != 0)
		});
	}
	assert_eq!(found, payloads(first..=last));
	assert_eq!((scan.last_seq, scan.tail), (last, None));
}

fn append_all<S: Store>(wal: &mut Wal<S>, seqs: std::ops::RangeInclusive<Seq>) {
	for seq in seqs {
		assert_eq!(wal.append(&payload(seq)).unwrap(), seq);
	}
	wal.commit().unwrap();
}

/// The writer of a log of records `1..=last` in small segments.
fn log<S: Store>(store: &S, last: Seq) -> Wal<S> {
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	append_all(&mut wal, 1..=last);
	wal
}

/// `log`, closed.
fn closed_log<S: Store>(store: &S, last: Seq) {
	log(store, last).close().unwrap();
}

fn open<S: Store>(store: &S, next_seq: Seq) -> Result<Wal<S>, WalError> {
	Wal::open_in(store.clone(), small(), next_seq, accept)
}

/// First seqs of the segments, ascending.
fn firsts<S: Store>(store: &S) -> Vec<Seq> {
	let names = segment_bytes(store).into_keys();
	names
		.map(|name| name[names::SEGMENT.0.len()..][..20].parse().unwrap())
		.collect()
}

/// Rewrites the segment that starts at `first`.
fn edit<S: Store>(store: &S, first: Seq, change: impl FnOnce(&mut Vec<u8>)) {
	let name = segment_name(first);
	let mut bytes = store.read(&name).unwrap();
	change(&mut bytes);
	store.replace(&name, &bytes).unwrap();
}

fn assert_corrupt<S: Store, T>(
	store: &S,
	result: Result<T, WalError>,
	at: (Seq, usize),
	why: &str,
) {
	let error = result.err().unwrap();
	assert!(
		matches!(
			&error,
			WalError::Corrupt { path, offset, reason }
				if *path == store.path(&segment_name(at.0)) && *offset == at.1 as u64 && *reason == why
		),
		"{error:?}"
	);
}

fn appended_records_come_back_whatever_the_segment_size<S: Store>(store: &S) {
	for (limit, segments) in [(0, 20), (100, 5), (1 << 20, 1)] {
		for name in segment_bytes(store).into_keys() {
			store.remove(&name).unwrap();
		}
		let mut wal = Wal::create_in(store.clone(), options(limit)).unwrap();
		assert_eq!((wal.next_seq(), wal.position()), (1, None));
		for seq in 1..=20 {
			append_all(&mut wal, seq..=seq);
			let first_seq = *firsts(store).last().unwrap();
			let len = segment_bytes(store)[&segment_name(first_seq)].len() as u64;
			assert_eq!(wal.position(), Some(Position { first_seq, len }));
		}
		assert_eq!(firsts(store).len(), segments);
		assert_log(store, 1, 20);
		let bytes: Vec<u8> = segment_bytes(store).into_values().flatten().collect();
		assert_eq!(bytes, frames(1..=20));
	}
}

fn create_refuses_a_store_with_segments<S: Store>(store: &S) {
	drop(log(store, 2));
	let dir = store.path("any");
	assert!(matches!(
		Wal::create_in(store.clone(), small()),
		Err(WalError::NotEmpty(path)) if path == dir.parent().unwrap()
	));
	assert_log(store, 1, 2);
}

fn a_reopened_log_continues_in_its_last_segment<S: Store>(store: &S) {
	let wal = log(store, 6);
	let position = wal.position();
	wal.close().unwrap();
	let mut wal = open(store, 7).unwrap();
	assert_eq!((wal.next_seq(), wal.position()), (7, position));
	append_all(&mut wal, 7..=20);
	assert_log(store, 1, 20);
}

fn a_closed_log_ends_with_its_last_record<S: Store>(store: &S) {
	Wal::create_in(store.clone(), small())
		.unwrap()
		.close()
		.unwrap();
	let locks = ["wal.lock", TRIM_LOCK];
	let names = store.names().unwrap();
	assert!(names.iter().all(|name| locks.contains(&name.as_str())));
	let mut wal = log(store, 7);
	// `close` commits too.
	wal.append(&payload(8)).unwrap();
	wal.close().unwrap();
	assert_eq!(raw_segments(store), segment_bytes(store));
	assert_eq!(scan_records(store, 0).unwrap().0.tail, None);
	assert_log(store, 1, 8);
	// The lock is free again.
	open(store, 9).unwrap().close().unwrap();
	assert_eq!(raw_segments(store), segment_bytes(store));
	assert_log(store, 1, 8);
}

fn an_empty_last_segment_takes_the_next_record<S: Store>(store: &S) {
	closed_log(store, 6);
	drop(store.create_new(&segment_name(7)).unwrap());
	let before = firsts(store);
	let mut wal = open(store, 7).unwrap();
	append_all(&mut wal, 7..=7);
	assert_eq!(firsts(store), before);
	assert_log(store, 1, 7);
}

fn open_refuses_a_wrong_next_seq_and_a_rejected_payload<S: Store>(store: &S) {
	closed_log(store, 20);
	let before = segment_bytes(store);
	for wrong in [0, 1, 20, 22] {
		assert!(matches!(
			open(store, wrong),
			Err(WalError::NextSeqMismatch { expected: 21, got }) if got == wrong
		));
	}
	let last = *firsts(store).last().unwrap();
	let rejected = Wal::open_in(store.clone(), small(), 21, |seq, _| {
		assert!(seq >= last);
		Err(Reject::Corrupt("odd"))
	});
	assert_corrupt(store, rejected, (last, 0), "odd");
	assert_eq!(segment_bytes(store), before);
}

fn a_failed_create_poisons_the_writer_for_good<S: Store>(store: &S) {
	let mut wal = Wal::create_in(store.clone(), options(1)).unwrap();
	append_all(&mut wal, 1..=1);
	// The name of record 2's segment is taken.
	drop(store.create_new(&segment_name(2)).unwrap());
	assert!(matches!(wal.append(&payload(2)), Err(WalError::Io { .. })));
	store.remove(&segment_name(2)).unwrap();
	assert!(matches!(wal.append(&payload(2)), Err(WalError::Poisoned)));
	assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
	assert!(matches!(wal.truncate_after(0), Err(WalError::Poisoned)));
	assert_eq!((wal.next_seq(), wal.position()), (2, None));
	drop(wal);
	append_all(&mut open(store, 2).unwrap(), 2..=3);
	assert_log(store, 1, 3);
}

fn a_log_has_one_writer_at_a_time<S: Store>(store: &S) {
	let wal = log(store, 1);
	for second in [Wal::create_in(store.clone(), small()), open(store, 2)] {
		assert!(matches!(second, Err(WalError::InUse(path)) if path == store.path("wal.lock")));
	}
	wal.close().unwrap();
	let mut wal = open(store, 2).unwrap();
	append_all(&mut wal, 2..=2);
	wal.close().unwrap();
	let unlocked = WalOptions {
		lock_file: None,
		// The second writer below would find the first one's reserved space.
		preallocate: false,
		..small()
	};
	let _first = Wal::open_in(store.clone(), unlocked, 3, accept).unwrap();
	assert!(Wal::open_in(store.clone(), unlocked, 3, accept).is_ok());
}

/// Damages the frame at an offset of whole-frame bytes.
type Damage = fn(&mut Vec<u8>, usize);

/// Every kind of torn tail that takes the last record with it, and why the same bytes are
/// corrupt anywhere else.
const TORN: [(Damage, &str); 4] = [
	(|bytes, last| bytes.truncate(last + 5), "truncated frame"),
	(
		|bytes, _| bytes.truncate(bytes.len() - 1),
		"truncated frame",
	),
	(
		|bytes, _| *bytes.last_mut().unwrap() ^= 0xff,
		"payload crc mismatch",
	),
	(|bytes, last| bytes[last..].fill(0), "header crc mismatch"),
];

fn each_torn_tail_is_reported_and_settle_cuts_it<S: Store>(store: &S) {
	closed_log(store, 20);
	let first = *firsts(store).last().unwrap();
	let valid_len = frames(first..=19).len();
	for (damage, _) in TORN {
		edit(store, first, |bytes| damage(bytes, valid_len));
		let len = store.len(&segment_name(first)).unwrap();
		let path = store.path(&segment_name(first));
		let (scan, found) = scan_records(store, 0).unwrap();
		assert_eq!(found, payloads(1..=19));
		let tail = TornTail {
			path: path.clone(),
			valid_len: valid_len as u64,
			discarded: len - valid_len as u64,
		};
		assert_eq!((scan.last_seq, &scan.tail), (19, &Some(tail)));
		assert!(matches!(open(store, 20), Err(WalError::TailNotCut(torn)) if torn == path));
		assert_eq!(store.len(&segment_name(first)).unwrap(), len);
		scan.settle().unwrap();
		assert_log(store, 1, 19);
		let mut wal = open(store, 20).unwrap();
		append_all(&mut wal, 20..=20);
		wal.close().unwrap();
	}
	assert_log(store, 1, 20);
}

fn the_same_damage_in_an_earlier_segment_is_corrupt<S: Store>(store: &S) {
	drop(log(store, 20));
	let last = firsts(store)[1] - 1;
	let at = frames(1..=last - 1).len();
	let whole = store.read(&segment_name(1)).unwrap();
	for (damage, why) in TORN {
		edit(store, 1, |bytes| damage(bytes, at));
		assert_corrupt(store, scan_records(store, 0), (1, at), why);
		store.replace(&segment_name(1), &whole).unwrap();
	}
}

fn damage_followed_by_a_frame_is_corrupt<S: Store>(store: &S) {
	closed_log(store, 20);
	let first = *firsts(store).last().unwrap();
	edit(store, first, |bytes| {
		*bytes.last_mut().unwrap() ^= 1;
		bytes.extend(frames(21..=21));
	});
	let at = (first, frames(first..=19).len());
	assert_corrupt(store, scan_records(store, 0), at, "payload crc mismatch");
	// A length that fails its own CRC never passes for a frame that a crash cut short.
	edit(store, first, |bytes| bytes[3] ^= 0x40);
	let at = (first, 0);
	assert_corrupt(store, scan_records(store, 0), at, "header crc mismatch");
}

fn missing_segments_are_reported<S: Store>(store: &S) {
	assert_eq!(scan_records(store, 5).unwrap().0.last_seq, 0);
	drop(log(store, 20));
	let firsts = firsts(store);
	store.remove(&segment_name(firsts[1])).unwrap();
	assert!(matches!(
		scan_records(store, 0),
		Err(WalError::Hole { seq, .. }) if seq == firsts[1]
	));
	store.remove(&segment_name(1)).unwrap();
	assert!(matches!(
		scan_records(store, 0),
		Err(WalError::Missing { seq: 1, .. })
	));
	assert_log(store, firsts[2], 20);
}

fn after_skips_whole_earlier_segments_only<S: Store>(store: &S) {
	drop(log(store, 20));
	let second = firsts(store)[1];
	store.replace(&segment_name(1), b"damaged").unwrap();
	assert!(scan_records(store, second - 2).is_err());
	// The records at or below `after` in the first segment read are checked too.
	let (scan, found) = scan_records(store, second).unwrap();
	assert_eq!((scan.last_seq, found), (20, payloads(second..=20)));
}

fn a_cursor_reads_every_frame_and_follows_later_commits<S: Store>(store: &S) {
	let mut wal = log(store, 20);
	for from in [0, 1, 7, 20] {
		for max_bytes in [1, 80, usize::MAX] {
			let mut cursor = FrameCursor::at_in(store.clone(), from);
			let mut got = Vec::new();
			while let Some(run) = cursor
				.read(wal.position().unwrap(), max_bytes, accept)
				.unwrap()
			{
				got.extend(run.bytes);
			}
			assert_eq!(got, frames(from.max(1)..=20));
		}
	}
	let mut cursor = FrameCursor::at_in(store.clone(), 21);
	let committed = wal.position().unwrap();
	append_all(&mut wal, 21..=30);
	assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
	let run = cursor.read(wal.position().unwrap(), usize::MAX, accept);
	assert_eq!(run.unwrap().unwrap().bytes, frames(21..=30));
	assert_eq!(cursor.next_seq(), 31);
}

fn a_cursor_reports_missing_and_damaged_segments<S: Store>(store: &S) {
	let committed = log(store, 20).position().unwrap();
	let read = |from| FrameCursor::at_in(store.clone(), from).read(committed, usize::MAX, accept);
	let firsts = firsts(store);
	edit(store, 1, |bytes| bytes.truncate(bytes.len() - 1));
	let at = frames(1..=firsts[1] - 2).len();
	assert_corrupt(store, read(1), (1, at), "truncated frame");
	store.remove(&segment_name(1)).unwrap();
	assert!(matches!(read(1), Err(WalError::Missing { seq: 1, .. })));
	assert_eq!(read(firsts[1]).unwrap().unwrap().last_seq, 20);
	store.remove(&segment_name(firsts[2])).unwrap();
	assert!(matches!(read(firsts[1]), Err(WalError::Hole { seq, .. }) if seq == firsts[2]));
}

fn prune_removes_whole_segments_below_keep_from<S: Store>(store: &S) {
	assert!(prune_before_in(store, Seq::MAX).unwrap().is_empty());
	let mut wal = log(store, 30);
	let all = firsts(store);
	assert!(prune_before_in(store, all[1] - 1).unwrap().is_empty());
	assert_eq!(prune_before_in(store, all[2] - 1).unwrap(), all[..1]);
	assert_eq!(prune_before_in(store, all[2]).unwrap(), all[1..2]);
	assert_log(store, all[2], 30);
	let (last, sealed) = all.split_last().unwrap();
	assert_eq!(prune_before_in(store, Seq::MAX).unwrap(), sealed[2..]);
	append_all(&mut wal, 31..=40);
	assert_log(store, *last, 40);
}

fn truncate_cuts_at_every_record<S: Store>(store: &S) {
	let mut wal = log(store, 30);
	for seq in (0..=30).rev() {
		// Records that no `commit` followed are part of the log too.
		wal.append(&payload(seq + 1)).unwrap();
		wal.truncate_after(seq).unwrap();
		assert_log(store, 1, seq);
		let first_seq = *firsts(store).last().unwrap();
		let len = frames(first_seq..=seq).len() as u64;
		let position = Some(Position { first_seq, len });
		assert_eq!((wal.next_seq(), wal.position()), (seq + 1, position));
	}
	append_all(&mut wal, 1..=20);
	assert_log(store, 1, 20);
	wal.truncate_after(7).unwrap();
	append_all(&mut wal, 8..=9);
	assert_log(store, 1, 9);
}

fn a_full_cut_keeps_the_position_of_a_pruned_log<S: Store>(store: &S) {
	let mut wal = log(store, 30);
	let head = firsts(store)[2];
	prune_before_in(store, head).unwrap();
	wal.truncate_after(head - 1).unwrap();
	wal.close().unwrap();
	assert_eq!(firsts(store), [head]);
	assert_eq!(store.len(&segment_name(head)).unwrap(), 0);
	let (scan, found) = scan_records(store, head - 1).unwrap();
	assert_eq!((scan.last_seq, found.len()), (head - 1, 0));
	scan.settle().unwrap();
	append_all(&mut open(store, head).unwrap(), head..=head + 9);
	assert_log(store, head, head + 9);
}

fn a_cut_out_of_range_changes_nothing<S: Store>(store: &S) {
	let mut wal = log(store, 30);
	let head = firsts(store)[2];
	prune_before_in(store, head).unwrap();
	let before = (segment_bytes(store), wal.position());
	wal.truncate_after(30).unwrap();
	assert!(matches!(
		wal.truncate_after(31),
		Err(WalError::AfterEnd { last: 30, seq: 31 })
	));
	assert!(matches!(
		wal.truncate_after(head - 2),
		Err(WalError::BelowHead { head: h, seq }) if (h, seq) == (head, head - 2)
	));
	assert_eq!((segment_bytes(store), wal.position()), before);
	append_all(&mut wal, 31..=31);
	assert_log(store, head, 31);
}

fn a_cut_refuses_a_damaged_segment_before_any_removal<S: Store>(store: &S) {
	let mut wal = log(store, 30);
	let all = firsts(store);
	edit(store, all[1], |bytes| bytes.truncate(bytes.len() - 1));
	let before = segment_bytes(store);
	let at = (all[1], frames(all[1]..=all[2] - 2).len());
	assert_corrupt(store, wal.truncate_after(all[2] - 1), at, "truncated frame");
	assert_eq!(segment_bytes(store), before);
	assert!(wal.is_poisoned());
}

#[derive(Clone, Debug)]
enum Step {
	Append(Vec<u8>),
	Commit,
	/// The next sync fails, whatever makes it.
	FailSync,
	/// Cuts the power, where each file keeps up to so many bytes that were not synced, then
	/// settles the log and reopens it.
	PowerLoss(u64),
	/// The process stops without a power loss, then settles the log and reopens it.
	Restart,
}

fn step() -> impl Strategy<Value = Step> {
	prop_oneof![
		12 => prop::collection::vec(any::<u8>(), 0..60).prop_map(Step::Append),
		4 => Just(Step::Commit),
		1 => Just(Step::FailSync),
		4 => prop_oneof![Just(0), 0..200u64, Just(u64::MAX)].prop_map(Step::PowerLoss),
		2 => Just(Step::Restart),
	]
}

/// Settles the log and opens it again, and returns its payloads. It may fail once if a sync
/// failure is still `armed`, and then it is only done once more.
fn recover(store: &MemStore, options: WalOptions, armed: bool) -> (Wal<MemStore>, Vec<Vec<u8>>) {
	let attempt = || {
		let (scan, found) = scan_all(store, options).unwrap();
		let next_seq = scan.last_seq + 1;
		scan.settle()?;
		let wal = Wal::open_in(store.clone(), options, next_seq, accept)?;
		Ok::<_, WalError>((wal, found))
	};
	let first = attempt();
	assert!(first.is_ok() || armed, "{:?}", first.err());
	let (wal, found) = first.or_else(|_| attempt()).unwrap();
	(wal, found.into_iter().map(|(_, payload)| payload).collect())
}

/// Runs `steps`, and checks after each restart that the log is a prefix of what was appended and
/// holds everything committed.
fn run(options: WalOptions, steps: Vec<Step>) {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), options).unwrap();
	let mut appended: Vec<Vec<u8>> = Vec::new();
	let mut committed = 0;
	// Whether a sync failure was injected that may show in this writer.
	let mut injected = false;
	for step in steps.into_iter().chain([Step::PowerLoss(0)]) {
		match step {
			Step::Append(payload) => {
				// After an injected failure the writer takes nothing more until a restart.
				match wal.append(&payload) {
					Ok(seq) => {
						appended.push(payload);
						assert_eq!(seq, appended.len() as Seq);
					}
					Err(error) => assert!(injected, "{error:?}"),
				}
				continue;
			}
			Step::Commit => {
				match wal.commit() {
					Ok(()) => committed = appended.len(),
					Err(error) => assert!(injected, "{error:?}"),
				}
				continue;
			}
			Step::FailSync => {
				store.fail_next_sync();
				injected = true;
				continue;
			}
			Step::PowerLoss(extra) => {
				drop(wal);
				store.power_loss_keeping(extra);
			}
			Step::Restart => drop(wal),
		}
		let (reopened, found) = recover(&store, options, injected);
		// Settling a segment syncs, which uses the failure up. Without one it is still to come.
		injected &= store.names().unwrap().is_empty();
		assert!(found.len() >= committed, "a committed record is gone");
		assert!(appended.starts_with(&found), "not a prefix");
		// What `settle` kept is durable from here on.
		committed = found.len();
		appended = found;
		wal = reopened;
	}
}

proptest! {
	#![proptest_config(ProptestConfig::with_cases(512))]
	#[test]
	fn every_history_in_memory_recovers_to_a_prefix_with_every_committed_record(
		segment_bytes in prop_oneof![1 => Just(0), 7 => 0..400u64],
		steps in prop::collection::vec(step(), 1..80),
	) {
		run(WalOptions::new(segment_bytes), steps);
	}

	#[test]
	fn every_history_with_preallocation_recovers_to_a_prefix_with_every_committed_record(
		segment_bytes in prop_oneof![1 => Just(0), 7 => 0..400u64],
		steps in prop::collection::vec(step(), 1..80),
	) {
		let options = WalOptions { preallocate: true, ..WalOptions::new(segment_bytes) };
		run(options, steps);
	}
}
