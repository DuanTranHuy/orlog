//! A segment lost from the middle of a log is a `Hole`. A prune removes segments from the start
//! only.

use super::{
	accept, io_context::LogStore, names::segment_name, scan_in, scan_reserved_in, test_helpers::*,
	FrameCursor, FsStore, MemStore, Seq, Store, Wal, WalError,
};

/// Records `1..=20` in small segments, and the first seq of each segment.
fn log<S: Store>(store: &S) -> (Wal<S>, Vec<Seq>) {
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	for seq in 1..=20 {
		wal.append(&payload(seq)).unwrap();
	}
	wal.commit().unwrap();
	let firsts: Vec<Seq> = store.segments().unwrap().iter().map(|(f, _)| *f).collect();
	assert!(firsts.len() > 3, "{firsts:?}");
	(wal, firsts)
}

#[track_caller]
fn assert_hole<S: Store, T>(result: Result<T, WalError>, store: &S, missing: Seq, before: Seq) {
	let Err(error) = result else {
		panic!("no error");
	};
	let file = store.path(&segment_name(before));
	let message = error.to_string();
	assert!(message.contains("hole"), "{message}");
	assert!(message.contains(&format!("{file:?}")), "{message}");
	assert!(
		matches!(&error, WalError::Hole { seq, after } if *seq == missing && *after == file),
		"{error:?}"
	);
}

fn a_cursor_reads_up_to_a_hole_and_then_reports_it<S: Store>(store: &S) {
	let (wal, firsts) = log(store);
	let missing = firsts[1];
	store.delete(&segment_name(missing)).unwrap();
	let committed = wal.position().unwrap();
	let mut cursor = FrameCursor::at_in(store.clone(), 1);
	let first = frames(1..=missing - 1);
	let run = cursor
		.read(committed, first.len(), accept)
		.unwrap()
		.unwrap();
	assert_eq!((run.last_seq, run.bytes), (missing - 1, first));
	for _ in 0..2 {
		let next = cursor.read(committed, usize::MAX, accept);
		assert_hole(next, store, missing, 1);
		assert_eq!(cursor.next_seq(), missing);
	}
}

/// The error names the first record the segment lacks, not the one the cursor was started at.
fn a_cursor_started_inside_a_hole_reports_it<S: Store>(store: &S) {
	let (wal, firsts) = log(store);
	store.delete(&segment_name(firsts[1])).unwrap();
	let committed = wal.position().unwrap();
	for from in firsts[1]..firsts[2] {
		let read = FrameCursor::at_in(store.clone(), from).read(committed, usize::MAX, accept);
		assert_hole(read, store, firsts[1], 1);
	}
}

/// The committed position names a later segment, so the log goes on although no file does.
fn a_cursor_reports_a_hole_when_the_newest_segments_are_gone<S: Store>(store: &S) {
	let (wal, firsts) = log(store);
	for first in &firsts[1..] {
		store.delete(&segment_name(*first)).unwrap();
	}
	let committed = wal.position().unwrap();
	for from in [1, firsts[1], firsts[1] + 2] {
		let read = FrameCursor::at_in(store.clone(), from).read(committed, usize::MAX, accept);
		assert_hole(read, store, firsts[1], 1);
	}
}

fn a_scan_reports_a_hole<S: Store>(store: &S) {
	let (_wal, firsts) = log(store);
	store.delete(&segment_name(firsts[2])).unwrap();
	for after in [0, firsts[1]] {
		assert_hole(scan_in(store, after, accept), store, firsts[2], firsts[1]);
		let reserved = scan_reserved_in(store, after, accept);
		assert_hole(reserved, store, firsts[2], firsts[1]);
	}
}

fn overlapping_segments_are_a_seq_gap<S: Store>(store: &S) {
	let (_wal, firsts) = log(store);
	let name = segment_name(firsts[1]);
	let bytes = store.contents(&name).unwrap();
	store.delete(&name).unwrap();
	let early = firsts[1] - 1;
	store.rewrite(&segment_name(early), &bytes).unwrap();
	for result in [
		scan_in(store, 0, accept).map(drop),
		scan_reserved_in(store, 0, accept).map(drop),
	] {
		assert!(
			matches!(
				result,
				Err(WalError::SeqGap { expected, got, .. })
					if (expected, got) == (firsts[1], early)
			),
			"{result:?}"
		);
	}
}

macro_rules! on_both_stores {
	($($scenario:ident),* $(,)?) => {
		$(
			mod $scenario {
				use super::*;

				#[test]
				fn in_a_directory() {
					let dir = tempfile::tempdir().unwrap();
					super::$scenario(&FsStore::new(dir.path()));
				}

				#[test]
				fn in_memory() {
					super::$scenario(&MemStore::new());
				}
			}
		)*
	};
}

on_both_stores!(
	a_cursor_reads_up_to_a_hole_and_then_reports_it,
	a_cursor_started_inside_a_hole_reports_it,
	a_cursor_reports_a_hole_when_the_newest_segments_are_gone,
	a_scan_reports_a_hole,
	overlapping_segments_are_a_seq_gap,
);
