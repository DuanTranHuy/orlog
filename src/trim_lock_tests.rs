//! `prune_before` and `truncate_after` lock each other out, on every store of this crate.

use super::{
	names::{segment_name, TRIM_LOCK},
	test_helpers::{collect, frames, one_segment, payload, payloads, small},
	*,
};
use std::{
	ops::RangeInclusive,
	sync::atomic::{AtomicBool, Ordering},
	thread,
};

/// A test for each scenario on each store. One that is missing here is dead code, which clippy
/// refuses.
macro_rules! on_both_stores {
	($($scenario:ident),* $(,)?) => {
		mod on_files {
			$(#[test]
			fn $scenario() {
				let dir = tempfile::tempdir().unwrap();
				super::$scenario(&super::FsStore::new(dir.path()));
			})*
		}
		mod in_memory {
			$(#[test]
			fn $scenario() {
				super::$scenario(&super::MemStore::new());
			})*
		}
	};
}

on_both_stores!(
	a_held_lock_stops_a_prune,
	a_held_lock_stops_a_cut_and_the_writer_goes_on,
	the_lock_is_taken_without_a_writer_lock_too,
	a_cut_with_nothing_to_drop_needs_no_lock,
	every_return_frees_the_lock,
	a_cut_after_a_prune_sees_the_new_head,
	a_prune_after_a_cut_keeps_the_open_segment,
	a_prune_and_a_cut_at_any_time_lose_no_record,
	a_log_ignores_the_lock_file,
	create_and_open_go_on_while_the_trim_lock_is_held,
	create_and_open_free_the_trim_lock,
);

fn append_all<S: Store>(wal: &mut Wal<S>, seqs: RangeInclusive<Seq>) {
	for seq in seqs {
		assert_eq!(wal.append(&payload(seq)).unwrap(), seq);
	}
	wal.commit().unwrap();
}

/// The writer of a log of records `1..=30` in small segments, with their first seqs.
fn log<S: Store>(store: &S) -> (Wal<S>, Vec<Seq>) {
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	append_all(&mut wal, 1..=30);
	let firsts = firsts(store);
	assert!(firsts.len() >= 4, "{firsts:?}");
	(wal, firsts)
}

/// First seqs of the segments, ascending.
fn firsts<S: Store>(store: &S) -> Vec<Seq> {
	let segments = names::list_segments_in(store).unwrap().into_iter();
	segments.map(|(first, _)| first).collect()
}

/// Checks that the log is exactly the records `first..=last`.
#[track_caller]
fn assert_log<S: Store>(store: &S, first: Seq, last: Seq) {
	let (scan, found) = collect(|check| scan_in(store, first - 1, check)).unwrap();
	assert_eq!(found, payloads(first..=last));
	assert_eq!((scan.last_seq, scan.tail), (last, None));
}

#[track_caller]
fn assert_in_use<S: Store, T>(store: &S, result: Result<T, WalError>) {
	let error = result.err().unwrap();
	assert!(
		matches!(&error, WalError::InUse(path) if *path == store.path(TRIM_LOCK)),
		"{error:?}"
	);
}

#[track_caller]
fn assert_free<S: Store>(store: &S) {
	drop(store.lock(TRIM_LOCK).unwrap());
}

fn a_held_lock_stops_a_prune<S: Store>(store: &S) {
	let (_wal, all) = log(store);
	let held = store.lock(TRIM_LOCK).unwrap();
	assert_in_use(store, prune_before_in(store, Seq::MAX));
	assert_eq!(firsts(store), all);
	assert_log(store, 1, 30);
	drop(held);
	let sealed = &all[..all.len() - 1];
	assert_eq!(prune_before_in(store, Seq::MAX).unwrap(), sealed);
}

fn a_held_lock_stops_a_cut_and_the_writer_goes_on<S: Store>(store: &S) {
	let (mut wal, all) = log(store);
	let held = store.lock(TRIM_LOCK).unwrap();
	assert_in_use(store, wal.truncate_after(5));
	assert_eq!(firsts(store), all);
	assert!(!wal.is_poisoned());
	append_all(&mut wal, 31..=40);
	assert_log(store, 1, 40);
	drop(held);
	wal.truncate_after(5).unwrap();
	append_all(&mut wal, 6..=9);
	assert_log(store, 1, 9);
}

fn the_lock_is_taken_without_a_writer_lock_too<S: Store>(store: &S) {
	let options = WalOptions {
		lock_file: None,
		..small()
	};
	let mut wal = Wal::create_in(store.clone(), options).unwrap();
	append_all(&mut wal, 1..=10);
	let held = store.lock(TRIM_LOCK).unwrap();
	assert_in_use(store, wal.truncate_after(5));
	drop(held);
	wal.truncate_after(5).unwrap();
	assert_log(store, 1, 5);
}

fn a_cut_with_nothing_to_drop_needs_no_lock<S: Store>(store: &S) {
	let (mut wal, _) = log(store);
	let _held = store.lock(TRIM_LOCK).unwrap();
	wal.truncate_after(30).unwrap();
	assert!(matches!(
		wal.truncate_after(31),
		Err(WalError::AfterEnd { last: 30, seq: 31 })
	));
	append_all(&mut wal, 31..=31);
	assert_log(store, 1, 31);
}

/// The errors of single store calls are in `call_tests`.
fn every_return_frees_the_lock<S: Store>(store: &S) {
	let (mut wal, all) = log(store);
	assert!(prune_before_in(store, 1).unwrap().is_empty());
	assert_free(store);
	prune_before_in(store, all[1]).unwrap();
	assert_free(store);
	assert!(matches!(
		wal.truncate_after(0),
		Err(WalError::BelowHead { .. })
	));
	assert_free(store);
	wal.truncate_after(29).unwrap();
	assert_free(store);
	let name = segment_name(all[1]);
	let bytes = store.read(&name).unwrap();
	store.replace(&name, &bytes[..bytes.len() - 1]).unwrap();
	assert!(matches!(
		wal.truncate_after(all[2] - 1),
		Err(WalError::Corrupt { .. })
	));
	assert!(wal.is_poisoned());
	assert_free(store);
}

fn a_cut_after_a_prune_sees_the_new_head<S: Store>(store: &S) {
	let (mut wal, all) = log(store);
	let head = all[2];
	prune_before_in(store, head).unwrap();
	assert!(matches!(
		wal.truncate_after(head - 2),
		Err(WalError::BelowHead { head: h, seq }) if (h, seq) == (head, head - 2)
	));
	assert!(!wal.is_poisoned());
	assert_log(store, head, 30);
}

fn a_prune_after_a_cut_keeps_the_open_segment<S: Store>(store: &S) {
	let (mut wal, all) = log(store);
	// Inside the second segment, which the cut makes the open one.
	let last = all[1];
	wal.truncate_after(last).unwrap();
	assert_eq!(prune_before_in(store, Seq::MAX).unwrap(), all[..1]);
	assert_eq!(firsts(store), [all[1]]);
	append_all(&mut wal, last + 1..=last + 1);
	assert_eq!(wal.position().unwrap().first_seq, all[1]);
	assert_log(store, all[1], last + 1);
}

/// Calls `trim` until the other thread does not hold the lock.
fn retry<T>(mut trim: impl FnMut() -> Result<T, WalError>) -> Result<T, WalError> {
	for _ in 0..1_000_000 {
		match trim() {
			Err(WalError::InUse(_)) => thread::yield_now(),
			done => return done,
		}
	}
	panic!("the lock is never free");
}

/// The open segment is the last one, so no prune may remove it.
#[track_caller]
fn assert_open_segment_is_there<S: Store>(store: &S, wal: &Wal<S>) {
	let open = wal.position().unwrap();
	let len = store.len(&segment_name(open.first_seq));
	assert_eq!(len.unwrap(), open.len);
}

/// Sets the flag when it is dropped, so a failed assertion ends the other thread too.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
	fn drop(&mut self) {
		self.0.store(true, Ordering::Relaxed);
	}
}

/// Only `in_memory` catches a missing lock: `on_files` passes without one too.
fn a_prune_and_a_cut_at_any_time_lose_no_record<S: Store>(store: &S) {
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	let done = AtomicBool::new(false);
	let mut last_cut = 0;
	thread::scope(|threads| {
		let done = &done;
		let pruned = store.clone();
		threads.spawn(move || {
			while !done.load(Ordering::Relaxed) {
				retry(|| prune_before_in(&pruned, Seq::MAX)).unwrap();
				thread::yield_now();
			}
		});
		let _end = SetOnDrop(done);
		for round in 0..=100 {
			let next = wal.next_seq();
			append_all(&mut wal, next..=next + 11);
			// The first and the last round drop one record, which no prune can prevent.
			let dropped = 1 + round % 10;
			let seq = next + 11 - dropped;
			match retry(|| wal.truncate_after(seq)) {
				Ok(()) => last_cut = seq,
				Err(WalError::BelowHead { .. }) if dropped > 1 => {}
				Err(error) => panic!("{error:?}"),
			}
			let next = wal.next_seq();
			append_all(&mut wal, next..=next);
			assert_open_segment_is_there(store, &wal);
		}
	});
	let last = wal.next_seq() - 1;
	assert_eq!(last, last_cut + 1);
	append_all(&mut wal, last + 1..=last + 20);
	let head = firsts(store)[0];
	assert!(
		head <= last_cut + 1,
		"{head} is after the cut at {last_cut}"
	);
	assert_log(store, head, last + 20);
}

fn a_log_ignores_the_lock_file<S: Store>(store: &S) {
	drop(store.create_new(TRIM_LOCK).unwrap());
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	append_all(&mut wal, 1..=5);
	assert!(store.names().unwrap().iter().any(|name| name == TRIM_LOCK));
	assert_log(store, 1, 5);
	let committed = wal.position().unwrap();
	let mut cursor = FrameCursor::at_in(store.clone(), 1);
	let run = cursor.read(committed, usize::MAX, accept).unwrap().unwrap();
	assert_eq!(run.bytes, frames(1..=5));
	wal.close().unwrap();
	let mut wal = Wal::open_in(store.clone(), one_segment(), 6, accept).unwrap();
	append_all(&mut wal, 6..=6);
	assert_log(store, 1, 6);
}

/// `InUse` there says that the file is made already.
fn create_and_open_go_on_while_the_trim_lock_is_held<S: Store>(store: &S) {
	let held = store.lock(TRIM_LOCK).unwrap();
	let mut wal = Wal::create_in(store.clone(), small()).unwrap();
	append_all(&mut wal, 1..=3);
	drop(wal);
	let mut wal = Wal::open_in(store.clone(), small(), 4, accept).unwrap();
	append_all(&mut wal, 4..=4);
	assert_log(store, 1, 4);
	drop(held);
}

fn create_and_open_free_the_trim_lock<S: Store>(store: &S) {
	let wal = Wal::create_in(store.clone(), small()).unwrap();
	assert_free(store);
	drop(wal);
	let _wal = Wal::open_in(store.clone(), small(), 1, accept).unwrap();
	assert_free(store);
}

/// So that a prune on a full disk makes no file. A `MemStore` has no lock files.
#[test]
fn create_and_open_leave_the_lock_file_there() {
	let dir = tempfile::tempdir().unwrap();
	let file = dir.path().join(TRIM_LOCK);
	drop(Wal::create(dir.path(), small()).unwrap());
	assert!(file.is_file());
	// Also for a log that has none, from an earlier release or a copy.
	std::fs::remove_file(&file).unwrap();
	drop(Wal::open(dir.path(), small(), 1).unwrap());
	assert!(file.is_file());
}
