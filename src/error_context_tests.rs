//! Every error about the log's files names the file or the directory.

use super::{
	accept, names::segment_name, prune_before, scan, scan_in, test_helpers::*, trim, FileLock,
	FrameCursor, FsStore, MemStore, Reject, Seq, Store, Wal, WalError, WalOptions, TRIM_LOCK,
};
use std::{fs, io, path::Path};

/// The kind of an `Io` with this operation and file, which its message names.
#[track_caller]
fn io_kind<T>(result: Result<T, WalError>, op: &str, path: &Path) -> io::ErrorKind {
	let Err(error) = result else {
		panic!("no error");
	};
	assert!(
		error.to_string().contains(&format!("{op} {path:?}")),
		"{error}"
	);
	match error {
		WalError::Io {
			op: got,
			path: at,
			source,
		} => {
			assert_eq!((got, at.as_path()), (op, path));
			source.kind()
		}
		other => panic!("{other:?}"),
	}
}

#[track_caller]
fn assert_gap<T>(result: Result<T, WalError>, seqs: (Seq, Seq), file: &Path, at: u64) {
	let Err(error) = result else {
		panic!("no error");
	};
	assert!(
		error
			.to_string()
			.contains(&format!("{file:?} at byte {at}")),
		"{error}"
	);
	assert!(
		matches!(
			&error,
			WalError::SeqGap { expected, got, path, offset }
				if (*expected, *got) == seqs && path == file && *offset == at
		),
		"{error:?}"
	);
}

#[track_caller]
fn assert_missing<T>(result: Result<T, WalError>, missing: Seq, at: &Path) {
	let Err(error) = result else {
		panic!("no error");
	};
	assert!(error.to_string().contains(&format!("{at:?}")), "{error}");
	assert!(
		matches!(&error, WalError::Missing { seq, dir } if *seq == missing && dir == at),
		"{error:?}"
	);
}

#[test]
fn a_missing_directory_is_named() {
	let dir = tempfile::tempdir().unwrap();
	let gone = dir.path().join("missing");
	let scanned = scan(&gone, 0, accept);
	assert_eq!(io_kind(scanned, "list", &gone), io::ErrorKind::NotFound);
	// A prune takes its lock first.
	let pruned = prune_before(&gone, 1);
	let lock = gone.join(TRIM_LOCK);
	assert_eq!(io_kind(pruned, "open", &lock), io::ErrorKind::NotFound);
}

#[test]
fn a_segment_removed_after_the_listing_is_named() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (second, path) = segments(dir.path()).swap_remove(1);
	let result = scan(dir.path(), 0, |seq, _| {
		if seq + 1 == second {
			fs::remove_file(&path).unwrap();
		}
		Ok(())
	});
	assert_eq!(io_kind(result, "read", &path), io::ErrorKind::NotFound);
}

#[test]
fn a_taken_segment_name_is_named() {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), WalOptions::new(100)).unwrap();
	drop(store.create_new(&segment_name(1)).unwrap());
	let path = store.path(&segment_name(1));
	assert_eq!(
		io_kind(wal.append(&payload(1)), "create", &path),
		io::ErrorKind::AlreadyExists
	);
}

/// A writer of a `MemStore` with one committed record, and its segment's path.
fn writing(store: &MemStore) -> (Wal<MemStore>, std::path::PathBuf) {
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	wal.append(&payload(1)).unwrap();
	wal.commit().unwrap();
	(wal, store.path(&segment_name(1)))
}

fn assert_poisoned(mut wal: Wal<MemStore>) {
	assert!(wal.is_poisoned());
	assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
}

#[test]
fn a_failed_write_names_the_segment_and_poisons() {
	let store = MemStore::new();
	let (mut wal, path) = writing(&store);
	store.power_loss();
	// Larger than the buffer, so it goes to the file at once.
	io_kind(wal.append(&vec![1; 1 << 16]), "write", &path);
	assert_poisoned(wal);
}

#[test]
fn a_failed_flush_names_the_segment_and_poisons() {
	let store = MemStore::new();
	let (mut wal, path) = writing(&store);
	wal.append(&payload(2)).unwrap();
	store.power_loss();
	io_kind(wal.commit(), "flush", &path);
	assert_poisoned(wal);
}

#[test]
fn a_failed_sync_names_the_segment_and_poisons() {
	let store = MemStore::new();
	let (mut wal, path) = writing(&store);
	wal.append(&payload(2)).unwrap();
	store.fail_next_sync();
	io_kind(wal.commit(), "sync", &path);
	assert_poisoned(wal);
}

#[cfg(unix)]
#[test]
fn a_failed_fsync_names_the_segment() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	append_all(&mut wal, 1..=1);
	wal.append(&payload(2)).unwrap();
	super::disk_model::fail_next_sync();
	let path = dir.path().join(segment_name(1));
	io_kind(wal.commit(), "sync", &path);
	assert!(wal.is_poisoned());
}

#[test]
fn a_failed_directory_sync_names_the_directory() {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	store.fail_next_sync();
	io_kind(wal.append(&payload(1)), "sync directory", Path::new("mem:"));
}

#[test]
fn a_failed_lock_file_open_is_named() {
	let dir = tempfile::tempdir().unwrap();
	let file = dir.path().join("missing").join("wal.lock");
	for result in [
		FileLock::take(&file, true).map(drop),
		FsStore::new(dir.path().join("missing"))
			.lock("wal.lock")
			.map(drop),
	] {
		assert_eq!(io_kind(result, "open", &file), io::ErrorKind::NotFound);
	}
}

#[test]
fn a_rejected_record_has_its_file_and_offset() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 20);
	let (first, path) = segments(dir.path()).swap_remove(1);
	let bad = first + 2;
	let result = scan(dir.path(), 0, |seq, _| {
		if seq == bad {
			Err(Reject::SeqGap { got: 99 })
		} else {
			Ok(())
		}
	});
	let at = frames(first..=first + 1).len() as u64;
	assert_gap(result, (bad, 99), &path, at);
}

#[test]
fn a_segment_that_skips_back_is_named_at_offset_0() {
	let store = MemStore::new();
	store.replace(&segment_name(1), &frames(1..=3)).unwrap();
	store.replace(&segment_name(2), &frames(2..=3)).unwrap();
	let path = store.path(&segment_name(2));
	assert_gap(scan_in(&store, 0, accept), (4, 2), &path, 0);
}

#[test]
fn a_cursor_names_the_frame_that_is_not_the_expected_record() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), one_segment()).unwrap();
	append_all(&mut wal, 1..=4);
	let path = dir.path().join(segment_name(1));
	// Ahead of the log: the frame where its record was expected holds record 5.
	let mut cursor = FrameCursor::at(dir.path(), 10);
	let committed = wal.position().unwrap();
	assert_eq!(cursor.read(committed, usize::MAX, accept).unwrap(), None);
	append_all(&mut wal, 5..=12);
	let committed = wal.position().unwrap();
	let at = frames(1..=4).len() as u64;
	assert_gap(
		cursor.read(committed, usize::MAX, accept),
		(10, 5),
		&path,
		at,
	);
}

#[test]
fn a_cursor_names_the_end_of_a_segment_that_stops_too_early() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	append_all(&mut wal, 1..=20);
	let segments = segments(dir.path());
	let (first, path) = &segments[0];
	assert_eq!(*first, 1);
	let missing = segments[1].0;
	fs::remove_file(&segments[1].1).unwrap();
	let committed = wal.position().unwrap();
	// Started inside the hole, and reached from the segment before it.
	for from in [missing + 1, 1] {
		let read = FrameCursor::at(dir.path(), from).read(committed, usize::MAX, accept);
		let Err(error) = read else {
			panic!("no error");
		};
		assert!(error.to_string().contains(&format!("{path:?}")), "{error}");
		assert!(
			matches!(&error, WalError::Hole { seq, after } if *seq == missing && after == path),
			"{error:?}"
		);
	}
}

#[test]
fn a_pruned_log_is_named() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	append_all(&mut wal, 1..=20);
	prune_before(dir.path(), 20).unwrap();
	let committed = wal.position().unwrap();
	assert_missing(scan(dir.path(), 0, accept), 1, dir.path());
	assert_missing(
		FrameCursor::at(dir.path(), 1).read(committed, usize::MAX, accept),
		1,
		dir.path(),
	);
	for (_, path) in segments(dir.path()) {
		fs::remove_file(path).unwrap();
	}
	assert_missing(
		FrameCursor::at(dir.path(), 20).read(committed, usize::MAX, accept),
		20,
		dir.path(),
	);
}

#[test]
fn a_cut_without_segments_names_the_directory() {
	let store = MemStore::new();
	assert_missing(trim::cut_after(&store, &[], 5), 5, Path::new("mem:"));
}
