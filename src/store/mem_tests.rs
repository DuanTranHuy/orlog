use super::{
	mem::{MemFile, MemStore},
	Store, StoreFile,
};
use crate::{
	accept, scan_in,
	test_helpers::{frames, one_segment, payload},
	Seq, Wal, WalError,
};
use std::{io::Write, path::Path};

const NAME: &str = "a.log";

/// A store with one file that holds `synced` durably and then `unsynced`.
fn store(synced: &[u8], unsynced: &[u8]) -> (MemStore, MemFile) {
	let store = MemStore::new();
	let mut file = store.create_new(NAME).unwrap();
	store.sync_dir().unwrap();
	file.write_all(synced).unwrap();
	file.sync_data().unwrap();
	file.write_all(unsynced).unwrap();
	(store, file)
}

fn live(store: &MemStore) -> Vec<u8> {
	store.bytes(NAME).unwrap()
}

#[test]
fn a_power_loss_keeps_synced_bytes_only() {
	let (store, _file) = store(b"abc", b"def");
	assert_eq!(live(&store), b"abcdef");
	store.power_loss();
	assert_eq!(live(&store), b"abc");
	assert_eq!(store.bytes("other"), None);
}

#[test]
fn a_power_loss_may_keep_some_unsynced_bytes_which_then_stay() {
	for (extra, left) in [(0, "abc"), (2, "abcde"), (3, "abcdef"), (99, "abcdef")] {
		let (store, _file) = store(b"abc", b"def");
		store.power_loss_keeping(extra);
		assert_eq!(live(&store), left.as_bytes());
		store.power_loss();
		assert_eq!(live(&store), left.as_bytes());
	}
}

#[test]
fn bytes_of_a_failed_sync_never_become_durable() {
	let (store, mut file) = store(b"abc", b"def");
	store.fail_next_sync();
	assert!(file.sync_data().is_err());
	// Still there to read, as in a page cache.
	assert_eq!(live(&store), b"abcdef");
	let lost = store.clone();
	file.write_all(b"ghi").unwrap();
	file.sync_all().unwrap();
	assert_eq!(live(&store), b"abcdefghi");
	lost.power_loss();
	assert_eq!(live(&store), b"abc\0\0\0ghi");
}

#[test]
fn a_file_with_a_failed_sync_keeps_nothing_unsynced() {
	let (store, file) = store(b"abc", b"def");
	store.fail_next_sync();
	assert!(file.sync_all().is_err());
	store.power_loss_keeping(99);
	assert_eq!(live(&store), b"abc");
	// The bytes appended after the restart are not the lost ones.
	let mut file = store.open_append(NAME).unwrap();
	file.write_all(b"xyz").unwrap();
	file.sync_data().unwrap();
	store.power_loss();
	assert_eq!(live(&store), b"abcxyz");
}

/// `store(b"abcdef", b"")` with a handle at offset 2, which wrote "XY" there without a sync.
fn overwritten() -> (MemStore, MemFile) {
	let (store, _file) = store(b"abcdef", b"");
	let mut file = store.open_at(NAME, 2).unwrap();
	file.write_all(b"XY").unwrap();
	assert_eq!(live(&store), b"abXYef");
	(store, file)
}

#[test]
fn a_change_of_length_is_durable_only_after_a_sync() {
	type Change = fn(&MemFile) -> std::io::Result<()>;
	let cases: [(Change, &[u8]); 3] = [
		(|file| file.allocate(5), b"abc\0\0"),
		(|file| file.set_len(5), b"abc\0\0"),
		(|file| file.set_len(1), b"a"),
	];
	for (change, changed) in cases {
		for synced in [false, true] {
			let (store, file) = store(b"abc", b"");
			change(&file).unwrap();
			assert_eq!(live(&store), changed);
			if synced {
				file.sync_data().unwrap();
			}
			store.power_loss();
			assert_eq!(live(&store), if synced { changed } else { b"abc" });
		}
	}
}

#[test]
fn an_overwrite_is_durable_only_after_a_sync() {
	let (store, _file) = overwritten();
	store.power_loss();
	assert_eq!(live(&store), b"abcdef");
	let (store, file) = overwritten();
	file.sync_data().unwrap();
	store.power_loss();
	assert_eq!(live(&store), b"abXYef");
}

/// Overwritten bytes come first, then appended ones.
#[test]
fn a_power_loss_may_keep_some_overwritten_bytes() {
	let kept = [
		"abcdef", "abXdef", "abXYef", "abXYeZ", "abXYeZ+", "abXYeZ+-",
	];
	for (extra, left) in kept.into_iter().enumerate() {
		let (store, mut file) = overwritten();
		// The "e" is written again as it was, so it counts for nothing.
		file.write_all(b"eZ+-").unwrap();
		store.power_loss_keeping(extra as u64);
		assert_eq!(live(&store), left.as_bytes(), "{extra}");
	}
}

#[test]
fn an_overwrite_of_a_failed_sync_never_becomes_durable() {
	let (store, mut file) = overwritten();
	store.fail_next_sync();
	assert!(file.sync_data().is_err());
	assert_eq!(live(&store), b"abXYef");
	file.write_all(b"Z").unwrap();
	file.sync_all().unwrap();
	store.power_loss_keeping(99);
	assert_eq!(live(&store), b"abcdZf");
}

#[test]
fn a_created_file_is_gone_unless_the_directory_was_synced() {
	let store = MemStore::new();
	let mut file = store.create_new(NAME).unwrap();
	file.write_all(b"abc").unwrap();
	// This makes the bytes durable, not the name.
	file.sync_all().unwrap();
	store.fail_next_sync();
	assert!(store.sync_dir().is_err());
	store.power_loss_keeping(99);
	assert_eq!(store.bytes(NAME), None);
	assert!(store.names().unwrap().is_empty());
}

#[test]
fn a_created_file_stays_once_the_directory_was_synced() {
	let store = MemStore::new();
	let mut file = store.create_new(NAME).unwrap();
	store.sync_dir().unwrap();
	file.write_all(b"abc").unwrap();
	file.sync_data().unwrap();
	for _ in 0..2 {
		store.power_loss();
		assert_eq!(live(&store), b"abc");
	}
}

#[test]
fn a_created_file_that_was_removed_never_comes_back() {
	let store = MemStore::new();
	drop(store.create_new(NAME).unwrap());
	store.remove(NAME).unwrap();
	store.power_loss();
	assert_eq!(store.bytes(NAME), None);
}

/// The disk still has the old file under that name.
#[test]
fn a_removed_file_comes_back_in_place_of_a_new_one_without_a_directory_sync() {
	for remove_again in [false, true] {
		let (store, _file) = store(b"abc", b"");
		store.remove(NAME).unwrap();
		drop(store.create_new(NAME).unwrap());
		if remove_again {
			store.remove(NAME).unwrap();
		}
		store.power_loss();
		assert_eq!(live(&store), b"abc");
	}
}

#[test]
fn a_removed_file_comes_back_unless_the_directory_was_synced() {
	let (store, _file) = store(b"abc", b"def");
	store.remove(NAME).unwrap();
	assert_eq!(store.bytes(NAME), None);
	store.fail_next_sync();
	assert!(store.sync_dir().is_err());
	store.power_loss();
	assert_eq!(live(&store), b"abc");
	store.remove(NAME).unwrap();
	store.sync_dir().unwrap();
	store.power_loss();
	assert_eq!(store.bytes(NAME), None);
}

#[test]
fn a_removed_file_does_not_come_back_over_a_new_one() {
	let (store, _file) = store(b"abc", b"");
	store.remove(NAME).unwrap();
	drop(store.create_new(NAME).unwrap());
	store.sync_dir().unwrap();
	store.power_loss();
	assert_eq!(live(&store), b"");
}

#[test]
fn replace_is_durable_at_once_or_changes_nothing() {
	let (store, _file) = store(b"abc", b"def");
	store.fail_next_sync();
	assert!(store.replace(NAME, b"new").is_err());
	assert_eq!(live(&store), b"abcdef");
	store.replace(NAME, b"new").unwrap();
	store.power_loss();
	assert_eq!(live(&store), b"new");
}

/// The process that opened it died: what it still holds in a buffer must not reach the file.
#[test]
fn a_file_opened_before_a_power_loss_fails_after_it() {
	let (store, mut file) = store(b"abc", b"");
	store.power_loss();
	assert!(file.write_all(b"def").is_err());
	assert!(file.sync_data().is_err());
	assert!(file.sync_all().is_err());
	assert_eq!(live(&store), b"abc");
}

#[test]
fn a_lock_is_in_use_until_it_is_dropped() {
	let store = MemStore::new();
	let held = store.lock("wal.lock").unwrap();
	let other = store.lock("other.lock").unwrap();
	assert!(matches!(
		store.clone().lock("wal.lock"),
		Err(WalError::InUse(path)) if path == Path::new("mem:/wal.lock")
	));
	drop(held);
	drop(store.lock("wal.lock").unwrap());
	assert!(matches!(store.lock("other.lock"), Err(WalError::InUse(_))));
	drop(other);
}

#[test]
fn clones_share_the_files_on_any_thread() {
	let store = MemStore::new();
	let clone = store.clone();
	std::thread::spawn(move || {
		let mut file = clone.create_new(NAME).unwrap();
		file.write_all(b"abc").unwrap();
		file.sync_data().unwrap();
		clone.fail_next_sync();
	})
	.join()
	.unwrap();
	assert_eq!(live(&store), b"abc");
	assert!(store.sync_dir().is_err());
	store.sync_dir().unwrap();
	assert_eq!(MemStore::new().bytes(NAME), None);
}

#[test]
fn a_failed_sync_poisons_the_log_and_its_records_are_gone() {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	for seq in 1..=2 {
		wal.append(&payload(seq)).unwrap();
	}
	wal.commit().unwrap();
	wal.append(&payload(3)).unwrap();
	store.fail_next_sync();
	assert!(matches!(wal.commit(), Err(WalError::Io { .. })));
	assert!(matches!(wal.append(b"later"), Err(WalError::Poisoned)));
	assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
	drop(wal);
	let last_seq = |store| -> Seq { scan_in(store, 0, accept).unwrap().last_seq };
	assert_eq!(last_seq(&store), 3);
	store.power_loss();
	assert_eq!(last_seq(&store), 2);
	let segment = crate::names::segment_name(1);
	assert_eq!(store.bytes(&segment).unwrap(), frames(1..=2));
}
