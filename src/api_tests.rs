//! The public surface: option builders, and `Debug` without payload bytes.

use super::{test_helpers::*, *};
use std::fmt::Debug;

#[test]
fn wal_options_are_built_from_new() {
	let built = WalOptions::new(7)
		.with_preallocate(true)
		.with_lock_file(None);
	let by_hand = WalOptions {
		segment_bytes: 7,
		preallocate: true,
		lock_file: None,
	};
	assert_eq!(built, by_hand);
	let defaults = WalOptions {
		segment_bytes: 7,
		preallocate: false,
		lock_file: Some("wal.lock"),
	};
	assert_eq!(WalOptions::new(7), defaults);
}

#[test]
fn shared_options_are_built_from_new() {
	let by_hand = SharedOptions {
		max_batch: 3,
		queue: 9,
	};
	assert_eq!(SharedOptions::new(3, 9), by_hand);
}

/// That this compiles is the check: no handle needs `S: Debug`.
#[allow(dead_code)]
fn a_log_of_any_store_is_debug<S: Store>() {
	fn debug<T: Debug>() {}
	debug::<Wal<S>>();
	debug::<WriterHandle<S>>();
}

/// A byte that no name, seq, or length in these tests prints.
const BYTE: u8 = 0xAB;

#[track_caller]
fn assert_prints_no_payload(value: &impl Debug, name: &str) {
	for printed in [format!("{value:?}"), format!("{value:#?}")] {
		assert!(printed.starts_with(name), "{printed}");
		assert!(!printed.contains("171"), "{printed}");
		assert!(!printed.to_lowercase().contains("0xab"), "{printed}");
	}
}

#[test]
fn the_handles_print_no_payload() {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	wal.append(&[BYTE; 40]).unwrap();
	wal.commit().unwrap();
	// Still in the writer's buffer.
	wal.append(&[BYTE; 40]).unwrap();
	assert_prints_no_payload(&wal, "Wal");
	assert_prints_no_payload(&store, "MemStore");
	let file = store.open_append(&names::segment_name(1)).unwrap();
	assert_prints_no_payload(&file, "MemFile");
	let lock = store.lock("other.lock").unwrap();
	assert_prints_no_payload(&lock, "MemLock");

	let (shared, handle) = SharedWal::spawn(wal, SharedOptions::new(1, 1));
	let ack = shared.submit(vec![BYTE; 40]).unwrap();
	assert_prints_no_payload(&shared, "SharedWal");
	assert_prints_no_payload(&ack, "Ack");
	assert_prints_no_payload(&handle, "WriterHandle");
	ack.wait().unwrap();
	drop(handle.close().unwrap());
}

/// The holder may be a thread of this process, and of `TRIM_LOCK` a prune or a cut.
#[test]
fn a_held_lock_is_not_blamed_on_another_process() {
	let error = WalError::InUse("/log/wal.trim.lock".into());
	assert_eq!(
		error.to_string(),
		"\"/log/wal.trim.lock\" is locked: a writer, a prune, or a cut holds it"
	);
}
