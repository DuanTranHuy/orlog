//! The writer thread of a `SharedWal` that the system cannot start.
//!
//! The one test here starts a process, which holds a copy of every lock of this one until it execs.
//! So it has a test binary of its own: beside other tests it would make their logs `InUse`.

#![cfg(all(
	any(target_os = "linux", target_os = "macos"),
	target_pointer_width = "64"
))]

use orlog::{MemStore, SharedError, SharedOptions, SharedWal, Wal, WalOptions};
use std::{env, io, process::Command};

/// Set in the process whose threads cannot start.
const CHILD: &str = "ORLOG_TEST_NO_THREADS";

/// The test runs itself again with a minimum stack that no system can give a thread. The harness
/// then runs the test on its main thread, and the writer thread fails to start.
#[test]
fn a_thread_that_cannot_start_is_not_a_log_failure() {
	if env::var_os(CHILD).is_none() {
		let name = "a_thread_that_cannot_start_is_not_a_log_failure";
		let output = Command::new(env::current_exe().unwrap())
			.args(["--exact", name, "--test-threads=1", "--nocapture"])
			.env(CHILD, "1")
			.env("RUST_MIN_STACK", (1_u64 << 48).to_string())
			.output()
			.unwrap();
		let printed = String::from_utf8_lossy(&output.stdout);
		assert!(
			output.status.success() && printed.contains("1 passed"),
			"{printed}{}",
			String::from_utf8_lossy(&output.stderr)
		);
		return;
	}
	let store = MemStore::new();
	let wal = Wal::create_in(store, WalOptions::new(1 << 20)).unwrap();
	let (shared, handle) = SharedWal::spawn(wal, SharedOptions::new(1, 1));
	assert!(matches!(
		shared.append(b"record".to_vec()),
		Err(SharedError::Closed)
	));
	let error = handle.close().unwrap_err();
	let SharedError::NotStarted(source) = &error else {
		panic!("{error:?}");
	};
	assert_eq!(source.kind(), io::ErrorKind::WouldBlock);
	assert_eq!(
		error.to_string(),
		format!("the writer thread did not start: {source}")
	);
}
