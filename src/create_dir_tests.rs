//! A log directory survives a power loss: its parent is fsynced, and so is the parent of every
//! other directory made for it.

use super::{
	disk_model::{self, cancel_failure, fail_nth_sync},
	test_helpers::*,
	FsStore, Store, Wal, WalError,
};
use std::{
	fs,
	path::{Path, PathBuf},
};

/// The operation and the path of the I/O error that `result` must be.
#[track_caller]
fn failed_on<T: std::fmt::Debug>(result: Result<T, WalError>) -> (&'static str, PathBuf) {
	match result {
		Err(WalError::Io { op, path, .. }) => (op, path),
		other => panic!("{other:?}"),
	}
}

/// The directories that `Wal::create` in `dir` fsyncs, in order: each fsync fails in turn, and the
/// error names it.
fn dir_syncs(dir: &Path) -> Vec<PathBuf> {
	let mut synced = Vec::new();
	for failing in 1.. {
		fail_nth_sync(failing);
		let created = Wal::create(dir, one_segment());
		cancel_failure();
		if created.is_ok() {
			break;
		}
		let (op, path) = failed_on(created);
		assert_eq!(op, "sync directory");
		synced.push(path);
	}
	synced
}

/// Longer than any file system takes, so that a `mkdir` of it fails.
fn too_long() -> String {
	"x".repeat(300)
}

fn entries(dir: &Path) -> usize {
	fs::read_dir(dir).unwrap().count()
}

#[test]
fn a_new_log_survives_a_power_loss_after_its_first_commit() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("a/b/c");
	let mut wal = Wal::create(&dir, one_segment()).unwrap();
	append_all(&mut wal, 1..=1);
	drop(wal);
	disk_model::power_loss(&dir);
	assert_eq!(read(&dir), payloads(1..=1));
}

#[test]
fn a_power_loss_keeps_a_new_directory_after_create_dir() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("a/b/c");
	FsStore::new(&dir).create_dir().unwrap();
	disk_model::power_loss(&dir);
	assert!(dir.is_dir());
}

#[test]
fn each_new_directory_has_its_parent_synced_outermost_first() {
	let root = tempfile::tempdir().unwrap();
	let root = root.path();
	assert_eq!(
		dir_syncs(&root.join("a/b/c")),
		[root.to_path_buf(), root.join("a"), root.join("a/b")]
	);
	assert_eq!(
		dir_syncs(&root.join("a/b/d/e")),
		[root.join("a/b"), root.join("a/b/d")]
	);
}

#[test]
fn a_directory_that_is_there_has_its_parent_synced() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("log");
	fs::create_dir(&dir).unwrap();
	assert_eq!(dir_syncs(&dir), [root.path()]);
}

#[test]
fn a_path_through_a_missing_directory_and_back_syncs_real_parents_only() {
	let root = tempfile::tempdir().unwrap();
	let root = root.path();
	// `a/..` is `root`, the parent of `b`. The parent of `root` has no new entry.
	assert_eq!(
		dir_syncs(&root.join("a/../b")),
		[root.to_path_buf(), root.join("a/..")]
	);
	assert!(root.join("b").is_dir());
}

#[test]
fn a_directory_that_cannot_be_made_leaves_none_of_the_others() {
	let root = tempfile::tempdir().unwrap();
	let long = too_long();
	for (path, failing) in [
		(format!("a/b/{long}"), format!("a/b/{long}")),
		(format!("a/{long}/c"), format!("a/{long}")),
	] {
		let created = Wal::create(&root.path().join(path), one_segment());
		let at = root.path().join(failing);
		assert_eq!(failed_on(created), ("create directory", at));
		assert_eq!(entries(root.path()), 0);
	}
}

#[test]
fn a_file_in_the_place_of_the_directory_is_refused() {
	let root = tempfile::tempdir().unwrap();
	let file = root.path().join("log");
	fs::write(&file, b"kept").unwrap();
	let created = Wal::create(&file, one_segment());
	assert_eq!(failed_on(created), ("create directory", file.clone()));
	assert_eq!(fs::read(&file).unwrap(), b"kept");
}

#[test]
fn an_ancestor_that_cannot_be_read_fails_the_call() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join(too_long()).join("log");
	// The path as a whole is looked at first.
	let created = Wal::create(&dir, one_segment());
	assert_eq!(failed_on(created), ("stat", dir));
	assert_eq!(entries(root.path()), 0);
}

#[test]
fn open_makes_the_entry_of_its_directory_durable() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("log");
	fs::create_dir(&dir).unwrap();
	// The model sees only the directories that the log makes.
	disk_model::dir_made(&dir);
	let mut wal = Wal::open(&dir, one_segment(), 1).unwrap();
	append_all(&mut wal, 1..=1);
	drop(wal);
	disk_model::power_loss(&dir);
	assert_eq!(read(&dir), payloads(1..=1));
}

#[test]
fn a_failed_parent_fsync_fails_open_and_removes_nothing() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("log");
	fs::create_dir(&dir).unwrap();
	fail_nth_sync(1);
	let opened = Wal::open(&dir, one_segment(), 1);
	cancel_failure();
	assert_eq!(
		failed_on(opened),
		("sync directory", root.path().to_path_buf())
	);
	assert!(dir.is_dir());
}

#[test]
fn open_makes_no_directory() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("a/log");
	for lock_file in [Some("wal.lock"), None] {
		let options = one_segment().with_lock_file(lock_file);
		assert!(Wal::open(&dir, options, 1).is_err());
		assert_eq!(entries(root.path()), 0);
	}
}

/// One that a crash, or a caller, left before anything fsynced its parent.
#[test]
fn a_log_in_a_directory_nobody_synced_survives_a_power_loss() {
	let root = tempfile::tempdir().unwrap();
	let dir = root.path().join("log");
	fs::create_dir(&dir).unwrap();
	// The model sees only the directories that the log makes.
	disk_model::dir_made(&dir);
	let mut wal = Wal::create(&dir, one_segment()).unwrap();
	append_all(&mut wal, 1..=1);
	drop(wal);
	disk_model::power_loss(&dir);
	assert_eq!(read(&dir), payloads(1..=1));
}

#[test]
fn a_failed_parent_fsync_leaves_nothing_for_a_retry_to_trust() {
	// The parents of `a`, `a/b`, and `a/b/c`, in the order they are synced.
	for (failing, parent) in [(1, ""), (2, "a"), (3, "a/b")] {
		let root = tempfile::tempdir().unwrap();
		let dir = root.path().join("a/b/c");
		fail_nth_sync(failing);
		let failed = Wal::create(&dir, one_segment());
		cancel_failure();
		let Err(WalError::Io { op, path, .. }) = failed else {
			panic!("fsync {failing}: {failed:?}");
		};
		let at = root.path().join(parent);
		assert_eq!((op, path), ("sync directory", at), "fsync {failing}");
		assert!(!root.path().join("a").exists(), "fsync {failing}");
		assert!(root.path().is_dir());

		let mut wal = Wal::create(&dir, one_segment()).unwrap();
		append_all(&mut wal, 1..=1);
		drop(wal);
		disk_model::power_loss(&dir);
		assert_eq!(read(&dir), payloads(1..=1), "fsync {failing}");
	}
}
