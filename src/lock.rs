//! An exclusive advisory lock on one file.
//!
//! The file is opened for writing, although nothing is written: NFS, where Linux turns `flock`
//! into a POSIX lock, refuses an exclusive lock on a descriptor that is not.

use super::{io_context::IoContext, WalError};
use std::{
	fs::{File, OpenOptions, TryLockError},
	io,
	path::Path,
};

/// Held until it is dropped. The system lets go of it when the process dies.
#[derive(Debug)]
pub struct FileLock {
	_file: File,
}

impl FileLock {
	/// `None` when `create` is false and the file is missing.
	pub fn take(file: &Path, create: bool) -> Result<Option<FileLock>, WalError> {
		let opened = OpenOptions::new()
			.read(true)
			.write(true)
			.create(create)
			.truncate(false)
			.open(file);
		let opened = match opened {
			Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
			opened => opened.on("open", file)?,
		};
		match opened.try_lock() {
			Ok(()) => Ok(Some(FileLock { _file: opened })),
			Err(TryLockError::WouldBlock) => Err(WalError::InUse(file.to_path_buf())),
			Err(TryLockError::Error(error)) => Err(error).on("lock", file),
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_file_has_one_holder_until_the_lock_is_dropped() {
		let dir = tempfile::tempdir().unwrap();
		let file = dir.path().join("wal.lock");
		let held = FileLock::take(&file, true).unwrap().unwrap();
		for create in [true, false] {
			assert!(matches!(
				FileLock::take(&file, create),
				Err(WalError::InUse(path)) if path == file
			));
		}
		drop(held);
		assert!(FileLock::take(&file, false).unwrap().is_some());
	}

	#[test]
	fn a_missing_file_is_not_made_without_create() {
		let dir = tempfile::tempdir().unwrap();
		let file = dir.path().join("wal.lock");
		assert!(FileLock::take(&file, false).unwrap().is_none());
		assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
	}

	#[test]
	fn create_leaves_an_empty_file() {
		let dir = tempfile::tempdir().unwrap();
		let file = dir.path().join("wal.lock");
		drop(FileLock::take(&file, true).unwrap());
		assert_eq!(std::fs::metadata(&file).unwrap().len(), 0);
	}

	#[test]
	fn a_missing_directory_is_an_error_with_create() {
		let dir = tempfile::tempdir().unwrap();
		let file = dir.path().join("missing").join("wal.lock");
		assert!(matches!(
			FileLock::take(&file, true),
			Err(WalError::Io { .. })
		));
	}
}
