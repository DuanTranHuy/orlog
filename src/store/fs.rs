//! Real files. Every sync, replace, and remove goes through `disk`, so `disk_model` sees it.

use super::{Store, StoreFile};
use crate::{disk, io_context::IoContext, FileLock, WalError};
use std::{
	fs::{self, File, OpenOptions},
	io::{self, Seek, SeekFrom},
	path::{Path, PathBuf},
};

/// The files of one directory.
///
/// `create_dir` fsyncs the directory's parent on every call, so the parent must be one this
/// process may open for reading. It makes missing directories one at a time, the outermost first,
/// fsyncs the parent of each before it makes the next, and removes what it made when a step fails.
///
/// Ancestors that were there before the call are the caller's, also those that an earlier call
/// made and a crash left unsynced: make the parents first and fsync them, or remove a directory
/// that a crashed `create_dir` left. For a directory that is a symbolic link, the parent of the
/// link is fsynced, not that of its target.
#[derive(Clone, Debug)]
pub struct FsStore {
	dir: PathBuf,
}

impl FsStore {
	/// The store of `dir`, which need not exist yet. It touches no file.
	pub fn new(dir: impl Into<PathBuf>) -> Self {
		Self { dir: dir.into() }
	}

	/// The directory, as it was given to `new`.
	pub fn dir(&self) -> &Path {
		&self.dir
	}
}

impl StoreFile for File {
	fn sync_data(&self) -> io::Result<()> {
		disk::sync_data(self)
	}

	fn sync_all(&self) -> io::Result<()> {
		disk::sync_all(self)
	}

	/// On Linux it fails where the file system has no `fallocate`.
	fn allocate(&self, len: u64) -> io::Result<()> {
		if self.metadata()?.len() >= len {
			return Ok(());
		}
		extend(self, len)
	}

	fn set_len(&self, len: u64) -> io::Result<()> {
		File::set_len(self, len)
	}
}

/// Extends `file`, which is shorter than `len`, to `len` bytes backed by disk blocks.
#[cfg(target_os = "linux")]
fn extend(file: &File, len: u64) -> io::Result<()> {
	use rustix::{
		fs::{fallocate, FallocateFlags},
		io::retry_on_intr,
	};
	retry_on_intr(|| fallocate(file, FallocateFlags::empty(), 0, len))?;
	Ok(())
}

/// Extends `file`, which is shorter than `len`, to `len` bytes. It may reserve no blocks.
#[cfg(not(target_os = "linux"))]
fn extend(file: &File, len: u64) -> io::Result<()> {
	file.set_len(len)
}

impl Store for FsStore {
	type File = File;
	type Reader = File;
	type Lock = FileLock;

	fn path(&self, name: &str) -> PathBuf {
		self.dir.join(name)
	}

	fn create_dir(&self) -> io::Result<()> {
		disk::create_dir_all(&self.dir)
	}

	fn names(&self) -> io::Result<Vec<String>> {
		let mut names = Vec::new();
		for entry in fs::read_dir(&self.dir)? {
			names.extend(entry?.file_name().into_string().ok());
		}
		Ok(names)
	}

	fn create_new(&self, name: &str) -> io::Result<File> {
		OpenOptions::new()
			.create_new(true)
			.append(true)
			.open(self.path(name))
	}

	fn open_append(&self, name: &str) -> io::Result<File> {
		OpenOptions::new().append(true).open(self.path(name))
	}

	fn open_at(&self, name: &str, offset: u64) -> io::Result<File> {
		let mut file = OpenOptions::new().write(true).open(self.path(name))?;
		file.seek(SeekFrom::Start(offset))?;
		Ok(file)
	}

	fn open_read(&self, name: &str) -> io::Result<File> {
		File::open(self.path(name))
	}

	fn read(&self, name: &str) -> io::Result<Vec<u8>> {
		fs::read(self.path(name))
	}

	fn len(&self, name: &str) -> io::Result<u64> {
		Ok(fs::metadata(self.path(name))?.len())
	}

	fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
		disk::replace(&self.dir, &self.path(name), bytes)
	}

	fn remove(&self, name: &str) -> io::Result<()> {
		disk::remove(&self.path(name))
	}

	fn sync_dir(&self) -> io::Result<()> {
		disk::sync_dir(&self.dir)
	}

	fn lock(&self, name: &str) -> Result<FileLock, WalError> {
		// Never `None`: a missing file is made.
		let path = self.path(name);
		match FileLock::take(&path, true)? {
			Some(lock) => Ok(lock),
			None => Err(io::Error::from(io::ErrorKind::NotFound)).on("open", &path),
		}
	}
}
