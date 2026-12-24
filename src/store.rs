//! Where a log keeps its files. `Store` names every file operation the log makes, so the same
//! log runs on real files (`FsStore`) and on files in memory that a test can crash (`MemStore`).

use super::WalError;
use std::{io, path::PathBuf};

mod fs;
mod mem;
#[cfg(test)]
mod mem_tests;

pub use fs::FsStore;
pub use mem::MemStore;

/// A file open for writing. From `create_new` or `open_append`, every write goes to its end,
/// whatever its length is by then. From `open_at`, each write goes where the one before it ended.
///
/// Written bytes are visible to every reader of the store once `write` returns, and durable only
/// once a sync that started after it returns `Ok`. After a failed sync the bytes that were not
/// durable yet may be lost for good, even when a later sync of the same file succeeds: the log
/// never syncs a file again after that, and writes the bytes it keeps through `Store::replace`.
///
/// Dropping a file syncs nothing.
pub trait StoreFile: io::Write + Send + 'static {
	/// Makes every byte written so far durable, with the file's length.
	fn sync_data(&self) -> io::Result<()>;

	/// `sync_data`, and the file's other metadata too.
	fn sync_all(&self) -> io::Result<()>;

	/// Extends the file to `len` bytes, where the new ones read as zeros, and reserves the space on
	/// the disk if the store can. A file that is that long already stays as it is. Like written
	/// bytes, the new length is durable only after a sync.
	fn allocate(&self, len: u64) -> io::Result<()>;

	/// Cuts the file to `len` bytes, or extends it with zeros. Durable only after a sync. It does
	/// not move the place where a file from `open_at` writes next.
	fn set_len(&self, len: u64) -> io::Result<()>;
}

/// One flat directory of files, each known by its name. A clone is another handle to the same
/// files.
///
/// An operation on a file that does not exist fails with `io::ErrorKind::NotFound`, unless it says
/// otherwise. What an operation changed is visible to every handle as soon as it returns.
pub trait Store: Clone + Send + 'static {
	/// A file open for writing.
	type File: StoreFile;
	/// A file open for reading.
	type Reader: io::Read + io::Seek;
	/// Held until it is dropped.
	type Lock: Send + 'static;

	/// The path of `name` for messages: errors and `TornTail` carry it. The file need not exist.
	/// Every path has the same parent, which stands for the store itself.
	fn path(&self, name: &str) -> PathBuf;

	/// Makes the directory, with its parents, unless it is there. Once this returns `Ok`, the
	/// directory's entry in its parent is durable, also when the directory was there already, and
	/// so is every ancestor this call made. Ancestors that were there before are the caller's.
	///
	/// `Wal::create` calls it first. `Wal::open` calls it after it has listed the directory, so
	/// only to make the entry of one that is there durable.
	fn create_dir(&self) -> io::Result<()>;

	/// The names of the files, in any order. The log ignores those it does not know, so other
	/// entries may be among them, and a name that is not UTF-8 is left out.
	fn names(&self) -> io::Result<Vec<String>>;

	/// Makes an empty file and opens it for append. Fails with `io::ErrorKind::AlreadyExists`,
	/// and changes nothing, if there is one. The file is sure to survive a crash only after a
	/// `sync_dir`.
	fn create_new(&self, name: &str) -> io::Result<Self::File>;

	/// Opens a file for append.
	fn open_append(&self, name: &str) -> io::Result<Self::File>;

	/// Opens a file for writing from `offset` on, over the bytes it has there. A write past its end
	/// extends it.
	fn open_at(&self, name: &str, offset: u64) -> io::Result<Self::File>;

	/// Opens a file for reading from its start. The reader sees at least the bytes that were in
	/// the file by then.
	fn open_read(&self, name: &str) -> io::Result<Self::Reader>;

	/// The whole file.
	fn read(&self, name: &str) -> io::Result<Vec<u8>>;

	/// The file's length in bytes.
	fn len(&self, name: &str) -> io::Result<u64>;

	/// Makes `bytes` the content of `name`, which need not exist. Atomic: a reader, and a crash at
	/// any point, finds the old file or the new one, never a mix. When it returns `Ok` the new file
	/// is durable, name and content, with no need for a `sync_dir`. After an error it may be
	/// either file.
	///
	/// Every byte is written anew, so none relies on an earlier sync of the old file. A `File`
	/// that was open on the old file does not write to the new one.
	fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()>;

	/// Removes a file. It is sure to stay away after a crash only once a `sync_dir` has returned
	/// `Ok`. Removals that no `sync_dir` followed must reach the disk in the order they were made,
	/// or a crash could leave a gap in the log.
	fn remove(&self, name: &str) -> io::Result<()>;

	/// Makes every file created or removed so far durably so. It says nothing about the bytes in
	/// the files.
	fn sync_dir(&self) -> io::Result<()>;

	/// Takes the exclusive lock `name`, without waiting: fails with `WalError::InUse`, with
	/// `path(name)`, while any handle to the same files holds it, in this process or in another
	/// that can reach them. It may leave a file of that name, which `names` then lists. The lock of
	/// a process that died is free.
	fn lock(&self, name: &str) -> Result<Self::Lock, WalError>;
}
