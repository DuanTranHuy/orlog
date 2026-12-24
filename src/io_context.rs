//! Where the log's I/O errors get their operation and file: `on` for a result at hand, and
//! `LogStore` for the `Store` calls the log makes.

use super::{disk::DirError, names, Seq, Store, WalError};
use std::{
	io,
	path::{Path, PathBuf},
};

/// `op` is one of the words `WalError::Io` lists. A store's path is built only for an error.
pub(super) trait IoContext<T> {
	/// The error of `op` on `path`.
	fn on(self, op: &'static str, path: &Path) -> Result<T, WalError>;

	/// The error of `op` on the file `name` of `store`.
	fn on_file<S: Store>(self, op: &'static str, store: &S, name: &str) -> Result<T, WalError>;

	/// The error of `op` on the directory of `store`.
	fn on_dir<S: Store>(self, op: &'static str, store: &S) -> Result<T, WalError>;
}

impl<T> IoContext<T> for io::Result<T> {
	fn on(self, op: &'static str, path: &Path) -> Result<T, WalError> {
		self.map_err(|source| error(op, path.to_path_buf(), source))
	}

	fn on_file<S: Store>(self, op: &'static str, store: &S, name: &str) -> Result<T, WalError> {
		self.map_err(|source| error(op, store.path(name), source))
	}

	fn on_dir<S: Store>(self, op: &'static str, store: &S) -> Result<T, WalError> {
		self.map_err(|source| error(op, store.dir(), source))
	}
}

fn error(op: &'static str, path: PathBuf, source: io::Error) -> WalError {
	WalError::Io { op, path, source }
}

/// The `Store` calls, with errors that name what they were on.
pub(super) trait LogStore: Store {
	/// The directory: the parent that every `path` shares.
	fn dir(&self) -> PathBuf {
		let mut dir = self.path("_");
		dir.pop();
		dir
	}

	/// An `FsStore` says which step failed, and on which directory.
	fn make_dir(&self) -> Result<(), WalError> {
		self.create_dir()
			.map_err(|source| match source.downcast::<DirError>() {
				Ok(failed) => error(failed.op, failed.path, failed.source),
				Err(source) => error("create directory", self.dir(), source),
			})
	}

	fn segments(&self) -> Result<Vec<(Seq, String)>, WalError> {
		names::list_segments_in(self).on_dir("list", self)
	}

	fn new_file(&self, name: &str) -> Result<Self::File, WalError> {
		self.create_new(name).on_file("create", self, name)
	}

	fn appender(&self, name: &str) -> Result<Self::File, WalError> {
		self.open_append(name).on_file("open", self, name)
	}

	fn writer_at(&self, name: &str, offset: u64) -> Result<Self::File, WalError> {
		self.open_at(name, offset).on_file("open", self, name)
	}

	fn reader(&self, name: &str) -> Result<Self::Reader, WalError> {
		self.open_read(name).on_file("open", self, name)
	}

	fn contents(&self, name: &str) -> Result<Vec<u8>, WalError> {
		self.read(name).on_file("read", self, name)
	}

	fn size(&self, name: &str) -> Result<u64, WalError> {
		self.len(name).on_file("stat", self, name)
	}

	fn rewrite(&self, name: &str, bytes: &[u8]) -> Result<(), WalError> {
		self.replace(name, bytes).on_file("replace", self, name)
	}

	fn delete(&self, name: &str) -> Result<(), WalError> {
		self.remove(name).on_file("remove", self, name)
	}

	fn persist_dir(&self) -> Result<(), WalError> {
		self.sync_dir().on_dir("sync directory", self)
	}
}

impl<S: Store> LogStore for S {}
