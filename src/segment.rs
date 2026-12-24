//! The one segment a writer has open.

use super::{
	io_context::{IoContext, LogStore},
	names,
	reader::LastSegment,
	Position, Seq, Store, StoreFile, WalError, WalOptions,
};
use std::{
	io::{BufWriter, Write},
	path::PathBuf,
};

pub(super) struct Segment<F: StoreFile> {
	file: BufWriter<F>,
	/// For errors.
	path: PathBuf,
	first_seq: Seq,
	/// Length of its data. The file is longer while space is reserved behind it.
	len: u64,
	preallocate: bool,
}

impl<F: StoreFile> Segment<F> {
	/// Makes the segment that starts with record `first_seq`, durable but for its data.
	pub(super) fn create<S: Store<File = F>>(
		store: &S,
		options: WalOptions,
		first_seq: Seq,
	) -> Result<Self, WalError> {
		let name = names::segment_name(first_seq);
		let mut file = store.new_file(&name)?;
		if options.preallocate {
			// A handle in append mode would write behind the reserved space.
			file = reserve(store, options, &name, 0)?;
		}
		store.persist_dir()?;
		Ok(Self::at(file, store.path(&name), options, first_seq, 0))
	}

	/// Opens the log's last segment, which holds exactly `last.valid`, to write after that.
	pub(super) fn reopen<S: Store<File = F>>(
		store: &S,
		options: WalOptions,
		last: &LastSegment,
	) -> Result<Self, WalError> {
		let len = last.valid.len() as u64;
		let file = if options.preallocate {
			reserve(store, options, &last.name, len)?
		} else {
			store.appender(&last.name)?
		};
		let path = store.path(&last.name);
		Ok(Self::at(file, path, options, last.first_seq, len))
	}

	fn at(file: F, path: PathBuf, options: WalOptions, first_seq: Seq, len: u64) -> Self {
		Self {
			file: BufWriter::new(file),
			path,
			first_seq,
			len,
			preallocate: options.preallocate,
		}
	}

	pub(super) fn position(&self) -> Position {
		Position {
			first_seq: self.first_seq,
			len: self.len,
		}
	}

	/// Whether the next record starts a new segment. Never for an empty one: it already has the
	/// name the new one would get.
	pub(super) fn is_full(&self, segment_bytes: u64) -> bool {
		self.len > 0 && self.len >= segment_bytes
	}

	pub(super) fn write(&mut self, frame: &[u8]) -> Result<(), WalError> {
		self.file.write_all(frame).on("write", &self.path)?;
		self.len += frame.len() as u64;
		Ok(())
	}

	/// Makes every byte written so far durable.
	pub(super) fn sync(&mut self) -> Result<(), WalError> {
		self.file.flush().on("flush", &self.path)?;
		self.file.get_ref().sync_data().on("sync", &self.path)?;
		Ok(())
	}

	/// Makes the whole file durable, and ends it with its data. Nothing is buffered after that, so
	/// dropping it writes nothing more.
	pub(super) fn seal(&mut self) -> Result<(), WalError> {
		self.file.flush().on("flush", &self.path)?;
		if self.preallocate {
			let file = self.file.get_ref();
			file.set_len(self.len).on("set length", &self.path)?;
		}
		self.file.get_ref().sync_all().on("sync", &self.path)?;
		Ok(())
	}

	/// Drops the buffered bytes unwritten. Dropping a `BufWriter` would write them.
	pub(super) fn discard(self) {
		let (_file, _unwritten) = self.file.into_parts();
	}
}

/// Opens `name` to write at `len`, where its data ends, with the file extended to `segment_bytes`.
fn reserve<S: Store>(
	store: &S,
	options: WalOptions,
	name: &str,
	len: u64,
) -> Result<S::File, WalError> {
	let file = store.writer_at(name, len)?;
	if len < options.segment_bytes {
		let path = store.path(name);
		file.allocate(options.segment_bytes).on("allocate", &path)?;
		// A commit only does `sync_data`, which may leave out a change of the file's metadata that
		// no write of its own made. With the new length durable now, a commit inside the reserved
		// space does not change the file's length. Only that is avoided, and the effect on speed was
		// not measured on Linux.
		file.sync_all().on("sync", &path)?;
	}
	Ok(file)
}
