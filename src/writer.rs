//! Appending with group commit: `append` buffers, `commit` flushes and fsyncs once. The
//! writer fails closed: after a failed write, flush, or fsync it refuses every later call.

use super::{
	accept, frame,
	io_context::LogStore,
	names::{TRIM_LOCK, WAL_LOCK},
	reader::{self, TailRule},
	segment::Segment,
	trim, FsStore, Reject, Seq, Store, WalError,
};
use std::{fmt, path::Path};

/// Built with `new` and the `with_*` methods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WalOptions {
	/// A segment is closed, and the next record starts a new one, once it reaches this size.
	/// An empty segment is never closed, so 0 gives each record its own segment.
	pub segment_bytes: u64,
	/// Extends a segment to `segment_bytes` when it is created or reopened, and writes inside that
	/// space, so a commit does not change the file's length, except for the frame that fills the
	/// segment: it may end past `segment_bytes`. Some file systems may then fsync faster; measure it
	/// on the target system before turning it on. On Linux the file system must have `fallocate`, or
	/// no segment can be created or reopened.
	///
	/// While a segment is open its file is longer than its data: a reader must go by `Position`,
	/// not by the file's length. `Wal::close` cuts the rest off. A `Wal` dropped without it leaves
	/// zeros behind the data, and a crash may leave part of a frame before them. `open` then
	/// refuses the log with `TailNotCut`: run `scan_reserved(..)?.settle()?` first. A last segment
	/// that is full has no zeros, so a log that ends with whole frames there opens. `scan`, and `open`
	/// with this off, refuse part of a frame before zeros as `Corrupt`, unless its header is whole and
	/// its payload reaches the end of the file, or the file ends inside its header.
	///
	/// The cost: `scan_reserved` cuts a damaged last record that is followed only by zeros as a torn
	/// tail, also when it was committed. A caller that cannot accept that keeps this off.
	pub preallocate: bool,
	/// The file in the log's directory that the writer locks for as long as it lives. With
	/// `None` the caller must keep a second writer out. `TRIM_LOCK` is another lock, which
	/// `truncate_after` takes whatever this says.
	///
	/// A process that the application starts holds the lock too for an instant, until it execs, so a
	/// log that is closed and opened again just then can fail with `InUse`: repeat the call.
	pub lock_file: Option<&'static str>,
}

impl WalOptions {
	/// No preallocation, and a lock on `WAL_LOCK`.
	#[must_use]
	pub const fn new(segment_bytes: u64) -> Self {
		Self {
			segment_bytes,
			preallocate: false,
			lock_file: Some(WAL_LOCK),
		}
	}

	/// The same options with `preallocate` set.
	#[must_use]
	pub const fn with_preallocate(self, preallocate: bool) -> Self {
		Self {
			preallocate,
			..self
		}
	}

	/// The same options with `lock_file` set.
	#[must_use]
	pub const fn with_lock_file(self, lock_file: Option<&'static str>) -> Self {
		Self { lock_file, ..self }
	}
}

/// The segment a writer appends to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
	/// The seq of the segment's first record, from its file name.
	pub first_seq: Seq,
	/// Bytes written to it. After `commit` returns, every one of them is durable.
	pub len: u64,
}

/// The one writer of a log. Dropping it without a `commit` may or may not keep the records
/// appended since the last one. With `WalOptions::preallocate`, end it with `close`.
pub struct Wal<S: Store = FsStore> {
	store: S,
	options: WalOptions,
	segment: Option<Segment<S::File>>,
	next_seq: Seq,
	/// Set by the first I/O error of an append, a commit, or a cut that has its lock, and by
	/// damage that a cut finds; never cleared.
	poisoned: bool,
	/// After `segment`, so that dropping the writer flushes its buffer under the lock.
	_lock: Option<S::Lock>,
}

impl<S: Store> fmt::Debug for Wal<S> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Wal")
			.field("dir", &self.store.dir())
			.field("options", &self.options)
			.field("next_seq", &self.next_seq)
			.field("position", &self.position())
			.field("poisoned", &self.poisoned)
			.finish_non_exhaustive()
	}
}

impl Wal {
	/// Starts a log in `dir` (created if missing), which must hold no segments. The first
	/// record gets seq 1. Once this returns `Ok`, the entry of `dir` in its parent is durable, and
	/// so is every ancestor this call made. Fails with `InUse` while another writer holds the lock file. It makes the
	/// file `TRIM_LOCK` too, and goes on if a prune or a cut holds it.
	pub fn create(dir: &Path, options: WalOptions) -> Result<Self, WalError> {
		Self::create_in(FsStore::new(dir), options)
	}

	/// Reopens a recovered log and appends to its last segment from `next_seq`, which must
	/// follow the last record on disk (1 when there are no segments). `Scan::settle` must
	/// already have cut any torn tail: records appended after one would bury it mid-segment,
	/// where it reads as corruption. Like `settle`, it first rewrites the last segment's bytes
	/// and fsyncs them, so the records the writer continues after are durable, not only in the
	/// page cache, even after a poisoned writer. Fails with `InUse` while another writer holds
	/// the lock file. It makes the file `TRIM_LOCK` too if it is missing, and goes on if a prune or
	/// a cut holds it.
	///
	/// `dir` must exist: this fails, and makes nothing, if it does not. Once it returns `Ok`, the
	/// entry of `dir` in its parent is durable, whoever made it. For that it fsyncs the parent,
	/// which the process must be able to open for reading.
	pub fn open(dir: &Path, options: WalOptions, next_seq: Seq) -> Result<Self, WalError> {
		Self::open_with(dir, options, next_seq, accept)
	}

	/// `open`, with a check for the payloads of the last segment, the only one it reads. A
	/// rejected payload fails the call, as in `scan`, and nothing on disk changes.
	pub fn open_with(
		dir: &Path,
		options: WalOptions,
		next_seq: Seq,
		check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
	) -> Result<Self, WalError> {
		Self::open_in(FsStore::new(dir), options, next_seq, check)
	}
}

impl<S: Store> Wal<S> {
	/// `create`, for a log in `store`.
	pub fn create_in(store: S, options: WalOptions) -> Result<Self, WalError> {
		store.make_dir()?;
		let lock = lock(&store, options)?;
		if !store.segments()?.is_empty() {
			return Err(WalError::NotEmpty(store.dir()));
		}
		make_trim_lock(&store)?;
		Ok(Self {
			store,
			options,
			segment: None,
			next_seq: 1,
			poisoned: false,
			_lock: lock,
		})
	}

	/// `open_with`, for a log in `store`.
	pub fn open_in(
		store: S,
		options: WalOptions,
		next_seq: Seq,
		check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
	) -> Result<Self, WalError> {
		let lock = lock(&store, options)?;
		// Read only the last segment: it holds the last record.
		let after = store
			.segments()?
			.last()
			.map_or(0, |(first_seq, _)| first_seq.saturating_sub(1));
		// The directory is there, since it was listed, but its entry may not be durable yet.
		store.make_dir()?;
		let rule = if options.preallocate {
			TailRule::Reserved
		} else {
			TailRule::Strict
		};
		let scan = reader::scan_with(&store, after, rule, check)?;
		if let Some(tail) = scan.tail {
			return Err(WalError::TailNotCut(tail.path));
		}
		let expected = scan.last_seq.saturating_add(1);
		if next_seq != expected {
			return Err(WalError::NextSeqMismatch {
				expected,
				got: next_seq,
			});
		}
		make_trim_lock(&store)?;
		let segment = match scan.last {
			Some(last) => {
				store.rewrite(&last.name, &last.valid)?;
				Some(Segment::reopen(&store, options, &last)?)
			}
			None => None,
		};
		Ok(Self {
			store,
			options,
			segment,
			next_seq,
			poisoned: false,
			_lock: lock,
		})
	}

	/// The seq the next appended record gets.
	pub fn next_seq(&self) -> Seq {
		self.next_seq
	}

	/// Whether an earlier failure stopped this writer for good. To go on, drop it, recover the
	/// log, and `open` it again.
	pub fn is_poisoned(&self) -> bool {
		self.poisoned
	}

	/// The open segment, or `None` before the first append of a new log (or after the writer
	/// was poisoned). Read it only right after `commit`: then every byte of `len` is durable
	/// and every earlier segment is complete. The first append after a full segment creates
	/// the next file and moves the position to it before that record commits.
	pub fn position(&self) -> Option<Position> {
		self.segment.as_ref().map(Segment::position)
	}

	/// Buffers one record and returns its seq. It is durable, and may be acknowledged, only
	/// after `commit`. A full segment is fsynced and closed before the record starts a new
	/// one. A payload too large for a frame is rejected before any I/O, and so is every payload once
	/// the log holds record `Seq::MAX - 1` (`SeqsExhausted`), since no seq would follow the next one.
	/// Neither stops the writer; an I/O error poisons it.
	pub fn append(&mut self, payload: &[u8]) -> Result<Seq, WalError> {
		if self.poisoned {
			return Err(WalError::Poisoned);
		}
		let seq = self.next_seq;
		let following = seq.checked_add(1).ok_or(WalError::SeqsExhausted)?;
		let frame = frame::wrap(payload)?;
		let written = self.write_frame(seq, &frame);
		self.poison_on_error(written)?;
		self.next_seq = following;
		Ok(seq)
	}

	/// Makes every appended record durable with one flush and one fsync.
	pub fn commit(&mut self) -> Result<(), WalError> {
		if self.poisoned {
			return Err(WalError::Poisoned);
		}
		let synced = self.sync();
		self.poison_on_error(synced)
	}

	/// Commits, and ends the writer. With `WalOptions::preallocate` it also cuts the open segment
	/// to its data, durably, so the log can be opened again as it is. After a drop without `close`,
	/// or an error here, recover the log as after a crash: `scan` (or `scan_reserved` when
	/// preallocating), `Scan::settle`, then `open`.
	pub fn close(mut self) -> Result<(), WalError> {
		self.commit()?;
		match &mut self.segment {
			Some(segment) if self.options.preallocate => segment.seal(),
			_ => Ok(()),
		}
	}

	/// Drops every record after `seq`; the next appended record gets `seq + 1`. When it returns
	/// `Ok`, the cut is durable, and so is every record up to `seq`.
	///
	/// It commits first, so records appended since the last `commit` count as part of the log.
	/// Then, with `last` the last record and `head` the first seq of the first segment on disk:
	///
	/// - `seq == last`: nothing to drop.
	/// - `seq > last`: `AfterEnd`. `seq < head - 1`: `BelowHead`, since the log no longer holds
	///   record `seq` (`prune_before` removed it). Neither drops a record nor stops the writer.
	/// - `seq == head - 1`: every record goes. The first segment stays as an empty file, and the
	///   next append writes record `head` to it.
	///
	/// Segments that start after `seq` are removed newest first, with a directory fsync after
	/// each, except the first segment, which is never removed. Then the last segment left is
	/// replaced by a copy that ends with record `seq`, or an empty one. A crash at any point
	/// leaves a valid log that ends at or after `seq` and holds every record it held up to `seq`:
	/// after a restart, recover and open the log, and repeat the call. The log's position always
	/// survives: `scan(dir, seq, ..)` finds `last_seq >= seq`, also when no record is left.
	///
	/// The caller need not serialise it with `prune_before`, in any thread or process: a cut that has
	/// records to drop holds the lock file `TRIM_LOCK`, as a prune does. While a prune holds it, the
	/// cut fails with `InUse`: repeat the call. Whatever the error, a failure to take the lock drops
	/// no record and does not stop the writer, and the records appended before it are committed.
	///
	/// Any other error than those and `AfterEnd` and `BelowHead` stops the writer for good, as a
	/// failed `commit` does (`is_poisoned` tells); recover the log, open it, and repeat the call.
	/// `Corrupt` means damage in the segment that holds `seq`: nothing was dropped, and `scan`
	/// refuses the log too.
	///
	/// No reader may use the log during the call. A `FrameCursor` that read past `seq` does not
	/// notice the cut: start a new one.
	pub fn truncate_after(&mut self, seq: Seq) -> Result<(), WalError> {
		self.commit()?;
		let last = self.next_seq.saturating_sub(1);
		if seq == last {
			return Ok(());
		}
		if seq > last {
			return Err(WalError::AfterEnd { last, seq });
		}
		// Held until the cut is done and its last segment is open again. A prune that listed the
		// log before the cut could remove that segment.
		let _lock = self.store.lock(TRIM_LOCK)?;
		let segments = match self.store.segments() {
			Ok(segments) => segments,
			Err(error) => return self.poison_on_error(Err(error)),
		};
		let head = segments.first().map_or(self.next_seq, |(first, _)| *first);
		if seq + 1 < head {
			return Err(WalError::BelowHead { head, seq });
		}
		let cut = self.cut(&segments, seq);
		self.poison_on_error(cut)
	}

	fn cut(&mut self, segments: &[(Seq, String)], seq: Seq) -> Result<(), WalError> {
		// Just committed, so dropping it writes nothing. No handle to a replaced file stays.
		self.segment = None;
		let last = trim::cut_after(&self.store, segments, seq)?;
		self.segment = Some(Segment::reopen(&self.store, self.options, &last)?);
		self.next_seq = seq + 1;
		Ok(())
	}

	fn write_frame(&mut self, first_seq: Seq, frame: &[u8]) -> Result<(), WalError> {
		let limit = self.options.segment_bytes;
		if let Some(full) = self.segment.as_mut().filter(|open| open.is_full(limit)) {
			full.seal()?;
			self.segment = None;
		}
		let segment = match self.segment.take() {
			Some(open) => open,
			None => Segment::create(&self.store, self.options, first_seq)?,
		};
		self.segment.insert(segment).write(frame)
	}

	fn sync(&mut self) -> Result<(), WalError> {
		match &mut self.segment {
			Some(segment) => segment.sync(),
			None => Ok(()),
		}
	}

	/// Stops the writer for good if `result` is an error. After a failed fsync the kernel
	/// may have dropped dirty pages and cleared the error, so a later write and fsync could
	/// succeed over an unwritten gap. The buffered bytes are dropped unwritten. `Scan::settle` and
	/// `open` then write the bytes they keep into a new file, so none of them relies on the failed
	/// fsync.
	pub(super) fn poison_on_error(&mut self, result: Result<(), WalError>) -> Result<(), WalError> {
		if result.is_err() {
			self.poisoned = true;
			if let Some(segment) = self.segment.take() {
				segment.discard();
			}
		}
		result
	}
}

fn lock<S: Store>(store: &S, options: WalOptions) -> Result<Option<S::Lock>, WalError> {
	options.lock_file.map(|name| store.lock(name)).transpose()
}

/// Takes `TRIM_LOCK` and drops it at once, so that the store has made its file before the first
/// prune: on a full disk, a prune must not need a new one to free space. `InUse` says that another
/// holds it, so the file is there.
fn make_trim_lock<S: Store>(store: &S) -> Result<(), WalError> {
	match store.lock(TRIM_LOCK) {
		Ok(_) | Err(WalError::InUse(_)) => Ok(()),
		Err(error) => Err(error),
	}
}
