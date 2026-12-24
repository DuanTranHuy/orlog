use super::Seq;
use std::{
	io,
	path::{Path, PathBuf},
};

/// Why a reader refuses the record `Seq::MAX`: no seq follows it, so `Wal::append` never writes it
/// (`SeqsExhausted`).
pub(super) const LAST_SEQ: &str = "no seq is left for a next record";

/// What a check function says about one payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reject {
	/// The payload is damaged, for this reason.
	Corrupt(&'static str),
	/// The payload carries another seq than its position in the log.
	SeqGap {
		/// The seq in the payload.
		got: Seq,
	},
}

impl Reject {
	/// This rejection of record `seq`, whose frame is at `offset` of the file at `path`.
	pub(super) fn into_error(self, seq: Seq, path: &Path, offset: u64) -> WalError {
		match self {
			Reject::Corrupt(reason) => WalError::corrupt(path, offset, reason),
			Reject::SeqGap { got } => WalError::SeqGap {
				expected: seq,
				got,
				path: path.to_path_buf(),
				offset,
			},
		}
	}
}

/// The check that takes every payload, for a caller that stores no seq inside one.
pub fn accept(_: Seq, _: &[u8]) -> Result<(), Reject> {
	Ok(())
}

/// Why the log could not do what it was asked.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WalError {
	/// An operation on a file or a directory failed.
	#[error("log I/O: {op} {path:?}: {source}")]
	Io {
		/// The operation, one of a fixed set of words: "create directory", "list", "create",
		/// "open", "read", "write", "flush", "sync", "sync directory", "replace", "remove",
		/// "allocate", "set length", "seek", "stat", "lock".
		op: &'static str,
		/// The file, or the directory for "list", "create directory", and "sync directory". For
		/// "create directory" and "stat" it may be an ancestor of the log directory. For "sync
		/// directory" it is the directory that was synced, which may be an ancestor too.
		path: PathBuf,
		/// What the system said.
		#[source]
		source: io::Error,
	},
	/// Damage that is not a torn tail. Nothing is skipped and nothing is cut.
	#[error("corrupt log: {path:?} at byte {offset}: {reason}")]
	Corrupt {
		/// The damaged file, or `<frames>` for the bytes given to `check_frames`.
		path: PathBuf,
		/// Where the bad frame starts.
		offset: u64,
		/// What is wrong with it.
		reason: &'static str,
	},
	/// `offset` of `path` is where record `expected` should start.
	#[error("expected record {expected}, got {got}: {path:?} at byte {offset}")]
	SeqGap {
		/// The seq that belongs there.
		expected: Seq,
		/// The seq found instead.
		got: Seq,
		/// The segment, or `<frames>` for the bytes given to `check_frames`.
		path: PathBuf,
		/// The byte of the frame.
		offset: u64,
	},
	/// A payload of so many bytes, more than `u32::MAX`. Nothing was written.
	#[error("a {0}-byte record does not fit in a frame")]
	RecordTooLarge(usize),
	/// The log ends at record `Seq::MAX - 1`, the last one it can hold.
	#[error("the log is full: no seq is left for another record")]
	SeqsExhausted,
	/// The log starts after record `seq`, or `dir` holds no segment.
	#[error("{dir:?} does not contain record {seq}")]
	Missing {
		/// The record that was asked for.
		seq: Seq,
		/// The log's directory.
		dir: PathBuf,
	},
	/// The segment `after` ends before record `seq`, and no segment starts with that record,
	/// although the log goes on behind it. A prune removes segments from the start only: a power
	/// loss during one can leave this only if the file system makes the removals durable out of
	/// order.
	#[error(
		"the log has a hole: no segment holds record {seq}, which follows the end of {after:?}"
	)]
	Hole {
		/// The first record that is gone.
		seq: Seq,
		/// The segment before it.
		after: PathBuf,
	},
	/// `Wal::create` found segments in this directory. Open the log instead.
	#[error("{0:?} already holds log segments")]
	NotEmpty(PathBuf),
	/// The writer stopped for good at an earlier error, and refuses every call since.
	#[error("an earlier write or fsync failed; recover the log and reopen it")]
	Poisoned,
	/// `Wal::open` was given a `next_seq` that does not follow the last record on disk.
	#[error("the log's next record is {expected}, not {got}")]
	NextSeqMismatch {
		/// The seq that follows the last record on disk.
		expected: Seq,
		/// The one given.
		got: Seq,
	},
	/// `Wal::open` found a torn tail in this segment. `Scan::settle` cuts it.
	#[error("{0:?} ends in a torn tail; recover the log before reopening it")]
	TailNotCut(PathBuf),
	/// Another holder has this lock file: `WAL_LOCK` (or the `WalOptions::lock_file`) a writer,
	/// and `TRIM_LOCK` a prune or a cut.
	#[error("{0:?} is locked: a writer, a prune, or a cut holds it")]
	InUse(PathBuf),
	/// `Wal::truncate_after` was given a record from before the log's start. Nothing was dropped.
	#[error("cannot cut the log back to record {seq}: it starts at record {head}")]
	BelowHead {
		/// The first seq of the first segment on disk.
		head: Seq,
		/// The record given.
		seq: Seq,
	},
	/// `Wal::truncate_after` was given a record from behind the log's end. Nothing was dropped.
	#[error("cannot cut the log back to record {seq}: it ends at record {last}")]
	AfterEnd {
		/// The last record of the log.
		last: Seq,
		/// The record given.
		seq: Seq,
	},
}

impl WalError {
	pub(super) fn corrupt(path: &Path, offset: u64, reason: &'static str) -> Self {
		WalError::Corrupt {
			path: path.to_path_buf(),
			offset,
			reason,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn accept_takes_every_payload() {
		assert!(accept(1, b"").is_ok());
		assert!(accept(u64::MAX, b"abc").is_ok());
	}
}
