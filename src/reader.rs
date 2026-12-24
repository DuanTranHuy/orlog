//! Reading segments back, with torn-tail detection.

use super::{
	error::LAST_SEQ,
	frame::{self, Frame},
	io_context::LogStore,
	FsStore, Reject, Seq, Store, WalError,
};
use std::{
	fmt,
	path::{Path, PathBuf},
};

/// The end of the last segment that a crash left half-written.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TornTail {
	/// The last segment, which ends in it.
	pub path: PathBuf,
	/// Length of the segment up to the end of its last valid record.
	pub valid_len: u64,
	/// Bytes after that.
	pub discarded: u64,
}

/// Which bad frames at the end of the last segment are a torn tail.
#[derive(Clone, Copy, Debug)]
pub(super) enum TailRule {
	/// `Frame::is_torn_tail`.
	Strict,
	/// `Frame::is_torn_tail_reserved`, for a log written with `WalOptions::preallocate`.
	Reserved,
}

impl TailRule {
	fn is_torn(self, bad: &Frame<'_>, rest: &[u8]) -> bool {
		match self {
			TailRule::Strict => bad.is_torn_tail(rest),
			TailRule::Reserved => bad.is_torn_tail_reserved(rest),
		}
	}
}

/// The last segment's bytes as read, up to the end of its last valid record.
pub(super) struct LastSegment {
	pub(super) name: String,
	/// The seq in its file name.
	pub(super) first_seq: Seq,
	pub(super) valid: Vec<u8>,
}

/// Without the bytes: there may be a whole segment of them.
impl fmt::Debug for LastSegment {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("LastSegment")
			.field("name", &self.name)
			.field("first_seq", &self.first_seq)
			.field("valid_len", &self.valid.len())
			.finish()
	}
}

/// What `scan` found. It holds the last segment's bytes, so that `settle` writes back exactly
/// what was checked.
#[derive(Debug)]
pub struct Scan<S: Store = FsStore> {
	/// Seq of the last valid record in the log. Without one it is the seq before the first
	/// segment's, or 0 when there are no segments.
	pub last_seq: Seq,
	/// Set when the last segment ends in a torn record that `settle` cuts.
	pub tail: Option<TornTail>,
	store: S,
	/// `None` without segments.
	pub(super) last: Option<LastSegment>,
}

impl<S: Store> Scan<S> {
	/// Makes every record the scan read durable, and cuts a torn tail.
	///
	/// Never call it while a `Wal` is open on the same log, in this process or in another, or after
	/// one has written to it since the scan. It takes no lock and does not notice the writer: it
	/// replaces the segment the writer has open, so records committed since the scan are lost, and
	/// those committed later go to a file that no longer has a name.
	///
	/// Only the last segment can hold bytes no fsync made durable: a full one is fsynced before
	/// the next starts. Whole frames after the last commit read like committed records: a
	/// buffer that spilled before a crash, or a commit whose fsync failed (the kernel may keep
	/// those pages cached but clean, so a later fsync of this file never writes them). The
	/// caller may act on what it read, so the last segment's valid bytes are written to a new
	/// file, fsynced, and renamed over the segment. Act on the records only after this returns.
	///
	/// Returns the torn tail it cut, the same as `tail`. Log it: the cut bytes are gone, and a last
	/// record that was damaged after its commit looks like a torn tail, so this report is the only
	/// trace of it.
	#[must_use = "the returned torn tail is the only trace of the bytes that were cut"]
	pub fn settle(self) -> Result<Option<TornTail>, WalError> {
		if let Some(last) = self.last {
			self.store.rewrite(&last.name, &last.valid)?;
		}
		Ok(self.tail)
	}
}

/// Reads the log from the segment that holds record `after + 1` on, checking frames, CRCs, and
/// that each segment starts where the one before it ended. Segments that end at or before
/// `after` are not read. It changes nothing on disk.
///
/// `check` is called once for every valid frame read, in order, with the record's seq and
/// payload. That includes the records at or below `after` in the first segment read: the
/// caller keeps what it wants. A rejection stops the scan: `Reject::Corrupt` becomes `Corrupt`
/// at that frame, and `Reject::SeqGap` becomes `SeqGap` with the record's seq as `expected`.
///
/// A crash damages only bytes written after the last commit, at the end of the last segment.
/// Such a torn tail starts at the last segment's first bad frame and is one of: a partial
/// header; a valid header whose payload runs past the end of the file; a valid header whose
/// full-length payload fails its CRC and ends exactly at the end of the file; or nothing but
/// zero bytes (space allocated but never written; a zero header never passes its CRC). None of
/// these can hide a complete valid frame after it. The tail is reported in `tail` and never
/// passed to `check`. Any other bad frame, in an earlier segment, with a header that fails its
/// CRC, or followed by more bytes, is `Corrupt`: a corrupt record in the middle of the log is
/// never skipped, and a corrupt length never passes for a torn tail.
///
/// That refuses one thing a crash can leave: an unwritten gap in the written pages (not
/// `WalError::Hole`, which is a lost segment). A disk may write the pages of one commit in any
/// order, so after a power loss a later page may be there and an earlier one not. The bad frame then
/// has other bytes behind it, which reads like damage, so the scan fails with `Corrupt`, although no
/// committed record is lost. Such a log needs a person to repair it.
///
/// A log written with `WalOptions::preallocate` needs `scan_reserved` after a crash.
///
/// Fails with `Hole` when a segment starts after the record that follows the one before it: a
/// segment is gone from the middle of the log. One that starts before that record is `SeqGap`.
///
/// Fails with `Missing` when the log starts after record `after + 1`. A log that ends before `after`,
/// or that has no segments at all, is `Ok`, with a `last_seq` below `after`. The caller must compare
/// the two: a smaller `last_seq` means that the log lost records the caller already holds, and a
/// writer opened at `last_seq + 1` would give their seqs to other records.
pub fn scan(
	dir: &Path,
	after: Seq,
	check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Scan, WalError> {
	scan_in(&FsStore::new(dir), after, check)
}

/// `scan`, for the log in `store`. As there, a log that ends before `after` is `Ok`: the caller must
/// compare `last_seq` with `after`, and treat a smaller one as lost records.
pub fn scan_in<S: Store>(
	store: &S,
	after: Seq,
	check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Scan<S>, WalError> {
	scan_with(store, after, TailRule::Strict, check)
}

/// `scan` for a log written with `WalOptions::preallocate`.
///
/// A crash there may leave part of a frame with reserved zeros behind it, which `scan` refuses. So
/// two more kinds of bad frame at the end of the last segment are a torn tail: a frame whose
/// payload fails its CRC, and a header that fails its CRC, each with nothing but zeros after it. Any
/// other damage is `Corrupt`, as in `scan`: also zeros with other bytes behind them, and any bad
/// frame in an earlier segment.
///
/// The cost: if the last record was committed and damaged later, and only zeros follow it, it is cut
/// as a torn tail, without an error. `scan` has the same ambiguity for a bad payload that ends at the
/// end of the file. A caller that cannot accept this keeps preallocation off.
///
/// As with `scan`, a log that ends before `after` is `Ok`: the caller must compare `last_seq` with
/// `after`, and treat a smaller one as lost records.
pub fn scan_reserved(
	dir: &Path,
	after: Seq,
	check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Scan, WalError> {
	scan_reserved_in(&FsStore::new(dir), after, check)
}

/// `scan_reserved`, for the log in `store`. As there, a log that ends before `after` is `Ok`: the
/// caller must compare `last_seq` with `after`, and treat a smaller one as lost records.
pub fn scan_reserved_in<S: Store>(
	store: &S,
	after: Seq,
	check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Scan<S>, WalError> {
	scan_with(store, after, TailRule::Reserved, check)
}

pub(super) fn scan_with<S: Store>(
	store: &S,
	after: Seq,
	rule: TailRule,
	mut check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Scan<S>, WalError> {
	let segments = store.segments()?;
	let wanted = after.saturating_add(1);
	let start = segments
		.iter()
		.rposition(|(first, _)| *first <= wanted)
		.unwrap_or(0);
	let mut scan = Scan {
		last_seq: 0,
		tail: None,
		store: store.clone(),
		last: None,
	};
	let mut expected: Option<Seq> = None;
	for (index, (first_seq, name)) in segments.iter().enumerate().skip(start) {
		if index == start && *first_seq > wanted {
			return Err(WalError::Missing {
				seq: wanted,
				dir: store.dir(),
			});
		}
		if let Some(expected) = expected.filter(|e| e != first_seq) {
			// `expected` comes from the segment before, so there is one.
			if *first_seq > expected {
				return Err(WalError::Hole {
					seq: expected,
					after: store.path(&segments[index - 1].1),
				});
			}
			return Err(WalError::SeqGap {
				expected,
				got: *first_seq,
				path: store.path(name),
				offset: 0,
			});
		}
		let is_last = index + 1 == segments.len();
		let bytes = store.contents(name)?;
		let mut next = *first_seq;
		let mut offset = 0;
		while offset < bytes.len() {
			let rest = &bytes[offset..];
			match frame::read(rest) {
				Frame::Valid { payload, len } => {
					let Some(following) = next.checked_add(1) else {
						let path = store.path(name);
						return Err(WalError::corrupt(&path, offset as u64, LAST_SEQ));
					};
					check(next, payload).map_err(|reject| {
						reject.into_error(next, &store.path(name), offset as u64)
					})?;
					next = following;
					offset += len;
				}
				bad if is_last && rule.is_torn(&bad, rest) => {
					scan.tail = Some(TornTail {
						path: store.path(name),
						valid_len: offset as u64,
						discarded: (bytes.len() - offset) as u64,
					});
					break;
				}
				bad => {
					let path = store.path(name);
					return Err(WalError::corrupt(&path, offset as u64, bad.fault()));
				}
			}
		}
		scan.last_seq = next.saturating_sub(1);
		expected = Some(next);
		if is_last {
			let mut valid = bytes;
			valid.truncate(offset);
			scan.last = Some(LastSegment {
				name: name.clone(),
				first_seq: *first_seq,
				valid,
			});
		}
	}
	Ok(scan)
}
