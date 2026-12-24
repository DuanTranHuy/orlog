//! Removing records from a log: `prune_before` drops whole segments from its start, and
//! `cut_after` does the file work of `Wal::truncate_after`, which drops records from its end.

use super::{
	frame::{self, Frame},
	io_context::LogStore,
	names::TRIM_LOCK,
	reader::LastSegment,
	FsStore, Seq, Store, WalError,
};
use std::path::Path;

/// Removes each segment whose records are all below `keep_from`: a segment goes when the next
/// one starts at or below `keep_from`. The last segment never goes, so a segment that also
/// holds a record from `keep_from` on stays whole. Returns the removed segments' first seqs,
/// ascending.
///
/// Segments go oldest first, then the directory is fsynced once. After a crash before that fsync
/// any of the removed segments may be back. What is left is a contiguous suffix of the log as
/// long as the file system makes removals durable in the order they were made.
///
/// After an error, some segments may be gone without being returned, and their removal may not
/// be durable. A repeated call goes on with the segments it still finds; when it finds none to
/// remove it returns `Ok` without an fsync, so it does not make the earlier removals durable.
///
/// It may be called at any time, from any thread or process. It never opens or removes the last
/// segment, so a writer may append and commit beside it. A `Wal::truncate_after` can make an
/// earlier segment the last one, so the two lock each other out with the file `TRIM_LOCK`, which
/// stays in the directory. While a cut or another prune runs, this fails with `InUse` and removes
/// nothing: repeat the call. `Wal` makes the file when it creates or opens a log, so a prune of
/// that log makes no new file, also on a full disk. It holds the lock for a moment to do so, and a
/// prune just then gets `InUse` too.
///
/// A prune removes segments from the start only. A power loss during one can leave a `Hole` only if
/// the file system makes the removals durable out of order.
///
/// A reader that starts at a removed record fails with `Missing`; one that had already listed
/// the segment may fail with `Io` (`NotFound`) instead.
pub fn prune_before(dir: &Path, keep_from: Seq) -> Result<Vec<Seq>, WalError> {
	prune_before_in(&FsStore::new(dir), keep_from)
}

/// `prune_before`, for the log in `store`.
pub fn prune_before_in<S: Store>(store: &S, keep_from: Seq) -> Result<Vec<Seq>, WalError> {
	// Taken before the listing: a cut in between would make it stale.
	let _lock = store.lock(TRIM_LOCK)?;
	let segments = store.segments()?;
	let mut removed = Vec::new();
	for ((first_seq, name), (next_first, _)) in segments.iter().zip(segments.iter().skip(1)) {
		if *next_first > keep_from {
			break;
		}
		store.delete(name)?;
		removed.push(*first_seq);
	}
	if !removed.is_empty() {
		store.persist_dir()?;
	}
	Ok(removed)
}

/// Drops every record after `seq` from the log whose segments are `segments` (all of them,
/// ascending). `seq` must be on disk, or be the one before the first segment. No file of the
/// log may be open for writing, and the caller holds `TRIM_LOCK` since before it listed the
/// segments, so that no prune runs meanwhile. Returns the segment that is now the last one, as
/// written.
///
/// The first segment never goes: when no record is left it stays as an empty file, whose name
/// holds the log's position.
///
/// The bytes to keep are read and checked before anything changes, so damage at or before `seq`
/// in its segment is `Corrupt` and costs no record. Then the segments that start after `seq`
/// go, newest first with a directory fsync after each, and the kept bytes replace the last
/// segment that is left. So at each point the log on disk is contiguous and ends at or after `seq`.
pub(super) fn cut_after<S: Store>(
	store: &S,
	segments: &[(Seq, String)],
	seq: Seq,
) -> Result<LastSegment, WalError> {
	let started = segments.partition_point(|(first, _)| *first <= seq);
	let Some(((first_seq, name), dropped)) = segments[started.saturating_sub(1)..].split_first()
	else {
		return Err(WalError::Missing {
			seq,
			dir: store.dir(),
		});
	};
	let last = read_up_to(store, name, *first_seq, seq)?;
	for (_, name) in dropped.iter().rev() {
		store.delete(name)?;
		store.persist_dir()?;
	}
	store.rewrite(&last.name, &last.valid)?;
	Ok(last)
}

/// The segment `name`, up to the end of record `seq`: no bytes when it starts after `seq`.
fn read_up_to<S: Store>(
	store: &S,
	name: &str,
	first_seq: Seq,
	seq: Seq,
) -> Result<LastSegment, WalError> {
	let mut valid = store.contents(name)?;
	let mut end = 0;
	for _ in first_seq..=seq {
		match frame::read(&valid[end..]) {
			Frame::Valid { len, .. } => end += len,
			bad => {
				let path = store.path(name);
				return Err(WalError::corrupt(&path, end as u64, bad.fault()));
			}
		}
	}
	valid.truncate(end);
	Ok(LastSegment {
		name: name.to_owned(),
		first_seq,
		valid,
	})
}
