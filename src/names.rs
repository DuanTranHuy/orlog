//! `{prefix}{seq:020}{suffix}` file names: zero-padded, so names sort like their seqs.

use super::{FsStore, Seq, Store};
use std::{
	io,
	path::{Path, PathBuf},
};

/// The prefix and suffix of a segment's file name.
pub const SEGMENT: (&str, &str) = ("segment-", ".log");

/// The file that a `Wal` locks for as long as it lives, unless `WalOptions::lock_file` says
/// otherwise.
pub const WAL_LOCK: &str = "wal.lock";

/// The file that `prune_before` and `Wal::truncate_after` lock for as long as they run. `Wal`
/// takes it once when it creates or opens a log, so that the file is there before the first prune.
pub const TRIM_LOCK: &str = "wal.trim.lock";

/// The name of the file of `kind` for `seq`.
pub fn name(kind: (&str, &str), seq: Seq) -> String {
	format!("{}{seq:020}{}", kind.0, kind.1)
}

/// Files of `kind` in `dir` as `(seq, path)`, sorted by seq. Other files are ignored.
pub fn list(dir: &Path, kind: (&str, &str)) -> io::Result<Vec<(Seq, PathBuf)>> {
	let store = FsStore::new(dir);
	let found = list_in(&store, kind)?.into_iter();
	Ok(found.map(|(seq, name)| (seq, store.path(&name))).collect())
}

/// Files of `kind` in `store` as `(seq, name)`, sorted by seq. Other files are ignored.
fn list_in<S: Store>(store: &S, kind: (&str, &str)) -> io::Result<Vec<(Seq, String)>> {
	let mut found = Vec::new();
	for name in store.names()? {
		let seq = name
			.strip_prefix(kind.0)
			.and_then(|n| n.strip_suffix(kind.1))
			.and_then(|n| n.parse::<Seq>().ok());
		if let Some(seq) = seq {
			found.push((seq, name));
		}
	}
	found.sort();
	Ok(found)
}

/// The name of the segment that starts at record `first_seq`.
pub fn segment_name(first_seq: Seq) -> String {
	name(SEGMENT, first_seq)
}

/// Segment files in `dir` as `(first_seq, path)`, ascending. Other files are ignored.
pub fn list_segments(dir: &Path) -> io::Result<Vec<(Seq, PathBuf)>> {
	list(dir, SEGMENT)
}

/// Segment files in `store` as `(first_seq, name)`, ascending. Other files are ignored.
pub(super) fn list_segments_in<S: Store>(store: &S) -> io::Result<Vec<(Seq, String)>> {
	list_in(store, SEGMENT)
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::fs::File;

	#[test]
	fn segment_names_are_zero_padded() {
		assert_eq!(segment_name(1), "segment-00000000000000000001.log");
		assert_eq!(
			name(("snapshot-", ".snap"), 12),
			"snapshot-00000000000000000012.snap"
		);
	}

	#[test]
	fn lists_by_seq_and_ignores_other_files() {
		let dir = tempfile::tempdir().unwrap();
		assert!(list_segments(dir.path()).unwrap().is_empty());
		let others = [
			"segment-00000000000000000003.log.tmp",
			"segment-abc.log",
			"segment-99999999999999999999.log",
			"snapshot-00000000000000000004.snap",
			"wal.lock",
			TRIM_LOCK,
		];
		for file in [segment_name(10), segment_name(2), segment_name(1)]
			.iter()
			.map(String::as_str)
			.chain(others)
		{
			File::create(dir.path().join(file)).unwrap();
		}
		let expected: Vec<_> = [1, 2, 10]
			.map(|seq| (seq, dir.path().join(segment_name(seq))))
			.into();
		assert_eq!(list_segments(dir.path()).unwrap(), expected);
		assert_eq!(list(dir.path(), SEGMENT).unwrap(), expected);
	}
}
