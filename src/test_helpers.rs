//! Payloads and small logs for the unit tests.

use super::{frame, names, scan, Reject, Seq, Wal, WalError, WalOptions};
use std::{
	collections::BTreeMap,
	fs::{self, OpenOptions},
	ops::RangeInclusive,
	path::{Path, PathBuf},
};

/// Payloads are 10 to 16 bytes and frames 22 to 28, so a segment holds a few records.
pub(crate) fn small() -> WalOptions {
	WalOptions::new(100)
}

/// One segment, so every record lands in the last file.
pub(crate) fn one_segment() -> WalOptions {
	WalOptions::new(1 << 20)
}

/// The payload of record `seq`: its length and its bytes both depend on `seq`.
pub(crate) fn payload(seq: Seq) -> Vec<u8> {
	vec![seq as u8 | 1; 10 + (seq % 7) as usize]
}

pub(crate) fn payloads(seqs: RangeInclusive<Seq>) -> Vec<(Seq, Vec<u8>)> {
	seqs.map(|seq| (seq, payload(seq))).collect()
}

/// The frames of records `seqs`, one after the other.
pub(crate) fn frames(seqs: RangeInclusive<Seq>) -> Vec<u8> {
	seqs.flat_map(|seq| frame::wrap(&payload(seq)).unwrap())
		.collect()
}

pub(crate) fn append_all(wal: &mut Wal, seqs: RangeInclusive<Seq>) {
	for seq in seqs {
		assert_eq!(wal.append(&payload(seq)).unwrap(), seq);
	}
	wal.commit().unwrap();
}

/// A closed log of records `1..=last` in small segments.
pub(crate) fn write(dir: &Path, last: Seq) {
	append_all(&mut Wal::create(dir, small()).unwrap(), 1..=last);
}

pub(crate) type Records = Vec<(Seq, Vec<u8>)>;

/// The check of `collect`.
pub(crate) type Check<'a> = &'a mut dyn FnMut(Seq, &[u8]) -> Result<(), Reject>;

/// Runs `scan` with a check that takes every record, and returns those with what `scan` returned.
pub(crate) fn collect<T>(
	scan: impl FnOnce(Check<'_>) -> Result<T, WalError>,
) -> Result<(T, Records), WalError> {
	let mut found = Vec::new();
	let scanned = scan(&mut |seq, payload| {
		found.push((seq, payload.to_vec()));
		Ok(())
	})?;
	Ok((scanned, found))
}

/// Every record of a log without a torn tail.
pub(crate) fn read(dir: &Path) -> Vec<(Seq, Vec<u8>)> {
	let (scan, found) = collect(|check| scan(dir, 0, check)).unwrap();
	assert_eq!(scan.tail, None);
	assert_eq!(scan.last_seq, found.last().map_or(0, |(seq, _)| *seq));
	found
}

pub(crate) fn segments(dir: &Path) -> Vec<(Seq, PathBuf)> {
	names::list_segments(dir).unwrap()
}

pub(crate) fn last_segment(dir: &Path) -> (Seq, PathBuf) {
	segments(dir).pop().unwrap()
}

/// Every file of `dir` with its bytes, but the trim lock, which a call that changes nothing makes.
pub(crate) fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
	fs::read_dir(dir)
		.unwrap()
		.map(|entry| entry.unwrap().path())
		.filter(|path| !path.ends_with(names::TRIM_LOCK))
		.map(|path| (path.clone(), fs::read(path).unwrap()))
		.collect()
}

pub(crate) fn file_len(path: &Path) -> u64 {
	fs::metadata(path).unwrap().len()
}

/// Cuts the file at `path` to `len` bytes, or extends it with zeros.
pub(crate) fn set_len(path: &Path, len: u64) {
	let file = OpenOptions::new().write(true).open(path).unwrap();
	file.set_len(len).unwrap();
}
