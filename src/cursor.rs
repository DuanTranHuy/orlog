//! Reading committed frames by seq, for a copy that follows the log as it grows. A frame's
//! bytes depend only on its payload, so a run of frames read here is the same on every machine
//! that holds those records, whatever its segment files look like.

use super::{
	error::LAST_SEQ,
	frame,
	io_context::{IoContext, LogStore},
	FsStore, Position, Reject, Seq, Store, WalError,
};
use std::{
	io::{Read, Seek, SeekFrom},
	path::Path,
};

/// Whole frames of consecutive records, as they are in the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameRun {
	/// The seq of the first record in `bytes`.
	pub first_seq: Seq,
	/// The seq of the last record in `bytes`.
	pub last_seq: Seq,
	/// The frames, one after the other, each with its header.
	pub bytes: Vec<u8>,
}

/// Where a cursor reads: a segment, and the byte of its next frame.
#[derive(Clone, Debug)]
struct Place {
	first_seq: Seq,
	name: String,
	offset: u64,
	/// The record of the frame at `offset`. It is behind the cursor's `next_seq` when the
	/// cursor was placed before the log held that record.
	seq: Seq,
}

/// How far a segment is read.
#[derive(Clone, Copy, Debug)]
struct End {
	offset: u64,
	/// Nothing is appended to the segment any more, so a frame that does not end by `offset` is
	/// damage. In the open segment it is only not committed yet.
	sealed: bool,
}

/// Reads the frames of a log in order from a given record on, up to the committed
/// position it is shown each time. It keeps no file open between reads.
#[derive(Clone, Debug)]
pub struct FrameCursor<S: Store = FsStore> {
	store: S,
	next_seq: Seq,
	place: Option<Place>,
}

impl FrameCursor {
	/// A cursor whose first frame is record `next_seq` (at least 1).
	pub fn at(dir: &Path, next_seq: Seq) -> FrameCursor {
		FrameCursor::at_in(FsStore::new(dir), next_seq)
	}
}

impl<S: Store> FrameCursor<S> {
	/// `at`, for the log in `store`.
	pub fn at_in(store: S, next_seq: Seq) -> Self {
		FrameCursor {
			store,
			next_seq: next_seq.max(1),
			place: None,
		}
	}

	/// The record the next frame holds.
	pub fn next_seq(&self) -> Seq {
		self.next_seq
	}

	/// Whole frames from `next_seq` on that `committed` covers, at most `max_bytes` of them but
	/// always one frame when there is one. `committed` is the writer's position right after a
	/// commit: every segment before its file is sealed and read to its end, and its file is read up
	/// to its length. `None` when no committed frame is new.
	///
	/// Fails with `Missing` when the log starts after `next_seq` (it was pruned past it) or has no
	/// segment at all, with `Hole` when a segment is gone from behind the one that ends before
	/// `next_seq`, and with `Corrupt` or `SeqGap` for a frame that does not check out: committed
	/// frames are whole. A run that reaches a hole fails as a whole.
	///
	/// `check` is called once for each frame of the run, in order, after the frame is found to fit
	/// in `max_bytes`. A rejection fails the read, as in `scan`.
	///
	/// A failed read leaves the cursor where it was: the next one starts at the same record again,
	/// and calls `check` again for frames it has seen.
	pub fn read(
		&mut self,
		committed: Position,
		max_bytes: usize,
		check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
	) -> Result<Option<FrameRun>, WalError> {
		let next_seq = self.next_seq;
		let run = self.read_run(committed, max_bytes, check);
		if run.is_err() {
			// `locate` finds its place again.
			self.next_seq = next_seq;
			self.place = None;
		}
		run
	}

	/// `read`, but an error leaves the cursor anywhere.
	fn read_run(
		&mut self,
		committed: Position,
		max_bytes: usize,
		mut check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
	) -> Result<Option<FrameRun>, WalError> {
		let mut run = FrameRun {
			first_seq: self.next_seq,
			last_seq: self.next_seq.saturating_sub(1),
			bytes: Vec::new(),
		};
		let mut finished: Option<Seq> = None;
		loop {
			let place = match self.place.take() {
				Some(place) => place,
				None => match self.locate(committed)? {
					Some(place) if finished == Some(place.first_seq) => {
						// A sealed segment ended, and no segment starts with the next record.
						return Err(self.hole(place.seq, &place.name));
					}
					Some(place) => place,
					None => break,
				},
			};
			let end = end_of(&self.store, &place, committed)?;
			let place = self.read_frames(place, end, max_bytes, &mut check, &mut run)?;
			let at_end = place.offset >= end.offset;
			// An empty run takes one frame whatever its size, also from the next segment.
			let full = !run.bytes.is_empty() && run.bytes.len() >= max_bytes;
			if end.sealed && at_end && !full {
				// The next segment starts with `next_seq`; `locate` finds it.
				finished = Some(place.first_seq);
				continue;
			}
			self.place = Some(place);
			break;
		}
		Ok((!run.bytes.is_empty()).then_some(run))
	}

	/// The segment that holds `next_seq`, with the offset of its frame. `None` when no committed
	/// segment does yet.
	fn locate(&self, committed: Position) -> Result<Option<Place>, WalError> {
		let segments = self.store.segments()?;
		let Some(index) = segments
			.iter()
			.rposition(|(first, _)| *first <= self.next_seq)
		else {
			// Pruned past it, or without any segment: a writer that had a position to show had a
			// segment too, so the files were removed.
			return Err(self.missing());
		};
		let (first_seq, name) = segments[index].clone();
		if first_seq > committed.first_seq {
			return Ok(None);
		}
		let mut place = Place {
			first_seq,
			name,
			offset: 0,
			seq: first_seq,
		};
		// Skip the frames before `next_seq`.
		let end = end_of(&self.store, &place, committed)?;
		let mut file = self.store.reader(&place.name)?;
		while place.seq < self.next_seq && place.offset < end.offset {
			let Some((len, _)) = read_frame(&self.store, &mut file, &place, end)? else {
				break;
			};
			place.offset += len;
			place.seq += 1;
		}
		if place.seq < self.next_seq {
			let last = index + 1 == segments.len() || first_seq == committed.first_seq;
			if !last {
				return Err(self.hole(place.seq, &place.name));
			}
		}
		Ok(Some(place))
	}

	/// Appends the frames of `place` up to `end` to `run`, while it stays under `max_bytes`.
	fn read_frames(
		&mut self,
		mut place: Place,
		end: End,
		max_bytes: usize,
		check: &mut impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
		run: &mut FrameRun,
	) -> Result<Place, WalError> {
		if place.offset >= end.offset {
			return Ok(place);
		}
		let mut file = self.store.reader(&place.name)?;
		file.seek(SeekFrom::Start(place.offset))
			.on_file("seek", &self.store, &place.name)?;
		while place.offset < end.offset {
			let Some((len, bytes)) = read_frame(&self.store, &mut file, &place, end)? else {
				break;
			};
			if !run.bytes.is_empty() && run.bytes.len() + bytes.len() > max_bytes {
				break;
			}
			let seq = place.seq;
			// A frame holds no seq, so nothing else would show that this is another record.
			if seq != self.next_seq {
				return Err(WalError::SeqGap {
					expected: self.next_seq,
					got: seq,
					path: self.store.path(&place.name),
					offset: place.offset,
				});
			}
			let Some(following) = seq.checked_add(1) else {
				return Err(corrupt(&self.store, &place, LAST_SEQ));
			};
			check(seq, &bytes[frame::HEADER_LEN..]).map_err(|reject| {
				reject.into_error(seq, &self.store.path(&place.name), place.offset)
			})?;
			run.bytes.extend_from_slice(&bytes);
			run.last_seq = seq;
			self.next_seq = following;
			place.offset += len;
			place.seq = following;
		}
		Ok(place)
	}

	/// The segment `name` ends before record `seq`, and no segment starts with it.
	fn hole(&self, seq: Seq, name: &str) -> WalError {
		WalError::Hole {
			seq,
			after: self.store.path(name),
		}
	}

	/// The log starts after `next_seq`, or has no segment.
	fn missing(&self) -> WalError {
		WalError::Missing {
			seq: self.next_seq,
			dir: self.store.dir(),
		}
	}
}

/// Where to stop in the segment of `place`.
fn end_of<S: Store>(store: &S, place: &Place, committed: Position) -> Result<End, WalError> {
	let sealed = place.first_seq < committed.first_seq;
	let offset = if sealed {
		store.size(&place.name)?
	} else if place.first_seq == committed.first_seq {
		committed.len
	} else {
		0
	};
	Ok(End { offset, sealed })
}

fn corrupt<S: Store>(store: &S, place: &Place, reason: &'static str) -> WalError {
	WalError::corrupt(&store.path(&place.name), place.offset, reason)
}

/// The frame at `place.offset` of `file` (whose read position is there), whole and checked:
/// its length and its bytes. When it does not end by `end`: `None` in the open segment, and
/// `Corrupt` in a sealed one.
fn read_frame<S: Store>(
	store: &S,
	file: &mut S::Reader,
	place: &Place,
	end: End,
) -> Result<Option<(u64, Vec<u8>)>, WalError> {
	let cut_short = || match end.sealed {
		true => Err(corrupt(store, place, "truncated frame")),
		false => Ok(None),
	};
	if place.offset + frame::HEADER_LEN as u64 > end.offset {
		return cut_short();
	}
	let mut bytes = vec![0; frame::HEADER_LEN];
	file.read_exact(&mut bytes)
		.on_file("read", store, &place.name)?;
	let [l0, l1, l2, l3, ..] = bytes[..] else {
		return Err(corrupt(store, place, "truncated frame"));
	};
	let declared = u32::from_le_bytes([l0, l1, l2, l3]) as u64;
	let len = frame::HEADER_LEN as u64 + declared;
	if matches!(frame::read(&bytes), frame::Frame::BadHeader) {
		return Err(corrupt(store, place, "header crc mismatch"));
	}
	if place.offset + len > end.offset {
		file.seek(SeekFrom::Start(place.offset))
			.on_file("seek", store, &place.name)?;
		return cut_short();
	}
	bytes.resize(len as usize, 0);
	file.read_exact(&mut bytes[frame::HEADER_LEN..])
		.on_file("read", store, &place.name)?;
	match frame::read(&bytes) {
		frame::Frame::Valid { .. } => Ok(Some((len, bytes))),
		bad => Err(corrupt(store, place, bad.fault())),
	}
}

/// Checks that `bytes` are whole frames of consecutive records from `first_seq` on, and nothing
/// else, and returns the last record's seq. `check` is called once for each frame, in order; a
/// rejection fails the call, as in `scan`. The frames hold no seq, so only `check` can tell that
/// `first_seq` is wrong.
pub fn check_frames(
	bytes: &[u8],
	first_seq: Seq,
	mut check: impl FnMut(Seq, &[u8]) -> Result<(), Reject>,
) -> Result<Seq, WalError> {
	let path = Path::new("<frames>");
	let mut offset = 0;
	let mut next = first_seq;
	while offset < bytes.len() {
		match frame::read(&bytes[offset..]) {
			frame::Frame::Valid { payload, len } => {
				let Some(following) = next.checked_add(1) else {
					return Err(WalError::corrupt(path, offset as u64, LAST_SEQ));
				};
				check(next, payload)
					.map_err(|reject| reject.into_error(next, path, offset as u64))?;
				next = following;
				offset += len;
			}
			bad => return Err(WalError::corrupt(path, offset as u64, bad.fault())),
		}
	}
	if next == first_seq {
		return Err(WalError::corrupt(path, 0, "no frame"));
	}
	Ok(next - 1)
}
