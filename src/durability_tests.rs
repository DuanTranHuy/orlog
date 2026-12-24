//! Power-loss tests against `disk_model`: what `settle` hands out, and what a reopened writer
//! continues after, must survive a power loss.

use super::{
	disk_model::{fail_next_sync, forget, model_only, power_loss, power_loss_with, Tail},
	test_helpers::*,
	*,
};
use proptest::prelude::*;
use std::path::Path;

/// Commits record 1, appends records 2..=20 without a commit, and drops the writer. The drop
/// flushes its buffer, so records 2..=20 reach the page cache as whole frames that were never
/// fsynced: what a crash leaves once a full buffer spilled before `commit`.
fn leave_uncommitted_frames(dir: &Path) {
	let mut wal = Wal::create(dir, one_segment()).unwrap();
	append_all(&mut wal, 1..=1);
	for seq in 2..=20 {
		wal.append(&payload(seq)).unwrap();
	}
}

/// Commits records 1..=10, then appends records 11..=200 and fails the fsync of their commit.
/// The bytes stay in the page cache but, per `fail_next_sync`, never reach the disk.
fn fail_a_commit(dir: &Path) {
	let mut wal = Wal::create(dir, one_segment()).unwrap();
	append_all(&mut wal, 1..=10);
	for seq in 11..=200 {
		wal.append(&payload(seq)).unwrap();
	}
	fail_next_sync();
	assert!(matches!(wal.commit(), Err(WalError::Io { .. })));
	assert!(matches!(wal.commit(), Err(WalError::Poisoned)));
}

fn settle(dir: &Path) -> Seq {
	let scan = scan(dir, 0, accept).unwrap();
	let last_seq = scan.last_seq;
	scan.settle().unwrap();
	last_seq
}

#[test]
fn a_commit_is_on_disk_when_it_returns() {
	for options in [small(), one_segment()] {
		let dir = tempfile::tempdir().unwrap();
		let mut wal = Wal::create(dir.path(), options).unwrap();
		append_all(&mut wal, 1..=18);
		wal.append(&payload(19)).unwrap();
		drop(wal);
		power_loss(dir.path());
		assert_eq!(read(dir.path()), payloads(1..=18));
	}
}

#[test]
fn settle_makes_the_records_it_read_durable() {
	let dir = tempfile::tempdir().unwrap();
	leave_uncommitted_frames(dir.path());
	assert_eq!(settle(dir.path()), 20);
	power_loss(dir.path());
	assert_eq!(read(dir.path()), payloads(1..=20));
}

#[test]
fn open_makes_the_records_it_continues_after_durable() {
	let dir = tempfile::tempdir().unwrap();
	leave_uncommitted_frames(dir.path());
	// `open` accepts 21 as following the last record on disk.
	drop(Wal::open(dir.path(), one_segment(), 21).unwrap());
	power_loss(dir.path());
	assert_eq!(read(dir.path()), payloads(1..=20));
}

#[test]
fn settle_rewrites_what_a_failed_fsync_left_in_the_page_cache() {
	let dir = tempfile::tempdir().unwrap();
	fail_a_commit(dir.path());
	// Same boot: the page cache still returns records 11..=200, so the caller may act on them.
	assert_eq!(settle(dir.path()), 200);
	power_loss(dir.path());
	assert_eq!(read(dir.path()), payloads(1..=200));
}

#[test]
fn open_rewrites_what_a_failed_fsync_left_in_the_page_cache() {
	let dir = tempfile::tempdir().unwrap();
	fail_a_commit(dir.path());
	// An in-process retry: a new writer continues after records 11..=200 and commits more.
	let mut wal = Wal::open(dir.path(), one_segment(), 201).unwrap();
	append_all(&mut wal, 201..=300);
	drop(wal);
	// Records 201..=300 were acknowledged; a hole before them would make them unreadable.
	power_loss(dir.path());
	assert_eq!(read(dir.path()), payloads(1..=300));
}

/// The log of `leave_uncommitted_frames` after a power loss that left `tail`.
fn after_power_loss(tail: Tail) -> tempfile::TempDir {
	let dir = tempfile::tempdir().unwrap();
	leave_uncommitted_frames(dir.path());
	power_loss_with(dir.path(), |_| tail);
	dir
}

#[test]
fn any_torn_or_zero_tail_recovers_to_a_prefix_and_continues() {
	model_only(true);
	let unsynced = frames(2..=20).len() as u64;
	let zeros = (0..=unsynced).map(|len| (Tail::Zeros(len), 1));
	let torn = (0..=unsynced).map(|len| {
		let whole = (2..=20).filter(|last| frames(2..=*last).len() as u64 <= len);
		(Tail::Torn(len), 1 + whole.count() as Seq)
	});
	let gone = [(Tail::Gone, 1), (Tail::Gap(unsynced), 1)];
	for (tail, last_seq) in gone.into_iter().chain(zeros).chain(torn) {
		let dir = after_power_loss(tail);
		assert_eq!(settle(dir.path()), last_seq, "{tail:?}");
		assert_eq!(read(dir.path()), payloads(1..=last_seq), "{tail:?}");
		let mut wal = Wal::open(dir.path(), one_segment(), last_seq + 1).unwrap();
		append_all(&mut wal, last_seq + 1..=last_seq + 3);
		drop(wal);
		power_loss(dir.path());
		assert_eq!(read(dir.path()), payloads(1..=last_seq + 3), "{tail:?}");
		files(dir.path()).keys().for_each(|path| forget(path));
	}
	model_only(false);
}

/// Bytes that came through after a hole look like damage to committed records, so the log is
/// refused, not cut. The records behind the hole are never returned.
#[test]
fn a_hole_before_bytes_that_came_through_is_refused() {
	let first = frames(2..=2).len() as u64;
	for hole in [1, 4, first - 1, first, first + 1] {
		let dir = after_power_loss(Tail::Gap(hole));
		let before = files(dir.path());
		let mut seen = Vec::new();
		let error = scan(dir.path(), 0, |seq, payload| {
			seen.push((seq, payload.to_vec()));
			Ok(())
		})
		.unwrap_err();
		assert!(matches!(
			error,
			WalError::Corrupt { offset, reason: "header crc mismatch", .. }
				if offset == frames(1..=1).len() as u64
		));
		assert_eq!(seen, payloads(1..=1));
		assert_eq!(files(dir.path()), before);
	}
}

#[derive(Clone, Debug)]
enum Step {
	Append(Vec<u8>),
	Commit,
	/// Cuts the power, then settles the log and reopens it. The tail keeps `part` / 255 of the
	/// bytes that were not fsynced.
	PowerLoss {
		kind: u8,
		part: u8,
	},
	/// The process stops without a power loss, then settles the log and reopens it.
	Restart,
}

fn step() -> impl Strategy<Value = Step> {
	prop_oneof![
		6 => prop::collection::vec(any::<u8>(), 0..60).prop_map(Step::Append),
		2 => Just(Step::Commit),
		2 => (0..4u8, any::<u8>()).prop_map(|(kind, part)| Step::PowerLoss { kind, part }),
		1 => Just(Step::Restart),
	]
}

fn cut_power(dir: &Path, kind: u8, part: u8) {
	power_loss_with(dir, |unsynced| {
		let some = unsynced * u64::from(part) / 255;
		match kind {
			0 => Tail::Gone,
			1 => Tail::Torn(some),
			2 => Tail::Zeros(some),
			// A smaller hole is refused: `a_hole_before_bytes_that_came_through_is_refused`.
			_ => Tail::Gap(unsynced),
		}
	});
}

/// Runs `steps`, and checks after each restart that the log is a prefix of what was appended and
/// holds everything committed.
fn run(dir: &Path, options: WalOptions, steps: Vec<Step>) {
	let mut wal = Wal::create(dir, options).unwrap();
	let mut appended: Vec<Vec<u8>> = Vec::new();
	let mut committed = 0;
	let end = Step::PowerLoss { kind: 0, part: 0 };
	for step in steps.into_iter().chain([end]) {
		match step {
			Step::Append(payload) => {
				let seq = wal.append(&payload).unwrap();
				appended.push(payload);
				assert_eq!(seq, appended.len() as Seq);
				continue;
			}
			Step::Commit => {
				wal.commit().unwrap();
				committed = appended.len();
				continue;
			}
			Step::PowerLoss { kind, part } => {
				drop(wal);
				cut_power(dir, kind, part);
			}
			Step::Restart => drop(wal),
		}
		let last_seq = settle(dir);
		let found: Vec<_> = read(dir).into_iter().map(|(_, payload)| payload).collect();
		assert_eq!(found.len() as Seq, last_seq);
		assert!(found.len() >= committed, "a committed record is gone");
		assert!(appended.starts_with(&found), "not a prefix");
		// What `settle` kept is durable from here on.
		committed = found.len();
		appended = found;
		wal = Wal::open(dir, options, last_seq + 1).unwrap();
	}
}

proptest! {
	#![proptest_config(ProptestConfig::with_cases(64))]
	#[test]
	fn every_history_recovers_to_a_prefix_with_every_committed_record(
		segment_bytes in prop_oneof![1 => Just(0), 7 => 0..400u64],
		steps in prop::collection::vec(step(), 1..60),
	) {
		model_only(true);
		let dir = tempfile::tempdir().unwrap();
		run(dir.path(), WalOptions::new(segment_bytes), steps);
		// A later case may get these inodes again.
		files(dir.path()).keys().for_each(|path| forget(path));
	}
}
