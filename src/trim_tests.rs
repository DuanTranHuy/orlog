use super::{
	prune_before, scan,
	test_helpers::{
		append_all, file_len, files, frames, last_segment, payload, payloads, read, segments,
		set_len, small, write,
	},
	Position, Seq, Wal, WalError,
};
use std::{fs, path::Path};

/// First seqs of the segments of `dir`.
fn firsts(dir: &Path) -> Vec<Seq> {
	segments(dir).into_iter().map(|(first, _)| first).collect()
}

/// A log of records `1..=30`, with its segments' first seqs.
fn log() -> (tempfile::TempDir, Vec<Seq>) {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 30);
	let firsts = firsts(dir.path());
	assert!(firsts.len() >= 4, "{firsts:?}");
	(dir, firsts)
}

/// The records a scan from `first` on finds, which must be all of `first..=30`.
fn assert_suffix(dir: &Path, first: Seq) {
	let mut found = Vec::new();
	scan(dir, first - 1, |seq, payload| {
		found.push((seq, payload.to_vec()));
		Ok(())
	})
	.unwrap();
	assert_eq!(found, payloads(first..=30));
}

#[test]
fn an_empty_log_has_nothing_to_remove() {
	let dir = tempfile::tempdir().unwrap();
	assert_eq!(
		prune_before(dir.path(), Seq::MAX).unwrap(),
		Vec::<Seq>::new()
	);
}

#[test]
fn a_single_segment_stays() {
	let dir = tempfile::tempdir().unwrap();
	write(dir.path(), 2);
	assert_eq!(firsts(dir.path()), [1]);
	let before = files(dir.path());
	assert_eq!(
		prune_before(dir.path(), Seq::MAX).unwrap(),
		Vec::<Seq>::new()
	);
	assert_eq!(files(dir.path()), before);
}

#[test]
fn nothing_goes_below_the_second_segment() {
	let (dir, firsts) = log();
	let before = files(dir.path());
	for keep_from in [0, 1, firsts[1] - 1] {
		assert_eq!(
			prune_before(dir.path(), keep_from).unwrap(),
			Vec::<Seq>::new()
		);
	}
	assert_eq!(files(dir.path()), before);
}

#[test]
fn a_segment_goes_once_the_next_starts_at_keep_from() {
	let (dir, all) = log();
	assert_eq!(prune_before(dir.path(), all[2]).unwrap(), all[..2]);
	assert_eq!(firsts(dir.path()), all[2..]);
}

#[test]
fn a_segment_stays_while_it_holds_keep_from() {
	let (dir, all) = log();
	assert_eq!(prune_before(dir.path(), all[2] - 1).unwrap(), all[..1]);
	assert_eq!(firsts(dir.path()), all[1..]);
}

#[test]
fn the_last_segment_never_goes() {
	let (dir, all) = log();
	let (last, sealed) = all.split_last().unwrap();
	assert_eq!(prune_before(dir.path(), Seq::MAX).unwrap(), sealed);
	assert_eq!(firsts(dir.path()), [*last]);
}

#[test]
fn a_pruned_log_reads_from_keep_from_and_misses_the_rest() {
	let (dir, all) = log();
	let keep_from = all[2] + 1;
	prune_before(dir.path(), keep_from).unwrap();
	let found = scan(dir.path(), keep_from - 1, |_, _| Ok(())).unwrap();
	assert_eq!(found.last_seq, 30);
	assert!(matches!(
		scan(dir.path(), 0, |_, _| Ok(())),
		Err(WalError::Missing { seq: 1, .. })
	));
}

#[test]
fn prunes_beside_an_open_writer() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	append_all(&mut wal, 1..=30);
	let (last, _) = last_segment(dir.path());
	let all = firsts(dir.path());
	let sealed = &all[..all.len() - 1];
	assert_eq!(prune_before(dir.path(), Seq::MAX).unwrap(), sealed);
	append_all(&mut wal, 31..=40);
	let mut found = Vec::new();
	scan(dir.path(), last - 1, |seq, payload| {
		found.push((seq, payload.to_vec()));
		Ok(())
	})
	.unwrap();
	assert_eq!(found, payloads(last..=40));
}

/// The writer of a log of records `1..=30`, all committed, with its segments' first seqs.
fn open_log() -> (tempfile::TempDir, Wal, Vec<Seq>) {
	let (dir, firsts) = log();
	let wal = Wal::open(dir.path(), small(), 31).unwrap();
	(dir, wal, firsts)
}

/// Checks that the log is exactly `first..=last` and that `wal` stands where a writer that was
/// just opened on it would, then appends and commits 20 more records.
fn assert_continues(dir: &Path, wal: &mut Wal, first: Seq, last: Seq) {
	let records = || {
		let mut found = Vec::new();
		scan(dir, first - 1, |seq, payload| {
			found.push((seq, payload.to_vec()));
			Ok(())
		})
		.unwrap();
		found
	};
	assert_eq!(records(), payloads(first..=last));
	assert_eq!(wal.next_seq(), last + 1);
	let open = segments(dir).pop().map(|(first_seq, path)| Position {
		first_seq,
		len: file_len(&path),
	});
	assert_eq!(wal.position(), open);
	append_all(wal, last + 1..=last + 20);
	assert_eq!(records(), payloads(first..=last + 20));
}

#[test]
fn cuts_at_every_record() {
	#[cfg(unix)]
	crate::disk_model::model_only(true);
	// Inside the last segment, at each boundary, across several segments, and everything.
	for seq in 0..=30 {
		let (dir, mut wal, all) = open_log();
		wal.truncate_after(seq).unwrap();
		// The head segment stays, also when no record does.
		let kept: Vec<_> = all
			.into_iter()
			.filter(|first| *first <= seq.max(1))
			.collect();
		assert_eq!(firsts(dir.path()), kept, "seq {seq}");
		assert_continues(dir.path(), &mut wal, 1, seq);
	}
}

#[test]
fn a_full_cut_keeps_an_empty_head_segment_that_holds_the_position() {
	for pruned in [false, true] {
		let (dir, mut wal, all) = open_log();
		let dir = dir.path();
		let head = if pruned { all[2] } else { 1 };
		prune_before(dir, head).unwrap();
		wal.truncate_after(head - 1).unwrap();
		let (first_seq, path) = last_segment(dir);
		assert_eq!((firsts(dir), file_len(&path)), (vec![head], 0));
		assert_eq!(wal.next_seq(), head);
		assert_eq!(wal.position(), Some(Position { first_seq, len: 0 }));
		// Again, there is nothing left to cut.
		wal.truncate_after(head - 1).unwrap();
		drop(wal);

		let found = scan(dir, head - 1, |_, _| Ok(())).unwrap();
		assert_eq!((found.last_seq, found.tail.as_ref()), (head - 1, None));
		found.settle().unwrap();
		if pruned {
			assert!(matches!(
				scan(dir, 0, |_, _| Ok(())),
				Err(WalError::Missing { seq: 1, .. })
			));
		}
		let mut wal = Wal::open(dir, small(), head).unwrap();
		append_all(&mut wal, head..=head);
		assert_eq!(last_segment(dir), (head, path.clone()));
		assert_eq!(fs::read(&path).unwrap(), frames(head..=head));
		assert_continues(dir, &mut wal, head, head);
	}
}

#[test]
fn a_cut_out_of_range_changes_nothing() {
	let (dir, mut wal, all) = open_log();
	let head = all[2];
	prune_before(dir.path(), head).unwrap();
	let before = (files(dir.path()), wal.position());
	wal.truncate_after(30).unwrap();
	for seq in [31, Seq::MAX] {
		assert!(matches!(
			wal.truncate_after(seq),
			Err(WalError::AfterEnd { last: 30, seq: got }) if got == seq
		));
	}
	for seq in [0, head - 2] {
		assert!(matches!(
			wal.truncate_after(seq),
			Err(WalError::BelowHead { head: h, seq: got }) if (h, got) == (head, seq)
		));
	}
	assert_eq!((files(dir.path()), wal.position()), before);
	assert!(!wal.is_poisoned());
	assert_continues(dir.path(), &mut wal, head, 30);
}

#[test]
fn a_log_without_records_only_cuts_to_its_end() {
	let dir = tempfile::tempdir().unwrap();
	let mut wal = Wal::create(dir.path(), small()).unwrap();
	wal.truncate_after(0).unwrap();
	assert!(matches!(
		wal.truncate_after(1),
		Err(WalError::AfterEnd { last: 0, seq: 1 })
	));
	assert_continues(dir.path(), &mut wal, 1, 0);
}

#[test]
fn uncommitted_records_are_committed_then_cut() {
	for seq in [29, 33, 40] {
		let (dir, mut wal, _) = open_log();
		for next in 31..=40 {
			wal.append(&payload(next)).unwrap();
		}
		wal.truncate_after(seq).unwrap();
		assert_continues(dir.path(), &mut wal, 1, seq);
	}
}

#[test]
fn a_poisoned_writer_cuts_nothing() {
	let (dir, mut wal, _) = open_log();
	let before = files(dir.path());
	let failed = wal.poison_on_error(Err(WalError::Io {
		op: "write",
		path: dir.path().to_path_buf(),
		source: std::io::Error::other("injected"),
	}));
	assert!(failed.is_err());
	for seq in [5, 30, 31] {
		assert!(matches!(wal.truncate_after(seq), Err(WalError::Poisoned)));
	}
	assert_eq!(files(dir.path()), before);
}

/// Damage in the segment to rewrite is found before the segments after it go.
#[test]
fn a_damaged_segment_is_refused_before_any_removal() {
	let (dir, mut wal, all) = open_log();
	let (_, path) = segments(dir.path()).swap_remove(1);
	set_len(&path, file_len(&path) - 1);
	let before = files(dir.path());
	assert!(matches!(
		wal.truncate_after(all[2] - 1),
		Err(WalError::Corrupt { path: bad, reason: "truncated frame", .. }) if bad == path
	));
	assert_eq!(files(dir.path()), before);
	assert!(wal.is_poisoned());
}

#[cfg(unix)]
mod power_loss {
	use super::*;
	use crate::{
		accept,
		disk_model::{self, fail_nth_sync, forget, model_only},
		WalOptions,
	};
	use proptest::prelude::*;

	#[test]
	fn after_the_directory_fsync_removed_segments_stay_gone() {
		let (dir, all) = log();
		prune_before(dir.path(), all[2]).unwrap();
		disk_model::power_loss(dir.path());
		assert_eq!(firsts(dir.path()), all[2..]);
		assert_suffix(dir.path(), all[2]);
	}

	#[test]
	fn before_the_directory_fsync_removed_segments_come_back() {
		let (dir, all) = log();
		let whole = read(dir.path());
		// A directory in place of the second segment fails its removal, which stops the
		// prune after the first one and before the fsync.
		let (_, second) = segments(dir.path()).swap_remove(1);
		let bytes = fs::read(&second).unwrap();
		fs::remove_file(&second).unwrap();
		fs::create_dir(&second).unwrap();
		assert!(matches!(
			prune_before(dir.path(), all[2]),
			Err(WalError::Io { .. })
		));
		assert_eq!(firsts(dir.path()), all[1..]);
		disk_model::power_loss(dir.path());
		assert_eq!(firsts(dir.path()), all);
		fs::remove_dir(&second).unwrap();
		fs::write(&second, bytes).unwrap();
		assert_eq!(read(dir.path()), whole);
	}

	/// Cuts a log pruned to `head` back to `seq` with the `n`-th fsync failing, recovers it, with
	/// a power loss first if `cut_power`, and cuts it again. Whether the first cut failed.
	fn fail_a_cut(head: Seq, seq: Seq, n: u32, cut_power: bool) -> bool {
		let (dir, mut wal, _) = open_log();
		let dir = dir.path();
		prune_before(dir, head).unwrap();
		fail_nth_sync(n);
		let cut = wal.truncate_after(seq);
		disk_model::cancel_failure();
		let failed = cut.is_err();
		if failed {
			assert!(matches!(cut, Err(WalError::Io { .. })));
			assert!(wal.is_poisoned());
			assert!(matches!(wal.truncate_after(seq), Err(WalError::Poisoned)));
			drop(wal);
			if cut_power {
				disk_model::power_loss(dir);
			}
			let mut found = Vec::new();
			let scan = scan(dir, head - 1, |seq, payload| {
				found.push((seq, payload.to_vec()));
				Ok(())
			})
			.unwrap();
			let last_seq = scan.last_seq;
			assert!(last_seq >= seq, "fsync {n}: ends at {last_seq}");
			assert_eq!(found, payloads(head..=last_seq), "fsync {n}");
			scan.settle().unwrap();
			wal = Wal::open(dir, small(), last_seq + 1).unwrap();
			wal.truncate_after(seq).unwrap();
		}
		drop(wal);
		disk_model::power_loss(dir);
		let kept: Vec<_> = (head..=seq).map(payload).collect();
		assert_eq!(payloads_from(dir, head), kept, "fsync {n}");
		// The position is durable too, also when no record is left.
		drop(Wal::open(dir, small(), seq + 1).unwrap());
		files(dir).keys().for_each(|path| forget(path));
		failed
	}

	#[test]
	fn a_cut_that_fails_at_any_fsync_keeps_every_record_up_to_seq() {
		model_only(true);
		let (_dir, all) = log();
		// Everything, inside a segment, at a boundary, and inside the last segment; then
		// everything and inside a segment of a pruned log.
		let whole = [0, all[1], all[2] - 1, 29].map(|seq| (1, seq));
		let pruned = [all[2] - 1, all[3]].map(|seq| (all[2], seq));
		for (head, seq) in whole.into_iter().chain(pruned) {
			for cut_power in [true, false] {
				let failed = (1..)
					.take_while(|n| fail_a_cut(head, seq, *n, cut_power))
					.count();
				// The commit, one for each removed segment, and two to rewrite the kept one.
				let removed = all.iter().filter(|first| **first > seq.max(head)).count();
				assert_eq!(failed, 1 + removed + 2, "head {head}, seq {seq}");
				assert!(failed >= 2);
			}
		}
	}

	#[derive(Clone, Debug)]
	enum Step {
		Append(Vec<u8>),
		Commit,
		Prune(Seq),
		Truncate(Seq),
		/// Truncates to the record before the head.
		CutAll,
	}

	fn step() -> impl Strategy<Value = Step> {
		prop_oneof![
			8 => prop::collection::vec(any::<u8>(), 0..60).prop_map(Step::Append),
			2 => Just(Step::Commit),
			1 => (0..40u64).prop_map(Step::Prune),
			2 => (0..40u64).prop_map(Step::Truncate),
			1 => Just(Step::CutAll),
		]
	}

	/// The records of the log that starts at `head`.
	fn payloads_from(dir: &Path, head: Seq) -> Vec<Vec<u8>> {
		let mut found = Vec::new();
		scan(dir, head - 1, |_, payload| {
			found.push(payload.to_vec());
			Ok(())
		})
		.unwrap();
		found
	}

	/// Runs `steps` on a log and on a model: every payload from record 1 on, of which those
	/// below `head` were pruned.
	fn run(dir: &Path, options: WalOptions, steps: Vec<Step>) {
		let mut wal = Wal::create(dir, options).unwrap();
		let mut model: Vec<Vec<u8>> = Vec::new();
		let mut head: Seq = 1;
		for step in steps {
			let last = model.len() as Seq;
			let step = match step {
				Step::CutAll => Step::Truncate(head - 1),
				other => other,
			};
			match step {
				Step::Append(payload) => {
					assert_eq!(wal.append(&payload).unwrap(), last + 1);
					model.push(payload);
				}
				Step::Commit => wal.commit().unwrap(),
				Step::Prune(keep_from) => {
					let before = firsts(dir);
					let kept = before.iter().rposition(|first| *first <= keep_from);
					let kept = kept.unwrap_or(0);
					assert_eq!(prune_before(dir, keep_from).unwrap(), before[..kept]);
					head = before.get(kept).copied().unwrap_or(head);
				}
				Step::Truncate(seq) if (head - 1..=last).contains(&seq) => {
					wal.truncate_after(seq).unwrap();
					model.truncate(seq as usize);
					assert_eq!(payloads_from(dir, head), model[head as usize - 1..]);
				}
				Step::CutAll => unreachable!(),
				Step::Truncate(seq) => {
					wal.commit().unwrap();
					let before = (files(dir), wal.position());
					match wal.truncate_after(seq) {
						Err(WalError::AfterEnd { last: l, seq: s }) => {
							assert!(seq > last && (l, s) == (last, seq));
						}
						Err(WalError::BelowHead { head: h, seq: s }) => {
							assert!(seq + 1 < head && (h, s) == (head, seq));
						}
						other => panic!("cut to {seq} of {head}..={last}: {other:?}"),
					}
					assert_eq!((files(dir), wal.position()), before);
				}
			}
			assert_eq!(wal.next_seq(), model.len() as Seq + 1);
		}
		wal.commit().unwrap();
		drop(wal);
		disk_model::power_loss(dir);
		assert_eq!(payloads_from(dir, head), model[head as usize - 1..]);
		assert!(scan(dir, head - 1, accept).unwrap().tail.is_none());
		Wal::open(dir, options, model.len() as Seq + 1).unwrap();
	}

	proptest! {
		#![proptest_config(ProptestConfig::with_cases(128))]
		#[test]
		fn any_history_of_prunes_and_cuts_matches_a_vec(
			segment_bytes in prop_oneof![1 => Just(0), 7 => 0..400u64],
			steps in prop::collection::vec(step(), 1..80),
		) {
			model_only(true);
			let dir = tempfile::tempdir().unwrap();
			run(dir.path(), WalOptions::new(segment_bytes), steps);
			// A later case may get these inodes again.
			files(dir.path()).keys().for_each(|path| forget(path));
		}
	}
}
