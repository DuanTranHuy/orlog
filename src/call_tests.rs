//! Pins the store calls a log makes, in order, and stops a log at each of them.

use super::{
	io_context::IoContext,
	test_helpers::{frames, one_segment, payload, payloads},
	*,
};
use std::{
	io::{self, Read, Seek, SeekFrom, Write},
	path::PathBuf,
	sync::{Arc, Mutex},
};

/// A `MemStore` that writes down every call, and may refuse some.
#[derive(Clone, Default)]
struct CallStore {
	files: MemStore,
	calls: Arc<Mutex<Vec<String>>>,
	/// Says whether a call fails, from the calls before it and the call itself.
	fails: Arc<Mutex<Option<Fails>>>,
	/// The call refused last.
	refused: Arc<Mutex<Option<String>>>,
}

type Fails = Box<dyn Fn(&[String], &str) -> bool + Send>;

struct CallFile {
	file: <MemStore as Store>::File,
	store: CallStore,
}

impl CallStore {
	fn called(&self, call: impl Into<String>) -> io::Result<()> {
		let call = call.into();
		let mut calls = self.calls.lock().unwrap();
		let fails = self.fails.lock().unwrap();
		if fails.as_ref().is_some_and(|fails| fails(&calls, &call)) {
			*self.refused.lock().unwrap() = Some(call);
			return Err(io::Error::other("refused"));
		}
		calls.push(call);
		Ok(())
	}

	fn fail(&self, fails: impl Fn(&[String], &str) -> bool + Send + 'static) {
		*self.fails.lock().unwrap() = Some(Box::new(fails));
	}

	/// The calls since the last `take`, each segment named by its first seq.
	fn take(&self) -> Vec<String> {
		let calls = std::mem::take(&mut *self.calls.lock().unwrap());
		let short = |call: String| {
			call.replace("segment-0000000000000000000", "")
				.replace(".log", "")
		};
		calls.into_iter().map(short).collect()
	}

	fn file(&self, file: io::Result<<MemStore as Store>::File>) -> io::Result<CallFile> {
		let store = self.clone();
		file.map(|file| CallFile { file, store })
	}
}

struct CallReader {
	reader: <MemStore as Store>::Reader,
	store: CallStore,
}

impl Read for CallReader {
	fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
		self.reader.read(bytes)
	}
}

impl Seek for CallReader {
	fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
		self.store.called("seek")?;
		self.reader.seek(to)
	}
}

impl Write for CallFile {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		self.store.called(format!("write {}", bytes.len()))?;
		self.file.write(bytes)
	}

	fn flush(&mut self) -> io::Result<()> {
		self.file.flush()
	}
}

impl StoreFile for CallFile {
	fn sync_data(&self) -> io::Result<()> {
		self.store.called("sync_data")?;
		self.file.sync_data()
	}

	fn sync_all(&self) -> io::Result<()> {
		self.store.called("sync_all")?;
		self.file.sync_all()
	}

	fn allocate(&self, len: u64) -> io::Result<()> {
		self.store.called(format!("allocate {len}"))?;
		self.file.allocate(len)
	}

	fn set_len(&self, len: u64) -> io::Result<()> {
		self.store.called(format!("set_len {len}"))?;
		self.file.set_len(len)
	}
}

impl Store for CallStore {
	type File = CallFile;
	type Reader = CallReader;
	type Lock = <MemStore as Store>::Lock;

	fn path(&self, name: &str) -> PathBuf {
		self.files.path(name)
	}
	fn create_dir(&self) -> io::Result<()> {
		self.called("create_dir")?;
		self.files.create_dir()
	}
	fn names(&self) -> io::Result<Vec<String>> {
		self.called("names")?;
		self.files.names()
	}
	fn create_new(&self, name: &str) -> io::Result<CallFile> {
		self.called(format!("create_new {name}"))?;
		self.file(self.files.create_new(name))
	}
	fn open_append(&self, name: &str) -> io::Result<CallFile> {
		self.called(format!("open_append {name}"))?;
		self.file(self.files.open_append(name))
	}
	fn open_at(&self, name: &str, offset: u64) -> io::Result<CallFile> {
		self.called(format!("open_at {name} {offset}"))?;
		self.file(self.files.open_at(name, offset))
	}
	fn open_read(&self, name: &str) -> io::Result<Self::Reader> {
		self.called(format!("open_read {name}"))?;
		let store = self.clone();
		let reader = self.files.open_read(name)?;
		Ok(CallReader { reader, store })
	}
	fn read(&self, name: &str) -> io::Result<Vec<u8>> {
		self.called(format!("read {name}"))?;
		self.files.read(name)
	}
	fn len(&self, name: &str) -> io::Result<u64> {
		self.called(format!("len {name}"))?;
		self.files.len(name)
	}
	fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
		self.called(format!("replace {name} {}", bytes.len()))?;
		self.files.replace(name, bytes)
	}
	fn remove(&self, name: &str) -> io::Result<()> {
		self.called(format!("remove {name}"))?;
		self.files.remove(name)
	}
	fn sync_dir(&self) -> io::Result<()> {
		self.called("sync_dir")?;
		self.files.sync_dir()
	}
	fn lock(&self, name: &str) -> Result<Self::Lock, WalError> {
		self.called(format!("lock {name}"))
			.on("lock", &self.path(name))?;
		self.files.lock(name)
	}
}

/// Records 1 and 2 fill a segment (23 and 24 bytes), so record 3 starts the next one.
const LIMIT: u64 = 40;

fn append<S: Store>(wal: &mut Wal<S>, seq: Seq) {
	assert_eq!(wal.append(&payload(seq)).unwrap(), seq);
}

#[test]
fn without_preallocation_the_calls_are_these() {
	assert_eq!([frames(1..=1).len(), frames(2..=2).len()], [23, 24]);
	let store = CallStore::default();
	let options = WalOptions::new(LIMIT);
	let mut wal = Wal::create_in(store.clone(), options).unwrap();
	assert_eq!(
		store.take(),
		["create_dir", "lock wal.lock", "names", "lock wal.trim.lock"]
	);
	append(&mut wal, 1);
	assert_eq!(store.take(), ["create_new 1", "sync_dir"]);
	append(&mut wal, 2);
	wal.commit().unwrap();
	assert_eq!(store.take(), ["write 47", "sync_data"]);
	append(&mut wal, 3);
	assert_eq!(store.take(), ["sync_all", "create_new 3", "sync_dir"]);
	wal.truncate_after(1).unwrap();
	assert_eq!(
		store.take(),
		[
			"write 25",
			"sync_data",
			"lock wal.trim.lock",
			"names",
			"read 1",
			"remove 3",
			"sync_dir",
			"replace 1 23",
			"open_append 1"
		]
	);
	drop(wal);
	assert!(store.take().is_empty());
	drop(Wal::open_in(store.clone(), options, 2, accept).unwrap());
	assert_eq!(
		store.take(),
		[
			"lock wal.lock",
			"names",
			"create_dir",
			"names",
			"read 1",
			"lock wal.trim.lock",
			"replace 1 23",
			"open_append 1"
		]
	);
}

fn preallocated() -> WalOptions {
	WalOptions {
		preallocate: true,
		..WalOptions::new(LIMIT)
	}
}

#[test]
fn with_preallocation_the_calls_are_these() {
	let store = CallStore::default();
	let mut wal = Wal::create_in(store.clone(), preallocated()).unwrap();
	store.take();
	append(&mut wal, 1);
	assert_eq!(
		store.take(),
		[
			"create_new 1",
			"open_at 1 0",
			"allocate 40",
			"sync_all",
			"sync_dir"
		]
	);
	append(&mut wal, 2);
	wal.commit().unwrap();
	assert_eq!(store.take(), ["write 47", "sync_data"]);
	append(&mut wal, 3);
	assert_eq!(
		store.take(),
		[
			"set_len 47",
			"sync_all",
			"create_new 3",
			"open_at 3 0",
			"allocate 40",
			"sync_all",
			"sync_dir"
		]
	);
	wal.truncate_after(1).unwrap();
	let calls = store.take();
	let reopened = ["replace 1 23", "open_at 1 23", "allocate 40", "sync_all"];
	assert_eq!(calls[calls.len() - 4..], reopened);
	wal.close().unwrap();
	assert_eq!(store.take(), ["sync_data", "set_len 23", "sync_all"]);
	drop(Wal::open_in(store.clone(), preallocated(), 2, accept).unwrap());
	let calls = store.take();
	assert_eq!(calls[calls.len() - 4..], reopened);
}

#[test]
fn a_full_last_segment_is_reopened_without_reserving() {
	let store = CallStore::default();
	let mut wal = Wal::create_in(store.clone(), preallocated()).unwrap();
	append(&mut wal, 1);
	append(&mut wal, 2);
	wal.close().unwrap();
	store.take();
	let mut wal = Wal::open_in(store.clone(), preallocated(), 3, accept).unwrap();
	let calls = store.take();
	assert_eq!(calls[calls.len() - 2..], ["replace 1 47", "open_at 1 47"]);
	append(&mut wal, 3);
	assert_eq!(wal.position().unwrap().first_seq, 3);
}

/// The error of `op` on the file `name` of `store`, or on its directory when `name` is empty.
#[track_caller]
fn assert_io<T>(result: Result<T, WalError>, store: &CallStore, op: &str, name: &str) {
	let Err(error) = result else {
		panic!("no error for {op}");
	};
	let path = match name {
		"" => PathBuf::from("mem:"),
		name => store.path(name),
	};
	assert!(
		matches!(&error, WalError::Io { op: got, path: at, .. } if *got == op && *at == path),
		"{op} {path:?}: {error:?}"
	);
}

/// The name of the segment that starts at record `first_seq`.
fn segment(first_seq: Seq) -> String {
	names::segment_name(first_seq)
}

#[test]
fn a_failed_reservation_or_cut_poisons_the_writer() {
	// The full segment 1 is cut to its data before segment 3 is reserved.
	for (refused, op, first_seq) in [
		("open_at", "open", 3),
		("allocate", "allocate", 3),
		("set_len", "set length", 1),
	] {
		let store = CallStore::default();
		let mut wal = Wal::create_in(store.clone(), preallocated()).unwrap();
		append(&mut wal, 1);
		append(&mut wal, 2);
		wal.commit().unwrap();
		store.fail(move |_, call| call.starts_with(refused));
		assert_io(wal.append(&payload(3)), &store, op, &segment(first_seq));
		assert!(wal.is_poisoned());
		assert!(matches!(wal.append(&payload(3)), Err(WalError::Poisoned)));
		assert!(matches!(wal.close(), Err(WalError::Poisoned)));
	}
	let store = CallStore::default();
	let mut wal = Wal::create_in(store.clone(), preallocated()).unwrap();
	append(&mut wal, 1);
	store.fail(|_, call| call.starts_with("set_len"));
	assert_io(wal.close(), &store, "set length", &segment(1));
}

#[test]
fn a_failed_call_to_start_a_log_is_named() {
	for (refused, op, name) in [
		("create_dir", "create directory", ""),
		(LOCK, "lock", TRIM_LOCK),
	] {
		let store = CallStore::default();
		store.fail(move |_, call| call == refused);
		let created = Wal::create_in(store.clone(), one_segment());
		assert_io(created, &store, op, name);
	}
	for (refused, op, name) in [
		("create_dir", "create directory", ""),
		(LOCK, "lock", TRIM_LOCK),
	] {
		let store = CallStore::default();
		store.fail(move |_, call| call == refused);
		let opened = Wal::open_in(store.clone(), one_segment(), 1, accept);
		assert_io(opened, &store, op, name);
	}
}

#[test]
fn a_failed_stat_or_seek_of_a_cursor_is_named() {
	for (refused, op) in [("len", "stat"), ("seek", "seek")] {
		let store = CallStore::default();
		let wal = three_segments(&store);
		store.fail(move |_, call| call.starts_with(refused));
		let committed = wal.position().unwrap();
		let read = FrameCursor::at_in(store.clone(), 1).read(committed, usize::MAX, accept);
		assert_io(read, &store, op, &segment(1));
	}
}

/// A writer of records `1..=6`, two to a segment.
fn three_segments(store: &CallStore) -> Wal<CallStore> {
	let mut wal = Wal::create_in(store.clone(), WalOptions::new(LIMIT)).unwrap();
	(1..=6).for_each(|seq| append(&mut wal, seq));
	wal.commit().unwrap();
	store.take();
	wal
}

const LOCK: &str = "lock wal.trim.lock";

/// Refuses each call after the trim lock was taken that finds it free.
fn refuse_unlocked(store: &CallStore) {
	let files = store.files.clone();
	store.fail(move |before, _| {
		before.iter().any(|call| call == LOCK) && files.lock(TRIM_LOCK).is_ok()
	});
}

#[test]
fn a_prune_and_a_cut_hold_the_lock_for_every_call() {
	let store = CallStore::default();
	let mut wal = three_segments(&store);
	refuse_unlocked(&store);
	assert_eq!(prune_before_in(&store, 3).unwrap(), [1]);
	assert_eq!(store.take(), [LOCK, "names", "remove 1", "sync_dir"]);
	wal.truncate_after(3).unwrap();
	let calls = store.take();
	assert_eq!(calls[..3], ["sync_data", LOCK, "names"]);
	assert_eq!(calls.last().unwrap(), "open_append 3");
}

/// The operation and the file that the error of a refused call of `three_segments` names.
fn named(call: &str) -> (&'static str, String) {
	let (call, rest) = call.split_once(' ').unwrap_or((call, ""));
	let name = rest.split(' ').next().unwrap_or_default().to_owned();
	match call {
		"lock" => ("lock", name),
		"names" => ("list", String::new()),
		"read" => ("read", name),
		"remove" => ("remove", name),
		"sync_dir" => ("sync directory", String::new()),
		"replace" => ("replace", name),
		"open_append" => ("open", name),
		// The commit that a cut starts with, of the open segment.
		"sync_data" => ("sync", segment(5)),
		other => panic!("{other}"),
	}
}

#[test]
fn an_error_at_any_call_frees_the_lock() {
	for cut in [false, true] {
		for calls in 0.. {
			let store = CallStore::default();
			let mut wal = three_segments(&store);
			store.fail(move |before, _| before.len() == calls);
			let done = match cut {
				true => wal.truncate_after(1),
				false => prune_before_in(&store, 5).map(drop),
			};
			drop(store.files.lock(TRIM_LOCK).unwrap());
			if done.is_ok() {
				assert!(calls >= 5, "{calls}");
				break;
			}
			let refused = store.refused.lock().unwrap().clone().unwrap();
			let (op, name) = named(&refused);
			assert_io(done, &store, op, &name);
		}
	}
}

#[test]
fn a_cut_that_cannot_take_the_lock_leaves_the_writer_running() {
	let store = CallStore::default();
	let mut wal = three_segments(&store);
	store.fail(|_, call| call == LOCK);
	assert!(matches!(
		wal.truncate_after(1),
		Err(WalError::Io { op: "lock", path, .. }) if path == store.path(TRIM_LOCK)
	));
	assert!(!wal.is_poisoned());
	append(&mut wal, 7);
	wal.commit().unwrap();
	store.fail(|_, _| false);
	wal.truncate_after(1).unwrap();
	assert_eq!(wal.next_seq(), 2);
}

/// Appends, commits, rolls, cuts, and closes. `floor` is the last record that must survive a crash
/// at the call it has come to.
fn history(store: &CallStore, options: WalOptions, floor: &mut Seq) -> Result<(), WalError> {
	let mut wal = Wal::create_in(store.clone(), options)?;
	for (seqs, cut) in [(1..=9, Some(3)), (4..=8, None)] {
		for seq in seqs {
			wal.append(&payload(seq))?;
			if seq % 3 != 0 {
				wal.commit()?;
				*floor = seq;
			}
		}
		if let Some(seq) = cut {
			*floor = seq;
			wal.truncate_after(seq)?;
		}
	}
	wal.append(&payload(9))?;
	wal.close()?;
	*floor = 9;
	Ok(())
}

/// The records of the log, which it then settles, and the tail it cut.
fn settle(store: &MemStore, options: WalOptions) -> (Seq, Option<TornTail>) {
	let mut found = Vec::new();
	let check = |seq, payload: &[u8]| {
		found.push((seq, payload.to_vec()));
		Ok(())
	};
	let scan = match options.preallocate {
		true => scan_reserved_in(store, 0, check),
		false => scan_in(store, 0, check),
	}
	.unwrap();
	assert_eq!(found, payloads(1..=scan.last_seq));
	let end = (scan.last_seq, scan.tail.clone());
	scan.settle().unwrap();
	end
}

#[test]
fn a_crash_at_any_call_keeps_every_committed_record() {
	for options in [WalOptions::new(LIMIT), preallocated()] {
		// `None` stops the process only.
		for power_loss in [None, Some(0), Some(7), Some(20), Some(u64::MAX)] {
			for calls in 0.. {
				let store = CallStore::default();
				store.fail(move |before, _| before.len() == calls);
				let mut floor = 0;
				let done = history(&store, options, &mut floor).is_ok();
				if let Some(extra) = power_loss {
					store.files.power_loss_keeping(extra);
				}
				let (last, tail) = settle(&store.files, options);
				assert!(last >= floor, "{last} of {floor} after {calls} calls");
				assert!(!done || (last, tail) == (9, None));
				let next = last + 1;
				let mut wal = Wal::open_in(store.files.clone(), options, next, accept).unwrap();
				append(&mut wal, next);
				wal.commit().unwrap();
				drop(wal);
				store.files.power_loss();
				assert_eq!(settle(&store.files, options).0, next);
				if done {
					assert!(calls > 40, "{calls}");
					break;
				}
			}
		}
	}
}
