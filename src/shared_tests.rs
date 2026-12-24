use super::{
	names::segment_name,
	test_helpers::{one_segment, payload, payloads},
	*,
};
use std::{
	collections::BTreeMap,
	io::{self, Write},
	path::PathBuf,
	sync::{
		atomic::{AtomicUsize, Ordering},
		mpsc::{channel, Receiver, RecvTimeoutError, Sender},
		Arc, Mutex,
	},
	thread,
	time::Duration,
};

const OPTIONS: SharedOptions = SharedOptions {
	max_batch: 32,
	queue: 64,
};
/// Far longer than any step takes, so only a hang reaches it.
const HANG: Duration = Duration::from_secs(30);
/// How long a call that must block is watched.
const BLOCKED: Duration = Duration::from_millis(50);

/// Runs `work` on its own thread, which sends the result.
fn start<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
	let (done, result) = channel();
	thread::spawn(move || done.send(work()));
	result
}

/// The result of `start`. A hang fails the test instead of the whole suite.
fn finish<T>(result: &Receiver<T>) -> T {
	result
		.recv_timeout(HANG)
		.expect("the call hangs or panicked")
}

fn within<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
	finish(&start(work))
}

fn wait(ack: Ack) -> Result<Seq, SharedError> {
	within(move || ack.wait())
}

fn append(wal: &SharedWal, payload: Vec<u8>) -> Result<Seq, SharedError> {
	let wal = wal.clone();
	within(move || wal.append(payload))
}

fn close<S: Store>(handle: WriterHandle<S>) -> Result<Wal<S>, SharedError> {
	within(move || handle.close())
}

fn is_closed<T>(result: Result<T, SharedError>) -> bool {
	matches!(result, Err(SharedError::Closed))
}

fn failure<T>(result: Result<T, SharedError>) -> Arc<WalError> {
	match result {
		Err(SharedError::Failed(error)) => error,
		Err(error) => panic!("{error}, not failed"),
		Ok(_) => panic!("no failure"),
	}
}

/// Every record of the log in `store`.
fn log<S: Store>(store: &S) -> Vec<(Seq, Vec<u8>)> {
	let mut found = Vec::new();
	let scan = scan_in(store, 0, |seq, payload| {
		found.push((seq, payload.to_vec()));
		Ok(())
	})
	.unwrap();
	assert_eq!(scan.tail, None);
	found
}

fn spawn<S: Store>(store: &S, options: SharedOptions) -> (SharedWal, WriterHandle<S>) {
	let wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	SharedWal::spawn(wal, options)
}

/// A `MemStore` that counts the `sync_data` calls, one for each commit, and runs `hook` with the
/// call's number before the sync.
#[derive(Clone)]
struct HookStore {
	files: MemStore,
	syncs: Arc<AtomicUsize>,
	hook: Arc<dyn Fn(usize) + Send + Sync>,
}

struct HookFile {
	file: <MemStore as Store>::File,
	store: HookStore,
}

impl HookStore {
	fn new(files: &MemStore, hook: impl Fn(usize) + Send + Sync + 'static) -> Self {
		Self {
			files: files.clone(),
			syncs: Arc::default(),
			hook: Arc::new(hook),
		}
	}

	fn syncs(&self) -> usize {
		self.syncs.load(Ordering::SeqCst)
	}

	fn hooked(&self, file: <MemStore as Store>::File) -> HookFile {
		HookFile {
			file,
			store: self.clone(),
		}
	}
}

impl Write for HookFile {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		self.file.write(bytes)
	}

	fn flush(&mut self) -> io::Result<()> {
		self.file.flush()
	}
}

impl StoreFile for HookFile {
	fn sync_data(&self) -> io::Result<()> {
		(self.store.hook)(self.store.syncs.fetch_add(1, Ordering::SeqCst) + 1);
		self.file.sync_data()
	}

	fn sync_all(&self) -> io::Result<()> {
		self.file.sync_all()
	}

	fn allocate(&self, len: u64) -> io::Result<()> {
		self.file.allocate(len)
	}

	fn set_len(&self, len: u64) -> io::Result<()> {
		self.file.set_len(len)
	}
}

impl Store for HookStore {
	type File = HookFile;
	type Reader = <MemStore as Store>::Reader;
	type Lock = <MemStore as Store>::Lock;

	fn path(&self, name: &str) -> PathBuf {
		self.files.path(name)
	}
	fn create_dir(&self) -> io::Result<()> {
		self.files.create_dir()
	}
	fn names(&self) -> io::Result<Vec<String>> {
		self.files.names()
	}
	fn create_new(&self, name: &str) -> io::Result<HookFile> {
		self.files.create_new(name).map(|file| self.hooked(file))
	}
	fn open_append(&self, name: &str) -> io::Result<HookFile> {
		self.files.open_append(name).map(|file| self.hooked(file))
	}
	fn open_at(&self, name: &str, offset: u64) -> io::Result<HookFile> {
		let file = self.files.open_at(name, offset);
		file.map(|file| self.hooked(file))
	}
	fn open_read(&self, name: &str) -> io::Result<Self::Reader> {
		self.files.open_read(name)
	}
	fn read(&self, name: &str) -> io::Result<Vec<u8>> {
		self.files.read(name)
	}
	fn len(&self, name: &str) -> io::Result<u64> {
		self.files.len(name)
	}
	fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
		self.files.replace(name, bytes)
	}
	fn remove(&self, name: &str) -> io::Result<()> {
		self.files.remove(name)
	}
	fn sync_dir(&self) -> io::Result<()> {
		self.files.sync_dir()
	}
	fn lock(&self, name: &str) -> Result<Self::Lock, WalError> {
		self.files.lock(name)
	}
}

/// Holds the writer thread inside one sync.
struct Gate {
	entered: Receiver<()>,
	open: Sender<()>,
}

impl Gate {
	/// The gate, and what the hook calls to stop at it.
	fn new() -> (Self, impl Fn() + Send + Sync + 'static) {
		let (enter, entered) = channel();
		let (open, opened) = channel();
		let opened = Mutex::new(opened);
		let stop = move || {
			let _ = enter.send(());
			// A test that failed drops the gate, which opens it too.
			let _ = opened.lock().unwrap().recv();
		};
		(Self { entered, open }, stop)
	}

	/// Returns once the writer is held in the sync.
	fn reached(&self) {
		finish(&self.entered);
	}

	fn open(&self) {
		self.open.send(()).unwrap();
	}
}

/// A store whose sync number `at` waits at the gate.
fn gated(files: &MemStore, at: usize) -> (HookStore, Gate) {
	let (gate, stop) = Gate::new();
	let hook = move |sync| {
		if sync == at {
			stop();
		}
	};
	(HookStore::new(files, hook), gate)
}

fn submit_all(wal: &SharedWal, seqs: std::ops::RangeInclusive<Seq>) -> Vec<Ack> {
	seqs.map(|seq| wal.submit(payload(seq)).unwrap()).collect()
}

fn wait_all(acks: Vec<Ack>) -> Vec<Seq> {
	acks.into_iter().map(|ack| wait(ack).unwrap()).collect()
}

#[test]
fn the_handles_cross_threads() {
	fn shared<T: Clone + Send + Sync + 'static>() {}
	fn sent<T: Send + 'static>() {}
	shared::<SharedWal>();
	shared::<SharedError>();
	sent::<Ack>();
	sent::<WriterHandle<FsStore>>();
}

#[test]
fn one_thread_gets_its_seqs_in_order() {
	// A zero counts as one.
	for (max_batch, queue) in [(32, 64), (1, 1), (0, 0)] {
		let store = MemStore::new();
		let (wal, handle) = spawn(&store, SharedOptions { max_batch, queue });
		for seq in 1..=3 {
			assert_eq!(append(&wal, payload(seq)).unwrap(), seq);
		}
		assert_eq!(log(&store), payloads(1..=3));
		assert_eq!(close(handle).unwrap().next_seq(), 4);
	}
}

/// Runs `work(wal, thread, payloads)` on 16 threads with 500 payloads each, and checks that each
/// returned seq is the one its payload has in the log, and that a thread's seqs ascend.
fn check_many_threads(work: fn(&SharedWal, Vec<Vec<u8>>) -> Vec<Seq>) {
	let store = MemStore::new();
	let (wal, handle) = spawn(&store, OPTIONS);
	let threads: Vec<_> = (0..16u32)
		.map(|thread| {
			let wal = wal.clone();
			start(move || {
				let payloads: Vec<_> = (0..500u32)
					.map(|index| [thread.to_le_bytes(), index.to_le_bytes()].concat())
					.collect();
				let seqs = work(&wal, payloads.clone());
				assert!(seqs.is_sorted_by(|a, b| a < b), "out of order");
				seqs.into_iter().zip(payloads).collect::<Vec<_>>()
			})
		})
		.collect();
	let returned: Vec<_> = threads.iter().flat_map(finish).collect();
	assert_eq!(returned.len(), 8000);
	let by_seq: BTreeMap<_, _> = returned.into_iter().collect();
	assert!(by_seq.keys().copied().eq(1..=8000));
	assert_eq!(log(&store), by_seq.into_iter().collect::<Vec<_>>());
	assert_eq!(close(handle).unwrap().next_seq(), 8001);
}

#[test]
fn each_append_of_many_threads_gets_the_seq_of_its_payload() {
	check_many_threads(|wal, payloads| {
		let seqs = payloads.into_iter().map(|p| wal.append(p).unwrap());
		seqs.collect()
	});
}

#[test]
fn payloads_of_one_thread_are_logged_in_the_order_it_submits_them() {
	check_many_threads(|wal, payloads| {
		let acks: Vec<_> = payloads
			.into_iter()
			.map(|p| wal.submit(p).unwrap())
			.collect();
		acks.into_iter().map(|ack| ack.wait().unwrap()).collect()
	});
}

#[test]
fn an_acknowledged_append_survives_a_power_loss() {
	for last in 1..=20 {
		let store = MemStore::new();
		let (wal, _handle) = spawn(&store, OPTIONS);
		for seq in 1..=last {
			append(&wal, payload(seq)).unwrap();
		}
		store.power_loss();
		assert_eq!(log(&store), payloads(1..=last));
	}
}

#[test]
fn nothing_is_acknowledged_before_its_sync() {
	let (store, gate) = gated(&MemStore::new(), 1);
	let (wal, _handle) = spawn(&store, OPTIONS);
	let first = start(move || wal.append(payload(1)));
	gate.reached();
	assert_eq!(
		first.recv_timeout(BLOCKED).err(),
		Some(RecvTimeoutError::Timeout)
	);
	gate.open();
	assert_eq!(finish(&first).unwrap(), 1);
}

#[test]
fn appends_queued_behind_a_slow_sync_share_a_commit() {
	// 100 records behind the first: one commit for each full batch, and one for the rest.
	for (max_batch, commits) in [(1000, 2), (32, 5), (1, 101)] {
		let (store, gate) = gated(&MemStore::new(), 1);
		let (wal, _handle) = spawn(
			&store,
			SharedOptions {
				max_batch,
				queue: 100,
			},
		);
		let first = wal.submit(payload(1)).unwrap();
		gate.reached();
		let queued = submit_all(&wal, 2..=101);
		gate.open();
		assert_eq!(wait(first).unwrap(), 1);
		assert!(wait_all(queued).into_iter().eq(2..=101));
		assert_eq!(store.syncs(), commits);
		assert_eq!(log(&store), payloads(1..=101));
	}
}

#[test]
fn a_full_queue_blocks_submit_and_then_lets_it_through() {
	let (store, gate) = gated(&MemStore::new(), 1);
	let (wal, _handle) = spawn(
		&store,
		SharedOptions {
			max_batch: 32,
			queue: 1,
		},
	);
	let first = wal.submit(payload(1)).unwrap();
	gate.reached();
	let second = wal.submit(payload(2)).unwrap();
	let third = start(move || wal.submit(payload(3)));
	assert!(matches!(
		third.recv_timeout(BLOCKED),
		Err(RecvTimeoutError::Timeout)
	));
	gate.open();
	let third = finish(&third).unwrap();
	assert_eq!(wait_all(vec![first, second, third]), [1, 2, 3]);
	assert_eq!(log(&store), payloads(1..=3));
}

#[test]
fn a_failed_commit_fails_its_whole_batch_and_all_that_follows() {
	let files = MemStore::new();
	let (gate, stop) = Gate::new();
	let failing = files.clone();
	let store = HookStore::new(&files, move |sync| match sync {
		1 => stop(),
		2 => failing.fail_next_sync(),
		_ => {}
	});
	let (wal, handle) = spawn(&store, OPTIONS);
	let first = wal.submit(payload(1)).unwrap();
	gate.reached();
	let batch = submit_all(&wal, 2..=11);
	gate.open();
	assert_eq!(wait(first).unwrap(), 1);
	let errors: Vec<_> = batch.into_iter().map(|ack| failure(wait(ack))).collect();
	assert!(matches!(*errors[0], WalError::Io { .. }));
	let later = (0..3).map(|_| failure(append(&wal, payload(12))));
	for error in errors.iter().cloned().chain(later) {
		assert!(Arc::ptr_eq(&error, &errors[0]));
	}
	assert!(Arc::ptr_eq(&failure(close(handle)), &errors[0]));
	assert!(is_closed(append(&wal, payload(12))));
	assert_eq!(store.syncs(), 2);
	files.power_loss();
	assert_eq!(log(&files), payloads(1..=1));
}

#[test]
fn a_failure_reaches_the_callers_blocked_on_a_full_queue() {
	let files = MemStore::new();
	let (store, gate) = gated(&files, 1);
	let options = SharedOptions {
		max_batch: 32,
		queue: 1,
	};
	let (wal, handle) = spawn(&store, options);
	let first = wal.submit(payload(1)).unwrap();
	gate.reached();
	let queued = wal.submit(payload(2)).unwrap();
	let blocked: Vec<_> = (3..=5)
		.map(|seq| {
			let wal = wal.clone();
			start(move || wal.submit(payload(seq)))
		})
		.collect();
	for submit in &blocked {
		assert!(matches!(
			submit.recv_timeout(BLOCKED),
			Err(RecvTimeoutError::Timeout)
		));
	}
	files.fail_next_sync();
	gate.open();
	let cause = failure(wait(first));
	assert!(matches!(*cause, WalError::Io { .. }));
	assert!(Arc::ptr_eq(&failure(wait(queued)), &cause));
	for submit in &blocked {
		let ack = finish(submit).unwrap();
		assert!(Arc::ptr_eq(&failure(wait(ack)), &cause));
	}
	assert!(Arc::ptr_eq(&failure(close(handle)), &cause));
	assert_eq!(store.syncs(), 1);
}

#[test]
fn a_failed_append_fails_the_records_before_it_in_the_batch_too() {
	let (store, gate) = gated(&MemStore::new(), 1);
	// Each record has its own segment, and the name of record 3's is taken.
	let wal = Wal::create_in(store.clone(), WalOptions::new(0)).unwrap();
	drop(store.create_new(&segment_name(3)).unwrap());
	let (wal, handle) = SharedWal::spawn(wal, OPTIONS);
	let first = wal.submit(payload(1)).unwrap();
	gate.reached();
	let batch = submit_all(&wal, 2..=4);
	gate.open();
	assert_eq!(wait(first).unwrap(), 1);
	let errors: Vec<_> = batch.into_iter().map(|ack| failure(wait(ack))).collect();
	assert!(
		matches!(&*errors[0], WalError::Io { source, .. } if source.kind() == io::ErrorKind::AlreadyExists)
	);
	assert!(errors.iter().all(|error| Arc::ptr_eq(error, &errors[0])));
	assert!(Arc::ptr_eq(&failure(close(handle)), &errors[0]));
	// The failed batch was not committed.
	assert_eq!(store.syncs(), 1);
}

#[cfg(target_pointer_width = "64")]
#[test]
fn a_payload_too_large_for_a_frame_fails_alone() {
	let (store, gate) = gated(&MemStore::new(), 1);
	let (wal, handle) = spawn(&store, OPTIONS);
	let first = wal.submit(payload(1)).unwrap();
	gate.reached();
	let second = wal.submit(payload(2)).unwrap();
	// Zeroed memory that is never touched, so it takes no space.
	let len = u32::MAX as usize + 1;
	let large = wal.submit(vec![0; len]).unwrap();
	let third = wal.submit(payload(3)).unwrap();
	gate.open();
	assert!(matches!(*failure(wait(large)), WalError::RecordTooLarge(got) if got == len));
	assert_eq!(wait_all(vec![first, second, third]), [1, 2, 3]);
	assert_eq!(close(handle).unwrap().next_seq(), 4);
	assert_eq!(log(&store), payloads(1..=3));
}

/// The log refuses it before any I/O, so what was appended before it is still committed.
#[test]
fn a_payload_without_a_seq_fails_alone() {
	let store = MemStore::new();
	store.replace(&segment_name(Seq::MAX - 1), b"").unwrap();
	let wal = Wal::open_in(store.clone(), one_segment(), Seq::MAX - 1, accept).unwrap();
	let (wal, handle) = SharedWal::spawn(wal, OPTIONS);
	assert_eq!(append(&wal, payload(1)).unwrap(), Seq::MAX - 1);
	for _ in 0..2 {
		assert!(matches!(
			*failure(append(&wal, payload(2))),
			WalError::SeqsExhausted
		));
	}
	assert_eq!(close(handle).unwrap().next_seq(), Seq::MAX);
	let last = scan_in(&store, Seq::MAX - 2, accept).unwrap().last_seq;
	assert_eq!(last, Seq::MAX - 1);
}

#[test]
fn a_dropped_ack_does_not_stop_the_writer() {
	let store = MemStore::new();
	let (wal, _handle) = spawn(&store, OPTIONS);
	for seq in 1..=3 {
		drop(wal.submit(payload(seq)).unwrap());
	}
	assert_eq!(append(&wal, payload(4)).unwrap(), 4);
	assert_eq!(log(&store), payloads(1..=4));
}

#[test]
fn close_returns_the_log_after_what_was_queued() {
	let store = MemStore::new();
	let (wal, handle) = spawn(&store, OPTIONS);
	let clone = wal.clone();
	let queued = submit_all(&wal, 1..=50);
	let mut closed = close(handle).unwrap();
	assert_eq!(closed.next_seq(), 51);
	assert!(wait_all(queued).into_iter().eq(1..=50));
	for wal in [wal, clone] {
		assert!(is_closed(wal.submit(payload(51))));
		assert!(is_closed(append(&wal, payload(51))));
	}
	assert_eq!(closed.append(&payload(51)).unwrap(), 51);
	closed.commit().unwrap();
	assert_eq!(log(&store), payloads(1..=51));
}

/// The handle does not end the log: with reserved space behind the data, `Wal::close` must.
#[test]
fn a_preallocated_log_needs_wal_close_after_the_handle_is_closed() {
	let options = WalOptions {
		preallocate: true,
		..one_segment()
	};
	for closes_the_log in [true, false] {
		let store = MemStore::new();
		let wal = Wal::create_in(store.clone(), options).unwrap();
		let (wal, handle) = SharedWal::spawn(wal, OPTIONS);
		assert_eq!(append(&wal, payload(1)).unwrap(), 1);
		let returned = close(handle).unwrap();
		if closes_the_log {
			returned.close().unwrap();
		} else {
			drop(returned);
		}
		let opened = Wal::open_in(store.clone(), options, 2, accept);
		match opened {
			Ok(opened) => {
				assert!(closes_the_log);
				assert_eq!(opened.next_seq(), 2);
			}
			Err(error) => {
				assert!(!closes_the_log, "{error:?}");
				assert!(matches!(error, WalError::TailNotCut(_)));
			}
		}
	}
}

#[test]
fn close_commits_what_the_log_had_buffered_before() {
	let store = MemStore::new();
	let mut wal = Wal::create_in(store.clone(), one_segment()).unwrap();
	wal.append(&payload(1)).unwrap();
	let (_wal, handle) = SharedWal::spawn(wal, OPTIONS);
	assert_eq!(close(handle).unwrap().next_seq(), 2);
	store.power_loss();
	assert_eq!(log(&store), payloads(1..=1));
}

#[test]
fn close_beside_busy_threads_leaves_no_waiter_and_no_unanswered_record() {
	for _ in 0..50 {
		let store = MemStore::new();
		let (wal, handle) = spawn(
			&store,
			SharedOptions {
				max_batch: 4,
				queue: 3,
			},
		);
		let threads: Vec<_> = (0..8)
			.map(|_| {
				let wal = wal.clone();
				start(move || {
					let mut seqs = Vec::new();
					loop {
						match wal.append(payload(1)) {
							Ok(seq) => seqs.push(seq),
							Err(error) => return (seqs, error),
						}
					}
				})
			})
			.collect();
		append(&wal, payload(1)).unwrap();
		let next_seq = close(handle).unwrap().next_seq();
		let mut acknowledged = 1;
		for (seqs, error) in threads.iter().map(finish) {
			assert!(matches!(error, SharedError::Closed));
			assert!(seqs.iter().all(|seq| *seq < next_seq));
			acknowledged += seqs.len() as Seq;
		}
		assert_eq!(acknowledged, next_seq - 1);
		assert_eq!(log(&store).len() as Seq, acknowledged);
	}
}

/// Waits until `done` holds.
fn until(done: impl Fn() -> bool + Send + 'static) {
	within(move || {
		while !done() {
			thread::sleep(Duration::from_millis(1));
		}
	});
}

#[test]
fn dropping_every_shared_wal_ends_the_thread() {
	let store = HookStore::new(&MemStore::new(), |_| {});
	let (wal, handle) = spawn(&store, OPTIONS);
	assert_eq!(append(&wal, payload(1)).unwrap(), 1);
	assert_eq!(store.syncs(), 1);
	let clone = wal.clone();
	drop(wal);
	assert_eq!(append(&clone, payload(2)).unwrap(), 2);
	assert_eq!(store.syncs(), 2);
	drop(clone);
	// The commit before the end shows that the thread stops while the handle is still there.
	let seen = store.clone();
	until(move || seen.syncs() == 3);
	assert_eq!(close(handle).unwrap().next_seq(), 3);
}

#[test]
fn what_was_queued_is_logged_after_every_shared_wal_is_gone() {
	let (store, gate) = gated(&MemStore::new(), 1);
	let (wal, handle) = spawn(&store, OPTIONS);
	let first = submit_all(&wal, 1..=1);
	gate.reached();
	let queued = submit_all(&wal, 2..=9);
	drop(wal);
	gate.open();
	assert_eq!(wait_all(first), [1]);
	assert!(wait_all(queued).into_iter().eq(2..=9));
	assert_eq!(close(handle).unwrap().next_seq(), 10);
}

#[test]
fn a_dropped_writer_handle_leaves_the_log_open_until_every_shared_wal_is_gone() {
	let store = MemStore::new();
	let (wal, handle) = spawn(&store, OPTIONS);
	drop(handle);
	assert_eq!(append(&wal, payload(1)).unwrap(), 1);
	assert!(matches!(store.lock("wal.lock"), Err(WalError::InUse(_))));
	drop(wal);
	// The thread drops the log, and with it the lock.
	let free = store.clone();
	until(move || free.lock("wal.lock").is_ok());
	assert_eq!(log(&store), payloads(1..=1));
}

/// The callers get `Closed`, and `close` says what the panic said.
#[test]
fn a_panic_on_the_writer_thread_closes_everything() {
	type Payload = fn() -> Box<dyn std::any::Any + Send>;
	let cases: [(Payload, &str); 3] = [
		(|| Box::new("a text"), "a text"),
		(|| Box::new("a string".to_owned()), "a string"),
		(|| Box::new(7), "the panic carries no message"),
	];
	for (payload_of_the_panic, expected) in cases {
		let (gate, stop) = Gate::new();
		let store = HookStore::new(&MemStore::new(), move |sync| {
			if sync == 2 {
				stop();
				// Unlike `panic!`, it prints nothing.
				std::panic::resume_unwind(payload_of_the_panic());
			}
		});
		let (wal, handle) = spawn(&store, OPTIONS);
		assert_eq!(append(&wal, payload(1)).unwrap(), 1);
		let committing = wal.submit(payload(2)).unwrap();
		gate.reached();
		let queued = submit_all(&wal, 3..=9);
		gate.open();
		assert!(is_closed(wait(committing)));
		for ack in queued {
			assert!(is_closed(wait(ack)));
		}
		assert!(is_closed(append(&wal, payload(10))));
		let closed = close(handle).err();
		assert!(
			matches!(&closed, Some(SharedError::Panicked(message)) if message == expected),
			"{closed:?}"
		);
	}
}
