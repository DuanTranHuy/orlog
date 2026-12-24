//! One log for many threads: a writer thread owns the `Wal`, takes payloads from a bounded queue,
//! and commits once for all it finds there.

use super::{Seq, Store, Wal, WalError};
use std::{
	any::Any,
	fmt, io,
	sync::{
		mpsc::{sync_channel, Receiver, SyncSender, TryRecvError},
		Arc, Weak,
	},
	thread::{self, JoinHandle},
};

/// How a `SharedWal` groups payloads into commits, and how many may wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SharedOptions {
	/// The most payloads one commit covers. 0 counts as 1.
	pub max_batch: usize,
	/// How many payloads may wait for the writer thread before `submit` blocks. 0 counts as 1.
	/// The queue's memory is allocated at the start; the payloads come on top.
	pub queue: usize,
}

impl SharedOptions {
	/// Commits of up to `max_batch` payloads, and room for `queue` that wait.
	#[must_use]
	pub const fn new(max_batch: usize, queue: usize) -> Self {
		Self { max_batch, queue }
	}
}

/// Why a payload got no seq. A caller must not take it for proof that the record is not in the log:
/// a crash or a failure may leave a record that was never acknowledged, and recovery then finds it.
#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SharedError {
	/// The log refused the payload. For `RecordTooLarge` and `SeqsExhausted` that is all: the record
	/// is not in the log, and the writer goes on. Any other error stopped the log for good: every
	/// later payload gets the same one, until `close`. Then recover the log and open it again.
	#[error("the shared log failed: {0}")]
	Failed(#[source] Arc<WalError>),
	/// The writer thread has ended: `WriterHandle::close` stopped it, or it panicked. In the second
	/// case `close` returns `Panicked`. An append gets this too if the thread never started; `close`
	/// then returns `NotStarted`.
	#[error("the shared log is closed")]
	Closed,
	/// The system could not start the writer thread, for this reason. No payload was logged. Only
	/// `WriterHandle::close` returns it.
	#[error("the writer thread did not start: {0}")]
	NotStarted(#[source] Arc<io::Error>),
	/// The writer thread panicked, with this message. Only `WriterHandle::close` returns it.
	#[error("the shared log's writer thread panicked: {0}")]
	Panicked(String),
}

type Answer = Result<Seq, SharedError>;

struct Request {
	payload: Vec<u8>,
	/// Has room for the one answer, so sending it never blocks.
	reply: SyncSender<Answer>,
}

enum Message {
	Append(Request),
	/// Ends the thread once everything queued before it is answered.
	Stop,
}

/// A log that many threads append to. A clone is another handle to the same log.
///
/// The payloads one thread submits are logged in the order it submits them. Those of different
/// threads interleave in the order they reach the queue.
///
/// Once every clone is dropped, the writer thread finishes what is queued and ends.
#[derive(Clone)]
pub struct SharedWal {
	/// The only strong references are the clones, so the queue disconnects with the last of them.
	queue: Arc<SyncSender<Message>>,
}

impl fmt::Debug for SharedWal {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("SharedWal").finish_non_exhaustive()
	}
}

impl SharedWal {
	/// Moves `wal` onto a new thread, which appends what the `SharedWal` and its clones send. It
	/// takes a payload and those queued behind it, up to `max_batch`, appends them, commits once,
	/// and only then answers each with its seq.
	///
	/// If the system cannot start a thread, `wal` is dropped, every append gets `Closed`, and
	/// `WriterHandle::close` returns `NotStarted`.
	pub fn spawn<S: Store>(wal: Wal<S>, options: SharedOptions) -> (SharedWal, WriterHandle<S>) {
		let (sender, receiver) = sync_channel(options.queue.max(1));
		let queue = Arc::new(sender);
		let writer = Writer { wal, failure: None };
		let thread = thread::Builder::new()
			.name("orlog-writer".to_owned())
			.spawn(move || writer.run(receiver, options.max_batch.max(1)))
			.map_err(Arc::new);
		let handle = WriterHandle {
			queue: Arc::downgrade(&queue),
			thread,
		};
		(SharedWal { queue }, handle)
	}

	/// Appends one record and waits until it is durable. `submit`, then `Ack::wait`.
	pub fn append(&self, payload: Vec<u8>) -> Result<Seq, SharedError> {
		self.submit(payload)?.wait()
	}

	/// Queues one record without waiting for its commit. It blocks only while the queue is full.
	/// `Ok` says nothing about the record yet: only `Ack::wait` does. Fails with `Closed` once the
	/// writer thread has ended.
	pub fn submit(&self, payload: Vec<u8>) -> Result<Ack, SharedError> {
		let (reply, answer) = sync_channel(1);
		self.queue
			.send(Message::Append(Request { payload, reply }))
			.map_err(|_| SharedError::Closed)?;
		Ok(Ack { answer })
	}
}

/// The pending answer to one `submit`. The record is logged all the same if this is dropped.
#[must_use = "the record is durable only once `wait` returns its seq"]
pub struct Ack {
	answer: Receiver<Answer>,
}

/// Without the answer: it has not been asked for.
impl fmt::Debug for Ack {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Ack").finish_non_exhaustive()
	}
}

impl Ack {
	/// Waits for the commit that covers the record and returns the record's seq: the record is
	/// durable then, and may be acknowledged. It never waits for ever on a writer thread that ended:
	/// a record that thread did not answer gets `Closed`.
	pub fn wait(self) -> Result<Seq, SharedError> {
		self.answer.recv().unwrap_or(Err(SharedError::Closed))
	}
}

/// Stops the writer thread and gives the `Wal` back.
///
/// Dropping it without `close` detaches the thread, which runs until every `SharedWal` is gone. The
/// `Wal`, and with it the log's lock, is then dropped at a time nobody can wait for.
#[must_use = "only `close` returns the log, and says why the writer thread ended"]
pub struct WriterHandle<S: Store> {
	/// Weak, so that this handle does not keep the thread running.
	queue: Weak<SyncSender<Message>>,
	/// The error if the thread never started.
	thread: Result<JoinHandle<Result<Wal<S>, SharedError>>, Arc<io::Error>>,
}

impl<S: Store> fmt::Debug for WriterHandle<S> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("WriterHandle")
			.field("started", &self.thread.is_ok())
			.finish_non_exhaustive()
	}
}

impl<S: Store> WriterHandle<S> {
	/// Stops the thread after what is queued by now, waits for it to end, and returns the `Wal` with
	/// every record committed. From then on `submit` and `append` on any `SharedWal` get `Closed`,
	/// as does a payload that was queued behind the stop, which is not logged.
	///
	/// Fails with `Failed` if the log failed, now or before, with `Panicked` if the thread
	/// panicked, and with `NotStarted` if it never ran. The `Wal` is dropped then, so the log can be
	/// recovered and opened again.
	///
	/// With `WalOptions::preallocate`, call `Wal::close` on the returned log. This does not do it, and
	/// a `Wal` that is only dropped leaves its reserved space behind the data. Unless its last segment
	/// is full, and so has none, the next `Wal::open` then fails with `TailNotCut`.
	pub fn close(self) -> Result<Wal<S>, SharedError> {
		if let Some(queue) = self.queue.upgrade() {
			// An error means that the thread has ended already.
			let _ = queue.send(Message::Stop);
		}
		match self.thread {
			Ok(thread) => thread
				.join()
				.unwrap_or_else(|panic| Err(SharedError::Panicked(message_of(panic.as_ref())))),
			Err(error) => Err(SharedError::NotStarted(error)),
		}
	}
}

/// What a panic said. `panic!` gives a `&str` or a `String`, `panic_any` whatever it was called with.
fn message_of(panic: &(dyn Any + Send)) -> String {
	let text = panic.downcast_ref::<&str>().map(|text| (*text).to_owned());
	text.or_else(|| panic.downcast_ref::<String>().cloned())
		.unwrap_or_else(|| "the panic carries no message".to_owned())
}

/// What the writer thread owns.
struct Writer<S: Store> {
	wal: Wal<S>,
	/// The first error that stopped the log. Nothing is appended or committed after it.
	failure: Option<Arc<WalError>>,
}

impl<S: Store> Writer<S> {
	/// Runs until a `Stop`, or until every sender is gone. However it ends, a panic included, it
	/// drops the receiver and with it every request left in the queue, so no caller waits for ever.
	fn run(mut self, queue: Receiver<Message>, max_batch: usize) -> Result<Wal<S>, SharedError> {
		loop {
			let (batch, is_last) = next_batch(&queue, max_batch);
			self.write(batch);
			if is_last {
				break;
			}
		}
		// `wal` may have come with records that no batch committed.
		self.commit();
		self.check()?;
		Ok(self.wal)
	}

	/// Appends and commits `batch`, and then answers it. A failure is the answer to all of it, also
	/// to the records appended before the failure.
	fn write(&mut self, batch: Vec<Request>) {
		if batch.is_empty() {
			return;
		}
		let appended: Vec<_> = batch
			.into_iter()
			.map(|request| (request.reply, self.append(&request.payload)))
			.collect();
		self.commit();
		for (reply, answer) in appended {
			// An error means that the caller dropped its `Ack`.
			let _ = reply.send(self.check().and(answer));
		}
	}

	fn append(&mut self, payload: &[u8]) -> Answer {
		self.check()?;
		self.wal.append(payload).map_err(|error| {
			let error = Arc::new(error);
			// Otherwise the log only refused this payload.
			if self.wal.is_poisoned() {
				self.failure = Some(Arc::clone(&error));
			}
			SharedError::Failed(error)
		})
	}

	fn commit(&mut self) {
		if self.failure.is_none() {
			self.failure = self.wal.commit().err().map(Arc::new);
		}
	}

	fn check(&self) -> Result<(), SharedError> {
		match &self.failure {
			Some(error) => Err(SharedError::Failed(Arc::clone(error))),
			None => Ok(()),
		}
	}
}

/// Waits for one request, and takes up to `max_batch` in all without waiting for more. The flag says
/// that no batch follows.
fn next_batch(queue: &Receiver<Message>, max_batch: usize) -> (Vec<Request>, bool) {
	let mut batch = Vec::new();
	let mut next = queue.recv().map_err(|_| TryRecvError::Disconnected);
	loop {
		match next {
			Ok(Message::Append(request)) => batch.push(request),
			Ok(Message::Stop) | Err(TryRecvError::Disconnected) => return (batch, true),
			Err(TryRecvError::Empty) => return (batch, false),
		}
		if batch.len() >= max_batch {
			return (batch, false);
		}
		next = queue.try_recv();
	}
}
