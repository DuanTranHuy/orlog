//! A write-ahead log. It saves records to disk in order, and after a crash it gives them back in
//! the same order.
//!
//! A record is any bytes you like. The log numbers them from 1, and never looks inside. That number
//! is the record's [`Seq`].
//!
//! # Writing
//!
//! [`Wal::create`] starts a log. [`Wal::append`] adds a record, and [`Wal::commit`] syncs every
//! record added so far to disk.
//!
//! - A record is safe only once `commit` returns `Ok`. Answer the user after that, not before.
//! - Commit many records at once if you can: a commit costs one sync, however many it covers.
//! - After a crash, records you never committed may be there or not. The log never keeps one and
//!   loses an earlier one.
//! - The first failed write or sync stops the writer for good, and every later call gets
//!   [`WalError::Poisoned`]. Drop it, then restart as below.
//!
//! # Writing from many threads
//!
//! [`SharedWal::spawn`] moves the log to a thread of its own. Clone the [`SharedWal`] into each of
//! your threads. [`SharedWal::append`] returns once the record is on disk, and one sync covers all
//! the records that are waiting, up to [`SharedOptions::max_batch`].
//!
//! [`SharedWal::submit`] does not wait: it returns an [`Ack`] to wait on later.
//! [`WriterHandle::close`] ends the thread and gives the [`Wal`] back.
//!
//! An error does not prove that the record is not in the log. A restart may still find it.
//!
//! # Restarting
//!
//! 1. Read the log with [`scan`]. It calls your function for each record.
//! 2. Compare [`Scan::last_seq`] with the last record you already hold, for example in a snapshot.
//!    If the log ends earlier, it lost records: stop. `scan` does not call that an error.
//! 3. Call [`Scan::settle`]. It makes what you read safe on disk, and cuts a record that the crash
//!    left half-written. Log the [`TornTail`] it returns, since those bytes are gone.
//! 4. Only now act on the records, and go on writing with [`Wal::open`].
//!
//! Never call `settle` while a [`Wal`] is open on the same log. It takes no lock, and committed
//! records would be lost.
//!
//! # Damage
//!
//! Only a half-written end is cut. Any other damage is an error, and no record is skipped:
//!
//! - [`WalError::Corrupt`]: bad bytes, with the file and the place.
//! - [`WalError::Hole`]: a file is gone from the middle of the log, or ends early.
//! - [`WalError::Missing`]: the log starts after the record you asked for, or has no files.
//!
//! Two cases to know about:
//!
//! - A power loss can leave a gap inside records that were not committed, if the disk wrote a later
//!   part first. That is `Corrupt` too, and a person has to repair the log.
//! - If the very last record is damaged after its commit, it can look half-written, and is then cut.
//!
//! The log does not store a record's number, so it cannot tell if someone swapped a file for another
//! valid one. If that matters, put the number in the record and check it in the function you give to
//! [`scan`]: return [`Reject::SeqGap`] if it is wrong. [`accept`] checks nothing.
//!
//! # Reading beside the writer
//!
//! [`FrameCursor`] reads committed records while the log is being written. After each commit, give it
//! the writer's [`Wal::position`]. [`check_frames`] checks the bytes again somewhere else, such as on
//! another machine.
//!
//! # Removing records
//!
//! - [`prune_before`] removes old records, a whole file at a time. You may call it while the log is
//!   being written.
//! - [`Wal::truncate_after`] removes the newest ones. Nobody may read the log meanwhile.
//!
//! The two never run at once. If one is busy, the other gets [`WalError::InUse`] and removes nothing:
//! call it again.
//!
//! # Limits
//!
//! - One writer at a time. The file [`WAL_LOCK`] keeps a second one out. If you turn that off with
//!   [`WalOptions::lock_file`], it is your job.
//! - If your program starts other processes, reopening a log right after closing it can fail with
//!   [`WalError::InUse`]. Try again.
//! - `create` makes the log's directory safe on disk, and any parent it has to make. Parents that
//!   were there before are your job.
//! - There is no index. A read starts at the beginning of a file and goes on from there.
//! - [`scan`] reads one whole file into memory at a time. [`WalOptions::segment_bytes`] sets how big
//!   a file gets.
//! - A record is at most `u32::MAX` bytes.
//! - All of this holds only as far as the system's sync does what it says.
//!
//! # Reserving space
//!
//! [`WalOptions::preallocate`] gives each file its full size at the start, which can make commits
//! faster on some systems. It is off by default. Measure with `examples/wal_bench.rs` before you turn
//! it on, and then:
//!
//! - End the writer with [`Wal::close`], also on the [`Wal`] that [`WriterHandle::close`] returns.
//! - After a crash, use [`scan_reserved`] instead of [`scan`].
//! - Know the cost: a damaged last record with nothing but zeros after it is cut, even if it was
//!   committed.
//!
//! # Testing your code
//!
//! [`MemStore`] keeps a log in memory, and can fail a sync or lose power when your test says so. Every
//! function that takes a path has an `_in` variant that takes a [`Store`]:
//!
//! ```
//! use orlog::{accept, scan_in, MemStore, Wal, WalOptions};
//!
//! # fn main() -> Result<(), orlog::WalError> {
//! let store = MemStore::new();
//! let mut wal = Wal::create_in(store.clone(), WalOptions::new(1024))?;
//! wal.append(b"kept")?;
//! wal.commit()?;
//!
//! store.fail_next_sync();
//! wal.append(b"lost")?;
//! assert!(wal.commit().is_err());
//! drop(wal);
//!
//! store.power_loss();
//! let found = scan_in(&store, 0, accept)?;
//! assert_eq!(found.last_seq, 1);
//! # Ok(())
//! # }
//! ```
//!
//! # Example
//!
//! ```
//! use orlog::{accept, scan, Wal, WalOptions};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let temporary = tempfile::tempdir()?;
//! # let dir = temporary.path();
//! let options = WalOptions::new(64 * 1024 * 1024);
//! let mut wal = Wal::create(dir, options)?;
//! wal.append(b"first")?;
//! wal.append(b"second")?;
//! wal.commit()?; // Both records are safe now.
//! wal.close()?;
//!
//! // After a restart.
//! let mut records = Vec::new();
//! let found = scan(dir, 0, |seq, payload| {
//!     records.push(payload.to_vec());
//!     accept(seq, payload)
//! })?;
//! let next_seq = found.last_seq + 1;
//! if let Some(tail) = found.settle()? {
//!     eprintln!("cut {} half-written bytes", tail.discarded);
//! }
//! assert_eq!(records, [b"first".to_vec(), b"second".to_vec()]);
//!
//! let mut wal = Wal::open(dir, options, next_seq)?;
//! assert_eq!(wal.append(b"third")?, 3);
//! wal.commit()?;
//! # Ok(())
//! # }
//! ```
//!
//! The bytes on disk are described in
//! [ON_DISK_FORMAT.md](https://github.com/DuanTranHuy/orlog/blob/main/docs/ON_DISK_FORMAT.md).

#![doc(
	html_logo_url = "https://raw.githubusercontent.com/DuanTranHuy/orlog/main/docs/assets/icon.svg"
)]
#![doc(
	html_favicon_url = "https://raw.githubusercontent.com/DuanTranHuy/orlog/main/docs/assets/icon.svg"
)]
#![forbid(unsafe_code)]
#![warn(missing_debug_implementations, missing_docs)]

mod cursor;
pub mod disk;
#[cfg(all(unix, any(test, feature = "disk-model")))]
pub mod disk_model;
mod error;
pub mod frame;
mod io_context;
mod lock;
pub mod names;
mod reader;
mod segment;
mod shared;
mod store;
mod trim;
mod writer;

#[cfg(test)]
mod api_tests;
#[cfg(test)]
mod call_tests;
#[cfg(all(test, unix))]
mod create_dir_tests;
#[cfg(test)]
mod cursor_tests;
#[cfg(all(test, unix))]
mod durability_tests;
#[cfg(test)]
mod error_context_tests;
#[cfg(test)]
mod hole_tests;
#[cfg(all(test, unix))]
mod prealloc_tests;
#[cfg(test)]
mod reader_tests;
#[cfg(test)]
mod shared_tests;
#[cfg(test)]
mod store_tests;
#[cfg(test)]
mod test_helpers;
#[cfg(test)]
mod trim_lock_tests;
#[cfg(test)]
mod trim_tests;
#[cfg(test)]
mod writer_tests;

pub use cursor::{check_frames, FrameCursor, FrameRun};
pub use error::{accept, Reject, WalError};
pub use lock::FileLock;
pub use names::{TRIM_LOCK, WAL_LOCK};
pub use reader::{scan, scan_in, scan_reserved, scan_reserved_in, Scan, TornTail};
pub use shared::{Ack, SharedError, SharedOptions, SharedWal, WriterHandle};
pub use store::{FsStore, MemStore, Store, StoreFile};
pub use trim::{prune_before, prune_before_in};
pub use writer::{Position, Wal, WalOptions};

/// Compiles the example of the README as a doc test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;

/// The number of a record: its position in the log, from 1 on.
pub type Seq = u64;
