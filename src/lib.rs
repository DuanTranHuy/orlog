//! A segmented write-ahead log of framed byte records, with strict recovery.
//!
//! - Frame: `len: u32 LE | crc32(len): u32 LE | crc32(payload): u32 LE | payload`.
//! - Segment: `segment-{first_seq:020}.log`, whole frames of consecutive records starting at
//!   `first_seq`. A record's seq is its position; a payload is never decoded here.
//! - The files are in a `Store`: a directory (`FsStore`, the default) or memory (`MemStore`).
//!   A function that takes a path has an `_in` variant that takes a store.
//! - One thread writes a log (`Wal`). `SharedWal` puts it on a thread of its own, for many callers.
//!
//! What a caller must know:
//!
//! - `Wal::append` buffers. A record is durable, and may be acknowledged, only after `Wal::commit`
//!   (with `SharedWal`, only after `append` or `Ack::wait` returned its seq).
//! - After a restart: `scan`, `Scan::settle`, then `Wal::open`. A torn tail at the end of the log is
//!   cut, and any other damage is refused as `WalError::Corrupt`. A log written with
//!   `WalOptions::preallocate` needs `scan_reserved` instead of `scan`.
//! - The first I/O error stops a writer for good (`WalError::Poisoned`). Recover the log and open it
//!   again.
//! - The caller need not serialise `prune_before` and `Wal::truncate_after`, in any thread or process.
//!   They lock each other out with the file `TRIM_LOCK`: one of them gets `WalError::InUse`, and is
//!   repeated. No reader may use the log during a cut.
//! - A frame holds no seq. A caller that stores one in its payloads compares the two in the check
//!   function that every reading call takes; `accept` checks nothing.
//!
//! `README.md` has examples and the limits, and `docs/ON_DISK_FORMAT.md` the format in full.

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

/// Compiles and runs the examples of the README as doc tests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;

/// The number of a record: its position in the log, from 1 on.
pub type Seq = u64;
