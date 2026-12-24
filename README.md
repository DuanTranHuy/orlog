# orlog

[![CI](https://github.com/DuanTranHuy/orlog/actions/workflows/ci.yml/badge.svg)](https://github.com/DuanTranHuy/orlog/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/orlog.svg)](https://crates.io/crates/orlog)
[![docs.rs](https://docs.rs/orlog/badge.svg)](https://docs.rs/orlog)

A segmented write-ahead log: byte records go into append-only files, and come back in order after
a crash. A payload is opaque bytes. A record's seq is its position in the log, from 1 on.

The bytes on disk are described in [docs/ON_DISK_FORMAT.md](docs/ON_DISK_FORMAT.md).

The name is Old Norse *ørlǫg*, fate: what has been laid down.

```toml
[dependencies]
orlog = "0.1"
```

Unix only: it is tested on Linux and macOS, and not on Windows. It needs Rust 1.91 or later.

## Guarantees

- **Acknowledge only after `commit`.** `Wal::append` buffers. Once `Wal::commit` returns `Ok`,
  every record appended before it is durable. Records that were appended and not committed may or
  may not be there after a crash, but what is there is always a prefix of what was appended.
- **A torn tail is cut, other damage is refused.** A crash can leave a half-written record at the
  end of the last segment. `scan` reports it and `Scan::settle` cuts it. Any other bad byte is
  `WalError::Corrupt`: no record is skipped, and there is no lenient mode. That includes an
  unwritten gap, which a power loss can leave when the disk wrote a later page of an uncommitted
  batch and not an earlier one. Such a log needs a person to repair it. A segment lost from the
  middle of the log, or one there that ends early, is `WalError::Hole`; `WalError::Missing` means
  that the log starts after the record, or has no segment.
- **The writer fails closed.** The first failed create, write, flush, or fsync stops it for good,
  and the buffered bytes are dropped unwritten. So does any error of `truncate_after` but
  `AfterEnd`, `BelowHead`, and a failure to take its lock, also when it finds damage. Every later
  append, commit, and cut gets `WalError::Poisoned`. Drop the writer, recover the log, and open it
  again.
- **A log is in a durable directory.** Once `Wal::create` or `Wal::open` returns `Ok`, the log
  directory's entry in its parent is durable, whoever made it. `create` makes missing directories
  one at a time, and fsyncs the parent of each before it makes the next. When a step fails, it
  removes the directories it made, so another call starts again. `open` makes no directory. The
  parent must be one the process may open for reading. Ancestors that were there before the call
  are the caller's (see the limits).

They hold as far as the system's fsync does what it says.

## Use

Recover, then write. Act on the recovered records only after `settle` has returned: until then
the last ones may be in the page cache only. `settle` returns the torn tail it cut: log it, since
the bytes are gone.

Compare `last_seq` with `after`. `scan` returns `Ok` for a log that ends before the record the
caller already holds, also for an empty directory. Such a log lost records, and a writer opened on
it would give their seqs to other records.

```rust
use orlog::{accept, scan, Wal, WalOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let options = WalOptions::new(64 * 1024 * 1024);

    let mut wal = Wal::create(dir.path(), options)?;
    wal.append(b"first")?;
    let seq = wal.append(b"second")?;
    wal.commit()?; // Both records may be acknowledged now.
    assert_eq!(seq, 2);
    drop(wal);

    // After a restart: read every record after `after`, and cut a torn tail.
    let after = 0;
    let mut records = Vec::new();
    let found = scan(dir.path(), after, |seq, payload| {
        // It also gets the earlier records of the first segment read.
        if seq > after {
            records.push(payload.to_vec());
        }
        accept(seq, payload)
    })?;
    if found.last_seq < after {
        return Err(format!("the log ends at {}, before {after}", found.last_seq).into());
    }
    let next_seq = found.last_seq + 1;
    if let Some(tail) = found.settle()? {
        eprintln!("cut {} bytes off {:?}", tail.discarded, tail.path);
    }
    assert_eq!(records, [b"first".to_vec(), b"second".to_vec()]);

    let mut wal = Wal::open(dir.path(), options, next_seq)?;
    assert_eq!(wal.append(b"third")?, 3);
    wal.commit()?;
    wal.close()?;
    Ok(())
}
```

`SharedWal` puts the writer on a thread of its own. Each caller waits for the fsync that covers
its record. One fsync covers the records that are waiting by then, up to `max_batch` of them.

```rust
use std::thread;
use orlog::{SharedOptions, SharedWal, Wal, WalOptions, WAL_LOCK};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    // No segment reserves its space, and this is the one process that writes the log.
    let log = WalOptions::new(64 * 1024 * 1024)
        .with_preallocate(false)
        .with_lock_file(Some(WAL_LOCK));
    let wal = Wal::create(dir.path(), log)?;
    let options = SharedOptions::new(256, 1024);
    let (shared, writer) = SharedWal::spawn(wal, options);

    let threads: Vec<_> = (0..4u8)
        .map(|id| {
            let shared = shared.clone();
            // `append` returns once the record is durable. `submit` returns an `Ack` to wait on.
            thread::spawn(move || shared.append(vec![id; 8]))
        })
        .collect();
    for thread in threads {
        let seq = thread.join().expect("the thread panicked")?;
        assert!((1..=4).contains(&seq));
    }

    let wal = writer.close()?; // Ends the thread and gives the log back.
    assert_eq!(wal.next_seq(), 5);
    wal.close()?;
    Ok(())
}
```

If the log fails, every payload that waits and every later one gets `SharedError::Failed`. That
does not prove that a record is not in the log: recovery may still find it. If the system cannot
start the writer thread, every append gets `SharedError::Closed`, and `WriterHandle::close` returns
`SharedError::NotStarted` with the reason.

`WalOptions` starts from `new(segment_bytes)`: no preallocation, and a lock on `WAL_LOCK`, the file
`wal.lock`. `with_preallocate` and `with_lock_file` change one field each. `SharedOptions` is built
with `new(max_batch, queue)`. Both structs, `TornTail`, `WalError`, `SharedError`, and `Reject` are
`non_exhaustive`, so a `match` on an error needs a `_` arm.

## Errors

`WalError`:

- `Io`: a file operation failed. It names the operation (`op`, such as "open", "sync", or
  "remove") and the `path`, a file or a directory, and has the `io::Error` as its source.
- `Corrupt`: damage that is not a torn tail, with the file, the byte, and the reason.
- `SeqGap`: the record at a place in a file is not the one that belongs there.
- `Hole`: a segment is gone from the middle of the log, or one there ends early. It names the
  missing record and the segment before it.
- `Missing`: the log starts after the record, or has no segment.
- `TailNotCut`: the log ends in a torn tail. Recover it before you reopen it.
- `Poisoned`: an earlier failure stopped the writer.
- `InUse`: the lock file it names is held, `WAL_LOCK` by a writer, or `TRIM_LOCK` by a prune or a
  cut.
- `NotEmpty`, `NextSeqMismatch`, `BelowHead`, `AfterEnd`, `RecordTooLarge`, and `SeqsExhausted`:
  the call asks for what the log cannot do.

The rest:

- `prune_before(dir, keep_from)` removes the segments whose records are all below `keep_from`.
- `Wal::truncate_after(seq)` drops every record after `seq`.
- `FrameCursor` reads committed frames beside a live writer, up to the `Position` it is shown.
  `check_frames` checks such a run of frames somewhere else.

## Limits

- One writer. `Wal` locks `WAL_LOCK` in the log's directory while it lives. When
  `WalOptions::lock_file` is `None`, the caller keeps a second writer out.
- A process that the application starts holds the log's locks too for an instant, until it execs, so
  a log that is closed and opened again just then can fail with `InUse`: repeat the call.
- `Scan::settle` takes no lock. Never call it while a `Wal` is open on the same log.
- Ancestors of the log directory that were there before `create` or `open` are the caller's, also
  those that an earlier `create` made and a crash left unsynced: make the parents first and fsync
  them, or remove a directory that a crashed `create` left.
- For a log directory that is a symbolic link, the parent of the link is fsynced, not that of its
  target.
- The caller need not serialise `prune_before` and `truncate_after`, in any thread or process. A
  prune may also run beside a writer that appends and commits. No reader may use the log during a
  cut. The two lock each other out with `TRIM_LOCK`, the file
  `wal.trim.lock` in the log's directory, whatever `WalOptions::lock_file` says, and do not wait:
  one of them gets `WalError::InUse`. Nothing was removed; repeat the call. `Wal` makes the file
  when it creates or opens a log, so a prune on a full disk needs no new file. It holds the lock
  for a moment to do so, and a prune just then gets `InUse` too.
- Seqs are contiguous and start at 1. The log assigns them, and a caller cannot leave one out.
- No lookup by key, and no index: a read starts at a segment and goes on from there.
- A frame does not hold its seq. The log checks that each segment starts where the one before it
  ended, but it cannot tell that a file was swapped for another with valid frames. A caller that
  needs that stores the seq in its payload, and compares the two in the check function that
  `scan`, `Wal::open_with`, `FrameCursor::read`, and `check_frames` take. It returns
  `Reject::SeqGap` or `Reject::Corrupt`.
- If the payload of the very last record is damaged after its commit, it looks like a torn tail
  and is cut without an error.
- A payload is at most `u32::MAX` bytes. `scan` reads one whole segment into memory at a time.

### Preallocation

`WalOptions::preallocate` is off by default; turn it on with `with_preallocate(true)`. It extends
each segment to `segment_bytes` when the segment is made, so a commit inside that space does not
change the file's length.

- While a segment is open, its file is longer than its data. A reader goes by `Wal::position`,
  never by the file's length.
- End the writer with `Wal::close`, which cuts the rest off. After `WriterHandle::close`, call it
  on the `Wal` that comes back. If a log was not closed and its last segment has reserved zeros
  behind the data, `Wal::open` refuses it with `TailNotCut`. A last segment that is full has none,
  so that log opens. With `preallocate` off, `Wal::open` and `scan` refuse part of a frame before
  the zeros as `Corrupt`, unless its header is whole and its payload reaches the end of the file,
  or the file ends inside its header.
- After a crash recover with `scan_reserved(..)?.settle()?` instead of `scan`. Its rule also cuts
  a damaged last record that only zeros follow, even if that record was committed.
- On Linux it needs a file system with `fallocate`. That code has run in this crate's tests on
  Linux, and has never been benchmarked there. On one Mac it made some batch sizes faster and left
  others as they were; `examples/wal_bench.rs` measures both ways. Measure on the target system.

## Testing

`Store` names every file operation of the log. `FsStore` is a directory. `MemStore` keeps the
files in memory and can fail a sync or cut the power, from any thread, so a test can crash a log
at will:

```rust
use orlog::{accept, scan_in, MemStore, Wal, WalOptions};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store = MemStore::new();
    let mut wal = Wal::create_in(store.clone(), WalOptions::new(1024))?;
    wal.append(b"kept")?;
    wal.commit()?;

    store.fail_next_sync();
    wal.append(b"lost")?;
    assert!(wal.commit().is_err());
    assert!(wal.is_poisoned());
    drop(wal);

    store.power_loss();
    let found = scan_in(&store, 0, accept)?;
    assert_eq!(found.last_seq, 1);
    assert_eq!(found.settle()?, None); // No torn tail to cut.
    Ok(())
}
```

The `disk-model` feature is for tests too: it models what a power loss keeps of real files, for
the thread the test runs on.

`cargo test --release` runs the crate's tests, the examples on this page among them. They have
been run on macOS and on Linux (aarch64, in a container).

## Licence

Apache-2.0.
