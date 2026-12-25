<p align="center">
  <img src="https://raw.githubusercontent.com/DuanTranHuy/orlog/main/docs/assets/logo.svg" alt="orlog" width="280">
</p>

# orlog

[![Build Status](https://github.com/DuanTranHuy/orlog/actions/workflows/ci.yml/badge.svg)](https://github.com/DuanTranHuy/orlog/actions)
[![crates.io](https://img.shields.io/crates/v/orlog.svg)](https://crates.io/crates/orlog)
[![Documentation](https://docs.rs/orlog/badge.svg)](https://docs.rs/orlog)

This crate is a write-ahead log. You give it records, it saves them to disk in order, and after a
crash it gives them back in the same order.

A record is any bytes you like. The log numbers them from 1 and never looks inside.

The name is Old Norse *ørlǫg*, fate: what has been laid down.

## [Change log](https://github.com/DuanTranHuy/orlog/blob/main/CHANGELOG.md)

## Features

- **Durable:** once `commit` returns, the records are synced to disk.
- **Group commit:** one sync covers as many records as you like.
- **Strict recovery:** a record that a crash left half-written is cut and reported. Any other
  damage is an error, never skipped.
- **Many threads:** `SharedWal` takes records from any thread and syncs them together.
- **Follow along:** `FrameCursor` reads the log while it is being written.
- **Trim:** drop old records from the start, or cut the log back to an earlier record.
- **Testing:** an in-memory log that can fail a sync or lose power when your test says so.
- **Speed:** about 200,000 records per second when each sync covers 1,024 records of 77 bytes, and
  about 220 when each record gets its own sync. Measured with `examples/wal_bench.rs` on an Apple
  M2 Max.
- No `unsafe` code and no async.

It runs on Linux and macOS, not on Windows, and needs Rust 1.91 or later.

## Usage

Add it to your project:

```sh
cargo add orlog
```

Then recover the log, and write to it:

```rust,no_run
use orlog::{accept, scan, Wal, WalError, WalOptions};
use std::path::Path;

fn main() -> Result<(), WalError> {
    let dir = Path::new("my-log");
    let options = WalOptions::new(64 * 1024 * 1024); // Start a new file every 64 MiB.

    let mut wal = if dir.exists() {
        let found = scan(dir, 0, |seq, payload| {
            println!("record {seq}: {payload:?}");
            accept(seq, payload)
        })?;
        let next_seq = found.last_seq + 1;
        if let Some(tail) = found.settle()? {
            eprintln!("cut {} half-written bytes", tail.discarded);
        }
        Wal::open(dir, options, next_seq)?
    } else {
        Wal::create(dir, options)?
    };

    wal.append(b"first")?;
    wal.append(b"second")?;
    wal.commit()?; // Both records are on disk now.
    wal.close()
}
```

To try it, run this a few times and watch the log grow:

```sh
git clone https://github.com/DuanTranHuy/orlog
cd orlog
cargo run --example first_log
```

## Before you use it for real data

- **Answer the user only after `commit`.** `append` alone does not save anything for sure.
- **Act on recovered records only after `settle` returns.** Until then the last ones may not be on
  disk.
- **Check that nothing is missing.** If you already hold records up to some number, compare it with
  `last_seq`. A log that ends earlier has lost records, and `scan` does not call that an error.
- **After a failed write, recover and open the log again.** The writer stops for good at the first
  one.
- **One writer at a time.** A lock file keeps a second one out.

The [documentation](https://docs.rs/orlog) covers restarts, damage, threads, and limits. The bytes on
disk are described in
[ON_DISK_FORMAT.md](https://github.com/DuanTranHuy/orlog/blob/main/docs/ON_DISK_FORMAT.md).

## License

Licensed under the [Apache License, Version 2.0](https://github.com/DuanTranHuy/orlog/blob/main/LICENSE).
