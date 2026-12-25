//! Opens the log in `target/first-log`, prints what is in it, and adds two records. Run it more than
//! once: `cargo run --example first_log`.

use orlog::{accept, scan, Wal, WalError, WalOptions};
use std::path::Path;

const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

fn main() -> Result<(), WalError> {
	let dir = Path::new("target/first-log");
	let mut wal = open(dir)?;

	let first = wal.append(b"hello")?;
	let last = wal.append(b"world")?;
	wal.commit()?;
	println!("saved records {first} and {last}");

	wal.close()
}

/// Recovers the log in `dir`, or starts one.
fn open(dir: &Path) -> Result<Wal, WalError> {
	let options = WalOptions::new(SEGMENT_BYTES);
	if !dir.exists() {
		return Wal::create(dir, options);
	}
	let found = scan(dir, 0, |seq, payload| {
		println!("record {seq}: {}", String::from_utf8_lossy(payload));
		accept(seq, payload)
	})?;
	let next_seq = found.last_seq + 1;
	if let Some(tail) = found.settle()? {
		println!("cut {} half-written bytes", tail.discarded);
	}
	Wal::open(dir, options, next_seq)
}
