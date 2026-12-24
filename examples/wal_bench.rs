//! Throughput of `Wal<FsStore>` through its public API: group commit at several batch sizes, one
//! large commit, and replay.
//!
//! `cargo run --release --example wal_bench -- [--preallocate] [--runs N]`

use orlog::{accept, scan, Wal, WalOptions};
use std::{
	env,
	path::Path,
	time::{Duration, Instant},
};

const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const PAYLOAD_LEN: usize = 77;
const DEFAULT_RUNS: usize = 5;

/// `(name, records, records per commit)`.
const APPEND_CASES: [(&str, u64, usize); 3] = [
	("batch-1", 300, 1),
	("batch-64", 12_800, 64),
	("batch-1024", 204_800, 1_024),
];
const BULK_RECORDS: u64 = 1_000_000;

type Payload = [u8; PAYLOAD_LEN];

fn payload(seq: u64) -> Payload {
	let mut payload = [seq as u8; PAYLOAD_LEN];
	payload[..8].copy_from_slice(&seq.to_le_bytes());
	payload
}

fn payloads(count: u64) -> Vec<Payload> {
	(1..=count).map(payload).collect()
}

/// Writes `payloads` to a new log in `dir`, committing every `batch` of them. The time does not
/// include `close`.
fn write(dir: &Path, payloads: &[Payload], batch: usize, preallocate: bool) -> Duration {
	let options = WalOptions::new(SEGMENT_BYTES)
		.with_preallocate(preallocate)
		.with_lock_file(None);
	let mut wal = Wal::create(dir, options).expect("create the log");
	let start = Instant::now();
	for chunk in payloads.chunks(batch) {
		for payload in chunk {
			wal.append(payload).expect("append a record");
		}
		wal.commit().expect("commit the batch");
	}
	let elapsed = start.elapsed();
	wal.close().expect("close the log");
	elapsed
}

fn replay(dir: &Path) -> Duration {
	let start = Instant::now();
	let scan = scan(dir, 0, accept).expect("read the log");
	let elapsed = start.elapsed();
	assert_eq!(scan.last_seq, BULK_RECORDS, "replayed records");
	elapsed
}

fn median(mut times: Vec<Duration>) -> Duration {
	times.sort_unstable();
	let middle = times.len() / 2;
	if times.len().is_multiple_of(2) {
		(times[middle - 1] + times[middle]) / 2
	} else {
		times[middle]
	}
}

fn report(case: &str, count: u64, times: Vec<Duration>) {
	let seconds = median(times).as_secs_f64();
	println!("{case} | {seconds:.4} | {:.0}", count as f64 / seconds);
}

/// Whether to preallocate, and the number of runs.
fn from_args() -> (bool, usize) {
	const USAGE: &str = "usage: wal_bench [--preallocate] [--runs N], with N at least 1";
	let mut args = env::args().skip(1);
	let (mut preallocate, mut runs) = (false, DEFAULT_RUNS);
	while let Some(arg) = args.next() {
		match arg.as_str() {
			"--preallocate" => preallocate = true,
			"--runs" => {
				let value = args.next().and_then(|value| value.parse().ok());
				runs = value.filter(|runs| *runs > 0).expect(USAGE);
			}
			_ => panic!("{USAGE}"),
		}
	}
	(preallocate, runs)
}

fn main() {
	let (preallocate, runs) = from_args();
	println!("case | median seconds | records per second");
	for (name, count, batch) in APPEND_CASES {
		let input = payloads(count);
		let times = (0..runs)
			.map(|_| {
				let dir = tempfile::tempdir().expect("create a temporary directory");
				write(dir.path(), &input, batch, preallocate)
			})
			.collect();
		report(name, count, times);
	}

	let input = payloads(BULK_RECORDS);
	let (bulk, replayed) = (0..runs)
		.map(|_| {
			let dir = tempfile::tempdir().expect("create a temporary directory");
			let written = write(dir.path(), &input, input.len(), preallocate);
			(written, replay(dir.path()))
		})
		.unzip();
	report("bulk-1m", BULK_RECORDS, bulk);
	report("replay-1m", BULK_RECORDS, replayed);
}
