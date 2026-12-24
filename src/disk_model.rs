//! A model of what a power loss keeps, for tests. Every fsync goes through `disk`, which
//! reports here in test builds and with the `disk-model` feature. Each file (by inode, so the
//! record follows a rename) keeps only the length its last successful fsync made durable,
//! minus the ranges a failed fsync lost. A file removed through `disk::remove` comes back unless
//! its directory was fsynced after that, and a directory that `FsStore` made is gone, with all in
//! it, unless its parent was fsynced after that. Any other change to a directory is durable at
//! once.

use std::{
	cell::{Cell, RefCell},
	collections::{BTreeMap, BTreeSet},
	fs::{self, File, Metadata, OpenOptions},
	io,
	ops::Range,
	os::unix::fs::{FileExt, MetadataExt},
	path::{Path, PathBuf},
};

#[derive(Default)]
struct Durable {
	/// The length the last successful fsync made durable.
	len: u64,
	/// Byte ranges a failed fsync lost for good.
	lost: Vec<Range<u64>>,
}

thread_local! {
	/// Keyed by `(dev, ino)`. Each test runs on its own thread.
	static FILES: RefCell<BTreeMap<(u64, u64), Durable>> = RefCell::default();
	/// Removed files whose directory was not fsynced since, with their durable bytes.
	static UNLINKED: RefCell<BTreeMap<PathBuf, Vec<u8>>> = RefCell::default();
	/// Directories made whose parent was not fsynced since.
	static MADE: RefCell<BTreeSet<PathBuf>> = RefCell::default();
	static FAIL_NEXT_SYNC: Cell<bool> = const { Cell::new(false) };
	/// Fsyncs left until the one that fails, itself included; 0 when none does.
	static FAIL_SYNC_IN: Cell<u32> = const { Cell::new(0) };
	static MODEL_ONLY: Cell<bool> = const { Cell::new(false) };
}

fn id(meta: &Metadata) -> (u64, u64) {
	(meta.dev(), meta.ino())
}

/// Makes the next fsync of a file fail the way Linux fails one: the kernel marks the pages it
/// could not write clean and keeps them cached, so reads still return those bytes, but no later
/// fsync of the same file writes them. Fsyncs of a directory pass and do not use it up.
pub fn fail_next_sync() {
	FAIL_NEXT_SYNC.set(true);
}

/// Makes the `n`-th fsync from now fail (1 is the next one, 0 is none), and only that one.
/// Unlike `fail_next_sync` it counts the fsyncs of directories too: a failed one leaves the
/// files removed since the last good one to come back at a power loss.
pub fn fail_nth_sync(n: u32) {
	FAIL_SYNC_IN.set(n);
}

/// Counts one fsync, and says whether it is the one `fail_nth_sync` picked.
fn nth_sync_fails() -> bool {
	let left = FAIL_SYNC_IN.get();
	FAIL_SYNC_IN.set(left.saturating_sub(1));
	left == 1
}

fn injected() -> io::Error {
	io::Error::other("injected fsync failure")
}

/// Takes back `fail_next_sync` and `fail_nth_sync`, for work that turned out not to fsync.
pub fn cancel_failure() {
	FAIL_NEXT_SYNC.set(false);
	FAIL_SYNC_IN.set(0);
}

/// With `true`, no fsync on this thread reaches the disk: only the model counts. For tests that
/// cut the power only through `power_loss` and fsync too often to wait for a real disk.
pub fn model_only(only: bool) {
	MODEL_ONLY.set(only);
}

/// Runs `sync` on `file` unless `model_only` is set.
pub(super) fn on_disk(file: &File, sync: fn(&File) -> io::Result<()>) -> io::Result<()> {
	if MODEL_ONLY.get() {
		return Ok(());
	}
	sync(file)
}

/// Runs `sync` on `file` and records the length it made durable.
pub(super) fn sync(file: &File, sync: fn(&File) -> io::Result<()>) -> io::Result<()> {
	let meta = file.metadata()?;
	let nth = nth_sync_fails();
	if FAIL_NEXT_SYNC.replace(false) || nth {
		FILES.with_borrow_mut(|files| {
			let durable = files.entry(id(&meta)).or_default();
			let lost = durable.len..meta.len();
			durable.lost.push(lost);
		});
		return Err(injected());
	}
	on_disk(file, sync)?;
	FILES.with_borrow_mut(|files| files.entry(id(&meta)).or_default().len = meta.len());
	Ok(())
}

/// Forgets the file at `path`, which is about to be unlinked: a new file may reuse its inode.
pub fn forget(path: &Path) {
	if let Ok(meta) = fs::metadata(path) {
		FILES.with_borrow_mut(|files| files.remove(&id(&meta)));
	}
}

/// What `disk::remove` does before it unlinks `path`.
pub(super) fn unlink(path: &Path) {
	let durable = fs::metadata(path).ok().and_then(|meta| {
		let len = FILES.with_borrow(|files| files.get(&id(&meta)).map(|durable| durable.len))?;
		let mut bytes = fs::read(path).ok()?;
		bytes.truncate(len as usize);
		Some(bytes)
	});
	if let Some(bytes) = durable {
		UNLINKED.with_borrow_mut(|files| files.insert(path.to_path_buf(), bytes));
	}
	forget(path);
}

/// What `disk::create_dir_all` does for each directory it made.
pub(super) fn dir_made(dir: &Path) {
	MADE.with_borrow_mut(|made| made.insert(dir.to_path_buf()));
}

/// Removes each directory that a power loss takes from `dir` or from the path to it.
fn lose_new_dirs(dir: &Path) {
	let lost = MADE.with_borrow_mut(|made| {
		let near = |path: &PathBuf| dir.starts_with(path) || path.starts_with(dir);
		made.extract_if(.., near).collect::<Vec<_>>()
	});
	// A parent comes before what is in it.
	for path in lost {
		UNLINKED.with_borrow_mut(|files| files.retain(|file, _| !file.starts_with(&path)));
		if path.exists() {
			forget_all(&path);
			fs::remove_dir_all(&path).unwrap();
		}
	}
}

/// `forget` for every file in `dir` and below it.
fn forget_all(dir: &Path) {
	for entry in fs::read_dir(dir).unwrap() {
		let path = entry.unwrap().path();
		if path.is_dir() {
			forget_all(&path);
		} else {
			forget(&path);
		}
	}
}

/// What `disk::sync_dir` does before it fsyncs `dir`.
pub(super) fn dir_synced(dir: &Path) -> io::Result<()> {
	if nth_sync_fails() {
		return Err(injected());
	}
	UNLINKED.with_borrow_mut(|files| files.retain(|path, _| path.parent() != Some(dir)));
	MADE.with_borrow_mut(|made| made.retain(|path| super::disk::parent_of(path) != dir));
	Ok(())
}

/// What a power loss leaves of the bytes written to a file after its last successful fsync.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
	/// None of them came through.
	Gone,
	/// So many of them came through, from the first on.
	Torn(u64),
	/// The file grew by so many bytes, but what was in them did not come through.
	Zeros(u64),
	/// All of them came through but the first so many, which read as zeros, an unwritten gap:
	/// writeback brought a later page to the disk and not an earlier one.
	Gap(u64),
}

/// Cuts every file in `dir` back to what reached the disk, as a power loss would: a range a
/// failed fsync lost reads as zeros, and bytes after the last successful fsync are gone. A
/// file that was never fsynced loses every byte.
pub fn power_loss(dir: &Path) {
	power_loss_with(dir, |_| Tail::Gone);
}

/// The same, where `tail` says what is left of so many bytes that were not fsynced. A file with a
/// failed fsync is always cut: nobody can say what comes after the lost range.
pub fn power_loss_with(dir: &Path, mut tail: impl FnMut(u64) -> Tail) {
	lose_new_dirs(dir);
	if !dir.exists() {
		return;
	}
	for entry in fs::read_dir(dir).unwrap() {
		let path = entry.unwrap().path();
		let meta = fs::metadata(&path).unwrap();
		if !meta.is_file() {
			continue;
		}
		let (len, lost) = FILES.with_borrow(|files| {
			files.get(&id(&meta)).map_or((0, Vec::new()), |durable| {
				(durable.len, durable.lost.clone())
			})
		});
		let file = OpenOptions::new().write(true).open(&path).unwrap();
		let unsynced = meta.len().saturating_sub(len);
		let left = if lost.is_empty() && unsynced > 0 {
			tail(unsynced)
		} else {
			Tail::Gone
		};
		for range in lost {
			let end = range.end.min(meta.len());
			if range.start < end {
				let zeros = vec![0; (end - range.start) as usize];
				file.write_all_at(&zeros, range.start).unwrap();
			}
		}
		let end = match left {
			Tail::Gone => len,
			Tail::Torn(bytes) | Tail::Zeros(bytes) => len + bytes.min(unsynced),
			Tail::Gap(_) => len + unsynced,
		};
		match left {
			Tail::Torn(_) => {}
			Tail::Gap(bytes) => {
				let zeros = vec![0; bytes.min(unsynced) as usize];
				file.write_all_at(&zeros, len).unwrap();
			}
			Tail::Gone | Tail::Zeros(_) => file.set_len(len).unwrap(),
		}
		file.set_len(end).unwrap();
		// What is left is on the disk now.
		FILES.with_borrow_mut(|files| files.entry(id(&meta)).or_default().len = end);
	}
	let back = UNLINKED.with_borrow_mut(|files| {
		let in_dir = |path: &PathBuf, _: &mut Vec<u8>| path.parent() == Some(dir);
		files.extract_if(.., in_dir).collect::<Vec<_>>()
	});
	for (path, bytes) in back {
		if !path.exists() {
			fs::write(&path, &bytes).unwrap();
			// It was on the disk all along, so the next power loss keeps it too.
			let meta = fs::metadata(&path).unwrap();
			let durable = Durable {
				len: bytes.len() as u64,
				lost: Vec::new(),
			};
			FILES.with_borrow_mut(|files| files.insert(id(&meta), durable));
		}
	}
}
