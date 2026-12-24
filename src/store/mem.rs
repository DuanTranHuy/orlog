//! Files in memory, with a model of what a power loss keeps. `disk_model` does the same for real
//! files, but only for the thread it runs on.

use super::{Store, StoreFile};
use crate::WalError;
use std::{
	collections::{BTreeMap, BTreeSet},
	fmt,
	io::{self, Write},
	mem,
	ops::Range,
	path::{Path, PathBuf},
	sync::{Arc, Mutex, MutexGuard, PoisonError},
};

/// Files in memory, for tests that crash a log, on any thread. Clones share the files.
///
/// Each file has the bytes a reader sees and the bytes that are durable; a sync copies the first
/// to the second. A file's name is durable apart from its bytes: a power loss drops a file made by
/// `create_new`, synced bytes and all, and brings back a removed one, unless a `sync_dir` followed.
/// All that `replace` does is durable at once.
#[derive(Clone, Default)]
pub struct MemStore {
	state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
	files: BTreeMap<String, Content>,
	/// The durable bytes of the files with a durable name removed since the last `sync_dir`.
	removed: BTreeMap<String, Vec<u8>>,
	locks: BTreeSet<String>,
	fail_next_sync: bool,
	/// Counts the files ever made, to tell two of the same name apart.
	made: u64,
	/// Counts the power losses.
	boot: u64,
}

/// One file.
struct Content {
	id: u64,
	/// Whether its name is durable.
	named: bool,
	live: Vec<u8>,
	durable: Vec<u8>,
	/// What failed syncs lost for good. A later sync leaves there what the disk has: the durable
	/// bytes, or zeros past their end.
	lost: Vec<Range<usize>>,
}

impl Content {
	/// Writes `bytes` at `offset`. Without one they go to the end.
	fn write(&mut self, offset: Option<usize>, bytes: &[u8]) {
		let start = offset.unwrap_or(self.live.len());
		let end = start + bytes.len();
		if self.live.len() < end {
			self.live.resize(end, 0);
		}
		self.live[start..end].copy_from_slice(bytes);
	}

	fn sync(&mut self) {
		let mut synced = self.live.clone();
		for at in self.lost.iter().cloned().flatten() {
			if let Some(byte) = synced.get_mut(at) {
				*byte = self.durable.get(at).copied().unwrap_or(0);
			}
		}
		self.durable = synced;
	}

	/// Where a byte within the durable length was overwritten since the last sync.
	fn overwritten(&self) -> Vec<usize> {
		let pairs = self.durable.iter().zip(&self.live).enumerate();
		pairs
			.filter(|(_, (a, b))| a != b)
			.map(|(at, _)| at)
			.collect()
	}

	fn fail_sync(&mut self) {
		let overwritten = self.overwritten().into_iter().map(|at| at..at + 1);
		self.lost.extend(overwritten);
		// Also when empty: it marks the file as one with a failed sync.
		self.lost.push(self.durable.len()..self.live.len());
	}

	/// Leaves the durable bytes and up to `extra` of those written since: first the overwritten
	/// ones, then the appended ones, each in order. A byte that was written with its durable value
	/// does not count. A cut that was not synced is undone. What is left is durable from then on.
	fn cut_power(&mut self, extra: u64) {
		if self.lost.is_empty() {
			let extra = usize::try_from(extra).unwrap_or(usize::MAX);
			let overwritten = self.overwritten();
			let kept = extra.min(overwritten.len());
			for at in &overwritten[..kept] {
				self.durable[*at] = self.live[*at];
			}
			let appended = self.live.iter().skip(self.durable.len());
			self.durable.extend(appended.take(extra - kept));
		}
		self.live.clone_from(&self.durable);
		self.lost.clear();
	}
}

impl State {
	/// Makes `bytes` the durable content of a new file, whose name is durable if `named`.
	fn put(&mut self, name: &str, bytes: Vec<u8>, named: bool) -> u64 {
		self.made += 1;
		let file = Content {
			id: self.made,
			named,
			live: bytes.clone(),
			durable: bytes,
			lost: Vec::new(),
		};
		self.files.insert(name.to_owned(), file);
		self.made
	}

	fn get(&self, name: &str) -> io::Result<&Content> {
		self.files.get(name).ok_or_else(not_found)
	}

	/// Whether this sync is the one that `fail_next_sync` picked.
	fn sync_fails(&mut self) -> bool {
		mem::take(&mut self.fail_next_sync)
	}
}

fn not_found() -> io::Error {
	io::ErrorKind::NotFound.into()
}

/// A file's length or offset as an index.
fn in_memory(at: u64) -> io::Result<usize> {
	usize::try_from(at).map_err(io::Error::other)
}

fn injected() -> io::Error {
	io::Error::other("injected sync failure")
}

impl MemStore {
	/// A store without files, which shares nothing with any other.
	pub fn new() -> Self {
		Self::default()
	}

	/// Makes the next sync of a file or of the directory fail, and only that one. The bytes a
	/// failed file sync should have made durable stay readable but never become durable, as on
	/// Linux: after a later sync of the same file, a power loss leaves there the bytes that were
	/// durable before, or zeros. A `replace` syncs too: it fails and leaves the old file.
	pub fn fail_next_sync(&self) {
		self.state().fail_next_sync = true;
	}

	/// Cuts the power: each file goes back to its durable bytes. Without a `sync_dir` since, a file
	/// made by `create_new` is gone, whatever was synced in it, and a removed file comes back, also
	/// in place of such a new one. A file opened before fails every later write and sync, since the
	/// process that held it is gone. A lock is held until it is dropped all the same.
	pub fn power_loss(&self) {
		self.power_loss_keeping(0);
	}

	/// `power_loss`, but each file also keeps up to `extra` of the bytes written after its last
	/// sync. First come those that changed a byte within the length of that sync, in the order of
	/// their place in the file, and the rest of that length stays as it was synced; then those
	/// behind that length, from the first on. A file with a failed sync keeps none of them.
	pub fn power_loss_keeping(&self, extra: u64) {
		let mut state = self.state();
		state.boot += 1;
		state.files.retain(|_, file| file.named);
		for file in state.files.values_mut() {
			file.cut_power(extra);
		}
		for (name, bytes) in mem::take(&mut state.removed) {
			if !state.files.contains_key(&name) {
				state.put(&name, bytes, true);
			}
		}
	}

	/// What a reader of `name` sees now, or `None` without such a file.
	pub fn bytes(&self, name: &str) -> Option<Vec<u8>> {
		self.read(name).ok()
	}

	/// No call panics halfway through a change, so the state of a poisoned mutex is whole.
	fn state(&self) -> MutexGuard<'_, State> {
		self.state.lock().unwrap_or_else(PoisonError::into_inner)
	}

	fn handle(&self, name: &str, id: u64, boot: u64, offset: Option<usize>) -> MemFile {
		MemFile {
			store: self.clone(),
			name: name.to_owned(),
			id,
			boot,
			offset,
		}
	}
}

impl fmt::Debug for MemStore {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("MemStore").finish_non_exhaustive()
	}
}

/// A file of a `MemStore`, open for writing.
pub struct MemFile {
	store: MemStore,
	name: String,
	id: u64,
	boot: u64,
	/// Where the next write goes, or `None` for the end of the file.
	offset: Option<usize>,
}

/// Without the bytes of the file.
impl fmt::Debug for MemFile {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("MemFile")
			.field("name", &self.name)
			.field("offset", &self.offset)
			.finish_non_exhaustive()
	}
}

impl MemFile {
	/// Runs `change` on the file. Once the file was removed or replaced nobody can read what a
	/// handle to it does, so `change` is left out.
	fn with(&self, state: &mut State, change: impl FnOnce(&mut Content)) {
		let file = state.files.get_mut(&self.name);
		if let Some(file) = file.filter(|file| file.id == self.id) {
			change(file);
		}
	}

	/// The store's state, unless the power was cut since the file was opened.
	fn state(&self) -> io::Result<MutexGuard<'_, State>> {
		let state = self.store.state();
		if state.boot != self.boot {
			return Err(io::Error::other(
				"the power was cut since the file was opened",
			));
		}
		Ok(state)
	}
}

impl Write for MemFile {
	fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
		let mut state = self.state()?;
		self.with(&mut state, |file| file.write(self.offset, bytes));
		drop(state);
		self.offset = self.offset.map(|offset| offset + bytes.len());
		Ok(bytes.len())
	}

	fn flush(&mut self) -> io::Result<()> {
		Ok(())
	}
}

impl StoreFile for MemFile {
	fn sync_data(&self) -> io::Result<()> {
		let mut state = self.state()?;
		if state.sync_fails() {
			self.with(&mut state, Content::fail_sync);
			return Err(injected());
		}
		self.with(&mut state, Content::sync);
		Ok(())
	}

	fn sync_all(&self) -> io::Result<()> {
		self.sync_data()
	}

	fn allocate(&self, len: u64) -> io::Result<()> {
		let len = in_memory(len)?;
		let mut state = self.state()?;
		self.with(&mut state, |file| {
			file.live.resize(file.live.len().max(len), 0);
		});
		Ok(())
	}

	fn set_len(&self, len: u64) -> io::Result<()> {
		let len = in_memory(len)?;
		let mut state = self.state()?;
		self.with(&mut state, |file| file.live.resize(len, 0));
		Ok(())
	}
}

/// A held lock of a `MemStore`.
pub struct MemLock {
	store: MemStore,
	name: String,
}

impl fmt::Debug for MemLock {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("MemLock")
			.field("name", &self.name)
			.finish_non_exhaustive()
	}
}

impl Drop for MemLock {
	fn drop(&mut self) {
		self.store.state().locks.remove(&self.name);
	}
}

impl Store for MemStore {
	type File = MemFile;
	type Reader = io::Cursor<Vec<u8>>;
	type Lock = MemLock;

	/// `mem:/{name}`, which is on no disk.
	fn path(&self, name: &str) -> PathBuf {
		Path::new("mem:").join(name)
	}

	/// The directory is always there, and durable from the start.
	fn create_dir(&self) -> io::Result<()> {
		Ok(())
	}

	fn names(&self) -> io::Result<Vec<String>> {
		Ok(self.state().files.keys().cloned().collect())
	}

	fn create_new(&self, name: &str) -> io::Result<MemFile> {
		let mut state = self.state();
		if state.files.contains_key(name) {
			return Err(io::ErrorKind::AlreadyExists.into());
		}
		let id = state.put(name, Vec::new(), false);
		Ok(self.handle(name, id, state.boot, None))
	}

	fn open_append(&self, name: &str) -> io::Result<MemFile> {
		let state = self.state();
		Ok(self.handle(name, state.get(name)?.id, state.boot, None))
	}

	fn open_at(&self, name: &str, offset: u64) -> io::Result<MemFile> {
		let offset = in_memory(offset)?;
		let state = self.state();
		Ok(self.handle(name, state.get(name)?.id, state.boot, Some(offset)))
	}

	/// The reader sees the bytes the file has now, and none that come later.
	fn open_read(&self, name: &str) -> io::Result<io::Cursor<Vec<u8>>> {
		self.read(name).map(io::Cursor::new)
	}

	fn read(&self, name: &str) -> io::Result<Vec<u8>> {
		Ok(self.state().get(name)?.live.clone())
	}

	fn len(&self, name: &str) -> io::Result<u64> {
		Ok(self.state().get(name)?.live.len() as u64)
	}

	fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
		let mut state = self.state();
		if state.sync_fails() {
			return Err(injected());
		}
		state.put(name, bytes.to_vec(), true);
		Ok(())
	}

	fn remove(&self, name: &str) -> io::Result<()> {
		let mut state = self.state();
		let file = state.files.remove(name).ok_or_else(not_found)?;
		// Without a durable name the disk never had it, but may still have an older one.
		if file.named {
			state.removed.insert(name.to_owned(), file.durable);
		}
		Ok(())
	}

	fn sync_dir(&self) -> io::Result<()> {
		let mut state = self.state();
		if state.sync_fails() {
			return Err(injected());
		}
		state.removed.clear();
		for file in state.files.values_mut() {
			file.named = true;
		}
		Ok(())
	}

	/// A lock makes no file.
	fn lock(&self, name: &str) -> Result<MemLock, WalError> {
		if !self.state().locks.insert(name.to_owned()) {
			return Err(WalError::InUse(self.path(name)));
		}
		Ok(MemLock {
			store: self.clone(),
			name: name.to_owned(),
		})
	}
}
