//! Durable file operations. Every fsync of a log in an `FsStore` goes through here, so tests can
//! model what a power loss keeps (`disk_model`). A caller that keeps other files beside a log can
//! use them too, and gets the same model.

use std::{
	fs::{self, File},
	io::{self, Write},
	path::{Path, PathBuf},
};

/// The directory that holds the entry of `dir`: `.` for a relative path of one part.
pub(super) fn parent_of(dir: &Path) -> PathBuf {
	match (dir.file_name(), dir.parent()) {
		(Some(_), Some(parent)) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
		(Some(_), _) => PathBuf::from("."),
		// `.`, `..`, or the root: only the file system knows what holds it.
		(None, _) => dir.join(".."),
	}
}

/// What `create_dir_all` could not do, and to which directory.
#[derive(Debug, thiserror::Error)]
#[error("{op} {path:?}: {source}")]
pub(super) struct DirError {
	/// One of the words `WalError::Io` lists.
	pub(super) op: &'static str,
	pub(super) path: PathBuf,
	pub(super) source: io::Error,
}

/// The error of `op` on `path`, as an `io::Error` of the same kind that holds a `DirError`.
fn dir_error(op: &'static str, path: &Path, source: io::Error) -> io::Error {
	let path = path.to_path_buf();
	io::Error::new(source.kind(), DirError { op, path, source })
}

/// Makes `dir`, with its parents, unless it is there, and makes its entry durable: a directory
/// survives a crash only once its parent is fsynced. The missing directories are made one at a
/// time, the outermost first, and the parent of each is fsynced before the next is made. The
/// parent of `dir` is fsynced also when `dir` was there, since it may be there without that.
///
/// On an error the directories this call made are removed, as far as that goes, so that another
/// call makes and syncs them again. The error holds a `DirError`.
pub(super) fn create_dir_all(dir: &Path) -> io::Result<()> {
	let missing = missing_dirs(dir)?;
	let mut made = Vec::new();
	let done = missing
		.iter()
		.try_for_each(|path| {
			make_dir(path)?;
			made.push(*path);
			#[cfg(all(unix, any(test, feature = "disk-model")))]
			super::disk_model::dir_made(path);
			sync_parent(path)
		})
		.and_then(|()| {
			if missing.last() == Some(&dir) {
				return Ok(());
			}
			// It was there, or it is the `..` of a directory made above. This fails if it is a file.
			make_dir(dir)?;
			sync_parent(dir)
		});
	if done.is_err() {
		// `made` may hold a directory that another process made after `missing_dirs` looked: it
		// counts as ours and is removed if it is empty, since nobody may have synced it. That
		// process then sees `NotFound`.
		for path in made.iter().rev() {
			// The first error is the one to report.
			let _ = fs::remove_dir(path);
		}
	}
	done
}

/// The directories to make for `dir`, itself included, the outermost first. A path that ends in
/// `..` is none of them: it is there once the directory before it is.
fn missing_dirs(dir: &Path) -> io::Result<Vec<&Path>> {
	let mut missing = Vec::new();
	for path in dir
		.ancestors()
		.take_while(|path| !path.as_os_str().is_empty())
	{
		let there = path
			.try_exists()
			.map_err(|source| dir_error("stat", path, source))?;
		if there {
			break;
		}
		if path.file_name().is_some() {
			missing.push(path);
		}
	}
	missing.reverse();
	Ok(missing)
}

/// Makes `dir`, whose parent is there. One that is there already is no error.
fn make_dir(dir: &Path) -> io::Result<()> {
	match fs::create_dir(dir) {
		Err(source) if !dir.is_dir() => Err(dir_error("create directory", dir, source)),
		_ => Ok(()),
	}
}

fn sync_parent(dir: &Path) -> io::Result<()> {
	let parent = parent_of(dir);
	sync_dir(&parent).map_err(|source| dir_error("sync directory", &parent, source))
}

/// Makes a created, renamed, or removed directory entry durable.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
	#[cfg(all(unix, any(test, feature = "disk-model")))]
	super::disk_model::dir_synced(dir)?;
	let dir = File::open(dir)?;
	#[cfg(all(unix, any(test, feature = "disk-model")))]
	return super::disk_model::on_disk(&dir, File::sync_all);
	#[cfg(not(all(unix, any(test, feature = "disk-model"))))]
	dir.sync_all()
}

/// Replaces `path` with `bytes`: writes them to `{path}.tmp`, fsyncs it, renames it over
/// `path`, and fsyncs `dir`. A crash leaves the old file or the new one. Every byte is
/// written again, so none of them relies on an earlier fsync of `path`.
pub fn replace(dir: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
	let mut tmp = path.as_os_str().to_owned();
	tmp.push(".tmp");
	// One left from a failed attempt is cut to nothing, and every byte written anew.
	#[cfg(all(unix, any(test, feature = "disk-model")))]
	super::disk_model::forget(Path::new(&tmp));
	let mut file = File::create(&tmp)?;
	file.write_all(bytes)?;
	sync_all(&file)?;
	#[cfg(all(unix, any(test, feature = "disk-model")))]
	super::disk_model::forget(path);
	fs::rename(&tmp, path)?;
	sync_dir(dir)
}

/// Removes the file at `path`. Durable only after a `sync_dir` of its directory.
pub fn remove(path: &Path) -> io::Result<()> {
	#[cfg(all(unix, any(test, feature = "disk-model")))]
	super::disk_model::unlink(path);
	fs::remove_file(path)
}

/// `File::sync_all`.
pub fn sync_all(file: &File) -> io::Result<()> {
	sync(file, File::sync_all)
}

/// `File::sync_data`.
pub fn sync_data(file: &File) -> io::Result<()> {
	sync(file, File::sync_data)
}

#[cfg(all(unix, any(test, feature = "disk-model")))]
use super::disk_model::sync;

#[cfg(not(all(unix, any(test, feature = "disk-model"))))]
fn sync(file: &File, sync: fn(&File) -> io::Result<()>) -> io::Result<()> {
	sync(file)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_directory_of_one_part_is_in_the_current_one() {
		assert_eq!(parent_of(Path::new("log")), Path::new("."));
		assert_eq!(parent_of(Path::new("a/log")), Path::new("a"));
		assert_eq!(parent_of(Path::new("/log")), Path::new("/"));
		// A path that does not end in a name.
		assert_eq!(parent_of(Path::new(".")), Path::new("./.."));
		assert_eq!(parent_of(Path::new("a/..")), Path::new("a/../.."));
	}
}
