//! Durable filesystem steps (D-050-28).
//!
//! A file's own `sync_all` does not make its directory entry durable. On
//! ext4 and XFS a power loss can drop a create, rename, or unlink that was
//! never followed by an fsync of the parent directory. Every create, rename,
//! and unlink of a file the engine depends on goes through these helpers.
//! On non-Unix targets the directory fsync is a no-op: Windows does not
//! expose one, and NTFS journals directory metadata itself.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// Fsync the directory `dir`.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Fsync the directory that holds `path`.
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => sync_dir(parent),
        _ => Ok(()),
    }
}

/// `create_dir_all`, then fsync the parent of every directory it created,
/// so a new directory survives a power loss along with what goes in it.
pub(crate) fn create_dir_all(dir: &Path) -> io::Result<()> {
    let mut missing: Vec<PathBuf> = Vec::new();
    let mut cursor = Some(dir);
    while let Some(path) = cursor {
        if path.as_os_str().is_empty() || path.exists() {
            break;
        }
        missing.push(path.to_path_buf());
        cursor = path.parent();
    }
    if missing.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    // Outermost first: each new directory's entry lives in its parent.
    for created in missing.iter().rev() {
        sync_parent(created)?;
    }
    Ok(())
}

/// Replace `path` with `bytes` atomically and durably: write a sibling tmp
/// file, fsync it, rename it over `path`, fsync the directory.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        create_dir_all(parent)?;
    }
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let tmp = path.with_file_name(name);
    {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_parent(path)
}

/// Remove `path` if it exists and make the unlink durable. Returns whether
/// a file was removed.
pub(crate) fn remove_file(path: &Path) -> io::Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => {
            sync_parent(path)?;
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Open `path` for append, creating it (and its directories) durably when
/// it does not exist yet. The flag says whether the file was created.
pub(crate) fn open_or_create(path: &Path) -> io::Result<(File, bool)> {
    if let Some(parent) = path.parent() {
        create_dir_all(parent)?;
    }
    let existed = path.exists();
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    Ok((file, !existed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_atomic_replaces_and_leaves_no_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").join("b").join("value.bin");
        write_atomic(&path, b"one").unwrap();
        write_atomic(&path, b"two").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"two");
        let names: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("value.bin")]);
    }

    #[test]
    fn remove_file_reports_whether_it_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gone.bin");
        assert!(!remove_file(&path).unwrap());
        fs::write(&path, b"x").unwrap();
        assert!(remove_file(&path).unwrap());
        assert!(!path.exists());
    }

    #[test]
    fn open_or_create_says_when_it_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("deep").join("log");
        let (_, created) = open_or_create(&path).unwrap();
        assert!(created);
        let (_, created) = open_or_create(&path).unwrap();
        assert!(!created);
    }
}
