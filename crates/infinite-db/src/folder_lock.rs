//! One owner for each database folder (D-050-94).
//!
//! An open database keeps lengths, counters and logs in memory. A second one
//! on the same folder would write its own over them, and both would lose
//! commits. So whoever opens or repairs a database holds an exclusive lock
//! on the empty file `lock` in its folder.
//!
//! The system lets go of the lock when the process ends, however it ends, so
//! a crash leaves nothing to clean up. The file itself stays: deleting it
//! would let two processes lock two different files of that name.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

use fs4::fs_std::FileExt;

use crate::storage_error::StorageError;

pub(crate) const NAME: &str = "lock";

#[derive(Debug)]
pub(crate) struct FolderLock(File);

impl FolderLock {
    /// Lock the folder at `root`, making it if it is not there. Does not
    /// wait: a folder that is in use is [`StorageError::InUse`].
    pub(crate) fn take(root: &Path) -> Result<Self, StorageError> {
        crate::fsio::create_dir_all(root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(NAME))?;
        match FileExt::try_lock_exclusive(&file) {
            Ok(true) => {}
            Ok(false) => return Err(StorageError::InUse(root.to_path_buf())),
            // Some network file systems have no locks. Refusing would shut
            // out databases that have always opened there.
            Err(err) if err.kind() == io::ErrorKind::Unsupported => {}
            Err(err) => return Err(err.into()),
        }
        Ok(Self(file))
    }

    /// [`Self::take`] for work on a database that is there. `None` when the
    /// folder does not exist, and nothing is made.
    pub(crate) fn take_existing(root: &Path) -> Result<Option<Self>, StorageError> {
        root.exists().then(|| Self::take(root)).transpose()
    }

    /// Unlock. Closing the file is not enough by itself: a child process
    /// being started has a copy of the handle until its program runs.
    pub(crate) fn release(&self) {
        let _ = FileExt::unlock(&self.0);
    }
}

impl Drop for FolderLock {
    fn drop(&mut self) {
        self.release();
    }
}
