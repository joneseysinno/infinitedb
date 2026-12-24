//! Delete block files that compaction replaced. A snapshot does not pin the
//! file: it pins a revision ceiling, and `KeepAll` leaves every claim in some
//! surviving block.

use crate::sealed::Root;
use std::io;

use crate::block::BlockId;
use crate::block_codec::block_path;

pub fn remove_blocks(root: &(impl Root + ?Sized), ids: &[BlockId]) -> io::Result<usize> {
    let mut removed = 0;
    for id in ids {
        if crate::fsio::remove_file(&block_path(root, *id))? {
            removed += 1;
        }
        crate::saved::remove(root, *id)?;
    }
    Ok(removed)
}
