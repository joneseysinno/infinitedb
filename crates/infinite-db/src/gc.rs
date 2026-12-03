//! Delete block files that compaction replaced. A snapshot does not pin the
//! file: it pins a revision ceiling, and `KeepAll` leaves every claim in some
//! surviving block.

use std::fs;
use std::io;
use std::path::Path;

use crate::block::BlockId;
use crate::block_codec::block_path;

pub fn remove_blocks(root: &Path, ids: &[BlockId]) -> io::Result<usize> {
    let mut removed = 0;
    for id in ids {
        let path = block_path(root, *id);
        if path.exists() {
            fs::remove_file(path)?;
            removed += 1;
        }
    }
    Ok(removed)
}
