//! On-disk format gate. 0.5.0 writes format 6 and refuses 4 and 5 (D-ID5).

use std::fs;
use std::io;
use std::path::Path;

pub const FORMAT_VERSION_V4: u32 = 4;
pub const FORMAT_VERSION_V5: u32 = 5;
pub const FORMAT_VERSION_V6: u32 = 6;

const FILE_NAME: &str = "format_version.bin";

fn marker(root: &Path) -> std::path::PathBuf {
    root.join("meta").join(FILE_NAME)
}

/// `None` when the directory has no marker yet.
pub fn read_format(root: &Path) -> io::Result<Option<u32>> {
    let path = marker(root);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    if bytes.len() != 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "format_version.bin must be 4 bytes",
        ));
    }
    Ok(Some(u32::from_le_bytes(bytes.try_into().unwrap())))
}

/// Write format 6. A database that already carries 6 is left untouched.
pub fn ensure_v6(root: &Path) -> io::Result<()> {
    if read_format(root)? == Some(FORMAT_VERSION_V6) {
        return Ok(());
    }
    let path = marker(root);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, FORMAT_VERSION_V6.to_le_bytes())?;
    fs::rename(tmp, path)
}
