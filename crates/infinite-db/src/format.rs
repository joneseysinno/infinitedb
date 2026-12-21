//! On-disk format gate. 0.5.0 writes format 6 and refuses 4 and 5 (D-ID5).
//! Format 7 is format 6 plus a split shard (D-050-48): `meta/routing.bin`
//! with a leaf deeper than the base. A database is written as 7 only when its
//! first shard splits, so an unsplit database stays readable by 6 builds.

use std::fs;
use std::io;
use std::path::Path;

pub const FORMAT_VERSION_V4: u32 = 4;
pub const FORMAT_VERSION_V5: u32 = 5;
pub const FORMAT_VERSION_V6: u32 = 6;
pub const FORMAT_VERSION_V7: u32 = 7;
/// Format 7 plus claims in codec version 3 (D-050-62). Written before the
/// first such claim reaches the WAL or a shard, so an older build refuses
/// the database instead of quarantining blocks it cannot read.
pub const FORMAT_VERSION_V8: u32 = 8;
/// Format 8 plus blocks in LZ4-compressed pages (block format 7,
/// D-050-63). New databases start here; an older one moves here only when
/// opened with `OpenOptions::block_compression = Some(true)`.
pub const FORMAT_VERSION_V9: u32 = 9;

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

/// Write format 6 when the directory has no marker. A database that already
/// carries 6 or 7 is left untouched.
pub fn ensure_v6(root: &Path) -> io::Result<()> {
    if matches!(
        read_format(root)?,
        Some(FORMAT_VERSION_V6..=FORMAT_VERSION_V9)
    ) {
        return Ok(());
    }
    crate::fsio::write_atomic(&marker(root), &FORMAT_VERSION_V6.to_le_bytes())
}

/// Write format 7, before the first split commits, so a 6 build refuses a
/// database whose ids no longer route by `hash % shard_count`.
pub fn ensure_v7(root: &Path) -> io::Result<()> {
    if read_format(root)?.is_some_and(|found| found >= FORMAT_VERSION_V7) {
        return Ok(());
    }
    crate::fsio::write_atomic(&marker(root), &FORMAT_VERSION_V7.to_le_bytes())
}

/// Write format 8 before the first codec version 3 claim is stored.
pub fn ensure_v8(root: &Path) -> io::Result<()> {
    if read_format(root)?.is_some_and(|found| found >= FORMAT_VERSION_V8) {
        return Ok(());
    }
    crate::fsio::write_atomic(&marker(root), &FORMAT_VERSION_V8.to_le_bytes())
}

/// Write format 9 before the first compressed block is written.
pub fn ensure_v9(root: &Path) -> io::Result<()> {
    if read_format(root)?.is_some_and(|found| found >= FORMAT_VERSION_V9) {
        return Ok(());
    }
    crate::fsio::write_atomic(&marker(root), &FORMAT_VERSION_V9.to_le_bytes())
}

const SHARD_COUNT_FILE: &str = "shard_count.bin";

fn shard_count_marker(root: &Path) -> std::path::PathBuf {
    root.join("meta").join(SHARD_COUNT_FILE)
}

/// The recorded shard count, if the database has one.
pub fn read_shard_count(root: &Path) -> io::Result<Option<usize>> {
    let path = shard_count_marker(root);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let Ok(raw) = <[u8; 4]>::try_from(bytes.as_slice()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shard_count.bin must be 4 bytes",
        ));
    };
    match u32::from_le_bytes(raw) {
        0 => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "shard_count.bin records zero shards",
        )),
        count => Ok(Some(count as usize)),
    }
}

/// The lowest shard count the files under `shards/` allow: one past the
/// highest shard index that has a tail log or a block directory.
fn shard_floor(root: &Path) -> io::Result<usize> {
    let dir = root.join("shards");
    if !dir.exists() {
        return Ok(0);
    }
    let mut floor = 0usize;
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let text = name.to_string_lossy();
        let stem = text.strip_suffix(".log").unwrap_or(&text);
        if let Ok(index) = stem.parse::<usize>() {
            floor = floor.max(index.saturating_add(1));
        }
    }
    Ok(floor)
}

/// Check `requested` against the database's shard count and record it on
/// first open (D-050-29). A database from before the record existed is
/// accepted when its shard files fit in `requested`, and the count is
/// recorded from then on.
const SYSTEM_KINDS_FILE: &str = "system_kinds.bin";

/// The database's system kind spelling rule (D-050-61). A database without
/// the record is `BareAndPrefixed`, as every database was before it; the
/// record is written only when the rule differs, so such a database stays
/// byte-identical.
pub(crate) fn settle_system_kind_names(
    root: &Path,
    requested: Option<crate::kind::SystemKindNames>,
    creating: bool,
) -> Result<crate::kind::SystemKindNames, crate::storage_error::StorageError> {
    use crate::kind::SystemKindNames;
    use crate::storage_error::StorageError;
    let path = root.join("meta").join(SYSTEM_KINDS_FILE);
    let stored = if path.exists() {
        let bytes = fs::read(&path)?;
        let [byte] = bytes.as_slice() else {
            return Err(StorageError::Corrupt(
                "system_kinds.bin must be 1 byte".into(),
            ));
        };
        Some(SystemKindNames::from_byte(*byte).ok_or_else(|| {
            StorageError::Corrupt(format!("system_kinds.bin holds unknown rule {byte}"))
        })?)
    } else {
        None
    };
    match (stored, requested) {
        (Some(stored), Some(requested)) if stored != requested => {
            Err(StorageError::SystemKindNamesMismatch { stored, requested })
        }
        (Some(stored), _) => Ok(stored),
        (None, None) | (None, Some(SystemKindNames::BareAndPrefixed)) => {
            Ok(SystemKindNames::BareAndPrefixed)
        }
        (None, Some(requested)) => {
            if !creating {
                return Err(StorageError::SystemKindNamesMismatch {
                    stored: SystemKindNames::BareAndPrefixed,
                    requested,
                });
            }
            crate::fsio::write_atomic(&path, &[requested.to_byte()])?;
            Ok(requested)
        }
    }
}

pub(crate) fn settle_shard_count(
    root: &Path,
    requested: usize,
) -> Result<(), crate::storage_error::StorageError> {
    use crate::storage_error::StorageError;
    if let Some(stored) = read_shard_count(root)? {
        if stored != requested {
            return Err(StorageError::ShardCountMismatch { stored, requested });
        }
        return Ok(());
    }
    let floor = shard_floor(root)?;
    if floor > requested {
        return Err(StorageError::ShardCountMismatch {
            stored: floor,
            requested,
        });
    }
    let count = u32::try_from(requested)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "shard_count exceeds u32"))?;
    crate::fsio::write_atomic(&shard_count_marker(root), &count.to_le_bytes())?;
    Ok(())
}
