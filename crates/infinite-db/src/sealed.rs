//! The encrypted file layer (D-050-91).
//!
//! In an encrypted database every file except `meta/format_version.bin` and
//! `meta/keys.bin` starts with the same 48 byte header:
//!
//! ```text
//! IDB_SEAL | cipher u8 | kind u8 | reserved u16 | key number u32 | salt [32]
//! ```
//!
//! and goes on in pieces: a log has one per record, a block one per page, a
//! small state file one in all. A piece is a random 12 byte nonce, the
//! ciphertext, and the 16 byte tag of AES-256-GCM.
//!
//! No two files share a cipher key. A file's key is derived from the
//! database's data key, the header and the file's name inside the database,
//! so a file put in another's place does not decrypt. Each piece is bound to
//! its byte offset, so pieces cannot change places within a file either.
//! Nonces are random and never counted: a log is cut back and written again
//! after a crash, and a restored backup goes on from an older state, so a
//! counter could repeat, and a repeated nonce breaks this cipher.
//!
//! The tag takes the place of the checksums the plain formats carry.
//! What it cannot show: that a whole file, or the end of a log, was put back
//! to an earlier state of itself.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aes_gcm::aead::{AeadInPlace, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce, Tag};
use zeroize::Zeroizing;

pub(crate) const MAGIC: &[u8; 8] = b"IDB_SEAL";
/// Bytes of a sealed file's header.
pub(crate) const HEADER: usize = 48;
const NONCE: usize = 12;
const TAG: usize = 16;
/// What sealing adds to a piece: its nonce and its tag.
pub(crate) const PIECE_EXTRA: usize = NONCE + TAG;
/// What sealing adds to a log record: its head and a piece's extra.
pub(crate) const RECORD_EXTRA: usize = RECORD_HEAD + PIECE_EXTRA;
/// Bytes in front of a log record's piece: its length and a check of it.
pub(crate) const RECORD_HEAD: usize = 8;
const AES_256_GCM: u8 = 1;
const FILE_KEY: &str = "infinite-db 2026-12-24 file key v1";

/// A 256 bit key that is wiped when dropped.
pub(crate) type Key = Zeroizing<[u8; 32]>;

/// What a sealed file holds. Part of the header, and so of the file's key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum FileKind {
    State = 1,
    ShardLog = 2,
    SessionLog = 3,
    CommitLog = 4,
    BranchLog = 5,
    Block = 6,
    Catalogue = 7,
    WriterLog = 8,
}

pub(crate) fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut out = [0u8; N];
    getrandom::fill(&mut out).map_err(|err| io::Error::other(err.to_string()))?;
    Ok(out)
}

fn damaged(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// Random nonces for the records of one write, fetched together: a trip to
/// the system for each would cost as much as encrypting a small record. None
/// outlive the write, so a copied or restored process cannot use one again.
pub(crate) struct Nonces {
    ready: Vec<[u8; NONCE]>,
    wanted: usize,
}

impl Nonces {
    /// For a write of about `wanted` records.
    pub(crate) fn new(wanted: usize) -> Self {
        Self {
            ready: Vec::new(),
            wanted,
        }
    }

    fn next(&mut self) -> io::Result<[u8; NONCE]> {
        const MOST: usize = 256;
        if self.ready.is_empty() {
            self.ready = vec![[0; NONCE]; self.wanted.clamp(1, MOST)];
            getrandom::fill(self.ready.as_flattened_mut())
                .map_err(|err| io::Error::other(err.to_string()))?;
            self.wanted = self.wanted.saturating_sub(self.ready.len());
        }
        Ok(self.ready.pop().expect("just filled"))
    }
}

/// The opened data keys of one database.
pub(crate) struct Vault {
    /// By key number, ascending. New files take the last.
    keys: Vec<(u32, Key)>,
}

impl std::fmt::Debug for Vault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vault")
            .field("keys", &self.keys.len())
            .finish()
    }
}

impl Vault {
    /// `keys` ascend by number and are not empty.
    pub(crate) fn new(keys: Vec<(u32, Key)>) -> Self {
        assert!(!keys.is_empty(), "a vault holds a key");
        Self { keys }
    }

    /// The header and the cipher of a new file called `name`.
    pub(crate) fn start(
        &self,
        name: &str,
        kind: FileKind,
    ) -> io::Result<([u8; HEADER], FileCipher)> {
        let (number, key) = self.keys.last().expect("a vault holds a key");
        let mut header = [0u8; HEADER];
        header[..8].copy_from_slice(MAGIC);
        header[8] = AES_256_GCM;
        header[9] = kind as u8;
        header[12..16].copy_from_slice(&number.to_le_bytes());
        header[16..].copy_from_slice(&random::<32>()?);
        Ok((header, FileCipher::derive(key, &header, name)))
    }

    /// The cipher of the file called `name` that begins with `bytes`.
    pub(crate) fn cipher(
        &self,
        name: &str,
        kind: FileKind,
        bytes: &[u8],
    ) -> io::Result<FileCipher> {
        if !is_sealed(bytes) {
            return Err(damaged(
                "is not encrypted, or its first bytes are damaged, in an encrypted database",
            ));
        }
        let Some(header) = bytes.get(..HEADER) else {
            return Err(damaged("is damaged: it is cut short"));
        };
        if header[8] != AES_256_GCM {
            return Err(damaged("uses a cipher this build does not know"));
        }
        if header[9] != kind as u8 {
            return Err(damaged("holds another kind of file"));
        }
        let number = u32::from_le_bytes(header[12..16].try_into().expect("4 bytes"));
        let key = self
            .keys
            .binary_search_by_key(&number, |(number, _)| *number)
            .map_err(|_| damaged("names a data key that meta/keys.bin does not have"))?;
        Ok(FileCipher::derive(&self.keys[key].1, header, name))
    }
}

/// The cipher of one file.
#[derive(Clone)]
pub(crate) struct FileCipher(Arc<FileKeys>);

struct FileKeys {
    pieces: Aes256Gcm,
    /// Checks the length of a log record.
    lengths: Key,
}

impl std::fmt::Debug for FileCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FileCipher")
    }
}

impl FileCipher {
    fn derive(key: &Key, header: &[u8], name: &str) -> Self {
        let mut hasher = blake3::Hasher::new_derive_key(FILE_KEY);
        hasher.update(&key[..]);
        hasher.update(header);
        hasher.update(name.as_bytes());
        Self::of_key(&Zeroizing::new(*hasher.finalize().as_bytes()))
    }

    /// A cipher under a key that is used for nothing else.
    pub(crate) fn of_key(key: &Key) -> Self {
        let lengths = blake3::derive_key("infinite-db 2026-12-24 record lengths v1", &key[..]);
        Self(Arc::new(FileKeys {
            pieces: Aes256Gcm::new_from_slice(&key[..]).expect("32 bytes"),
            lengths: Zeroizing::new(lengths),
        }))
    }

    /// A cipher whose key exists only in this process, for files that no
    /// later open reads.
    pub(crate) fn ephemeral() -> io::Result<Self> {
        Ok(Self::of_key(&Zeroizing::new(random()?)))
    }

    /// Append to `out` the piece that will stand at byte `at` of the file.
    pub(crate) fn seal(&self, at: u64, plain: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
        self.seal_with(at, plain, out, random()?)
    }

    fn seal_with(
        &self,
        at: u64,
        plain: &[u8],
        out: &mut Vec<u8>,
        nonce: [u8; NONCE],
    ) -> io::Result<()> {
        out.extend_from_slice(&nonce);
        let start = out.len();
        out.extend_from_slice(plain);
        let tag = self
            .0
            .pieces
            .encrypt_in_place_detached(&Nonce::from(nonce), &at.to_le_bytes(), &mut out[start..])
            .map_err(|_| {
                // What was copied is still in plain text.
                out.truncate(start);
                io::Error::other("a piece is too long to encrypt")
            })?;
        out.extend_from_slice(&tag);
        Ok(())
    }

    /// The content of the piece at byte `at`. `None` when it is not what was
    /// written there.
    pub(crate) fn open(&self, at: u64, piece: &[u8]) -> Option<Vec<u8>> {
        let (nonce, sealed) = piece.split_first_chunk::<NONCE>()?;
        let (sealed, tag) = sealed.split_last_chunk::<TAG>()?;
        let mut out = sealed.to_vec();
        self.0
            .pieces
            .decrypt_in_place_detached(
                &Nonce::from(*nonce),
                &at.to_le_bytes(),
                &mut out,
                &Tag::from(*tag),
            )
            .ok()?;
        Some(out)
    }

    fn length_check(&self, at: u64, len: [u8; 4]) -> [u8; 4] {
        let mut bound = [0u8; 12];
        bound[..8].copy_from_slice(&at.to_le_bytes());
        bound[8..].copy_from_slice(&len);
        let sum = blake3::keyed_hash(&self.0.lengths, &bound);
        *sum.as_bytes().first_chunk().expect("32 bytes")
    }

    /// The length of the piece of the log record at byte `at` that starts
    /// with `head`. Its check spares a search for the next good record from
    /// decrypting the rest of the log at every byte it tries.
    pub(crate) fn record_len(&self, at: u64, head: &[u8; RECORD_HEAD]) -> Option<usize> {
        let (len, check) = head.split_first_chunk::<4>().expect("8 bytes");
        (self.length_check(at, *len) == *check).then(|| u32::from_le_bytes(*len) as usize)
    }

    /// Append to `out` a log record that will stand at byte `at` of the
    /// file: its length and the check of it, then the piece.
    pub(crate) fn seal_record(
        &self,
        at: u64,
        plain: &[u8],
        out: &mut Vec<u8>,
        nonces: &mut Nonces,
    ) -> io::Result<()> {
        let len = u32::try_from(plain.len() + PIECE_EXTRA)
            .map_err(|_| damaged("a log record exceeds u32"))?;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&self.length_check(at, len.to_le_bytes()));
        self.seal_with(at, plain, out, nonces.next()?)
    }

    /// The content of the log record at the start of `bytes`, which stands
    /// at byte `at` of the file, and the record's length.
    pub(crate) fn open_record(
        &self,
        at: u64,
        bytes: &[u8],
    ) -> Result<(Vec<u8>, usize), &'static str> {
        const SHORT: &str = "ends early";
        let head: &[u8; RECORD_HEAD] = bytes.first_chunk().ok_or(SHORT)?;
        // The cheap look first: most bytes that are not a record's length
        // name one that does not fit.
        let len = u32::from_le_bytes(*head.first_chunk().expect("8 bytes")) as usize;
        let end = len.checked_add(RECORD_HEAD).ok_or(SHORT)?;
        let piece = bytes.get(RECORD_HEAD..end).ok_or(SHORT)?;
        self.record_len(at, head).ok_or("fails its check")?;
        let plain = self.open(at, piece).ok_or("fails its check")?;
        Ok((plain, end))
    }
}

/// Where a database is, and its keys when it is encrypted. The functions
/// that read or write a database's files take one. A plain path serves for a
/// database that is not encrypted; used on one that is, it gives an error.
pub trait Root: Sync {
    #[doc(hidden)]
    fn path(&self) -> &Path;

    #[doc(hidden)]
    #[allow(private_interfaces)]
    fn vault(&self) -> Option<&Arc<Vault>> {
        None
    }

    /// Whether it is known if the database is encrypted. A plain path says
    /// nothing, so a write through one looks first.
    #[doc(hidden)]
    fn is_settled(&self) -> bool {
        false
    }
}

impl Root for Path {
    fn path(&self) -> &Path {
        self
    }
}

impl Root for PathBuf {
    fn path(&self) -> &Path {
        self
    }
}

/// A database's directory, with its keys when it is encrypted.
#[derive(Debug, Clone)]
pub struct DbRoot {
    path: PathBuf,
    vault: Option<Arc<Vault>>,
    settled: bool,
}

impl Root for DbRoot {
    fn path(&self) -> &Path {
        &self.path
    }

    #[allow(private_interfaces)]
    fn vault(&self) -> Option<&Arc<Vault>> {
        self.vault.as_ref()
    }

    fn is_settled(&self) -> bool {
        self.settled
    }
}

impl DbRoot {
    pub(crate) fn new(path: &Path, vault: Option<Arc<Vault>>) -> Self {
        Self {
            path: path.to_path_buf(),
            vault,
            settled: true,
        }
    }

    pub(crate) fn of(root: &(impl Root + ?Sized)) -> Self {
        Self {
            path: root.path().to_path_buf(),
            vault: root.vault().cloned(),
            settled: root.is_settled(),
        }
    }
}

/// The name a file's key is bound to: its path inside the database, spelled
/// the same on every system.
pub(crate) fn name_of(root: &Path, path: &Path) -> io::Result<String> {
    let inside = path
        .strip_prefix(root)
        .map_err(|_| io::Error::other(format!("{} is not in the database", path.display())))?;
    let parts: Vec<_> = inside
        .components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect();
    Ok(parts.join("/"))
}

pub(crate) fn is_sealed(bytes: &[u8]) -> bool {
    bytes.starts_with(MAGIC)
}

/// What the sealed file that begins with `bytes` holds, as it says.
pub(crate) fn kind_of(bytes: &[u8]) -> Option<u8> {
    is_sealed(bytes).then(|| bytes.get(9).copied()).flatten()
}

/// `err` with the file it is about in front.
fn about(path: &Path, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{} {err}", path.display()))
}

/// The error for an encrypted file reached without its key.
pub(crate) fn locked(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("{} is encrypted and no key was given", path.display()),
    )
}

/// The header and cipher for a new file at `path`, or `None` when the
/// database is not encrypted.
pub(crate) fn start(
    root: &(impl Root + ?Sized),
    path: &Path,
    kind: FileKind,
) -> io::Result<Option<([u8; HEADER], FileCipher)>> {
    match root.vault() {
        Some(vault) => vault.start(&name_of(root.path(), path)?, kind).map(Some),
        // Nothing may be written in plain text into an encrypted database.
        None if !root.is_settled() && crate::format::is_encrypted(root)? => Err(locked(path)),
        None => Ok(None),
    }
}

/// The cipher of the file at `path` that begins with `bytes`, or `None` when
/// neither the file nor the database is encrypted.
pub(crate) fn cipher(
    root: &(impl Root + ?Sized),
    path: &Path,
    kind: FileKind,
    bytes: &[u8],
) -> io::Result<Option<FileCipher>> {
    match root.vault() {
        Some(vault) => vault
            .cipher(&name_of(root.path(), path)?, kind, bytes)
            .map(Some)
            .map_err(|err| about(path, err)),
        None if is_sealed(bytes) => Err(locked(path)),
        None => Ok(None),
    }
}

/// Replace the file at `path` with `bytes`, as they are or sealed as one
/// piece.
pub(crate) fn write_whole(
    root: &(impl Root + ?Sized),
    path: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    match start(root, path, FileKind::State)? {
        None => crate::fsio::write_atomic(path, bytes),
        Some((header, cipher)) => {
            let mut out = Vec::with_capacity(HEADER + PIECE_EXTRA + bytes.len());
            out.extend_from_slice(&header);
            cipher.seal(HEADER as u64, bytes, &mut out)?;
            crate::fsio::write_atomic(path, &out)
        }
    }
}

/// What [`write_whole`] was given.
pub(crate) fn read_whole(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Vec<u8>> {
    let bytes = std::fs::read(path)?;
    match cipher(root, path, FileKind::State, &bytes)? {
        None => Ok(bytes),
        Some(cipher) => cipher
            .open(HEADER as u64, &bytes[HEADER..])
            .ok_or_else(|| about(path, damaged("is damaged: it does not decrypt"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vault(numbers: &[u32]) -> Vault {
        Vault::new(
            numbers
                .iter()
                .map(|n| (*n, Zeroizing::new([*n as u8; 32])))
                .collect(),
        )
    }

    #[test]
    fn a_piece_opens_only_where_it_was_written() {
        let vault = vault(&[1]);
        let (header, cipher) = vault.start("shards/3.log", FileKind::ShardLog).unwrap();
        let mut out = Vec::new();
        let mut nonces = Nonces::new(1);
        cipher
            .seal_record(48, b"claim", &mut out, &mut nonces)
            .unwrap();
        assert_eq!(out.len(), b"claim".len() + RECORD_EXTRA);
        let again = vault
            .cipher("shards/3.log", FileKind::ShardLog, &header)
            .unwrap();
        assert_eq!(
            again.open_record(48, &out).unwrap(),
            (b"claim".to_vec(), out.len())
        );
        assert!(again.open_record(49, &out).is_err(), "another place");
        let other = vault
            .cipher("shards/4.log", FileKind::ShardLog, &header)
            .unwrap();
        assert!(other.open_record(48, &out).is_err(), "another file");
        for at in 0..out.len() {
            let mut bad = out.clone();
            bad[at] ^= 1;
            assert!(again.open_record(48, &bad).is_err(), "byte {at}");
        }
        for len in 0..out.len() {
            assert!(again.open_record(48, &out[..len]).is_err(), "cut at {len}");
        }
    }

    #[test]
    fn nonces_do_not_repeat_and_do_not_run_out() {
        let mut nonces = Nonces::new(300);
        let seen: std::collections::HashSet<_> =
            (0..1000).map(|_| nonces.next().unwrap()).collect();
        assert_eq!(seen.len(), 1000);
    }

    #[test]
    fn a_changed_header_never_opens_its_file() {
        let vault = vault(&[1]);
        let (header, cipher) = vault.start("a", FileKind::State).unwrap();
        let mut piece = Vec::new();
        cipher.seal(48, b"x", &mut piece).unwrap();
        for at in 0..HEADER {
            let mut bad = header;
            bad[at] ^= 1;
            let opened = vault
                .cipher("a", FileKind::State, &bad)
                .ok()
                .and_then(|cipher| cipher.open(48, &piece));
            assert_eq!(opened, None, "byte {at}");
        }
    }

    #[test]
    fn older_keys_still_open_their_files() {
        let (header, cipher) = vault(&[1]).start("a", FileKind::State).unwrap();
        let mut piece = Vec::new();
        cipher.seal(48, b"x", &mut piece).unwrap();
        let both = vault(&[1, 2]);
        let old = both.cipher("a", FileKind::State, &header).unwrap();
        assert_eq!(old.open(48, &piece).unwrap(), b"x");
        let (fresh, _) = both.start("a", FileKind::State).unwrap();
        assert_eq!(fresh[12..16], 2u32.to_le_bytes());
        assert!(vault(&[2]).cipher("a", FileKind::State, &header).is_err());
    }

    #[test]
    fn a_whole_file_round_trips_and_hides_its_text() {
        let dir = tempfile::tempdir().unwrap();
        let root = DbRoot::new(dir.path(), Some(Arc::new(vault(&[1]))));
        let path = root.path().join("meta").join("x.bin");
        write_whole(&root, &path, b"plain text").unwrap();
        assert_eq!(read_whole(&root, &path).unwrap(), b"plain text");
        let raw = std::fs::read(&path).unwrap();
        assert!(!raw.windows(5).any(|window| window == b"plain"));
        let err = read_whole(dir.path(), &path).unwrap_err();
        assert!(err.to_string().contains("no key was given"), "{err}");
        std::fs::write(&path, b"plain text").unwrap();
        let err = read_whole(&root, &path).unwrap_err();
        assert!(err.to_string().contains("not encrypted"), "{err}");
    }
}
