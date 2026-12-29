//! Encryption of a whole database (D-050-90).
//!
//! Three keys stand in a row:
//!
//! 1. The **master key** stays outside the database, in a key service or a
//!    file of its own. infinite-db only sees it through a [`KeyProvider`].
//! 2. A **data key** is made at random when the database is created. It is
//!    stored in `meta/keys.bin`, locked by the master key.
//! 3. Each file has its own key, derived from the data key (see `sealed`).
//!
//! Changing the master key locks the data key again and touches no other
//! file. Destroying the master key, and the recovery key if there is one,
//! makes the database and every copy and backup of it unreadable. A backup
//! made before the master key was changed still opens with the earlier one,
//! so that one has to go too.
//!
//! The key is checked before any other file is read. Recovery cuts a log at
//! its first unreadable record, and under a wrong key every record is
//! unreadable, so an open that went ahead would empty the logs.
//!
//! ```no_run
//! use std::sync::Arc;
//! use infinite_db::encryption::{Encryption, MasterKey};
//! use infinite_db::{Database, OpenOptions};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let master = MasterKey::generate()?;
//! // Keep `master.to_bytes()` somewhere safe that is not the database.
//! let options = OpenOptions {
//!     encryption: Some(Encryption::new(Arc::new(master))),
//!     ..OpenOptions::default()
//! };
//! let db = Database::open_with("ledger", options)?;
//! # Ok(())
//! # }
//! ```

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use crate::folder_lock::FolderLock;
use crate::sealed::{DbRoot, FileCipher, Key, Root, Vault, random};
use crate::storage_error::StorageError;

/// Which data key a [`KeyProvider`] is asked to lock or unlock. A key
/// service can store it as the request's encryption context, which ties a
/// locked key to its database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyContext {
    /// The database's random identity, fixed when it is created.
    pub database: [u8; 16],
    /// The data key's number: 1, then one more for each
    /// [`add_data_key`].
    pub number: u32,
}

impl KeyContext {
    fn bytes(&self) -> [u8; 20] {
        let mut out = [0u8; 20];
        out[..16].copy_from_slice(&self.database);
        out[16..].copy_from_slice(&self.number.to_le_bytes());
        out
    }
}

/// Why a provider did not lock or unlock a data key.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyError {
    /// This is not the key the data key was locked with.
    Wrong,
    /// The key could not be reached, or no longer exists.
    Unavailable(String),
}

impl std::fmt::Display for KeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wrong => f.write_str("wrong key"),
            Self::Unavailable(why) => write!(f, "key unavailable: {why}"),
        }
    }
}

impl std::error::Error for KeyError {}

/// Holds a master key and locks data keys with it. The master key itself is
/// never handed over, so a key service or a hardware module can be one.
///
/// Called when a database is created or opened and when its keys change,
/// never while it serves reads and writes.
pub trait KeyProvider: Send + Sync {
    /// Lock `data_key`. The result is stored in `meta/keys.bin`; it must be
    /// under 64 KiB and must fail to unlock if it is changed.
    fn wrap(&self, context: &KeyContext, data_key: &[u8; 32]) -> Result<Vec<u8>, KeyError>;

    /// The data key that [`Self::wrap`] locked.
    fn unwrap(&self, context: &KeyContext, wrapped: &[u8])
    -> Result<Zeroizing<[u8; 32]>, KeyError>;
}

/// A master key held in this process.
#[derive(Clone)]
pub struct MasterKey(Key);

impl std::fmt::Debug for MasterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MasterKey(..)")
    }
}

impl MasterKey {
    /// 32 random bytes. For a password, derive them with a slow password
    /// hash first: these bytes are used as they are.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn generate() -> io::Result<Self> {
        Ok(Self::from_bytes(random()?))
    }

    pub fn to_bytes(&self) -> Zeroizing<[u8; 32]> {
        self.0.clone()
    }

    fn cipher(&self, context: &KeyContext) -> FileCipher {
        let mut hasher = blake3::Hasher::new_derive_key("infinite-db 2026-12-24 master wrap v1");
        hasher.update(&self.0[..]);
        hasher.update(&context.bytes());
        FileCipher::of_key(&Zeroizing::new(*hasher.finalize().as_bytes()))
    }
}

impl KeyProvider for MasterKey {
    fn wrap(&self, context: &KeyContext, data_key: &[u8; 32]) -> Result<Vec<u8>, KeyError> {
        let mut out = Vec::new();
        self.cipher(context)
            .seal(0, data_key, &mut out)
            .map_err(|err| KeyError::Unavailable(err.to_string()))?;
        Ok(out)
    }

    fn unwrap(
        &self,
        context: &KeyContext,
        wrapped: &[u8],
    ) -> Result<Zeroizing<[u8; 32]>, KeyError> {
        open_key(&self.cipher(context), wrapped).ok_or(KeyError::Wrong)
    }
}

fn open_key(cipher: &FileCipher, wrapped: &[u8]) -> Option<Key> {
    let plain = Zeroizing::new(cipher.open(0, wrapped)?);
    Some(Zeroizing::new(plain.as_slice().try_into().ok()?))
}

/// The half of a recovery key that locks. Not a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryPublicKey([u8; 32]);

impl RecoveryPublicKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn to_bytes(&self) -> [u8; 32] {
        self.0
    }

    /// Lock `data_key` so that only the secret half opens it: a fresh
    /// X25519 key pair for each lock, its public half in front.
    fn wrap(&self, context: &KeyContext, data_key: &[u8; 32]) -> io::Result<Vec<u8>> {
        let once = StaticSecret::from(random::<32>()?);
        let shared = once.diffie_hellman(&PublicKey::from(self.0));
        if !shared.was_contributory() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the recovery key is not a usable public key",
            ));
        }
        let front = PublicKey::from(&once).to_bytes();
        let mut out = front.to_vec();
        recovery_cipher(shared.as_bytes(), &front, &self.0, context).seal(0, data_key, &mut out)?;
        Ok(out)
    }
}

fn recovery_cipher(
    shared: &[u8; 32],
    front: &[u8; 32],
    public: &[u8; 32],
    context: &KeyContext,
) -> FileCipher {
    let mut hasher = blake3::Hasher::new_derive_key("infinite-db 2026-12-24 recovery wrap v1");
    hasher.update(shared);
    hasher.update(front);
    hasher.update(public);
    hasher.update(&context.bytes());
    FileCipher::of_key(&Zeroizing::new(*hasher.finalize().as_bytes()))
}

/// The half of a recovery key that unlocks. Print it or keep it offline: it
/// opens the database when the master key is lost.
#[derive(Clone)]
pub struct RecoverySecret(StaticSecret);

impl std::fmt::Debug for RecoverySecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecoverySecret(..)")
    }
}

impl RecoverySecret {
    pub fn generate() -> io::Result<Self> {
        Ok(Self::from_bytes(random()?))
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(StaticSecret::from(bytes))
    }

    pub fn to_bytes(&self) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(self.0.to_bytes())
    }

    pub fn public(&self) -> RecoveryPublicKey {
        RecoveryPublicKey(PublicKey::from(&self.0).to_bytes())
    }

    fn unwrap(&self, context: &KeyContext, wrapped: &[u8]) -> Option<Key> {
        let (front, sealed) = wrapped.split_first_chunk::<32>()?;
        let shared = self.0.diffie_hellman(&PublicKey::from(*front));
        let public = self.public().0;
        open_key(
            &recovery_cipher(shared.as_bytes(), front, &public, context),
            sealed,
        )
    }
}

/// How a database is encrypted: `OpenOptions::encryption`.
#[derive(Clone)]
#[non_exhaustive]
pub struct Encryption {
    pub provider: Arc<dyn KeyProvider>,
    /// A second lock for the data key, written when the database is
    /// created and ignored when an existing one is opened. The database
    /// stores this public half and also locks later data keys with it.
    pub recovery: Option<RecoveryPublicKey>,
}

impl std::fmt::Debug for Encryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encryption")
            .field("recovery", &self.recovery)
            .finish_non_exhaustive()
    }
}

impl Encryption {
    pub fn new(provider: Arc<dyn KeyProvider>) -> Self {
        Self {
            provider,
            recovery: None,
        }
    }

    pub fn with_recovery(mut self, recovery: RecoveryPublicKey) -> Self {
        self.recovery = Some(recovery);
        self
    }
}

const KEYS_MAGIC: &[u8; 8] = b"IDB_KEYS";
const KEYS_VERSION: u16 = 1;
const SUM: usize = 32;

pub(crate) fn keys_path(root: &(impl Root + ?Sized)) -> PathBuf {
    root.path().join("meta").join("keys.bin")
}

pub(crate) fn backup_path(root: &Path) -> PathBuf {
    root.path().join("meta").join("keys.bak")
}

/// One data key, locked.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LockedKey {
    number: u32,
    by_master: Vec<u8>,
    /// Empty without a recovery key.
    by_recovery: Vec<u8>,
}

/// The content of `meta/keys.bin`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyFile {
    database: [u8; 16],
    recovery: Option<RecoveryPublicKey>,
    /// Ascending by number, not empty.
    keys: Vec<LockedKey>,
}

/// A keyed sum of the file under its newest data key: whoever cannot unlock
/// the data key cannot change the file unseen, for example to put in a
/// recovery key of their own.
fn keyed_sum(body: &[u8], newest: &Key) -> [u8; SUM] {
    let key = blake3::derive_key("infinite-db 2026-12-24 keys file v1", &newest[..]);
    *blake3::keyed_hash(&key, body).as_bytes()
}

impl KeyFile {
    fn context(&self, number: u32) -> KeyContext {
        KeyContext {
            database: self.database,
            number,
        }
    }

    fn body(&self) -> io::Result<Vec<u8>> {
        let mut out = KEYS_MAGIC.to_vec();
        out.extend_from_slice(&KEYS_VERSION.to_le_bytes());
        out.extend_from_slice(&self.database);
        out.push(u8::from(self.recovery.is_some()));
        out.extend_from_slice(&self.recovery.map_or([0; 32], |key| key.0));
        out.extend_from_slice(&(self.keys.len() as u32).to_le_bytes());
        for key in &self.keys {
            out.extend_from_slice(&key.number.to_le_bytes());
            for wrapped in [&key.by_master, &key.by_recovery] {
                let len = u16::try_from(wrapped.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, "a locked key exceeds 64 KiB")
                })?;
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(wrapped);
            }
        }
        Ok(out)
    }

    fn encode(&self, newest: &Key) -> io::Result<Vec<u8>> {
        let mut out = self.body()?;
        let keyed = keyed_sum(&out, newest);
        out.extend_from_slice(&keyed);
        // Unkeyed, so that damage is told from a wrong key.
        let sum = blake3::hash(&out);
        out.extend_from_slice(sum.as_bytes());
        Ok(out)
    }

    /// The file and its keyed sum, which only an unlocked key can check.
    fn decode(bytes: &[u8]) -> Result<(Self, [u8; SUM]), &'static str> {
        const SHORT: &str = "is cut short";
        let at = bytes.len().checked_sub(SUM).ok_or(SHORT)?;
        if blake3::hash(&bytes[..at]).as_bytes() != &bytes[at..] {
            return Err("does not match its checksum");
        }
        let end = at.checked_sub(SUM).ok_or(SHORT)?;
        let keyed = bytes[end..at].try_into().expect("32 bytes");
        let mut rest = &bytes[..end];
        let mut take = |n: usize| -> Result<&[u8], &'static str> {
            let (taken, left) = rest.split_at_checked(n).ok_or(SHORT)?;
            rest = left;
            Ok(taken)
        };
        if take(8)? != KEYS_MAGIC {
            return Err("is not a key file");
        }
        if take(2)? != KEYS_VERSION.to_le_bytes() {
            return Err("has a version this build does not know");
        }
        let database = take(16)?.try_into().expect("16 bytes");
        let has_recovery = take(1)?[0] == 1;
        let public: [u8; 32] = take(32)?.try_into().expect("32 bytes");
        let count = u32::from_le_bytes(take(4)?.try_into().expect("4 bytes"));
        let mut keys: Vec<LockedKey> = Vec::new();
        for _ in 0..count {
            let number = u32::from_le_bytes(take(4)?.try_into().expect("4 bytes"));
            let mut wrapped = [Vec::new(), Vec::new()];
            for out in &mut wrapped {
                let len = u16::from_le_bytes(take(2)?.try_into().expect("2 bytes"));
                *out = take(usize::from(len))?.to_vec();
            }
            if keys.last().is_some_and(|last| last.number >= number) {
                return Err("lists its keys out of order");
            }
            let [by_master, by_recovery] = wrapped;
            keys.push(LockedKey {
                number,
                by_master,
                by_recovery,
            });
        }
        if keys.is_empty() {
            return Err("holds no key");
        }
        let recovery = has_recovery.then_some(RecoveryPublicKey(public));
        Ok((
            Self {
                database,
                recovery,
                keys,
            },
            keyed,
        ))
    }

    fn lock(
        &self,
        provider: &dyn KeyProvider,
        number: u32,
        key: &Key,
    ) -> Result<LockedKey, StorageError> {
        let context = self.context(number);
        let by_master = provider.wrap(&context, key)?;
        // Nothing is written before the lock is known to open again.
        let back = provider.unwrap(&context, &by_master)?;
        if back[..] != key[..] {
            return Err(StorageError::KeyUnavailable(
                "the key provider unlocks another key than it locked".into(),
            ));
        }
        let by_recovery = match &self.recovery {
            Some(recovery) => recovery.wrap(&context, key)?,
            None => Vec::new(),
        };
        Ok(LockedKey {
            number,
            by_master,
            by_recovery,
        })
    }
}

impl From<KeyError> for StorageError {
    fn from(err: KeyError) -> Self {
        match err {
            KeyError::Wrong => Self::WrongKey,
            KeyError::Unavailable(why) => Self::KeyUnavailable(why),
        }
    }
}

type Opened = Vec<(u32, Key)>;

/// The bytes of a key file that can be read, and what is in it.
struct FoundKeys {
    bytes: Vec<u8>,
    file: KeyFile,
    keyed: [u8; SUM],
}

/// The key files that read well, `keys.bin` first, or why none does.
fn find_keys(root: &Path) -> Result<Vec<FoundKeys>, StorageError> {
    let mut found = Vec::new();
    let mut why = Vec::new();
    for path in [keys_path(root), backup_path(root)] {
        match std::fs::read(&path) {
            Ok(bytes) => match KeyFile::decode(&bytes) {
                Ok((file, keyed)) => found.push(FoundKeys { bytes, file, keyed }),
                Err(reason) => why.push(format!("{} {reason}", path.display())),
            },
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                why.push(format!("{} is missing", path.display()));
            }
            Err(err) => return Err(err.into()),
        }
    }
    if found.is_empty() {
        return Err(StorageError::KeysDamaged(why.join("; ")));
    }
    Ok(found)
}

/// Unlock every key of the first key file with `unlock`. The backup is used
/// only when `keys.bin` cannot be read, not when the key does not fit it.
fn unlock(
    root: &Path,
    unlock: impl Fn(&KeyContext, &LockedKey) -> Result<Key, StorageError>,
) -> Result<(FoundKeys, Opened), StorageError> {
    let found = find_keys(root)?.swap_remove(0);
    let mut opened = Vec::with_capacity(found.file.keys.len());
    for key in &found.file.keys {
        let context = found.file.context(key.number);
        opened.push((key.number, unlock(&context, key)?));
    }
    let newest = &opened.last().expect("a key file holds a key").1;
    if keyed_sum(&found.file.body()?, newest) != found.keyed {
        return Err(StorageError::KeysDamaged(
            "meta/keys.bin was changed by someone without its key".into(),
        ));
    }
    Ok((found, opened))
}

fn write_keys(root: &Path, bytes: &[u8]) -> io::Result<()> {
    crate::fsio::write_atomic(&keys_path(root), bytes)?;
    crate::fsio::write_atomic(&backup_path(root), bytes)
}

fn unlock_with(
    root: &Path,
    provider: &dyn KeyProvider,
) -> Result<(FoundKeys, Opened), StorageError> {
    unlock(root, |context, key| {
        Ok(provider.unwrap(context, &key.by_master)?)
    })
}

/// Open the encrypted database at `root`. Reads nothing but the key files,
/// and writes only to give a damaged one its good copy, once the key fits.
pub(crate) fn open_vault(root: &Path, encryption: &Encryption) -> Result<DbRoot, StorageError> {
    let (found, opened) = unlock_with(root, &*encryption.provider)?;
    for path in [keys_path(root), backup_path(root)] {
        if std::fs::read(&path).ok().as_ref() != Some(&found.bytes) {
            crate::fsio::write_atomic(&path, &found.bytes)?;
        }
    }
    Ok(DbRoot::new(root, Some(Arc::new(Vault::new(opened)))))
}

/// Give the new database at `root` its first data key. A creation that
/// crashed before the format was written may have left key files: they are
/// used if the key fits. If not, they are replaced only while nothing has
/// been written under them.
pub(crate) fn create_vault(root: &Path, encryption: &Encryption) -> Result<DbRoot, StorageError> {
    if keys_path(root).exists() {
        match open_vault(root, encryption) {
            Err(_) if !has_data(root) => {}
            opened => return opened,
        }
    }
    let mut file = KeyFile {
        database: random()?,
        recovery: encryption.recovery,
        keys: Vec::new(),
    };
    let key: Key = Zeroizing::new(random()?);
    file.keys.push(file.lock(&*encryption.provider, 1, &key)?);
    write_keys(root, &file.encode(&key)?)?;
    Ok(DbRoot::new(
        root,
        Some(Arc::new(Vault::new(vec![(1, key)]))),
    ))
}

/// Whether `root` holds more than the start of a database.
pub(crate) fn has_data(root: &Path) -> bool {
    ["shards", "sessions", "counters.bin"]
        .iter()
        .any(|name| root.path().join(name).exists())
}

/// The database at `root` with its keys, for code that reads the files of a
/// closed database: with `encryption` when it is encrypted, plain when it is
/// not.
pub fn unlock_root(root: &Path, encryption: Option<&Encryption>) -> Result<DbRoot, StorageError> {
    match (crate::format::is_encrypted(root)?, encryption) {
        (true, Some(encryption)) => open_vault(root, encryption),
        (true, None) => Err(StorageError::KeyRequired),
        (false, None) => Ok(DbRoot::new(root, None)),
        (false, Some(_)) => Err(StorageError::NotEncrypted),
    }
}

fn require_encrypted(root: &Path) -> Result<(), StorageError> {
    if crate::format::is_encrypted(root)? {
        Ok(())
    } else {
        Err(StorageError::NotEncrypted)
    }
}

/// Lock every key of `opened` with `provider` and replace the key files.
fn relock(
    root: &Path,
    mut file: KeyFile,
    opened: &Opened,
    provider: &dyn KeyProvider,
) -> Result<(), StorageError> {
    let mut keys = Vec::with_capacity(opened.len());
    for (number, key) in opened {
        keys.push(file.lock(provider, *number, key)?);
    }
    file.keys = keys;
    let newest = &opened.last().expect("a database has a key").1;
    write_keys(root, &file.encode(newest)?)?;
    Ok(())
}

/// Lock the data keys of the closed database at `root` with `new` in place
/// of `old`. No other file changes, so it is quick at any size. Backups made
/// before still open with `old`.
pub fn change_master_key(
    root: impl AsRef<Path>,
    old: &dyn KeyProvider,
    new: &dyn KeyProvider,
) -> Result<(), StorageError> {
    let root = root.as_ref();
    require_encrypted(root)?;
    let _lock = FolderLock::take(root)?;
    let (found, opened) = unlock_with(root, old)?;
    relock(root, found.file, &opened, new)
}

/// Set or remove the recovery key of the closed database at `root`.
pub fn set_recovery_key(
    root: impl AsRef<Path>,
    provider: &dyn KeyProvider,
    recovery: Option<RecoveryPublicKey>,
) -> Result<(), StorageError> {
    let root = root.as_ref();
    require_encrypted(root)?;
    let _lock = FolderLock::take(root)?;
    let (mut found, opened) = unlock_with(root, provider)?;
    found.file.recovery = recovery;
    relock(root, found.file, &opened, provider)
}

/// Give the closed database at `root` a new data key and return its number.
/// Files written from now on use it. Files that exist keep theirs until they
/// are written again; a compaction does that for blocks. To leave the old
/// keys behind at once, copy the database with
/// [`crate::copy::copy_database`].
pub fn add_data_key(
    root: impl AsRef<Path>,
    provider: &dyn KeyProvider,
) -> Result<u32, StorageError> {
    let root = root.as_ref();
    require_encrypted(root)?;
    let _lock = FolderLock::take(root)?;
    let (found, mut opened) = unlock_with(root, provider)?;
    let number = opened
        .last()
        .and_then(|(number, _)| number.checked_add(1))
        .ok_or_else(|| StorageError::Corrupt("no data key numbers left".into()))?;
    opened.push((number, Zeroizing::new(random()?)));
    relock(root, found.file, &opened, provider)?;
    Ok(number)
}

/// The master key is lost: unlock the closed database at `root` with its
/// recovery secret and lock it with `new`.
pub fn recover_master_key(
    root: impl AsRef<Path>,
    secret: &RecoverySecret,
    new: &dyn KeyProvider,
) -> Result<(), StorageError> {
    let root = root.as_ref();
    require_encrypted(root)?;
    let _lock = FolderLock::take(root)?;
    let (found, opened) = unlock(root, |context, key| {
        if key.by_recovery.is_empty() {
            return Err(StorageError::KeyUnavailable(
                "this database has no recovery key".into(),
            ));
        }
        secret
            .unwrap(context, &key.by_recovery)
            .ok_or(StorageError::WrongKey)
    })?;
    relock(root, found.file, &opened, new)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context() -> KeyContext {
        KeyContext {
            database: [7; 16],
            number: 1,
        }
    }

    #[test]
    fn a_locked_key_opens_only_with_its_key_and_its_place() {
        let master = MasterKey::generate().unwrap();
        let wrapped = master.wrap(&context(), &[5; 32]).unwrap();
        assert_eq!(*master.unwrap(&context(), &wrapped).unwrap(), [5; 32]);
        let mut other = context();
        other.number = 2;
        assert_eq!(master.unwrap(&other, &wrapped), Err(KeyError::Wrong));
        let stranger = MasterKey::generate().unwrap();
        assert_eq!(stranger.unwrap(&context(), &wrapped), Err(KeyError::Wrong));
        for at in 0..wrapped.len() {
            let mut bad = wrapped.clone();
            bad[at] ^= 1;
            assert_eq!(master.unwrap(&context(), &bad), Err(KeyError::Wrong));
        }
    }

    #[test]
    fn a_recovery_lock_opens_only_with_its_secret() {
        let secret = RecoverySecret::generate().unwrap();
        let wrapped = secret.public().wrap(&context(), &[5; 32]).unwrap();
        assert_eq!(*secret.unwrap(&context(), &wrapped).unwrap(), [5; 32]);
        let kept = RecoverySecret::from_bytes(*secret.to_bytes());
        assert!(kept.unwrap(&context(), &wrapped).is_some());
        let stranger = RecoverySecret::generate().unwrap();
        assert!(stranger.unwrap(&context(), &wrapped).is_none());
        assert!(secret.unwrap(&context(), &wrapped[..40]).is_none());
        assert!(
            RecoveryPublicKey::from_bytes([0; 32])
                .wrap(&context(), &[5; 32])
                .is_err(),
            "a point that gives every sender the same secret"
        );
    }

    #[test]
    fn a_key_file_round_trips_and_notices_every_changed_byte() {
        let master = MasterKey::generate().unwrap();
        let secret = RecoverySecret::generate().unwrap();
        let mut file = KeyFile {
            database: [3; 16],
            recovery: Some(secret.public()),
            keys: Vec::new(),
        };
        let key: Key = Zeroizing::new([9; 32]);
        for number in [1, 2] {
            file.keys.push(file.lock(&master, number, &key).unwrap());
        }
        let bytes = file.encode(&key).unwrap();
        assert_eq!(KeyFile::decode(&bytes).unwrap().0, file);
        for at in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[at] ^= 1;
            assert!(KeyFile::decode(&bad).is_err(), "byte {at}");
        }
        for len in 0..bytes.len() {
            assert!(KeyFile::decode(&bytes[..len]).is_err(), "cut at {len}");
        }
    }

    #[test]
    fn debug_output_shows_no_key() {
        let master = MasterKey::from_bytes([0xAB; 32]);
        let secret = RecoverySecret::from_bytes([0xAB; 32]);
        let text = format!(
            "{master:?} {secret:?} {:?}",
            Encryption::new(Arc::new(master.clone()))
        );
        assert!(
            !text.contains("171") && !text.to_lowercase().contains("ab, "),
            "{text}"
        );
    }
}
