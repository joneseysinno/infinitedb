//! Saves as bytes.
//!
//! A save is what one `commit` wrote. It travels whole and is imported
//! alone: a beam never arrives without its load, and every point in the
//! history is the same on every copy.
//!
//! All numbers are little endian. A save:
//!
//! ```text
//! u32 writers, each: u32 session, u128 replica, u32 session there
//! u32 claims,  each: u32 length, the claim in infinite-db's own encoding
//! ```
//!
//! A push is `IDBSYNP1`, edition u128, replica u128, number u64, id u128,
//! u32 saves and the saves, each after its u64 length. A page is `IDBSYNG1`,
//! edition u128, next u64, head u64, and the saves in the same way.

use std::collections::BTreeMap;
use std::fmt;

use infinite_db::claim_codec::{decode_claim, encode_claim};
use infinite_db::replica::{ImportBatch, ReplicaId, Writer};
use infinite_db::{Claim, CommitSpan, Database, EngineError, SessionId};

const PUSH: &[u8; 8] = b"IDBSYNP1";
const PAGE: &[u8; 8] = b"IDBSYNG1";
const WRITER_BYTES: usize = 24;

/// The bytes are not what they should be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireError(pub &'static str);

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "bad bytes: {}", self.0)
    }
}

impl std::error::Error for WireError {}

/// Reads from bytes a stranger may have made: it checks every length before
/// it believes it.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], WireError> {
        let (taken, rest) = self.0.split_at_checked(n).ok_or(WireError("cut short"))?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        Ok(self.take(N)?.try_into().expect("N bytes"))
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn u128(&mut self) -> Result<u128, WireError> {
        Ok(u128::from_le_bytes(self.array()?))
    }

    /// A count of things that take at least `each` bytes.
    fn count(&mut self, each: usize) -> Result<usize, WireError> {
        let count = self.u32()? as usize;
        if count > self.0.len() / each {
            return Err(WireError("a count is more than there is"));
        }
        Ok(count)
    }

    fn magic(&mut self, magic: &[u8; 8]) -> Result<(), WireError> {
        match &self.array::<8>()? == magic {
            true => Ok(()),
            false => Err(WireError("another format or version")),
        }
    }

    fn end(&self) -> Result<(), WireError> {
        match self.0 {
            [] => Ok(()),
            _ => Err(WireError("something after the end")),
        }
    }
}

/// What one commit wrote, for another database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Save {
    /// Who wrote each session the claims name.
    pub writers: BTreeMap<SessionId, Writer>,
    pub claims: Vec<Claim>,
}

impl Save {
    /// The commits `spans` name, as one save. Most are one commit; an import
    /// that a crash cut in two is two.
    pub fn read(db: &Database, spans: &[CommitSpan]) -> Result<Self, EngineError> {
        let mut claims = Vec::new();
        for span in spans {
            let found = db.commit_claims(span);
            claims.extend(found.map_err(|err| EngineError::Intent(err.to_string()))?);
        }
        Self::of(db, claims)
    }

    pub fn of(db: &Database, claims: Vec<Claim>) -> Result<Self, EngineError> {
        let ImportBatch {
            writers, claims, ..
        } = db.export_batch(claims)?;
        Ok(Self { writers, claims })
    }

    /// Store it in `db`. What `db` has already is left out.
    pub fn import(self, db: &Database, source: ReplicaId) -> Result<(), EngineError> {
        db.import_batch(ImportBatch {
            source,
            writers: self.writers,
            claims: self.claims,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(self.writers.len() as u32).to_le_bytes());
        for (session, writer) in &self.writers {
            out.extend_from_slice(&session.0.to_le_bytes());
            out.extend_from_slice(&writer.replica.0.to_le_bytes());
            out.extend_from_slice(&writer.session.0.to_le_bytes());
        }
        out.extend_from_slice(&(self.claims.len() as u32).to_le_bytes());
        for claim in &self.claims {
            let bytes = encode_claim(claim);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(&bytes);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader(bytes);
        let mut writers = BTreeMap::new();
        for _ in 0..reader.count(WRITER_BYTES)? {
            let session = SessionId(reader.u32()?);
            let writer = Writer {
                replica: ReplicaId(reader.u128()?),
                session: SessionId(reader.u32()?),
            };
            if writers.insert(session, writer).is_some() {
                return Err(WireError("a session has two writers"));
            }
        }
        let mut claims = Vec::new();
        for _ in 0..reader.count(5)? {
            let length = reader.u32()? as usize;
            let claim = decode_claim(reader.take(length)?);
            claims.push(claim.map_err(|_| WireError("a claim does not read"))?);
        }
        reader.end()?;
        if claims.is_empty() {
            return Err(WireError("an empty save"));
        }
        Ok(Self { writers, claims })
    }
}

fn put_saves(out: &mut Vec<u8>, saves: &[Vec<u8>]) {
    out.extend_from_slice(&(saves.len() as u32).to_le_bytes());
    for save in saves {
        out.extend_from_slice(&(save.len() as u64).to_le_bytes());
        out.extend_from_slice(save);
    }
}

fn take_saves(reader: &mut Reader) -> Result<Vec<Vec<u8>>, WireError> {
    let count = reader.count(8)?;
    let mut saves = Vec::with_capacity(count);
    for _ in 0..count {
        let length = usize::try_from(reader.u64()?).map_err(|_| WireError("cut short"))?;
        saves.push(reader.take(length)?.to_vec());
    }
    reader.end()?;
    Ok(saves)
}

/// Saves on their way to the server, encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Push {
    pub edition: u128,
    /// The database they are from.
    pub replica: ReplicaId,
    /// One more than the last push the server took.
    pub number: u64,
    /// Drawn once for this push. The same again is the same push sent twice.
    pub id: u128,
    pub saves: Vec<Vec<u8>>,
}

impl Push {
    /// Bytes around the saves, and around each.
    pub const HEADER: usize = 8 + 16 + 16 + 8 + 16 + 4;
    pub const PER_SAVE: usize = 8;

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::from(PUSH.as_slice());
        out.extend_from_slice(&self.edition.to_le_bytes());
        out.extend_from_slice(&self.replica.0.to_le_bytes());
        out.extend_from_slice(&self.number.to_le_bytes());
        out.extend_from_slice(&self.id.to_le_bytes());
        put_saves(&mut out, &self.saves);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader(bytes);
        reader.magic(PUSH)?;
        Ok(Self {
            edition: reader.u128()?,
            replica: ReplicaId(reader.u128()?),
            number: reader.u64()?,
            id: reader.u128()?,
            saves: take_saves(&mut reader)?,
        })
    }
}

/// Saves on their way from the server, encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub edition: u128,
    /// Ask for what is after this next.
    pub next: u64,
    /// How many saves the server has. At `next`, this was the last page.
    pub head: u64,
    pub saves: Vec<Vec<u8>>,
}

impl Page {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::from(PAGE.as_slice());
        out.extend_from_slice(&self.edition.to_le_bytes());
        out.extend_from_slice(&self.next.to_le_bytes());
        out.extend_from_slice(&self.head.to_le_bytes());
        put_saves(&mut out, &self.saves);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        let mut reader = Reader(bytes);
        reader.magic(PAGE)?;
        Ok(Self {
            edition: reader.u128()?,
            next: reader.u64()?,
            head: reader.u64()?,
            saves: take_saves(&mut reader)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use infinite_db::{HlcStamp, Kind, NodeId, RevisionId, SpaceId};

    fn save() -> Save {
        let claim = |id| {
            let at = RevisionId::from_stamp(HlcStamp {
                physical_ms: 1_800_000_000_000,
                logical: 0,
                session: 3,
                sequence: id,
            });
            Claim::new(
                NodeId::from_raw(id.into()),
                at,
                SpaceId(1),
                Kind::new("note"),
            )
            .with_session(SessionId(3))
            .with_payload(vec![id as u8; 9])
        };
        let writer = Writer {
            replica: ReplicaId(77),
            session: SessionId(3),
        };
        Save {
            writers: [(SessionId(3), writer)].into(),
            claims: vec![claim(1), claim(2)],
        }
    }

    fn push() -> Push {
        Push {
            edition: 1,
            replica: ReplicaId(77),
            number: 4,
            id: 5,
            saves: vec![save().encode(), save().encode()],
        }
    }

    #[test]
    fn what_is_written_is_read() {
        assert_eq!(Save::decode(&save().encode()).unwrap(), save());
        let bytes = push().encode();
        let saves: usize = push().saves.iter().map(|s| s.len() + Push::PER_SAVE).sum();
        assert_eq!(bytes.len(), Push::HEADER + saves);
        assert_eq!(Push::decode(&bytes).unwrap(), push());
        let page = Page {
            edition: 1,
            next: 2,
            head: 3,
            saves: push().saves,
        };
        assert_eq!(Page::decode(&page.encode()).unwrap(), page);
        assert!(Page::decode(&bytes).is_err());
    }

    /// Cut anywhere, or with any byte changed, it is an error or another
    /// well formed value. It never panics or asks for the memory it claims.
    #[test]
    fn damaged_bytes_do_not_panic() {
        for bytes in [save().encode(), push().encode()] {
            for cut in 0..bytes.len() {
                assert!(Save::decode(&bytes[..cut]).is_err());
                assert!(Push::decode(&bytes[..cut]).is_err());
            }
            for at in 0..bytes.len() {
                for value in [0, 1, 0x7f, 0x80, 0xff] {
                    let mut bytes = bytes.clone();
                    bytes[at] = value;
                    let _ = Save::decode(&bytes);
                    if let Ok(push) = Push::decode(&bytes) {
                        for save in push.saves {
                            let _ = Save::decode(&save);
                        }
                    }
                }
            }
            let longer = [&bytes[..], &[0]].concat();
            assert!(Save::decode(&longer).is_err() && Push::decode(&longer).is_err());
        }
    }
}
