//! Version 1 request and response bytes. A frame is a length prefix around this
//! payload; the version byte is the first byte of the payload.

use std::io::{self, Read, Write};

use infinite_db_vkey::codec::{decode as decode_key, encode as encode_key};

use crate::branch::BranchId;
use crate::claim::Claim;
use crate::claim_codec::{decode_claim, encode_claim};
use crate::hlc::HlcStamp;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity};
use crate::merge::MergeStrategy;
use crate::presence::Presence;
use crate::provenance::FrameId;
use crate::session::VersionVector;

use super::api::{ApiError, Request, Response, WireSpan};
use super::auth::AuthToken;

pub const VERSION: u8 = 1;
pub const MAX_FRAME: usize = 64 * 1024 * 1024;
/// The most a frame reader allocates before the bytes arrive.
pub(crate) const FRAME_PREALLOC: usize = 64 * 1024;

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self { buf: vec![VERSION] }
    }

    fn u8(&mut self, value: u8) {
        self.buf.push(value);
    }

    fn u16(&mut self, value: u16) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn u128(&mut self, value: u128) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "field exceeds u32"))?;
        self.u32(len);
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    fn str(&mut self, value: &str) -> io::Result<()> {
        self.bytes(value.as_bytes())
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> io::Result<Self> {
        if buf.first().copied() != Some(VERSION) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported wire version",
            ));
        }
        Ok(Self { buf, at: 1 })
    }

    fn u8(&mut self) -> io::Result<u8> {
        let byte = *self.buf.get(self.at).ok_or_else(truncated)?;
        self.at += 1;
        Ok(byte)
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn u128(&mut self) -> io::Result<u128> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }

    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    fn str(&mut self) -> io::Result<String> {
        let bytes = self.bytes()?;
        std::str::from_utf8(bytes)
            .map(str::to_string)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
    }

    fn finish(self) -> io::Result<()> {
        if self.at != self.buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing bytes"));
        }
        Ok(())
    }

    fn remaining(&self) -> bool {
        self.at < self.buf.len()
    }

    /// A `u32` element count that the bytes left can actually hold.
    ///
    /// `min_bytes` is the smallest encoding of one element. A count that
    /// claims more elements than could fit is rejected before any allocation,
    /// so a short frame cannot ask for a huge `Vec`.
    fn count(&mut self, min_bytes: usize) -> io::Result<usize> {
        let count = self.u32()? as usize;
        let left = self.buf.len() - self.at;
        if count.saturating_mul(min_bytes.max(1)) > left {
            return Err(truncated());
        }
        Ok(count)
    }

    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(len)
            .filter(|end| *end <= self.buf.len())
            .ok_or_else(truncated)?;
        let slice = &self.buf[self.at..end];
        self.at = end;
        Ok(slice)
    }
}

fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "truncated frame")
}

pub fn encode_request(request: &Request) -> io::Result<Vec<u8>> {
    let mut out = Writer::new();
    match request {
        Request::Ping => out.u8(0),
        Request::Assert(claim) => {
            out.u8(1);
            out.bytes(&encode_claim(claim))?;
        }
        Request::Tombstone { id, scope, kind } => {
            out.u8(2);
            out.u128(id.raw());
            out.u64(scope.0);
            out.str(kind.as_str())?;
        }
        Request::Commit => out.u8(3),
        Request::Fetch { id } => {
            out.u8(4);
            out.u128(id.raw());
        }
        Request::Incident {
            node,
            polarity,
            kind,
        } => {
            out.u8(5);
            out.u128(node.raw());
            out.u8(polarity_byte(*polarity));
            match kind {
                Some(kind) => out.str(kind.as_str())?,
                None => out.str("")?,
            }
        }
        Request::ChartCell { container, cell } => {
            out.u8(6);
            out.u128(container.raw());
            out.bytes(&encode_key(cell))?;
        }
        Request::ChartBox { container, lanes } => {
            out.u8(7);
            out.u128(container.raw());
            out.u32(lanes.len() as u32);
            for lane in lanes {
                out.u64(lane.lo_bits);
                out.u64(lane.hi_bits);
                out.u16(lane.len_bits);
            }
        }
        Request::Presence { id, token } => {
            out.u8(8);
            out.u128(id.raw());
            match token {
                None => out.u8(0),
                Some(token) => {
                    out.u8(1);
                    out.u128(*token);
                }
            }
        }
        Request::IterateKind {
            frame,
            scope,
            kind,
            token,
        } => {
            out.u8(9);
            out.u64(frame.0);
            out.u64(scope.0);
            out.str(kind.as_str())?;
            match token {
                None => out.u8(0),
                Some(token) => {
                    out.u8(1);
                    out.u128(*token);
                }
            }
        }
        Request::SealCut => out.u8(10),
        Request::Subscribe { cursor, limit } => {
            out.u8(11);
            put_vector(&mut out, cursor)?;
            out.u32(*limit);
        }
        Request::Fork { name, scopes } => {
            out.u8(12);
            out.str(name)?;
            out.u32(scopes.len() as u32);
            for scope in scopes {
                out.u64(scope.0);
            }
        }
        Request::Hello { token } => {
            out.u8(14);
            out.bytes(token.as_bytes())?;
        }
        Request::Merge { branch, strategy } => {
            out.u8(13);
            out.u64(branch.0);
            out.u8(strategy_byte(*strategy));
        }
    }
    Ok(out.buf)
}

pub fn decode_request(bytes: &[u8]) -> io::Result<Request> {
    let mut input = Reader::new(bytes)?;
    let request = match input.u8()? {
        0 => Request::Ping,
        1 => Request::Assert(Box::new(decode_claim(input.bytes()?).map_err(codec_err)?)),
        2 => Request::Tombstone {
            id: NodeId::from_raw(input.u128()?),
            scope: SpaceId(input.u64()?),
            kind: Kind::new(input.str()?),
        },
        3 => Request::Commit,
        4 => Request::Fetch {
            id: NodeId::from_raw(input.u128()?),
        },
        5 => {
            let node = NodeId::from_raw(input.u128()?);
            let polarity = polarity_of(input.u8()?)?;
            let kind = if !input.remaining() {
                None
            } else {
                let text = input.str()?;
                if text.is_empty() {
                    None
                } else {
                    Some(Kind::new(text))
                }
            };
            Request::Incident {
                node,
                polarity,
                kind,
            }
        }
        6 => Request::ChartCell {
            container: NodeId::from_raw(input.u128()?),
            cell: decode_key(input.bytes()?).map_err(codec_err)?,
        },
        7 => {
            let container = NodeId::from_raw(input.u128()?);
            // lo_bits u64 + hi_bits u64 + len_bits u16.
            let count = input.count(18)?;
            let mut lanes = Vec::with_capacity(count);
            for _ in 0..count {
                lanes.push(WireSpan {
                    lo_bits: input.u64()?,
                    hi_bits: input.u64()?,
                    len_bits: input.u16()?,
                });
            }
            Request::ChartBox { container, lanes }
        }
        8 => Request::Presence {
            id: NodeId::from_raw(input.u128()?),
            token: optional_token(&mut input)?,
        },
        9 => Request::IterateKind {
            frame: FrameId(input.u64()?),
            scope: SpaceId(input.u64()?),
            kind: Kind::new(input.str()?),
            token: optional_token(&mut input)?,
        },
        10 => Request::SealCut,
        11 => Request::Subscribe {
            cursor: take_vector(&mut input)?,
            limit: input.u32()?,
        },
        12 => {
            let name = input.str()?;
            let count = input.count(8)?;
            let mut scopes = Vec::with_capacity(count);
            for _ in 0..count {
                scopes.push(SpaceId(input.u64()?));
            }
            Request::Fork { name, scopes }
        }
        13 => Request::Merge {
            branch: BranchId(input.u64()?),
            strategy: strategy_of(input.u8()?)?,
        },
        14 => Request::Hello {
            token: AuthToken::new(input.bytes()?.to_vec()),
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown request",
            ));
        }
    };
    input.finish()?;
    Ok(request)
}

pub fn encode_response(response: &Response) -> io::Result<Vec<u8>> {
    let mut out = Writer::new();
    match response {
        Response::Pong => out.u8(0),
        Response::Ack { revision } => {
            out.u8(1);
            out.u128(revision.stamp().pack());
        }
        Response::Claims(claims) => {
            out.u8(2);
            put_claims(&mut out, claims)?;
        }
        Response::Ids(ids) => {
            out.u8(3);
            out.u32(ids.len() as u32);
            for id in ids {
                out.u128(id.raw());
            }
        }
        Response::Presence(presence) => {
            out.u8(4);
            match presence {
                Presence::Silent => out.u8(0),
                Presence::Buried { last } => {
                    out.u8(1);
                    out.u128(last.stamp().pack());
                }
                Presence::Present(claim) => {
                    out.u8(2);
                    out.bytes(&encode_claim(claim))?;
                }
                Presence::Empty(claim) => {
                    out.u8(3);
                    out.bytes(&encode_claim(claim))?;
                }
                Presence::Denied(claim) => {
                    out.u8(4);
                    out.bytes(&encode_claim(claim))?;
                }
            }
        }
        Response::Cut { token } => {
            out.u8(5);
            out.u128(*token);
        }
        Response::Feed(claims) => {
            out.u8(6);
            put_claims(&mut out, claims)?;
        }
        Response::Committed { last } => {
            out.u8(7);
            out.u128(last.stamp().pack());
        }
        Response::Forked(id) => {
            out.u8(8);
            out.u64(id.0);
        }
        Response::Merged { applied } => {
            out.u8(9);
            out.u32(*applied as u32);
        }
        Response::Welcome => out.u8(11),
        Response::Error(err) => {
            out.u8(10);
            put_error(&mut out, err)?;
        }
    }
    Ok(out.buf)
}

pub fn decode_response(bytes: &[u8]) -> io::Result<Response> {
    let mut input = Reader::new(bytes)?;
    let response = match input.u8()? {
        0 => Response::Pong,
        1 => Response::Ack {
            revision: revision(input.u128()?),
        },
        2 => Response::Claims(take_claims(&mut input)?),
        3 => {
            let count = input.count(16)?;
            let mut ids = Vec::with_capacity(count);
            for _ in 0..count {
                ids.push(NodeId::from_raw(input.u128()?));
            }
            Response::Ids(ids)
        }
        4 => Response::Presence(match input.u8()? {
            0 => Presence::Silent,
            1 => Presence::Buried {
                last: revision(input.u128()?),
            },
            2 => Presence::Present(Box::new(decode_claim(input.bytes()?).map_err(codec_err)?)),
            3 => Presence::Empty(Box::new(decode_claim(input.bytes()?).map_err(codec_err)?)),
            4 => Presence::Denied(Box::new(decode_claim(input.bytes()?).map_err(codec_err)?)),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unknown presence",
                ));
            }
        }),
        5 => Response::Cut {
            token: input.u128()?,
        },
        6 => Response::Feed(take_claims(&mut input)?),
        7 => Response::Committed {
            last: revision(input.u128()?),
        },
        8 => Response::Forked(BranchId(input.u64()?)),
        9 => Response::Merged {
            applied: input.u32()? as usize,
        },
        10 => Response::Error(take_error(&mut input)?),
        11 => Response::Welcome,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown response",
            ));
        }
    };
    input.finish()?;
    Ok(response)
}

/// Length and payload in one buffer. Sent in two writes, the second waits
/// for the peer to acknowledge the first, about 40 ms (D-050-79).
pub(super) fn framed(payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    frame.extend_from_slice(payload);
    frame
}

pub fn write_payload<W: Write>(sink: &mut W, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds 64 MiB",
        ));
    }
    sink.write_all(&framed(payload))?;
    sink.flush()
}

pub fn read_payload<R: Read>(src: &mut R) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 8];
    src.read_exact(&mut len_buf)?;
    let len = u64::from_le_bytes(len_buf) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds 64 MiB",
        ));
    }
    // Grow with the bytes that arrive instead of trusting the prefix: a peer
    // that announces 64 MiB and sends nothing costs nothing.
    let mut payload = Vec::with_capacity(len.min(FRAME_PREALLOC));
    src.take(len as u64).read_to_end(&mut payload)?;
    if payload.len() != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "frame ended before its length",
        ));
    }
    Ok(payload)
}

fn put_claims(out: &mut Writer, claims: &[Claim]) -> io::Result<()> {
    out.u32(claims.len() as u32);
    for claim in claims {
        out.bytes(&encode_claim(claim))?;
    }
    Ok(())
}

fn take_claims(input: &mut Reader<'_>) -> io::Result<Vec<Claim>> {
    // Each claim is at least its u32 length prefix.
    let count = input.count(4)?;
    let mut claims = Vec::with_capacity(count);
    for _ in 0..count {
        claims.push(decode_claim(input.bytes()?).map_err(codec_err)?);
    }
    Ok(claims)
}

/// Same layout as [`VersionVector::encode_into`]: a vector with nothing
/// folded is the original count-then-entries form; a folded one sets the
/// count's high bit and carries `folded_below` and `folded_ceiling`.
const VECTOR_FOLDED: u32 = 0x8000_0000;

fn put_vector(out: &mut Writer, vector: &VersionVector) -> io::Result<()> {
    let count = u32::try_from(vector.len())
        .ok()
        .filter(|count| count & VECTOR_FOLDED == 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "version vector too large"))?;
    if vector.folded_below() == 0 && vector.folded_ceiling() == RevisionId::ZERO {
        out.u32(count);
    } else {
        out.u32(count | VECTOR_FOLDED);
        out.u32(vector.folded_below());
        out.u128(vector.folded_ceiling().stamp().pack());
    }
    for (session, revision) in vector.iter() {
        out.u32(session.0);
        out.u128(revision.stamp().pack());
    }
    Ok(())
}

fn take_vector(input: &mut Reader<'_>) -> io::Result<VersionVector> {
    // decode_from checks every count against the bytes left.
    VersionVector::decode_from(input.buf, &mut input.at).map_err(codec_err)
}

fn put_error(out: &mut Writer, err: &ApiError) -> io::Result<()> {
    match err {
        ApiError::Unauthorized => out.u8(1),
        ApiError::CutRequired => out.u8(2),
        ApiError::InvalidCut => out.u8(3),
        ApiError::BehindRetention => out.u8(4),
        ApiError::Busy { retry_hint_ms } => {
            out.u8(5);
            out.u64(*retry_hint_ms);
        }
        ApiError::Rejected(message) => {
            out.u8(6);
            out.str(message)?;
        }
        ApiError::Internal(message) => {
            out.u8(7);
            out.str(message)?;
        }
    }
    Ok(())
}

fn take_error(input: &mut Reader<'_>) -> io::Result<ApiError> {
    Ok(match input.u8()? {
        1 => ApiError::Unauthorized,
        2 => ApiError::CutRequired,
        3 => ApiError::InvalidCut,
        4 => ApiError::BehindRetention,
        5 => ApiError::Busy {
            retry_hint_ms: input.u64()?,
        },
        6 => ApiError::Rejected(input.str()?),
        7 => ApiError::Internal(input.str()?),
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown error")),
    })
}

fn optional_token(input: &mut Reader<'_>) -> io::Result<Option<u128>> {
    match input.u8()? {
        0 => Ok(None),
        1 => Ok(Some(input.u128()?)),
        _ => Err(io::Error::new(io::ErrorKind::InvalidData, "bad token flag")),
    }
}

fn revision(packed: u128) -> RevisionId {
    RevisionId::from_stamp(HlcStamp::unpack(packed))
}

fn polarity_byte(polarity: Option<Polarity>) -> u8 {
    match polarity {
        None => 0,
        Some(Polarity::Neutral) => 1,
        Some(Polarity::Tail) => 2,
        Some(Polarity::Head) => 3,
    }
}

fn polarity_of(byte: u8) -> io::Result<Option<Polarity>> {
    Ok(match byte {
        0 => None,
        1 => Some(Polarity::Neutral),
        2 => Some(Polarity::Tail),
        3 => Some(Polarity::Head),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown polarity",
            ));
        }
    })
}

fn strategy_byte(strategy: MergeStrategy) -> u8 {
    match strategy {
        MergeStrategy::PreferTarget => 0,
        MergeStrategy::PreferSource => 1,
        MergeStrategy::PreferHigherRevision => 2,
        MergeStrategy::Interactive => 3,
    }
}

fn strategy_of(byte: u8) -> io::Result<MergeStrategy> {
    Ok(match byte {
        0 => MergeStrategy::PreferTarget,
        1 => MergeStrategy::PreferSource,
        2 => MergeStrategy::PreferHigherRevision,
        3 => MergeStrategy::Interactive,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown merge strategy",
            ));
        }
    })
}

fn codec_err(err: impl std::fmt::Debug) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{err:?}"))
}
