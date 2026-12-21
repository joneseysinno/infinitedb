//! Deterministic claim codec. The first byte is the codec version.
//!
//! Version 3 (D-050-62) is version 2 followed by an extension section: a
//! count, then `(type, length, bytes)` entries in increasing type order,
//! all LEB128. A type's low bit says *critical*. A reader that does not
//! know a non-critical type keeps its bytes and re-encodes them unchanged;
//! one that does not know a critical type refuses the claim with
//! [`ClaimCodecError::TooNew`]. The encoder writes the lowest version that
//! holds the claim, so each claim has one spelling.
//!
//! Version 1 is the original layout. Version 2 is version 1 followed by the
//! absence extension (headstone, exhumation, payload state, denial, world
//! validity; D-050-40 to D-050-42). A claim that uses none of those is still
//! written as version 1, byte for byte, so older readers keep reading it.

use crate::claim::{
    BurialReason, Claim, Endpoint, Exhumation, Headstone, PayloadState, WorldValidity,
};
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Directionality, Kind, Polarity, Role};
use crate::provenance::{AuthoringFrameProvenance, FrameId, Provenance};
use crate::tags::TagSet;

/// The original layout.
pub const CLAIM_CODEC_VERSION: u8 = 1;
/// Version 1 plus the absence extension.
pub const CLAIM_CODEC_VERSION_ABSENCE: u8 = 2;
/// Version 2 plus the extension section (D-050-62).
pub const CLAIM_CODEC_VERSION_EXTENSIONS: u8 = 3;

/// Extension types. Odd types are critical.
pub mod extension {
    /// General world time (CF8). Critical: it says when the claim holds.
    pub const WORLD_TIME: u64 = 1;
    /// Where an imported claim was first written (CF2).
    pub const ORIGIN: u64 = 2;
    /// Endpoint revision pins (CF10). Critical: they change what an edge
    /// points at.
    pub const ENDPOINT_PINS: u64 = 3;
    /// Signatures over the signing bytes (CF11).
    pub const SIGNATURES: u64 = 4;

    /// Whether a reader that does not know `kind` must refuse the claim.
    pub const fn is_critical(kind: u64) -> bool {
        kind & 1 == 1
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimCodecError {
    UnknownVersion(u8),
    Truncated,
    BadUtf8,
    BadPolarity(u8),
    BadDirectionality(u8),
    BadTags,
    TrailingBytes,
    BadAbsenceTag(u8),
    /// A flag byte that must be 0 or 1 held another value (CF4).
    BadFlag(u8),
    /// The bytes decode, but are not the one spelling the encoder writes for
    /// that claim (CF4): a version 2 claim whose extension is all defaults.
    NonCanonical,
    /// Provenance flags name a part this version does not know.
    BadProvenanceFlags(u8),
    /// A critical extension this build does not know (CF3). The claim was
    /// written by a newer build; nothing about it is corrupt.
    TooNew(u64),
    /// An extension's bytes do not decode.
    BadExtension(u64),
}

impl std::fmt::Display for ClaimCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaimCodecError::UnknownVersion(v) => write!(f, "unknown claim codec version {v}"),
            ClaimCodecError::Truncated => f.write_str("truncated claim"),
            ClaimCodecError::BadUtf8 => f.write_str("claim text is not utf-8"),
            ClaimCodecError::BadPolarity(v) => write!(f, "bad polarity {v}"),
            ClaimCodecError::BadDirectionality(v) => write!(f, "bad directionality {v}"),
            ClaimCodecError::BadTags => f.write_str("bad tag set"),
            ClaimCodecError::TrailingBytes => f.write_str("trailing bytes after claim"),
            ClaimCodecError::BadAbsenceTag(v) => write!(f, "bad absence extension tag {v}"),
            ClaimCodecError::BadFlag(v) => write!(f, "flag byte {v} is not 0 or 1"),
            ClaimCodecError::NonCanonical => f.write_str("claim bytes are not in canonical form"),
            ClaimCodecError::BadProvenanceFlags(v) => {
                write!(f, "unknown provenance flags {v:#04x}")
            }
            ClaimCodecError::TooNew(kind) => write!(
                f,
                "claim uses critical extension {kind}, which this build does not know; open it with a newer build"
            ),
            ClaimCodecError::BadExtension(kind) => write!(f, "extension {kind} is malformed"),
        }
    }
}

impl std::error::Error for ClaimCodecError {}

pub fn encode_claim(claim: &Claim) -> Vec<u8> {
    let mut out = Vec::new();
    let v3 = claim.needs_v3();
    let extended = v3 || claim.has_absence_extension();
    out.push(if v3 {
        CLAIM_CODEC_VERSION_EXTENSIONS
    } else if extended {
        CLAIM_CODEC_VERSION_ABSENCE
    } else {
        CLAIM_CODEC_VERSION
    });
    out.extend_from_slice(&claim.id().raw().to_le_bytes());
    out.extend_from_slice(&claim.revision().stamp().pack().to_le_bytes());
    out.extend_from_slice(&claim.session().0.to_le_bytes());
    out.extend_from_slice(&claim.scope().0.to_le_bytes());
    write_str(&mut out, claim.kind().as_str());
    out.push(match claim.directionality() {
        Directionality::Undirected => 0,
        Directionality::Directed => 1,
    });
    write_len(&mut out, claim.endpoints().len());
    for endpoint in claim.endpoints() {
        write_str(&mut out, endpoint.role().as_str());
        out.extend_from_slice(&endpoint.node().raw().to_le_bytes());
        out.push(match endpoint.polarity() {
            Polarity::Tail => 0,
            Polarity::Head => 1,
            Polarity::Neutral => 2,
        });
        let tags = endpoint.tags().encode();
        write_len(&mut out, tags.len());
        out.extend_from_slice(&tags);
    }
    let tags = claim.tags().encode();
    write_len(&mut out, tags.len());
    out.extend_from_slice(&tags);
    write_len(&mut out, claim.payload().len());
    out.extend_from_slice(claim.payload());
    encode_provenance(&mut out, claim.provenance());
    match claim.valid_to() {
        None => out.push(0),
        Some(rev) => {
            out.push(1);
            out.extend_from_slice(&rev.stamp().pack().to_le_bytes());
        }
    }
    out.push(u8::from(claim.tombstone()));
    if extended {
        encode_absence(&mut out, claim);
    }
    if v3 {
        encode_extensions(&mut out, claim);
    }
    out
}

/// The content identity of a claim (D-050-62): blake3 of its one canonical
/// encoding. Two claims are the same testimony exactly when their digests
/// match.
pub fn claim_digest(claim: &Claim) -> [u8; 32] {
    *blake3::hash(&encode_claim(claim)).as_bytes()
}

/// What a signature signs (CF11): the claim's canonical bytes with its
/// signatures removed, so adding a signature does not change what the
/// others sign.
pub fn signing_bytes(claim: &Claim) -> Vec<u8> {
    encode_claim(&claim.clone().with_signatures(Vec::new()))
}

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    loop {
        let byte = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) {
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn put_instant(out: &mut Vec<u8>, instant: Option<crate::claim::WorldInstant>) {
    match instant {
        None => out.push(0),
        Some(instant) => {
            out.push(1);
            out.extend_from_slice(&instant.ms.to_le_bytes());
            out.push(instant.precision.to_byte());
        }
    }
}

fn encode_extensions(out: &mut Vec<u8>, claim: &Claim) {
    let mut entries: Vec<(u64, Vec<u8>)> = Vec::new();
    if claim.world_validity().is_none() {
        if let Some(time) = claim.world_time() {
            let mut body = Vec::new();
            put_instant(&mut body, time.from);
            put_instant(&mut body, time.to);
            entries.push((extension::WORLD_TIME, body));
        }
    }
    if let Some(origin) = claim.origin() {
        let mut body = Vec::new();
        body.extend_from_slice(&origin.origin.to_le_bytes());
        put_revision(&mut body, origin.stamp);
        entries.push((extension::ORIGIN, body));
    }
    let pins: Vec<(usize, RevisionId)> = claim
        .endpoints()
        .iter()
        .enumerate()
        .filter_map(|(at, endpoint)| endpoint.pin().map(|pin| (at, pin)))
        .collect();
    if !pins.is_empty() {
        let mut body = Vec::new();
        put_varint(&mut body, pins.len() as u64);
        for (at, pin) in pins {
            put_varint(&mut body, at as u64);
            put_revision(&mut body, pin);
        }
        entries.push((extension::ENDPOINT_PINS, body));
    }
    if !claim.signatures().is_empty() {
        let mut body = Vec::new();
        put_varint(&mut body, claim.signatures().len() as u64);
        for signature in claim.signatures() {
            put_blob(&mut body, signature.scheme.as_bytes());
            put_blob(&mut body, &signature.key);
            put_blob(&mut body, &signature.signature);
        }
        entries.push((extension::SIGNATURES, body));
    }
    for (kind, bytes) in claim.unknown_extensions() {
        entries.push((*kind, bytes.to_vec()));
    }
    entries.sort_by_key(|(kind, _)| *kind);
    put_varint(out, entries.len() as u64);
    for (kind, body) in entries {
        put_varint(out, kind);
        put_blob(out, &body);
    }
}

#[derive(Default)]
struct Extensions {
    world_time: Option<crate::claim::WorldTime>,
    origin: Option<crate::claim::ClaimOrigin>,
    pins: Vec<(usize, RevisionId)>,
    signatures: Vec<crate::claim::ClaimSignature>,
    unknown: Vec<(u64, std::sync::Arc<[u8]>)>,
}

fn decode_extensions(cur: &mut Cursor<'_>) -> Result<Extensions, ClaimCodecError> {
    let count = cur.varint()?;
    if count == 0 {
        // Version 3 with nothing past version 2 is a second spelling.
        return Err(ClaimCodecError::NonCanonical);
    }
    let mut out = Extensions::default();
    let mut last: Option<u64> = None;
    for _ in 0..count {
        let kind = cur.varint()?;
        if last.is_some_and(|last| kind <= last) {
            return Err(ClaimCodecError::NonCanonical);
        }
        last = Some(kind);
        let len = usize::try_from(cur.varint()?).map_err(|_| ClaimCodecError::Truncated)?;
        let body = cur.bytes(len)?;
        let mut inner = Cursor { bytes: body, at: 0 };
        let bad = ClaimCodecError::BadExtension(kind);
        match kind {
            extension::WORLD_TIME => {
                let from = inner.instant().map_err(|_| bad.clone())?;
                let to = inner.instant().map_err(|_| bad.clone())?;
                out.world_time = Some(crate::claim::WorldTime { from, to });
            }
            extension::ORIGIN => {
                let origin = inner.u128().map_err(|_| bad.clone())?;
                let stamp = inner.revision().map_err(|_| bad.clone())?;
                out.origin = Some(crate::claim::ClaimOrigin { origin, stamp });
            }
            extension::ENDPOINT_PINS => {
                let n = inner.varint().map_err(|_| bad.clone())?;
                if n == 0 || n > (inner.bytes.len() as u64) {
                    return Err(bad);
                }
                for _ in 0..n {
                    let at = usize::try_from(inner.varint().map_err(|_| bad.clone())?)
                        .map_err(|_| bad.clone())?;
                    if out.pins.last().is_some_and(|(last, _)| at <= *last) {
                        return Err(ClaimCodecError::NonCanonical);
                    }
                    let pin = inner.revision().map_err(|_| bad.clone())?;
                    out.pins.push((at, pin));
                }
            }
            extension::SIGNATURES => {
                let n = inner.varint().map_err(|_| bad.clone())?;
                if n == 0 || n > (inner.bytes.len() as u64) {
                    return Err(bad);
                }
                for _ in 0..n {
                    let scheme = String::from_utf8(inner.blob().map_err(|_| bad.clone())?.to_vec())
                        .map_err(|_| ClaimCodecError::BadUtf8)?;
                    let key = inner.blob().map_err(|_| bad.clone())?.to_vec();
                    let signature = inner.blob().map_err(|_| bad.clone())?.to_vec();
                    out.signatures.push(crate::claim::ClaimSignature {
                        scheme,
                        key,
                        signature,
                    });
                }
            }
            other if extension::is_critical(other) => return Err(ClaimCodecError::TooNew(other)),
            other => {
                out.unknown.push((other, std::sync::Arc::from(body)));
                inner.at = body.len();
            }
        }
        if inner.at != body.len() {
            return Err(ClaimCodecError::BadExtension(kind));
        }
    }
    Ok(out)
}

fn put_revision(out: &mut Vec<u8>, revision: RevisionId) {
    out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
}

fn put_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

fn encode_absence(out: &mut Vec<u8>, claim: &Claim) {
    out.push(match claim.payload_state() {
        PayloadState::Value => 0,
        PayloadState::Pending => 1,
        PayloadState::Blank => 2,
    });
    out.push(u8::from(claim.denied()));
    match claim.headstone() {
        None => out.push(0),
        Some(headstone) => {
            out.push(1);
            match &headstone.reason {
                BurialReason::Unstated => out.push(0),
                BurialReason::RecordedInError => out.push(1),
                BurialReason::Withdrawn => out.push(2),
                BurialReason::Superseded => out.push(3),
                BurialReason::Other(text) => {
                    out.push(4);
                    write_str(out, text);
                }
            }
            match headstone.buries {
                None => out.push(0),
                Some(revision) => {
                    out.push(1);
                    put_revision(out, revision);
                }
            }
        }
    }
    match claim.exhumation() {
        None => out.push(0),
        Some(exhumation) => {
            out.push(1);
            put_revision(out, exhumation.restores);
            write_str(out, &exhumation.reason);
        }
    }
    match claim.world_validity() {
        None => out.push(0),
        Some(world) => {
            out.push(1);
            put_opt_u64(out, world.from_ms);
            put_opt_u64(out, world.to_ms);
        }
    }
}

struct Absence {
    payload_state: PayloadState,
    denied: bool,
    headstone: Option<Headstone>,
    exhumation: Option<Exhumation>,
    world: Option<WorldValidity>,
}

impl Absence {
    /// Every field at its default: the encoder writes such a claim as
    /// version 1, so a version 2 spelling of it is not canonical.
    fn is_default(&self) -> bool {
        self.payload_state == PayloadState::Value
            && !self.denied
            && self.headstone.is_none()
            && self.exhumation.is_none()
            && self.world.is_none()
    }
}

fn decode_absence(cur: &mut Cursor<'_>) -> Result<Absence, ClaimCodecError> {
    let payload_state = match cur.u8()? {
        0 => PayloadState::Value,
        1 => PayloadState::Pending,
        2 => PayloadState::Blank,
        other => return Err(ClaimCodecError::BadAbsenceTag(other)),
    };
    let denied = match cur.u8()? {
        0 => false,
        1 => true,
        other => return Err(ClaimCodecError::BadAbsenceTag(other)),
    };
    let headstone = match cur.u8()? {
        0 => None,
        1 => {
            let reason = match cur.u8()? {
                0 => BurialReason::Unstated,
                1 => BurialReason::RecordedInError,
                2 => BurialReason::Withdrawn,
                3 => BurialReason::Superseded,
                4 => BurialReason::Other(cur.str()?),
                other => return Err(ClaimCodecError::BadAbsenceTag(other)),
            };
            let buries = cur.opt_revision()?;
            Some(Headstone { reason, buries })
        }
        other => return Err(ClaimCodecError::BadAbsenceTag(other)),
    };
    let exhumation = match cur.u8()? {
        0 => None,
        1 => Some(Exhumation {
            restores: cur.revision()?,
            reason: cur.str()?,
        }),
        other => return Err(ClaimCodecError::BadAbsenceTag(other)),
    };
    let world = match cur.u8()? {
        0 => None,
        1 => Some(WorldValidity {
            from_ms: cur.opt_u64()?,
            to_ms: cur.opt_u64()?,
        }),
        other => return Err(ClaimCodecError::BadAbsenceTag(other)),
    };
    Ok(Absence {
        payload_state,
        denied,
        headstone,
        exhumation,
        world,
    })
}

pub fn decode_claim(bytes: &[u8]) -> Result<Claim, ClaimCodecError> {
    if bytes.is_empty() {
        return Err(ClaimCodecError::Truncated);
    }
    let (extended, v3) = match bytes[0] {
        CLAIM_CODEC_VERSION => (false, false),
        CLAIM_CODEC_VERSION_ABSENCE => (true, false),
        CLAIM_CODEC_VERSION_EXTENSIONS => (true, true),
        other => return Err(ClaimCodecError::UnknownVersion(other)),
    };
    let mut cur = Cursor { bytes, at: 1 };
    let id = NodeId::from_raw(cur.u128()?);
    let revision = RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?));
    let session = SessionId(cur.u32()?);
    let scope = SpaceId(cur.u64()?);
    let kind = Kind::new(cur.str()?);
    let directionality = match cur.u8()? {
        0 => Directionality::Undirected,
        1 => Directionality::Directed,
        other => return Err(ClaimCodecError::BadDirectionality(other)),
    };
    // role length u32 + node u128 + polarity u8 + tag length u32.
    let endpoint_count = cur.count(25)?;
    let mut endpoints = Vec::with_capacity(endpoint_count);
    for _ in 0..endpoint_count {
        let role = Role::new(cur.str()?);
        let node = NodeId::from_raw(cur.u128()?);
        let polarity = match cur.u8()? {
            0 => Polarity::Tail,
            1 => Polarity::Head,
            2 => Polarity::Neutral,
            other => return Err(ClaimCodecError::BadPolarity(other)),
        };
        let tag_len = cur.u32()? as usize;
        let tag_bytes = cur.bytes(tag_len)?;
        let (tags, used) = TagSet::decode(tag_bytes).map_err(|_| ClaimCodecError::BadTags)?;
        if used != tag_bytes.len() {
            return Err(ClaimCodecError::BadTags);
        }
        endpoints.push(
            Endpoint::new(role, node)
                .with_polarity(polarity)
                .with_tags(tags),
        );
    }
    let tag_len = cur.u32()? as usize;
    let tag_bytes = cur.bytes(tag_len)?;
    let (tags, used) = TagSet::decode(tag_bytes).map_err(|_| ClaimCodecError::BadTags)?;
    if used != tag_bytes.len() {
        return Err(ClaimCodecError::BadTags);
    }
    let payload_len = cur.u32()? as usize;
    let payload = cur.bytes(payload_len)?.to_vec();
    let provenance = decode_provenance(&mut cur)?;
    let valid_to = match cur.u8()? {
        0 => None,
        1 => Some(RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(
            cur.u128()?,
        ))),
        other => return Err(ClaimCodecError::BadFlag(other)),
    };
    let tombstone = cur.flag()?;
    let absence = if extended {
        Some(decode_absence(&mut cur)?)
    } else {
        None
    };
    let extensions = if v3 {
        Some(decode_extensions(&mut cur)?)
    } else {
        None
    };
    if cur.at != cur.bytes.len() {
        return Err(ClaimCodecError::TrailingBytes);
    }
    let claim = Claim::new(id, revision, scope, kind)
        .with_session(session)
        .with_directionality(directionality)
        .with_endpoints(endpoints)
        .with_tags(tags)
        .with_payload(payload)
        .with_provenance(provenance)
        .with_valid_to(valid_to)
        .with_tombstone(tombstone);
    let claim = match absence {
        None => claim,
        Some(absence) if absence.is_default() && !v3 => {
            return Err(ClaimCodecError::NonCanonical);
        }
        Some(absence) => claim
            .with_payload_state(absence.payload_state)
            .with_denied(absence.denied)
            .with_headstone(absence.headstone)
            .with_exhumation(absence.exhumation)
            .with_world_validity(absence.world),
    };
    let Some(ext) = extensions else {
        return Ok(claim);
    };
    let mut claim = claim;
    if let Some(time) = ext.world_time {
        // The general form only where the 1970-millisecond form cannot say
        // it, and never beside it.
        if claim.world_validity().is_some() || time.as_validity().is_some() {
            return Err(ClaimCodecError::NonCanonical);
        }
        claim = claim.with_world_time(Some(time));
    }
    if !ext.pins.is_empty() {
        let mut endpoints = claim.endpoints().to_vec();
        for (at, pin) in ext.pins {
            let Some(endpoint) = endpoints.get_mut(at) else {
                return Err(ClaimCodecError::BadExtension(extension::ENDPOINT_PINS));
            };
            *endpoint = endpoint.clone().with_pin(Some(pin));
        }
        claim = claim.with_endpoints(endpoints);
    }
    Ok(claim
        .with_origin(ext.origin)
        .with_signatures(ext.signatures)
        .with_unknown_extensions(ext.unknown))
}

fn encode_provenance(out: &mut Vec<u8>, provenance: &Provenance) {
    let mut flags = 0u8;
    if provenance.authoring.is_some() {
        flags |= 1;
    }
    if provenance.computation.is_some() {
        flags |= 2;
    }
    out.push(flags);
    if let Some(authoring) = &provenance.authoring {
        out.extend_from_slice(&authoring.frame_id.0.to_le_bytes());
        out.extend_from_slice(&authoring.as_of.stamp().pack().to_le_bytes());
    }
    if let Some(computation) = &provenance.computation {
        write_len(out, computation.inputs.len());
        for pin in &computation.inputs {
            out.extend_from_slice(&pin.node.raw().to_le_bytes());
            out.extend_from_slice(&pin.revision.stamp().pack().to_le_bytes());
        }
    }
}

fn decode_provenance(cur: &mut Cursor<'_>) -> Result<Provenance, ClaimCodecError> {
    let flags = cur.u8()?;
    if flags & !0b11 != 0 {
        return Err(ClaimCodecError::BadProvenanceFlags(flags));
    }
    let authoring = if flags & 1 != 0 {
        Some(AuthoringFrameProvenance {
            frame_id: FrameId(cur.u64()?),
            as_of: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?)),
        })
    } else {
        None
    };
    let computation = if flags & 2 != 0 {
        // node u128 + revision u128.
        let n = cur.count(32)?;
        let mut inputs = Vec::with_capacity(n);
        for _ in 0..n {
            inputs.push(crate::computation::InputPin {
                node: NodeId::from_raw(cur.u128()?),
                revision: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(cur.u128()?)),
            });
        }
        Some(crate::computation::ComputationProvenance { inputs })
    } else {
        None
    };
    Ok(Provenance {
        authoring,
        computation,
    })
}

struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn u8(&mut self) -> Result<u8, ClaimCodecError> {
        let b = *self.bytes.get(self.at).ok_or(ClaimCodecError::Truncated)?;
        self.at += 1;
        Ok(b)
    }
    /// A boolean byte: exactly 0 or 1 (CF4).
    fn flag(&mut self) -> Result<bool, ClaimCodecError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(ClaimCodecError::BadFlag(other)),
        }
    }
    fn u32(&mut self) -> Result<u32, ClaimCodecError> {
        let raw = self.bytes(4)?;
        Ok(u32::from_le_bytes(raw.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64, ClaimCodecError> {
        let raw = self.bytes(8)?;
        Ok(u64::from_le_bytes(raw.try_into().unwrap()))
    }
    fn u128(&mut self) -> Result<u128, ClaimCodecError> {
        let raw = self.bytes(16)?;
        Ok(u128::from_le_bytes(raw.try_into().unwrap()))
    }
    /// A `u32` element count that the bytes left can hold, checked before
    /// any allocation. `min_bytes` is the smallest encoding of one element.
    fn count(&mut self, min_bytes: usize) -> Result<usize, ClaimCodecError> {
        let count = self.u32()? as usize;
        let left = self.bytes.len() - self.at;
        if count.saturating_mul(min_bytes.max(1)) > left {
            return Err(ClaimCodecError::Truncated);
        }
        Ok(count)
    }
    fn bytes(&mut self, n: usize) -> Result<&[u8], ClaimCodecError> {
        let end = self.at.checked_add(n).ok_or(ClaimCodecError::Truncated)?;
        if end > self.bytes.len() {
            return Err(ClaimCodecError::Truncated);
        }
        let slice = &self.bytes[self.at..end];
        self.at = end;
        Ok(slice)
    }
    fn revision(&mut self) -> Result<RevisionId, ClaimCodecError> {
        Ok(RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(
            self.u128()?,
        )))
    }
    fn opt_revision(&mut self) -> Result<Option<RevisionId>, ClaimCodecError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.revision()?)),
            other => Err(ClaimCodecError::BadAbsenceTag(other)),
        }
    }
    fn varint(&mut self) -> Result<u64, ClaimCodecError> {
        let mut n = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.u8()?;
            if shift == 63 && byte > 1 {
                return Err(ClaimCodecError::Truncated);
            }
            n |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                // A trailing zero group is a second spelling of a shorter varint.
                if byte == 0 && shift > 0 {
                    return Err(ClaimCodecError::NonCanonical);
                }
                return Ok(n);
            }
            shift += 7;
            if shift > 63 {
                return Err(ClaimCodecError::Truncated);
            }
        }
    }
    fn blob(&mut self) -> Result<&[u8], ClaimCodecError> {
        let len = usize::try_from(self.varint()?).map_err(|_| ClaimCodecError::Truncated)?;
        self.bytes(len)
    }
    fn instant(&mut self) -> Result<Option<crate::claim::WorldInstant>, ClaimCodecError> {
        if !self.flag()? {
            return Ok(None);
        }
        let ms = i64::from_le_bytes(self.bytes(8)?.try_into().unwrap());
        let precision =
            crate::claim::TimePrecision::from_byte(self.u8()?).ok_or(ClaimCodecError::Truncated)?;
        Ok(Some(crate::claim::WorldInstant { ms, precision }))
    }
    fn opt_u64(&mut self) -> Result<Option<u64>, ClaimCodecError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.u64()?)),
            other => Err(ClaimCodecError::BadAbsenceTag(other)),
        }
    }
    fn str(&mut self) -> Result<String, ClaimCodecError> {
        let len = self.u32()? as usize;
        let raw = self.bytes(len)?;
        String::from_utf8(raw.to_vec()).map_err(|_| ClaimCodecError::BadUtf8)
    }
}

fn write_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// A length prefix. `validate::check_envelope` bounds every field well
/// below `u32::MAX`, so this never truncates; a claim that skipped those
/// checks stops here rather than writing a wrong length (CF6).
fn write_len(out: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).expect("claim field longer than u32::MAX bytes");
    write_u32(out, len);
}

fn write_str(out: &mut Vec<u8>, value: &str) {
    write_len(out, value.len());
    out.extend_from_slice(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::computation::{ComputationProvenance, InputPin};
    use crate::kind::Polarity;
    use crate::tags::{TagId, TagSet};

    fn sample(seed: u64) -> Claim {
        let mut tags = TagSet::new();
        tags.insert(TagId((seed as u32) % 50 + 1), seed);
        let mut endpoint_tags = TagSet::new();
        endpoint_tags.insert(TagId(1), seed ^ 3);
        Claim::new(
            NodeId::from_raw(seed as u128 * 17 + 1),
            RevisionId::legacy(seed),
            SpaceId(seed % 5),
            Kind::new(format!("kind-{seed}")),
        )
        .with_directionality(if seed % 2 == 0 {
            Directionality::Undirected
        } else {
            Directionality::Directed
        })
        .with_endpoints(vec![
            Endpoint::new(Role::new("a"), NodeId::from_raw(seed as u128 + 10))
                .with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("b"), NodeId::from_raw(seed as u128 + 11))
                .with_polarity(Polarity::Head)
                .with_tags(endpoint_tags),
        ])
        .with_tags(tags)
        .with_payload(seed.to_le_bytes().to_vec())
        .with_provenance(Provenance {
            authoring: Some(AuthoringFrameProvenance {
                frame_id: FrameId(seed),
                as_of: RevisionId::legacy(1),
            }),
            computation: Some(ComputationProvenance {
                inputs: vec![InputPin {
                    node: NodeId::from_raw(99),
                    revision: RevisionId::legacy(2),
                }],
            }),
        })
        .with_valid_to(Some(RevisionId::legacy(seed + 5)))
        .with_tombstone(seed % 3 == 0)
    }

    #[test]
    fn random_claims_roundtrip() {
        for seed in 0..64u64 {
            let claim = sample(seed);
            let bytes = encode_claim(&claim);
            assert_eq!(bytes[0], CLAIM_CODEC_VERSION);
            assert_eq!(decode_claim(&bytes).unwrap(), claim);
        }
    }

    #[test]
    fn unknown_version_is_a_typed_error() {
        let mut bytes = encode_claim(&sample(1));
        bytes[0] = 99;
        assert_eq!(
            decode_claim(&bytes).unwrap_err(),
            ClaimCodecError::UnknownVersion(99)
        );
    }

    fn extended(seed: u64) -> Claim {
        let base = sample(seed).with_tombstone(false);
        match seed % 6 {
            0 => base.with_burial(
                BurialReason::RecordedInError,
                Some(RevisionId::legacy(seed)),
            ),
            1 => base.with_burial(BurialReason::Other(format!("note {seed}")), None),
            2 => base
                .with_payload(Vec::new())
                .with_payload_state(PayloadState::Pending),
            3 => base
                .with_payload(Vec::new())
                .with_payload_state(PayloadState::Blank)
                .with_denied(true),
            4 => base.with_exhumation(Some(Exhumation {
                restores: RevisionId::legacy(seed + 1),
                reason: "the error call was wrong".into(),
            })),
            _ => base.with_world_validity(Some(WorldValidity {
                from_ms: Some(seed),
                to_ms: (seed % 2 == 0).then_some(seed + 100),
            })),
        }
    }

    #[test]
    fn absence_extension_roundtrips_as_version_2() {
        for seed in 0..48u64 {
            let claim = extended(seed);
            let bytes = encode_claim(&claim);
            assert_eq!(bytes[0], CLAIM_CODEC_VERSION_ABSENCE, "seed {seed}");
            assert_eq!(decode_claim(&bytes).unwrap(), claim);
        }
    }

    #[test]
    fn a_claim_without_the_extension_stays_version_1() {
        let claim = sample(3);
        assert!(!claim.has_absence_extension());
        let bytes = encode_claim(&claim);
        assert_eq!(bytes[0], CLAIM_CODEC_VERSION);
        let decoded = decode_claim(&bytes).unwrap();
        assert_eq!(decoded.burial_reason(), Some(&BurialReason::Unstated));
    }

    #[test]
    fn a_truncated_extension_is_an_error() {
        let bytes = encode_claim(&extended(0));
        assert!(decode_claim(&bytes[..bytes.len() - 1]).is_err());
    }
}
