//! Versioned on-wire revision encoding.
//!
//! Transplanted from 0.4.1 `revision_codec.rs`. The tagged form is a `0xD1` byte
//! followed by the packed HLC as a little-endian `u128`.

use std::io;

use crate::hlc::HlcStamp;
use crate::ids::RevisionId;

/// Minimum format generation that writes tagged HLC revisions.
pub const FORMAT_VERSION_HLC_REVISION: u32 = 5;

/// Wire tag for a packed HLC revision.
pub const REVISION_WIRE_HLC_TAG: u8 = 0xD1;

/// Whether revisions on disk use a bare `u64` or a tagged `u128`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevisionWireFormat {
    LegacyU64,
    HlcU128,
}

impl RevisionWireFormat {
    pub fn from_format_version(version: u32) -> Self {
        if version >= FORMAT_VERSION_HLC_REVISION {
            Self::HlcU128
        } else {
            Self::LegacyU64
        }
    }
}

pub fn encode_revision_hlc(rev: RevisionId) -> Vec<u8> {
    let mut out = vec![REVISION_WIRE_HLC_TAG];
    out.extend_from_slice(&rev.stamp().pack().to_le_bytes());
    out
}

pub fn decode_revision_hlc(bytes: &[u8]) -> Result<RevisionId, io::Error> {
    if bytes.first() != Some(&REVISION_WIRE_HLC_TAG) || bytes.len() < 17 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid HLC revision wire",
        ));
    }
    let mut buf = [0u8; 16];
    buf.copy_from_slice(&bytes[1..17]);
    Ok(RevisionId::from_stamp(HlcStamp::unpack(u128::from_le_bytes(
        buf,
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hlc_wire_roundtrip() {
        let rev = RevisionId::from_stamp(HlcStamp {
            physical_ms: 99,
            logical: 1,
            session: 2,
            sequence: 3,
        });
        let bytes = encode_revision_hlc(rev);
        assert_eq!(decode_revision_hlc(&bytes).unwrap(), rev);
        assert!(decode_revision_hlc(&[0x00]).is_err());
    }
}
