//! Judgment payload.
//!
//! The prefix is the shape `validate` already accepts: a length-prefixed verdict
//! and the pinned subject revision. Arbiter identity and the rationale follow,
//! so a richer record still passes the shape check.

use std::io;

use crate::ids::{NodeId, RevisionId};
use crate::judgment::{JudgmentId, JudgmentRecord, JudgmentVerdict, SubjectPin};
use crate::provenance::{AuthoringFrameProvenance, FrameId};

pub fn encode_verdict(verdict: &str, subject_revision: RevisionId) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(verdict.len() as u32).to_le_bytes());
    out.extend_from_slice(verdict.as_bytes());
    out.extend_from_slice(&subject_revision.stamp().pack().to_le_bytes());
    out
}

pub fn decode_verdict(payload: &[u8]) -> Option<&str> {
    let (verdict, _) = split_verdict(payload)?;
    Some(verdict)
}

pub fn decode_subject_revision(payload: &[u8]) -> Option<RevisionId> {
    let (_, at) = split_verdict(payload)?;
    let bytes: [u8; 16] = payload.get(at..at + 16)?.try_into().ok()?;
    Some(RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(
        u128::from_le_bytes(bytes),
    )))
}

fn split_verdict(payload: &[u8]) -> Option<(&str, usize)> {
    if payload.len() < 4 {
        return None;
    }
    let len = u32::from_le_bytes(payload[0..4].try_into().ok()?) as usize;
    let rest = payload.get(4..)?;
    if rest.len() < len + 16 {
        return None;
    }
    let verdict = std::str::from_utf8(&rest[..len]).ok()?;
    Some((verdict, 4 + len))
}

pub fn encode_record(record: &JudgmentRecord) -> Vec<u8> {
    let mut out = encode_verdict(record.verdict.label(), record.subject.revision);
    out.extend_from_slice(&record.arbiter.0.to_le_bytes());
    out.extend_from_slice(&record.id.0.to_le_bytes());
    let rationale = record.rationale.as_deref().unwrap_or("");
    out.extend_from_slice(&(rationale.len() as u32).to_le_bytes());
    out.extend_from_slice(rationale.as_bytes());
    match &record.authoring_frame {
        None => out.push(0),
        Some(frame) => {
            out.push(1);
            out.extend_from_slice(&frame.frame_id.0.to_le_bytes());
            out.extend_from_slice(&frame.as_of.stamp().pack().to_le_bytes());
        }
    }
    out
}

pub fn decode_record(payload: &[u8], subject: NodeId) -> io::Result<JudgmentRecord> {
    let (verdict, mut at) = split_verdict(payload)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "judgment verdict prefix"))?;
    let revision = decode_subject_revision(payload)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "judgment subject revision"))?;
    at += 16;
    if payload.len() < at + 8 + 8 + 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated judgment record",
        ));
    }
    let arbiter = u64::from_le_bytes(payload[at..at + 8].try_into().unwrap());
    at += 8;
    let id = u64::from_le_bytes(payload[at..at + 8].try_into().unwrap());
    at += 8;
    let rationale_len = u32::from_le_bytes(payload[at..at + 4].try_into().unwrap()) as usize;
    at += 4;
    let rationale_bytes = payload.get(at..at + rationale_len).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "truncated judgment rationale")
    })?;
    let rationale = std::str::from_utf8(rationale_bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    at += rationale_len;
    let flag = *payload
        .get(at)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing judgment frame flag"))?;
    at += 1;
    let authoring_frame = if flag == 0 {
        None
    } else {
        if payload.len() < at + 8 + 16 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated authoring frame",
            ));
        }
        let frame_id = u64::from_le_bytes(payload[at..at + 8].try_into().unwrap());
        at += 8;
        let packed = u128::from_le_bytes(payload[at..at + 16].try_into().unwrap());
        Some(AuthoringFrameProvenance {
            frame_id: FrameId(frame_id),
            as_of: RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)),
        })
    };
    Ok(JudgmentRecord {
        id: JudgmentId(id),
        arbiter: crate::judgment::ArbiterId(arbiter),
        subject: SubjectPin {
            node: subject,
            revision,
        },
        verdict: JudgmentVerdict::parse(verdict),
        rationale: if rationale.is_empty() {
            None
        } else {
            Some(rationale.to_string())
        },
        authoring_frame,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::judgment::ArbiterId;

    #[test]
    fn a_record_roundtrips_and_keeps_the_verdict_prefix() {
        let record = JudgmentRecord {
            id: JudgmentId(4),
            arbiter: ArbiterId(12),
            subject: SubjectPin {
                node: NodeId::from_raw(9),
                revision: RevisionId::legacy(3),
            },
            verdict: JudgmentVerdict::Fail,
            rationale: Some("no".into()),
            authoring_frame: None,
        };
        let bytes = encode_record(&record);
        assert_eq!(decode_verdict(&bytes), Some("fail"));
        assert_eq!(decode_record(&bytes, NodeId::from_raw(9)).unwrap(), record);
    }
}
