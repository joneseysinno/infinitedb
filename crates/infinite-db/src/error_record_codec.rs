//! Byte encoding of an operation error record. No bincode, no address point.

use crate::error_record::{
    ErrorKind, ErrorRecordEntry, OperationErrorRecord, OperationRevisionRange,
};
use crate::hlc::HlcStamp;
use crate::ids::{RevisionId, SpaceId};

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorRecordCodecError {
    Truncated,
    BadKind(u8),
    BadUtf8,
}

impl std::fmt::Display for ErrorRecordCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ErrorRecordCodecError {}

pub fn encode_error_record(record: &OperationErrorRecord) -> Vec<u8> {
    let mut out = Vec::new();
    encode_kind(&mut out, record.kind);
    out.extend_from_slice(&record.revision_range.first.stamp().pack().to_le_bytes());
    out.extend_from_slice(&record.revision_range.last.stamp().pack().to_le_bytes());
    out.extend_from_slice(&record.source_space.0.to_le_bytes());
    out.extend_from_slice(&(record.entries.len() as u32).to_le_bytes());
    for entry in &record.entries {
        out.extend_from_slice(&(entry.index as u64).to_le_bytes());
        out.extend_from_slice(&entry.item_id.to_le_bytes());
        encode_kind(&mut out, entry.class);
        let message = entry.message.as_bytes();
        out.extend_from_slice(&(message.len() as u32).to_le_bytes());
        out.extend_from_slice(message);
    }
    out
}

pub fn decode_error_record(bytes: &[u8]) -> Result<OperationErrorRecord, ErrorRecordCodecError> {
    let mut at = 0;
    let kind = decode_kind(bytes, &mut at)?;
    let first = decode_revision(bytes, &mut at)?;
    let last = decode_revision(bytes, &mut at)?;
    let source = take(bytes, &mut at, 8)?;
    let source_space = SpaceId(u64::from_le_bytes(source.try_into().unwrap()));
    let count_bytes = take(bytes, &mut at, 4)?;
    let count = u32::from_le_bytes(count_bytes.try_into().unwrap()) as usize;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let index = u64::from_le_bytes(take(bytes, &mut at, 8)?.try_into().unwrap()) as usize;
        let item_id = u64::from_le_bytes(take(bytes, &mut at, 8)?.try_into().unwrap());
        let class = decode_kind(bytes, &mut at)?;
        let message_len = u32::from_le_bytes(take(bytes, &mut at, 4)?.try_into().unwrap()) as usize;
        let message_bytes = take(bytes, &mut at, message_len)?;
        let message = std::str::from_utf8(message_bytes)
            .map_err(|_| ErrorRecordCodecError::BadUtf8)?
            .to_string();
        entries.push(ErrorRecordEntry {
            index,
            item_id,
            class,
            message,
        });
    }
    Ok(OperationErrorRecord {
        kind,
        revision_range: OperationRevisionRange::new(first, last),
        source_space,
        entries,
    })
}

fn encode_kind(out: &mut Vec<u8>, kind: ErrorKind) {
    match kind {
        ErrorKind::ImportValidation => out.push(1),
        ErrorKind::ImportBudgetExceeded => out.push(2),
        ErrorKind::MergeUnresolved => out.push(3),
        ErrorKind::InterruptedSessionIntent => out.push(4),
        ErrorKind::CheckpointCollision => out.push(5),
        ErrorKind::Custom(id) => {
            out.push(6);
            out.extend_from_slice(&id.to_le_bytes());
        }
    }
}

fn decode_kind(bytes: &[u8], at: &mut usize) -> Result<ErrorKind, ErrorRecordCodecError> {
    let tag = *take(bytes, at, 1)?.first().unwrap();
    Ok(match tag {
        1 => ErrorKind::ImportValidation,
        2 => ErrorKind::ImportBudgetExceeded,
        3 => ErrorKind::MergeUnresolved,
        4 => ErrorKind::InterruptedSessionIntent,
        5 => ErrorKind::CheckpointCollision,
        6 => {
            let id = u32::from_le_bytes(take(bytes, at, 4)?.try_into().unwrap());
            ErrorKind::Custom(id)
        }
        other => return Err(ErrorRecordCodecError::BadKind(other)),
    })
}

fn decode_revision(bytes: &[u8], at: &mut usize) -> Result<RevisionId, ErrorRecordCodecError> {
    let raw = u128::from_le_bytes(take(bytes, at, 16)?.try_into().unwrap());
    Ok(RevisionId::from_stamp(HlcStamp::unpack(raw)))
}

fn take<'a>(
    bytes: &'a [u8],
    at: &mut usize,
    len: usize,
) -> Result<&'a [u8], ErrorRecordCodecError> {
    let end = at
        .checked_add(len)
        .ok_or(ErrorRecordCodecError::Truncated)?;
    if end > bytes.len() {
        return Err(ErrorRecordCodecError::Truncated);
    }
    let slice = &bytes[*at..end];
    *at = end;
    Ok(slice)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_record::ErrorRecordEntry;

    #[test]
    fn error_record_roundtrip() {
        let record = OperationErrorRecord {
            kind: ErrorKind::InterruptedSessionIntent,
            revision_range: OperationRevisionRange::new(
                RevisionId::legacy(3),
                RevisionId::legacy(9),
            ),
            source_space: SpaceId(1),
            entries: vec![ErrorRecordEntry {
                index: 0,
                item_id: 4,
                class: ErrorKind::Custom(12),
                message: "durable without checkpoint".into(),
            }],
        };
        let decoded = decode_error_record(&encode_error_record(&record)).unwrap();
        assert_eq!(decoded, record);
    }
}
