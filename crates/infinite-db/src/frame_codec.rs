//! Durable frame definition payload. Hand-rolled, like the claim codec.

use std::io;

use crate::branch::BranchId;
use crate::frame::{
    AssertionScope, FrameDefinition, JudgmentOverlayLayer, OverlayPolicy, VerdictFilter,
};
use crate::hlc::SessionId;
use crate::ids::{RevisionId, SpaceId};
use crate::judgment::ArbiterId;
use crate::provenance::FrameId;

pub fn encode_definition(definition: &FrameDefinition) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&definition.id.0.to_le_bytes());
    write_str(&mut out, &definition.name);
    encode_scope(&definition.assertion_scope, &mut out);
    out.extend_from_slice(&(definition.judgment_overlay.len() as u32).to_le_bytes());
    for layer in &definition.judgment_overlay {
        out.extend_from_slice(&layer.arbiter.0.to_le_bytes());
        out.push(policy_tag(layer.policy));
        out.push(filter_tag(layer.verdict_filter));
    }
    match definition.default_as_of {
        None => out.push(0),
        Some(revision) => {
            out.push(1);
            out.extend_from_slice(&revision.stamp().pack().to_le_bytes());
        }
    }
    out
}

pub fn decode_definition(bytes: &[u8]) -> io::Result<FrameDefinition> {
    let mut at = 0;
    let id = FrameId(read_u64(bytes, &mut at)?);
    let name = read_str(bytes, &mut at)?;
    let assertion_scope = decode_scope(bytes, &mut at)?;
    let layers = read_u32(bytes, &mut at)? as usize;
    let mut judgment_overlay = Vec::with_capacity(layers);
    for _ in 0..layers {
        let arbiter = ArbiterId(read_u64(bytes, &mut at)?);
        let policy = policy_from(read_u8(bytes, &mut at)?)?;
        let verdict_filter = filter_from(read_u8(bytes, &mut at)?)?;
        judgment_overlay.push(JudgmentOverlayLayer {
            arbiter,
            policy,
            verdict_filter,
        });
    }
    let flag = read_u8(bytes, &mut at)?;
    let default_as_of = if flag == 0 {
        None
    } else {
        let packed = read_u128(bytes, &mut at)?;
        Some(RevisionId::from_stamp(crate::hlc::HlcStamp::unpack(packed)))
    };
    Ok(FrameDefinition {
        id,
        name,
        assertion_scope,
        judgment_overlay,
        default_as_of,
    })
}

fn encode_scope(scope: &AssertionScope, out: &mut Vec<u8>) {
    match scope {
        AssertionScope::Spaces(spaces) => {
            out.push(1);
            out.extend_from_slice(&(spaces.len() as u32).to_le_bytes());
            for space in spaces {
                out.extend_from_slice(&space.0.to_le_bytes());
            }
        }
        AssertionScope::Branches(branches) => {
            out.push(2);
            out.extend_from_slice(&(branches.len() as u32).to_le_bytes());
            for branch in branches {
                out.extend_from_slice(&branch.0.to_le_bytes());
            }
        }
        AssertionScope::Session(sessions) => {
            out.push(3);
            out.extend_from_slice(&(sessions.len() as u32).to_le_bytes());
            for session in sessions {
                out.extend_from_slice(&session.0.to_le_bytes());
            }
        }
        AssertionScope::Union(parts) => {
            out.push(4);
            out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
            for part in parts {
                encode_scope(part, out);
            }
        }
    }
}

fn decode_scope(bytes: &[u8], at: &mut usize) -> io::Result<AssertionScope> {
    match read_u8(bytes, at)? {
        1 => {
            let n = read_u32(bytes, at)? as usize;
            let mut spaces = Vec::with_capacity(n);
            for _ in 0..n {
                spaces.push(SpaceId(read_u64(bytes, at)?));
            }
            Ok(AssertionScope::Spaces(spaces))
        }
        2 => {
            let n = read_u32(bytes, at)? as usize;
            let mut branches = Vec::with_capacity(n);
            for _ in 0..n {
                branches.push(BranchId(read_u64(bytes, at)?));
            }
            Ok(AssertionScope::Branches(branches))
        }
        3 => {
            let n = read_u32(bytes, at)? as usize;
            let mut sessions = Vec::with_capacity(n);
            for _ in 0..n {
                sessions.push(SessionId(read_u32(bytes, at)?));
            }
            Ok(AssertionScope::Session(sessions))
        }
        4 => {
            let n = read_u32(bytes, at)? as usize;
            let mut parts = Vec::with_capacity(n);
            for _ in 0..n {
                parts.push(decode_scope(bytes, at)?);
            }
            Ok(AssertionScope::Union(parts))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad frame scope",
        )),
    }
}

fn policy_tag(policy: OverlayPolicy) -> u8 {
    match policy {
        OverlayPolicy::Suppress => 1,
        OverlayPolicy::Annotate => 2,
        OverlayPolicy::SelectContested => 3,
    }
}

fn policy_from(tag: u8) -> io::Result<OverlayPolicy> {
    match tag {
        1 => Ok(OverlayPolicy::Suppress),
        2 => Ok(OverlayPolicy::Annotate),
        3 => Ok(OverlayPolicy::SelectContested),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad overlay policy",
        )),
    }
}

fn filter_tag(filter: VerdictFilter) -> u8 {
    match filter {
        VerdictFilter::Any => 0,
        VerdictFilter::Pass => 1,
        VerdictFilter::Fail => 2,
        VerdictFilter::Conflict => 3,
        VerdictFilter::Annotate => 4,
    }
}

fn filter_from(tag: u8) -> io::Result<VerdictFilter> {
    match tag {
        0 => Ok(VerdictFilter::Any),
        1 => Ok(VerdictFilter::Pass),
        2 => Ok(VerdictFilter::Fail),
        3 => Ok(VerdictFilter::Conflict),
        4 => Ok(VerdictFilter::Annotate),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad verdict filter",
        )),
    }
}

fn write_str(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
}

fn read_str(bytes: &[u8], at: &mut usize) -> io::Result<String> {
    let len = read_u32(bytes, at)? as usize;
    let slice = bytes.get(*at..*at + len).ok_or_else(truncated)?;
    *at += len;
    std::str::from_utf8(slice)
        .map(str::to_string)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
}

fn read_u8(bytes: &[u8], at: &mut usize) -> io::Result<u8> {
    let byte = *bytes.get(*at).ok_or_else(truncated)?;
    *at += 1;
    Ok(byte)
}

fn read_u32(bytes: &[u8], at: &mut usize) -> io::Result<u32> {
    let slice = bytes.get(*at..*at + 4).ok_or_else(truncated)?;
    *at += 4;
    Ok(u32::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u64(bytes: &[u8], at: &mut usize) -> io::Result<u64> {
    let slice = bytes.get(*at..*at + 8).ok_or_else(truncated)?;
    *at += 8;
    Ok(u64::from_le_bytes(slice.try_into().unwrap()))
}

fn read_u128(bytes: &[u8], at: &mut usize) -> io::Result<u128> {
    let slice = bytes.get(*at..*at + 16).ok_or_else(truncated)?;
    *at += 16;
    Ok(u128::from_le_bytes(slice.try_into().unwrap()))
}

fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "truncated frame definition")
}
