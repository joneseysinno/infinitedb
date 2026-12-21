//! Signing and checking claims (CF11, D-050-63).
//!
//! A signature covers what a claim *says*, in a form every replica computes
//! the same way:
//!
//! - its own revision, session, origin and signatures are left out: a
//!   writer signs before the database stamps the claim, and an import
//!   re-stamps it;
//! - every revision it points at (`valid_to`, provenance, headstone,
//!   exhumation, endpoint pins) is given in its true writer's own session
//!   numbering, followed by that writer's replica id, so a reference means
//!   the same revision on every replica.
//!
//! Storage keeps signatures and never refuses a claim over one: a bad or
//! unknown signature is reported by [`crate::write::Database::verify_signatures`],
//! not enforced. Trust (which keys count) is the caller's policy.

use crate::claim::{Claim, ClaimSignature};
use crate::hlc::SessionId;
use crate::ids::RevisionId;
use crate::replica::{ReplicaId, Writer};

/// The scheme name for Ed25519 (RFC 8032).
pub const ED25519: &str = "ed25519";

/// Domain separation: these bytes are never a claim encoding.
const DOMAIN: &[u8] = b"infinite-db claim signature v1\0";

/// What checking one signature found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureCheck {
    /// The key signed exactly these bytes.
    Valid,
    /// Well formed, but not a signature of these bytes by this key.
    Invalid,
    /// The key or signature is not the right shape for its scheme.
    Malformed,
    /// A scheme this build does not check.
    UnknownScheme,
}

/// One signature on a claim, with what checking it found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedSignature {
    pub scheme: String,
    pub key: Vec<u8>,
    pub check: SignatureCheck,
}

/// The bytes a signature covers. `writer_of` names the true writer of a
/// session in the claim's numbering; on a single replica that is the
/// replica itself.
pub fn signing_bytes(claim: &Claim, mut writer_of: impl FnMut(SessionId) -> Writer) -> Vec<u8> {
    let mut writers: Vec<ReplicaId> = Vec::new();
    // `map_revisions` visits the claim's own revision first: it is not
    // signed, so it becomes zero.
    let mut own = true;
    let neutral = claim
        .clone()
        .with_signatures(Vec::new())
        .with_origin(None)
        .map_revisions(|revision| {
            if std::mem::take(&mut own) {
                return Ok::<_, std::convert::Infallible>(RevisionId::ZERO);
            }
            if revision.is_global_legacy() {
                return Ok(revision);
            }
            let writer = writer_of(SessionId(revision.session()));
            writers.push(writer.replica);
            Ok(crate::replica::restamp(revision, writer.session))
        })
        .unwrap_or_else(|never| match never {})
        .with_session(SessionId(0));
    let mut out = Vec::with_capacity(DOMAIN.len() + 128);
    out.extend_from_slice(DOMAIN);
    out.extend_from_slice(&crate::claim_codec::encode_claim(&neutral));
    for replica in writers {
        out.extend_from_slice(&replica.0.to_le_bytes());
    }
    out
}

/// An Ed25519 signature by `secret` over `bytes`.
pub fn ed25519_signature(secret: &[u8; 32], bytes: &[u8]) -> ClaimSignature {
    use ed25519_dalek::Signer;
    let key = ed25519_dalek::SigningKey::from_bytes(secret);
    ClaimSignature {
        scheme: ED25519.into(),
        key: key.verifying_key().to_bytes().to_vec(),
        signature: key.sign(bytes).to_bytes().to_vec(),
    }
}

/// Check one signature against `bytes`.
pub fn check(signature: &ClaimSignature, bytes: &[u8]) -> SignatureCheck {
    match signature.scheme.as_str() {
        ED25519 => {
            let Ok(key) = <[u8; 32]>::try_from(signature.key.as_slice()) else {
                return SignatureCheck::Malformed;
            };
            let Ok(sig) = <[u8; 64]>::try_from(signature.signature.as_slice()) else {
                return SignatureCheck::Malformed;
            };
            let Ok(key) = ed25519_dalek::VerifyingKey::from_bytes(&key) else {
                return SignatureCheck::Malformed;
            };
            let sig = ed25519_dalek::Signature::from_bytes(&sig);
            if key.verify_strict(bytes, &sig).is_ok() {
                SignatureCheck::Valid
            } else {
                SignatureCheck::Invalid
            }
        }
        _ => SignatureCheck::UnknownScheme,
    }
}

impl crate::write::Database {
    /// The bytes a signature on `claim` covers, here. The same claim gives
    /// the same bytes on every replica that holds it.
    pub fn signing_bytes(
        &self,
        claim: &Claim,
    ) -> Result<Vec<u8>, crate::engine_error::EngineError> {
        let here = self.replica_id()?;
        let mut writers = std::collections::HashMap::new();
        let mut sessions = std::collections::BTreeSet::new();
        crate::replica::sessions_of(claim, &mut sessions);
        for session in sessions {
            writers.insert(session, self.writer_of(session)?);
        }
        Ok(signing_bytes(claim, |session| {
            writers.get(&session).copied().unwrap_or(Writer {
                replica: here,
                session,
            })
        }))
    }

    /// `claim` with an Ed25519 signature by `secret` added. Sign before
    /// asserting it: the stamp the database gives it is not signed.
    pub fn sign_ed25519(
        &self,
        claim: Claim,
        secret: &[u8; 32],
    ) -> Result<Claim, crate::engine_error::EngineError> {
        let bytes = self.signing_bytes(&claim)?;
        let mut signatures = claim.signatures().to_vec();
        signatures.push(ed25519_signature(secret, &bytes));
        Ok(claim.with_signatures(signatures))
    }

    /// Check every signature on `claim`, in order.
    pub fn verify_signatures(
        &self,
        claim: &Claim,
    ) -> Result<Vec<CheckedSignature>, crate::engine_error::EngineError> {
        let bytes = self.signing_bytes(claim)?;
        Ok(claim
            .signatures()
            .iter()
            .map(|signature| CheckedSignature {
                scheme: signature.scheme.clone(),
                key: signature.key.clone(),
                check: check(signature, &bytes),
            })
            .collect())
    }
}
