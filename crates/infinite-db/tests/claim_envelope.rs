//! The version 3 claim envelope from the Dec 2026 claim format audit
//! (phases 2 to 4, D-050-62): typed extensions with a must-understand bit
//! (CF3), one spelling per claim plus a digest (CF4), world time before 1970
//! and at any precision (CF8), endpoint revision pins (CF10), signatures
//! (CF11), and the format 8 marker that keeps older builds out.

use infinite_db::catalog::CatalogSnapshot;
use infinite_db::claim::{
    Claim, ClaimOrigin, ClaimSignature, Endpoint, TimePrecision, WorldInstant, WorldTime,
    WorldValidity,
};
use infinite_db::claim_codec::{
    ClaimCodecError, claim_digest, decode_claim, encode_claim, extension, signing_bytes,
};
use infinite_db::hlc::HlcStamp;
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Kind, Role};
use infinite_db::validate::{ValidateError, validate_claim};
use infinite_db::write::Database;

fn stamp(session: u32, sequence: u32) -> RevisionId {
    RevisionId::from_stamp(HlcStamp {
        physical_ms: 1_766_000_000_000,
        logical: 0,
        session,
        sequence,
    })
}

fn member() -> Claim {
    Claim::new(
        NodeId::from_raw(0xAB),
        stamp(7, 1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(b"3 m".to_vec())
}

/// 1066-10-14, the Battle of Hastings, to the day.
fn hastings() -> WorldTime {
    WorldTime {
        from: Some(WorldInstant {
            ms: -28_502_668_800_000,
            precision: TimePrecision::Day,
        }),
        to: None,
    }
}

fn origin() -> ClaimOrigin {
    ClaimOrigin {
        origin: 0x5EED_0000_0000_0000_0000_0000_0000_0001,
        stamp: stamp(3, 4),
    }
}

/// A version 3 claim whose only extension is the origin, re-spelled with one
/// more extension of type `kind` and body `body` after it.
fn with_foreign_extension(kind: u8, body: &[u8]) -> Vec<u8> {
    let claim = member().with_origin(Some(origin()));
    let bytes = encode_claim(&claim);
    assert_eq!(bytes[0], 3);
    // Tail: count 1, type 2, length, body.
    let origin_len = 16 + 16;
    let tail = bytes.len() - (3 + origin_len);
    assert_eq!(
        &bytes[tail..tail + 3],
        &[1, extension::ORIGIN as u8, origin_len as u8]
    );
    let mut out = bytes[..tail].to_vec();
    out.push(2);
    out.extend_from_slice(&bytes[tail + 1..]);
    out.push(kind);
    out.push(body.len() as u8);
    out.extend_from_slice(body);
    out
}

#[test]
fn claims_without_new_facets_keep_the_old_versions() {
    assert_eq!(encode_claim(&member())[0], 1);
    let ended = member().with_world_validity(Some(WorldValidity {
        from_ms: None,
        to_ms: Some(1),
    }));
    assert_eq!(encode_claim(&ended)[0], 2);
}

#[test]
fn world_time_before_1970_and_at_coarse_precision_round_trips() {
    let claim = member().with_world_time(Some(hastings()));
    assert!(claim.world_validity().is_none());
    assert_eq!(claim.world_time(), Some(hastings()));
    let bytes = encode_claim(&claim);
    assert_eq!(bytes[0], 3);
    assert_eq!(decode_claim(&bytes).unwrap(), claim);
}

#[test]
fn exact_world_time_after_1970_is_stored_in_the_old_form() {
    let time = WorldTime {
        from: Some(WorldInstant::exact(1_600_000_000_000)),
        to: None,
    };
    let claim = member().with_world_time(Some(time));
    assert_eq!(
        claim.world_validity(),
        Some(WorldValidity {
            from_ms: Some(1_600_000_000_000),
            to_ms: None,
        })
    );
    assert_eq!(claim.world_time(), Some(time));
    assert_eq!(encode_claim(&claim)[0], 2, "one claim, one spelling");
}

#[test]
fn world_time_must_not_end_before_it_starts() {
    let backwards = WorldTime {
        from: Some(WorldInstant::exact(-10)),
        to: Some(WorldInstant::exact(-20)),
    };
    assert_eq!(
        validate_claim(
            &member().with_world_time(Some(backwards)),
            &CatalogSnapshot::default()
        ),
        Err(ValidateError::InvalidWorldTime {
            from_ms: -10,
            to_ms: -20
        })
    );
}

#[test]
fn endpoint_pins_round_trip_and_name_their_endpoint() {
    let claim = member().with_endpoints(vec![
        Endpoint::new(Role::new("a"), NodeId::from_raw(1)),
        Endpoint::new(Role::new("b"), NodeId::from_raw(2)).with_pin(Some(stamp(9, 9))),
    ]);
    let bytes = encode_claim(&claim);
    assert_eq!(bytes[0], 3);
    let back = decode_claim(&bytes).unwrap();
    assert_eq!(back, claim);
    assert_eq!(back.endpoints()[0].pin(), None);
    assert_eq!(back.endpoints()[1].pin(), Some(stamp(9, 9)));
}

#[test]
fn signatures_and_origin_round_trip() {
    let claim = member()
        .with_origin(Some(origin()))
        .with_signatures(vec![ClaimSignature {
            scheme: "ed25519".into(),
            key: vec![1; 32],
            signature: vec![2; 64],
        }]);
    let back = decode_claim(&encode_claim(&claim)).unwrap();
    assert_eq!(back, claim);
    assert_eq!(back.origin(), Some(origin()));
    assert_eq!(back.signatures().len(), 1);
}

#[test]
fn signing_bytes_leave_out_the_signatures_and_nothing_else() {
    let unsigned = member().with_origin(Some(origin()));
    let signed = unsigned.clone().with_signatures(vec![ClaimSignature {
        scheme: "ed25519".into(),
        key: vec![1; 32],
        signature: vec![2; 64],
    }]);
    assert_eq!(signing_bytes(&signed), encode_claim(&unsigned));
    assert_ne!(signing_bytes(&signed), encode_claim(&signed));
}

#[test]
fn the_digest_follows_the_one_spelling() {
    let a = member();
    let b = decode_claim(&encode_claim(&a)).unwrap();
    assert_eq!(claim_digest(&a), claim_digest(&b));
    let c = member().with_payload(b"4 m".to_vec());
    assert_ne!(claim_digest(&a), claim_digest(&c));
    assert_eq!(
        claim_digest(&a),
        *blake3::hash(&encode_claim(&a)).as_bytes(),
        "the digest is blake3 of the canonical bytes"
    );
}

#[test]
fn an_unknown_critical_extension_says_too_new() {
    let bytes = with_foreign_extension(5, b"later");
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::TooNew(5)));
}

#[test]
fn an_unknown_optional_extension_is_kept_byte_for_byte() {
    let bytes = with_foreign_extension(6, b"later");
    let claim = decode_claim(&bytes).unwrap();
    assert_eq!(claim.origin(), Some(origin()));
    assert_eq!(claim.unknown_extensions().len(), 1);
    assert_eq!(claim.unknown_extensions()[0].0, 6);
    assert_eq!(&*claim.unknown_extensions()[0].1, b"later");
    assert_eq!(encode_claim(&claim), bytes, "kept and re-written as found");
}

#[test]
fn extensions_out_of_order_are_not_canonical() {
    let claim = member().with_origin(Some(origin()));
    let bytes = encode_claim(&claim);
    let origin_len = 16 + 16;
    let tail = bytes.len() - (3 + origin_len);
    let mut out = bytes[..tail].to_vec();
    out.push(2);
    out.extend_from_slice(&bytes[tail + 1..]);
    // Type 2 again: not strictly after the origin.
    out.extend_from_slice(&[2, 1, 0]);
    assert_eq!(decode_claim(&out), Err(ClaimCodecError::NonCanonical));
}

#[test]
fn a_version_3_claim_with_no_extensions_is_not_canonical() {
    let mut bytes = encode_claim(&member().with_world_validity(Some(WorldValidity {
        from_ms: Some(1),
        to_ms: None,
    })));
    assert_eq!(bytes[0], 2);
    bytes[0] = 3;
    bytes.push(0);
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::NonCanonical));
}

#[test]
fn general_world_time_that_the_old_form_can_say_is_not_canonical() {
    // Spell an exact post-1970 instant through the extension by hand.
    let claim = member().with_world_time(Some(hastings()));
    let mut bytes = encode_claim(&claim);
    // Tail: count 1, type 1, length 11, from (flag 1, i64, precision), to (0).
    let tail = bytes.len() - (3 + 11);
    assert_eq!(
        &bytes[tail..tail + 3],
        &[1, extension::WORLD_TIME as u8, 11]
    );
    bytes[tail + 4..tail + 12].copy_from_slice(&5i64.to_le_bytes());
    bytes[tail + 12] = TimePrecision::Millisecond.to_byte();
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::NonCanonical));
}

#[test]
fn a_pin_past_the_last_endpoint_is_refused() {
    let claim = member().with_endpoints(vec![
        Endpoint::new(Role::new("a"), NodeId::from_raw(1)).with_pin(Some(stamp(9, 9))),
    ]);
    let mut bytes = encode_claim(&claim);
    // Tail: count 1, type 3, length, pin count 1, index 0, revision.
    let tail = bytes.len() - (3 + 2 + 16);
    assert_eq!(&bytes[tail..tail + 5], &[1, 3, 18, 1, 0]);
    bytes[tail + 4] = 1;
    assert_eq!(
        decode_claim(&bytes),
        Err(ClaimCodecError::BadExtension(extension::ENDPOINT_PINS))
    );
}

fn marker(dir: &std::path::Path) -> u32 {
    let bytes = std::fs::read(dir.join("meta").join("format_version.bin")).unwrap();
    u32::from_le_bytes(bytes[..4].try_into().unwrap())
}

#[test]
fn the_first_version_3_claim_raises_the_format_marker_to_8() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open(dir.path()).unwrap();
        db.merge_claims(vec![member()]).unwrap();
        assert!(marker(dir.path()) < 8, "old claims leave the marker alone");
        db.merge_claims(vec![
            Claim::new(
                NodeId::from_raw(0xCD),
                stamp(7, 2),
                SpaceId(1),
                Kind::new("battle"),
            )
            .with_world_time(Some(hastings())),
        ])
        .unwrap();
        assert_eq!(marker(dir.path()), 8);
    }
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(marker(dir.path()), 8);
    let back = db.claims_for(NodeId::from_raw(0xCD));
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].world_time(), Some(hastings()));
}
