//! Claim format guards from the Dec 2026 claim format audit (phase 0):
//! twins (CF1), strict and canonical decoding (CF4), size limits (CF6),
//! label normalisation (CF7), and the golden corpus every future build must
//! decode and re-encode byte for byte.

use infinite_db::EngineError;
use infinite_db::catalog::CatalogSnapshot;
use infinite_db::claim::{
    BurialReason, Claim, ClaimOrigin, ClaimSignature, Endpoint, Exhumation, PayloadState,
    TimePrecision, WorldInstant, WorldTime, WorldValidity,
};
use infinite_db::claim_codec::{ClaimCodecError, decode_claim, encode_claim};
use infinite_db::computation::{ComputationProvenance, InputPin};
use infinite_db::hlc::{HlcStamp, SessionId};
use infinite_db::ids::{NodeId, RevisionId, SpaceId};
use infinite_db::kind::{Directionality, Kind, Polarity, Role};
use infinite_db::provenance::{AuthoringFrameProvenance, FrameId, Provenance};
use infinite_db::sealed_cut::ReadView;
use infinite_db::tags::{TagId, TagSet};
use infinite_db::validate::{MAX_LABEL_BYTES, ValidateError, validate_claim};
use infinite_db::write::Database;

fn stamp(session: u32, sequence: u32) -> RevisionId {
    RevisionId::from_stamp(HlcStamp {
        physical_ms: 1_766_000_000_000,
        logical: 0,
        session,
        sequence,
    })
}

fn member(payload: &[u8]) -> Claim {
    Claim::new(
        NodeId::from_raw(0xAB),
        stamp(7, 1),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(payload.to_vec())
}

fn payloads(db: &Database, id: NodeId) -> Vec<Vec<u8>> {
    db.claims_for(id)
        .iter()
        .map(|claim| claim.payload().to_vec())
        .collect()
}

// CF1 -----------------------------------------------------------------------

#[test]
fn a_twin_under_a_stored_key_is_refused_and_nothing_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.merge_claims(vec![member(b"replica A says 3 m")])
        .unwrap();
    let err = db
        .merge_claims(vec![
            Claim::new(
                NodeId::from_raw(0xCD),
                stamp(7, 2),
                SpaceId(1),
                Kind::new("member"),
            ),
            member(b"replica B says 4 m"),
        ])
        .unwrap_err();
    assert!(
        matches!(err, EngineError::TwinRevision { id, revision }
            if id == NodeId::from_raw(0xAB) && revision == stamp(7, 1)),
        "{err:?}"
    );
    assert!(
        db.claims_for(NodeId::from_raw(0xCD)).is_empty(),
        "the batch is all or nothing"
    );
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(
        payloads(&db, NodeId::from_raw(0xAB)),
        vec![b"replica A says 3 m".to_vec()]
    );
}

#[test]
fn a_twin_against_a_sealed_claim_is_refused_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.merge_claims(vec![member(b"A")]).unwrap();
    db.seal().unwrap();
    assert!(matches!(
        db.merge_claims(vec![member(b"B")]),
        Err(EngineError::TwinRevision { .. })
    ));
    assert_eq!(payloads(&db, NodeId::from_raw(0xAB)), vec![b"A".to_vec()]);
}

#[test]
fn twins_inside_one_batch_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    assert!(matches!(
        db.merge_claims(vec![member(b"A"), member(b"B")]),
        Err(EngineError::TwinRevision { .. })
    ));
    assert!(payloads(&db, NodeId::from_raw(0xAB)).is_empty());
}

#[test]
fn a_resent_import_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    db.merge_claims(vec![member(b"A"), member(b"A")]).unwrap();
    db.merge_claims(vec![member(b"A")]).unwrap();
    db.seal().unwrap();
    db.merge_claims(vec![member(b"A")]).unwrap();
    assert_eq!(payloads(&db, NodeId::from_raw(0xAB)), vec![b"A".to_vec()]);
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(payloads(&db, NodeId::from_raw(0xAB)), vec![b"A".to_vec()]);
    assert_eq!(
        db.fetch_latest(NodeId::from_raw(0xAB), ReadView::Live)
            .unwrap()
            .payload(),
        b"A"
    );
}

#[test]
fn merge_claims_refuses_a_claim_whose_session_disagrees_with_its_stamp() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let claim = member(b"A").with_session(SessionId(99));
    assert!(matches!(
        db.merge_claims(vec![claim]),
        Err(EngineError::Validation(ValidateError::SessionMismatch {
            session: 99,
            revision_session: 7
        }))
    ));
}

// CF4 -----------------------------------------------------------------------

#[test]
fn a_tombstone_byte_other_than_zero_or_one_is_refused() {
    let mut bytes = encode_claim(&member(b""));
    let last = bytes.len() - 1;
    bytes[last] = 7;
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::BadFlag(7)));
}

#[test]
fn a_bad_valid_to_flag_names_the_flag() {
    let mut bytes = encode_claim(&member(b""));
    let at = bytes.len() - 2;
    bytes[at] = 9;
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::BadFlag(9)));
}

#[test]
fn a_version_2_claim_with_an_all_default_extension_is_not_canonical() {
    let mut bytes = encode_claim(&member(b""));
    bytes[0] = 2;
    bytes.extend_from_slice(&[0, 0, 0, 0, 0]);
    assert_eq!(decode_claim(&bytes), Err(ClaimCodecError::NonCanonical));
}

#[test]
fn unknown_provenance_flags_are_refused() {
    let mut bytes = encode_claim(&member(b""));
    // provenance flags, then valid_to flag, then tombstone.
    let at = bytes.len() - 3;
    assert_eq!(bytes[at], 0);
    bytes[at] = 0b100;
    assert_eq!(
        decode_claim(&bytes),
        Err(ClaimCodecError::BadProvenanceFlags(0b100))
    );
}

#[test]
fn validation_ties_the_session_to_the_stamp() {
    let catalog = CatalogSnapshot::default();
    assert!(validate_claim(&member(b""), &catalog).is_ok());
    assert_eq!(
        validate_claim(&member(b"").with_session(SessionId(99)), &catalog),
        Err(ValidateError::SessionMismatch {
            session: 99,
            revision_session: 7
        })
    );
    // A legacy global-stream revision names no writer, so it may carry one.
    let legacy = Claim::new(
        NodeId::from_raw(1),
        RevisionId::legacy(3),
        SpaceId(1),
        Kind::new("member"),
    )
    .with_session(SessionId(5));
    assert!(validate_claim(&legacy, &catalog).is_ok());
}

// CF6 -----------------------------------------------------------------------

#[test]
fn an_oversized_label_is_refused_before_it_reaches_the_codec() {
    let catalog = CatalogSnapshot::default();
    let kind = "k".repeat(MAX_LABEL_BYTES + 1);
    let claim = Claim::new(
        NodeId::from_raw(1),
        stamp(7, 1),
        SpaceId(1),
        Kind::new(kind),
    );
    assert!(matches!(
        validate_claim(&claim, &catalog),
        Err(ValidateError::TooLarge { field: "kind", .. })
    ));
}

// CF7 -----------------------------------------------------------------------

#[test]
fn labels_must_be_nfc_without_surrounding_whitespace() {
    let catalog = CatalogSnapshot::default();
    let claim = |kind: &str| {
        Claim::new(
            NodeId::from_raw(1),
            stamp(7, 1),
            SpaceId(1),
            Kind::new(kind),
        )
    };
    assert!(validate_claim(&claim("caf\u{e9}"), &catalog).is_ok());
    for bad in ["cafe\u{301}", " member", "member\n"] {
        assert!(
            matches!(
                validate_claim(&claim(bad), &catalog),
                Err(ValidateError::LabelNotNormalized { .. })
            ),
            "{bad:?}"
        );
    }
    let edge = claim("pair").with_endpoints(vec![
        Endpoint::new(Role::new("a "), NodeId::from_raw(2)),
        Endpoint::new(Role::new("b"), NodeId::from_raw(3)),
    ]);
    assert!(matches!(
        validate_claim(&edge, &catalog),
        Err(ValidateError::LabelNotNormalized { .. })
    ));
}

// Golden corpus ---------------------------------------------------------------

/// One claim per shape the codec can write. Changing any of these, or the
/// fixture, is a format change and needs a decision record.
fn golden_claims() -> Vec<(&'static str, Claim)> {
    let mut tags = TagSet::new();
    tags.insert(TagId(1), 1);
    tags.insert(TagId(300), u64::MAX);
    let mut endpoint_tags = TagSet::new();
    endpoint_tags.insert(TagId(0x0100_0000), 2);
    let base = || {
        Claim::new(
            NodeId::from_raw(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210),
            stamp(42, 9),
            SpaceId(3),
            Kind::new("member"),
        )
    };
    vec![
        ("v1-minimal", base()),
        ("v1-legacy-revision", {
            Claim::new(
                NodeId::from_raw(1),
                RevisionId::legacy(77),
                SpaceId(0),
                Kind::new("m"),
            )
            .with_session(SessionId(5))
        }),
        (
            "v1-directed-edge",
            base()
                .with_directionality(Directionality::Directed)
                .with_endpoints(vec![
                    Endpoint::new(Role::new("relating"), NodeId::from_raw(10))
                        .with_polarity(Polarity::Tail),
                    Endpoint::new(Role::new("related"), NodeId::from_raw(11))
                        .with_polarity(Polarity::Head)
                        .with_tags(endpoint_tags.clone()),
                ])
                .with_tags(tags.clone())
                .with_payload(b"((0.,0.,0.))".to_vec()),
        ),
        (
            "v1-provenance",
            base()
                .with_provenance(Provenance {
                    authoring: Some(AuthoringFrameProvenance {
                        frame_id: FrameId(8),
                        as_of: stamp(42, 3),
                    }),
                    computation: Some(ComputationProvenance {
                        inputs: vec![InputPin {
                            node: NodeId::from_raw(99),
                            revision: stamp(41, 2),
                        }],
                    }),
                })
                .with_valid_to(Some(stamp(42, 20))),
        ),
        ("v1-tombstone", base().with_tombstone(true)),
        (
            "v2-headstone",
            base().with_burial(
                BurialReason::Other("wrong storey".into()),
                Some(stamp(42, 1)),
            ),
        ),
        (
            "v2-exhumation",
            base().with_exhumation(Some(Exhumation {
                restores: stamp(42, 1),
                reason: "the error call was wrong".into(),
            })),
        ),
        (
            "v2-pending",
            base().with_payload_state(PayloadState::Pending),
        ),
        (
            "v2-blank-denied",
            base()
                .with_payload_state(PayloadState::Blank)
                .with_denied(true),
        ),
        (
            "v2-world",
            base().with_world_validity(Some(WorldValidity {
                from_ms: Some(1_600_000_000_000),
                to_ms: Some(1_700_000_000_000),
            })),
        ),
        (
            "v3-world-time",
            base().with_world_time(Some(WorldTime {
                from: Some(WorldInstant {
                    ms: -28_502_668_800_000,
                    precision: TimePrecision::Day,
                }),
                to: Some(WorldInstant {
                    ms: -28_000_000_000_000,
                    precision: TimePrecision::Year,
                }),
            })),
        ),
        (
            "v3-pins",
            base().with_endpoints(vec![
                Endpoint::new(Role::new("of"), NodeId::from_raw(10)),
                Endpoint::new(Role::new("at"), NodeId::from_raw(11)).with_pin(Some(stamp(42, 2))),
            ]),
        ),
        (
            "v3-origin-signed",
            base()
                .with_origin(Some(ClaimOrigin {
                    origin: 0x5EED_0000_0000_0000_0000_0000_0000_0001,
                    stamp: stamp(3, 4),
                }))
                .with_signatures(vec![ClaimSignature {
                    scheme: "ed25519".into(),
                    key: vec![0x11; 32],
                    signature: vec![0x22; 64],
                }]),
        ),
    ]
}

const GOLDEN: &str = include_str!("fixtures/claims_golden.txt");

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

/// `IDB_UPDATE_GOLDEN=1 cargo test --test claim_format golden` prints a new
/// fixture. Only do that alongside a decision record: old databases hold
/// these bytes.
#[test]
fn the_golden_corpus_decodes_and_reencodes_byte_for_byte() {
    let claims = golden_claims();
    if std::env::var_os("IDB_UPDATE_GOLDEN").is_some() {
        for (name, claim) in &claims {
            println!("{name} {}", hex(&encode_claim(claim)));
        }
        return;
    }
    let fixture: Vec<(&str, Vec<u8>)> = GOLDEN
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .map(|line| {
            let (name, bytes) = line.split_once(' ').unwrap();
            (name, unhex(bytes.trim()))
        })
        .collect();
    assert_eq!(fixture.len(), claims.len(), "fixture and corpus disagree");
    for ((name, claim), (fixture_name, bytes)) in claims.iter().zip(&fixture) {
        assert_eq!(name, fixture_name);
        let decoded = decode_claim(bytes).unwrap_or_else(|err| panic!("{name}: {err}"));
        assert_eq!(&decoded, claim, "{name}: decodes to a different claim");
        assert_eq!(&encode_claim(&decoded), bytes, "{name}: not canonical");
        assert_eq!(&encode_claim(claim), bytes, "{name}: the encoder changed");
    }
}
