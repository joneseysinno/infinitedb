//! M2–M5: deep lanes in boxes and batches, trie lane counts, canonical lane
//! equality, and NaN on measured axes.

use std::collections::HashSet;

use infinite_db_vkey::codec::{CodecError, decode, encode};
use infinite_db_vkey::key::{Lane, VectorKey};
use infinite_db_vkey::measured::{MeasuredAxis, MeasuredError, encode_measured};
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan, contains, intersects_box, lane_contains};
use infinite_db_vkey::soa::{LaneBatch, batch_contains_fast};
use infinite_db_vkey::trie::{LaneCountMismatch, Trie};

fn bools(pattern: &str) -> Vec<bool> {
    pattern.chars().map(|c| c == '1').collect()
}

fn deep(prefix: &str, total: usize, closed: bool) -> Lane {
    let mut bits = bools(prefix);
    while bits.len() < total {
        bits.push(bits.len() % 3 == 0);
    }
    Lane::from_bools(&bits, closed)
}

// M2: a spilled lane used to fall out of every box.
#[test]
fn a_lane_longer_than_64_bits_meets_the_box_its_prefix_meets() {
    let whole = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 64,
        }],
    };
    for closed in [true, false] {
        let key = VectorKey::new(vec![deep("1", 70, closed)]);
        assert!(intersects_box(&key, &whole));
        // The upper half holds it, the lower half does not.
        let upper = BoxQuery {
            lanes: vec![LaneSpan {
                lo_bits: 1 << 63,
                hi_bits: u64::MAX,
                len_bits: 1,
            }],
        };
        let lower = BoxQuery {
            lanes: vec![LaneSpan {
                lo_bits: 0,
                hi_bits: 0,
                len_bits: 1,
            }],
        };
        assert!(intersects_box(&key, &upper));
        assert!(!intersects_box(&key, &lower));
    }
}

#[test]
fn batch_containment_matches_the_scalar_kernel_at_every_length() {
    let mut lanes = Vec::new();
    for total in [0usize, 3, 63, 64, 65, 70, 130] {
        for prefix in ["", "1", "10", "0110"] {
            for closed in [true, false] {
                if prefix.len() <= total {
                    lanes.push(deep(prefix, total, closed));
                }
            }
        }
    }
    let batch = LaneBatch::from_lanes(&lanes);
    for query in &lanes {
        let fast = batch_contains_fast(query, &batch);
        let dispatched = infinite_db_vkey::batch_contains(query, &batch);
        for (index, candidate) in lanes.iter().enumerate() {
            let expected = lane_contains(query, candidate);
            assert_eq!(fast[index], expected, "{query:?} vs {candidate:?}");
            assert_eq!(dispatched[index], expected, "{query:?} vs {candidate:?}");
        }
    }
}

// M3: a 1-lane key after a 2-lane key indexed out of bounds.
#[test]
fn a_trie_refuses_a_key_with_another_lane_count() {
    let mut trie = Trie::new(1);
    let two = VectorKey::new(vec![
        Lane::from_bools(&bools("1"), true),
        Lane::from_bools(&bools("0"), true),
    ]);
    let one = VectorKey::new(vec![Lane::from_bools(&bools("1"), true)]);
    trie.insert(two.clone()).unwrap();
    assert_eq!(
        trie.insert(one.clone()),
        Err(LaneCountMismatch {
            expected: 2,
            found: 1
        })
    );
    trie.insert(two.clone()).unwrap();
    assert_eq!(trie.lane_count(), Some(2));
    assert!(!trie.remove(&one));
    assert_eq!(trie.candidates(&two).len(), 2);
}

// M4: junk past `len_bits` used to make equal prefixes unequal.
#[test]
fn lanes_holding_the_same_prefix_are_equal_whatever_junk_they_carry() {
    let clean = Lane {
        bits: 0x8000_0000_0000_0000,
        len_bits: 1,
        closed: true,
        spill: None,
    };
    let junk = Lane {
        bits: u64::MAX,
        ..clean.clone()
    };
    assert_eq!(clean, junk);
    assert!(clean.is_canonical() && !junk.is_canonical());
    assert_eq!(junk.canonical().bits, clean.bits);
    let set: HashSet<Lane> = [clean.clone(), junk.clone()].into_iter().collect();
    assert_eq!(set.len(), 1);
    assert_eq!(
        encode(&VectorKey::new(vec![clean.clone()])),
        encode(&VectorKey::new(vec![junk]))
    );

    let long = deep("1", 70, true);
    let mut padded = long.clone();
    let mut spill = padded.spill.take().unwrap().into_vec();
    spill[0] |= 0x03; // bits 70 and 71: past the 6 spill bits the length holds
    spill.extend_from_slice(&[0xFF, 0xFF]);
    padded.spill = Some(spill.into_boxed_slice());
    assert_eq!(long, padded);
    assert!(!padded.is_canonical());
    let differs = deep("0", 70, true);
    assert_ne!(long, differs);
}

#[test]
fn decode_clears_junk_and_refuses_a_short_spill() {
    let junk = VectorKey::new(vec![Lane {
        bits: u64::MAX,
        len_bits: 2,
        closed: false,
        spill: Some(vec![0xAA; 4].into_boxed_slice()),
    }]);
    // Hand-built bytes with the junk on the wire.
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    bytes.extend_from_slice(&2u16.to_le_bytes());
    bytes.push(0);
    bytes.extend_from_slice(&4u16.to_le_bytes());
    bytes.extend_from_slice(&[0xAA; 4]);
    let decoded = decode(&bytes).unwrap();
    assert_eq!(decoded, junk);
    assert!(decoded.lanes[0].is_canonical());
    assert_eq!(decoded.lanes[0].bits, 0xC000_0000_0000_0000);

    let mut short = Vec::new();
    short.extend_from_slice(&1u16.to_le_bytes());
    short.extend_from_slice(&0u64.to_le_bytes());
    short.extend_from_slice(&80u16.to_le_bytes());
    short.push(1);
    short.extend_from_slice(&1u16.to_le_bytes());
    short.push(0);
    assert_eq!(decode(&short), Err(CodecError::BadSpill));
}

// M5: NaN used to land in the first cell, next to the axis minimum.
#[test]
fn nan_has_no_measured_key() {
    let axis = MeasuredAxis {
        min: 0.0,
        max: 10.0,
        max_bits: 8,
    };
    assert_eq!(
        encode_measured(f64::NAN, axis),
        Err(MeasuredError::NotANumber)
    );
    assert_eq!(
        encode_measured(f64::NEG_INFINITY, axis),
        encode_measured(0.0, axis)
    );
    assert_eq!(
        encode_measured(f64::INFINITY, axis),
        encode_measured(10.0, axis)
    );
    let bad = MeasuredAxis {
        min: f64::NAN,
        ..axis
    };
    assert_eq!(encode_measured(1.0, bad), Err(MeasuredError::BadAxis));
    let reversed = MeasuredAxis {
        min: 10.0,
        max: 0.0,
        max_bits: 8,
    };
    assert_eq!(encode_measured(1.0, reversed), Err(MeasuredError::BadAxis));
}

#[test]
fn contains_still_respects_closed_lanes_at_depth() {
    let open = VectorKey::new(vec![deep("1", 64, false)]);
    let closed = VectorKey::new(vec![deep("1", 64, true)]);
    let longer = VectorKey::new(vec![deep("1", 70, true)]);
    assert!(contains(&open, &longer));
    assert!(!contains(&closed, &longer));
}

#[test]
fn a_lane_past_max_bits_is_an_error_not_a_wrapped_length() {
    use infinite_db_vkey::LaneTooLong;
    let bits = vec![true; Lane::MAX_BITS + 1];
    assert_eq!(
        Lane::try_from_bools(&bits, true).unwrap_err(),
        LaneTooLong {
            bits: Lane::MAX_BITS + 1
        }
    );
    let full = Lane::try_from_bools(&bits[..Lane::MAX_BITS], true).unwrap();
    assert_eq!(full.len_bits as usize, Lane::MAX_BITS);
}

#[test]
fn pushing_onto_a_full_lane_leaves_it_unchanged() {
    let mut bits = vec![false; Lane::MAX_BITS];
    bits[Lane::MAX_BITS - 1] = true;
    let mut lane = Lane::from_bools(&bits, true);
    let before = lane.clone();
    assert!(lane.try_push_bit(false).is_err());
    assert_eq!(lane, before);
    assert!(lane.bit((Lane::MAX_BITS - 1) as u16));
}

#[test]
fn concat_matches_bit_by_bit_pushes() {
    use infinite_db_vkey::structural::concat;
    let a = Lane::from_bools(&[true; 70], true);
    let b = Lane::from_bools(&[false, true, true], false);
    let joined = concat(&[a.clone(), b.clone()]);
    let mut pushed = Lane::empty(true);
    for lane in [&a, &b] {
        for i in 0..lane.len_bits {
            pushed.push_bit(lane.bit(i));
        }
    }
    pushed.closed = false;
    assert_eq!(joined, pushed);
}
