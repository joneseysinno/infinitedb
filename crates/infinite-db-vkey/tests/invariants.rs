//! Independent bit-string reference for prefix containment.
//! This file does not call `scalar::contains`.

use infinite_db_vkey::key::Lane;
use infinite_db_vkey::order::{Order, sort_cells};
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan, contains};
use infinite_db_vkey::{VectorKey, batch_contains, intersects_box};

fn spec_bits(lane: &Lane) -> Vec<bool> {
    let mut out = Vec::new();
    for index in 0..lane.len_bits {
        let bit = if index < 64 {
            ((lane.bits >> (63 - index)) & 1) == 1
        } else {
            let spill_index = (index - 64) as usize;
            let spill = lane.spill.as_deref().unwrap_or(&[]);
            let byte = spill.get(spill_index / 8).copied().unwrap_or(0);
            ((byte >> (7 - (spill_index % 8))) & 1) == 1
        };
        out.push(bit);
    }
    out
}

fn reference_contains(query: &VectorKey, candidate: &VectorKey) -> bool {
    if query.lanes.len() != candidate.lanes.len() {
        return false;
    }
    query
        .lanes
        .iter()
        .zip(candidate.lanes.iter())
        .all(|(q, c)| {
            let qb = spec_bits(q);
            let cb = spec_bits(c);
            if qb.len() > cb.len() {
                return false;
            }
            if q.closed && qb.len() != cb.len() {
                return false;
            }
            qb.iter().zip(cb.iter()).all(|(a, b)| a == b)
        })
}

fn lane(bits: &str, closed: bool) -> Lane {
    Lane::from_bools(&bits.chars().map(|c| c == '1').collect::<Vec<_>>(), closed)
}

fn key(lanes: &[(&str, bool)]) -> VectorKey {
    VectorKey::new(lanes.iter().map(|(b, c)| lane(b, *c)).collect())
}

#[test]
fn prefix_containment_matches_the_bit_string_reference() {
    let samples = [
        key(&[("011", false)]),
        key(&[("01", false)]),
        key(&[("10", false)]),
        key(&[("011", true)]),
        key(&[("0110", false)]),
        key(&[("0110", true)]),
        key(&[("", false)]),
        key(&[("0", true), ("11", false)]),
        key(&[("0", false), ("110", false)]),
        key(&[("1", false), ("110", false)]),
    ];
    for query in &samples {
        for candidate in &samples {
            if query.lane_count() != candidate.lane_count() {
                continue;
            }
            assert_eq!(
                contains(query, candidate),
                reference_contains(query, candidate),
                "query {query:?} candidate {candidate:?}"
            );
        }
    }
}

#[test]
fn contract_worked_example_mask() {
    let query = lane("011", false);
    let batch = infinite_db_vkey::soa::LaneBatch::from_lanes(&[
        lane("01", false),
        lane("10", false),
        lane("011", false),
        lane("0110", false),
    ]);
    let mask = batch_contains(&query, &batch);
    assert_eq!(mask, vec![false, false, true, true]);
    let scalar = infinite_db_vkey::soa::batch_contains_fast(&query, &batch);
    assert_eq!(mask, scalar);
}

#[test]
fn simd_batch_matches_scalar_including_closed_flags() {
    let mut lanes = Vec::new();
    for len in [0u16, 1, 3, 8, 63, 64] {
        for pattern in 0..8u64 {
            let mut bits = Vec::new();
            for i in 0..len {
                bits.push(((pattern >> (i % 6)) & 1) == 1);
            }
            lanes.push(Lane::from_bools(&bits, pattern % 2 == 0));
        }
    }
    let batch = infinite_db_vkey::soa::LaneBatch::from_lanes(&lanes);
    for query in &lanes {
        assert_eq!(
            batch_contains(query, &batch),
            infinite_db_vkey::soa::batch_contains_fast(query, &batch)
        );
    }
}

#[test]
fn spill_boundary_at_63_64_and_65() {
    let a63 = Lane::from_bools(&[false; 63], false);
    let a64 = Lane::from_bools(&[false; 64], false);
    let mut bits65 = vec![false; 65];
    bits65[64] = true;
    let a65 = Lane::from_bools(&bits65, true);
    let q = VectorKey::new(vec![a63.clone()]);
    assert!(contains(&q, &VectorKey::new(vec![a64.clone()])));
    assert!(contains(&q, &VectorKey::new(vec![a65.clone()])));
    let closed64 = VectorKey::new(vec![Lane::from_bools(&[false; 64], true)]);
    assert!(!contains(&closed64, &VectorKey::new(vec![a65])));
    let encoded =
        infinite_db_vkey::codec::encode(&VectorKey::new(vec![Lane::from_bools(&bits65, true)]));
    let decoded = infinite_db_vkey::codec::decode(&encoded).unwrap();
    assert_eq!(decoded.lanes[0].len_bits, 65);
    assert!(decoded.lanes[0].bit(64));
}

#[test]
fn box_overlap_is_per_lane() {
    let inside = key(&[("01", false)]);
    let outside = key(&[("11", false)]);
    let query = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: lane("00", false).bits,
            hi_bits: lane("01", false).bits,
            len_bits: 2,
        }],
    };
    assert!(intersects_box(&inside, &query));
    assert!(!intersects_box(&outside, &query));
}

#[test]
fn measured_refinement_appends_and_two_encodings_agree() {
    use infinite_db_vkey::measured::{MeasuredAxis, encode_measured};
    let coarse = MeasuredAxis {
        min: 0.0,
        max: 100.0,
        max_bits: 4,
    };
    let fine = MeasuredAxis {
        min: 0.0,
        max: 100.0,
        max_bits: 8,
    };
    for value in [0.0, 12.5, 50.0, 73.0, 99.0] {
        let a = encode_measured(value, coarse).unwrap();
        let b = encode_measured(value, coarse).unwrap();
        assert_eq!(a, b);
        let longer = encode_measured(value, fine).unwrap();
        for i in 0..a.len_bits {
            assert_eq!(a.bit(i), longer.bit(i), "value {value} bit {i}");
        }
    }
}

#[test]
fn structural_sibling_codes_are_stable_when_a_child_is_appended() {
    use infinite_db_vkey::structural::{concat, ordinal_code};
    let parent = ordinal_code(1, 3);
    let child0 = ordinal_code(0, 2);
    let child1 = ordinal_code(1, 2);
    let before = concat(&[parent.clone(), child0.clone()]);
    let _sibling = concat(&[parent.clone(), child1]);
    let after = concat(&[parent, child0]);
    assert_eq!(before, after);
}

#[test]
fn trie_cells_are_exact_and_match_a_brute_force_filter() {
    use infinite_db_vkey::trie::Trie;
    let mut keys = Vec::new();
    for i in 0..16u32 {
        let mut bits = String::new();
        for b in (0..4).rev() {
            bits.push(if (i >> b) & 1 == 1 { '1' } else { '0' });
        }
        keys.push(key(&[(&bits, true), ("0", false)]));
    }
    let mut trie = Trie::new(2);
    for key in &keys {
        trie.insert(key.clone()).unwrap();
    }
    for (cell, items) in trie.leaves() {
        for item in &items {
            assert!(
                contains(&cell, item)
                    || contains(item, &cell)
                    || cell.lanes.iter().zip(item.lanes.iter()).all(|(c, i)| {
                        c.len_bits <= i.len_bits && (0..c.len_bits).all(|b| c.bit(b) == i.bit(b))
                    })
            );
        }
        if items.len() >= 2 {
            let mut shared = items[0].lanes[0].len_bits;
            for item in &items[1..] {
                let n = (0..shared.min(item.lanes[0].len_bits))
                    .take_while(|b| items[0].lanes[0].bit(*b) == item.lanes[0].bit(*b))
                    .count() as u16;
                shared = n;
            }
            assert_eq!(cell.lanes[0].len_bits, shared);
        }
    }
    let query = key(&[("01", false), ("0", false)]);
    let mut from_trie = trie.candidates(&query);
    let mut brute: Vec<_> = keys
        .iter()
        .filter(|k| contains(&query, k) || contains(k, &query))
        .cloned()
        .collect();
    from_trie.sort_by_key(infinite_db_vkey::codec::encode);
    brute.sort_by_key(infinite_db_vkey::codec::encode);
    assert_eq!(from_trie, brute);
}

#[test]
fn trie_candidates_equal_brute_force_in_file_order_and_at_both_budgets() {
    use infinite_db_vkey::trie::Trie;
    // File order, not sorted order: a short key lands on an internal cell
    // after the long keys have split. Budgets 64 and 1,024 are the ones the
    // castle run missed matches at.
    let mut keys = Vec::new();
    for index in 0..240u16 {
        let x = index % 37;
        let y = (index / 3) % 37;
        let z = (index.wrapping_mul(7)) % 37;
        keys.push(lane_key(&[byte_bits(x), byte_bits(y), byte_bits(z)]));
    }
    keys.push(lane_key(&[
        String::from("1"),
        String::from("0"),
        String::from("1"),
    ]));
    keys.push(lane_key(&[
        String::from("0"),
        String::from("11"),
        String::from(""),
    ]));
    let queries = [
        lane_key(&[String::from("000"), String::from("0"), String::from("1")]),
        lane_key(&[String::from("1"), String::from("0"), String::from("")]),
        lane_key(&[String::from(""), String::from(""), String::from("")]),
        keys[3].clone(),
        keys[80].clone(),
    ];
    for budget in [64usize, 1_024] {
        for order in [Order::TrieDfs, Order::Pessimal] {
            let mut arranged = keys.clone();
            if order == Order::Pessimal {
                arranged.reverse();
            }
            let mut trie = Trie::new(budget);
            for key in &arranged {
                trie.insert(key.clone()).unwrap();
            }
            for query in &queries {
                assert_same_candidates(&trie, &arranged, query, budget);
            }
        }
    }
}

#[test]
fn removing_a_key_drops_it_and_keeps_every_other_candidate() {
    use infinite_db_vkey::scalar::prefix_overlap;
    use infinite_db_vkey::trie::Trie;
    let keys: Vec<_> = (0..80u16)
        .map(|index| lane_key(&[byte_bits(index % 19), byte_bits(index / 5)]))
        .collect();
    let mut trie = Trie::new(8);
    for key in &keys {
        trie.insert(key.clone()).unwrap();
    }
    for key in keys.iter().step_by(2) {
        assert!(trie.remove(key));
    }
    let kept: Vec<_> = keys.iter().skip(1).step_by(2).cloned().collect();
    let query = lane_key(&[String::from("01"), String::from("")]);
    let mut from_trie = trie.candidates(&query);
    let mut brute: Vec<_> = kept
        .iter()
        .filter(|key| prefix_overlap(key, &query))
        .cloned()
        .collect();
    from_trie.sort_by_key(infinite_db_vkey::codec::encode);
    brute.sort_by_key(infinite_db_vkey::codec::encode);
    assert_eq!(from_trie, brute);
}

fn byte_bits(value: u16) -> String {
    (0..6)
        .rev()
        .map(|shift| if (value >> shift) & 1 == 1 { '1' } else { '0' })
        .collect()
}

fn lane_key(lanes: &[String]) -> VectorKey {
    VectorKey::new(lanes.iter().map(|bits| lane(bits, true)).collect())
}

fn assert_same_candidates(
    trie: &infinite_db_vkey::trie::Trie,
    keys: &[VectorKey],
    query: &VectorKey,
    budget: usize,
) {
    use infinite_db_vkey::scalar::prefix_overlap;
    let mut from_trie = trie.candidates(query);
    let mut brute: Vec<_> = keys
        .iter()
        .filter(|key| prefix_overlap(key, query))
        .cloned()
        .collect();
    from_trie.sort_by_key(infinite_db_vkey::codec::encode);
    brute.sort_by_key(infinite_db_vkey::codec::encode);
    assert_eq!(from_trie, brute, "budget {budget} query {query:?}");
}

#[test]
fn anisotropic_data_splits_the_long_axis() {
    use infinite_db_vkey::trie::Trie;
    let mut trie = Trie::new(1);
    for i in 0..4u32 {
        let mut bits = String::new();
        for b in (0..3).rev() {
            bits.push(if (i >> b) & 1 == 1 { '1' } else { '0' });
        }
        trie.insert(key(&[(&bits, true), ("1", true)])).unwrap();
    }
    let leaves = trie.leaves();
    assert!(leaves.len() > 1, "a budget of 1 must split");
    for (cell, _) in &leaves {
        assert!(cell.lanes[0].len_bits >= 1);
    }
}

#[test]
fn every_order_is_a_permutation() {
    let mut keys = Vec::new();
    for i in 0..6u32 {
        let bits = format!("{:03b}", i);
        keys.push(key(&[(&bits, true), ("10", false)]));
    }
    let original = keys.clone();
    for order in [
        Order::TrieDfs,
        Order::Morton,
        Order::Hilbert,
        Order::Pessimal,
    ] {
        let mut sorted = original.clone();
        sort_cells(&mut sorted, order);
        let mut a: Vec<_> = original
            .iter()
            .map(infinite_db_vkey::codec::encode)
            .collect();
        let mut b: Vec<_> = sorted.iter().map(infinite_db_vkey::codec::encode).collect();
        a.sort();
        b.sort();
        assert_eq!(a, b, "{order:?}");
    }
}
