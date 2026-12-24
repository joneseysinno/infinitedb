//! Trie candidates against an independent bit-string reference, random
//! mixed-length keys. Inserted keys are closed and queries are open, so a hit
//! is a per-lane prefix: the query's bits start the stored key. The predicate
//! below does not call the crate.
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::trie::Trie;
fn rng(s: &mut u64) -> u64 {
    *s ^= *s << 13;
    *s ^= *s >> 7;
    *s ^= *s << 17;
    *s
}
fn rand_lanes(s: &mut u64, max: u64) -> Vec<Vec<bool>> {
    (0..3)
        .map(|_| {
            let n = rng(s) % (max + 1);
            (0..n).map(|_| rng(s) & 1 == 1).collect()
        })
        .collect()
}
fn key(l: &[Vec<bool>], closed: bool) -> VectorKey {
    VectorKey::new(l.iter().map(|b| Lane::from_bools(b, closed)).collect())
}
fn pre(a: &[bool], b: &[bool]) -> bool {
    a.len() <= b.len() && a.iter().zip(b).all(|(x, y)| x == y)
}
// closed key, open query: the query is a prefix on every lane
fn overlap(k: &[Vec<bool>], q: &[Vec<bool>]) -> bool {
    k.iter().zip(q).all(|(x, y)| pre(y, x))
}
#[test]
fn trie_candidates_match_independent_reference_on_mixed_lengths() {
    let mut s = 0x9E3779B97F4A7C15u64;
    let mut bad = 0;
    let mut total = 0;
    for round in 0..40 {
        let keys: Vec<Vec<Vec<bool>>> = (0..3000)
            .map(|_| rand_lanes(&mut s, if round % 2 == 0 { 16 } else { 6 }))
            .collect();
        let mut t = Trie::new(if round % 3 == 0 { 8 } else { 64 });
        for k in &keys {
            t.insert(key(k, true)).unwrap();
        }
        for _ in 0..30 {
            let q = rand_lanes(&mut s, 4);
            let qk = key(&q, false);
            let mut want: Vec<Vec<u8>> = keys
                .iter()
                .filter(|k| overlap(k, &q))
                .map(|k| infinite_db_vkey::codec::encode(&key(k, true)))
                .collect();
            let mut got: Vec<Vec<u8>> = t
                .candidates(&qk)
                .iter()
                .map(infinite_db_vkey::codec::encode)
                .collect();
            want.sort();
            got.sort();
            want.dedup();
            got.dedup();
            total += 1;
            if want != got {
                bad += 1;
            }
        }
    }
    assert_eq!(bad, 0, "{bad} of {total} queries differ from the reference");
}

#[test]
fn removing_a_key_drops_it_from_every_covering_child() {
    let mut s = 0x0123_4567_89AB_CDEF_u64;
    for budget in [8usize, 64] {
        let keys: Vec<Vec<Vec<bool>>> = (0..2_000).map(|_| rand_lanes(&mut s, 12)).collect();
        let mut trie = Trie::new(budget);
        for lanes in &keys {
            trie.insert(key(lanes, true)).unwrap();
        }
        let mut gone = std::collections::BTreeSet::new();
        for (index, lanes) in keys.iter().enumerate() {
            if index % 7 == 0 {
                gone.insert(infinite_db_vkey::codec::encode(&key(lanes, true)));
                trie.remove(&key(lanes, true));
            }
        }
        let live: Vec<&Vec<Vec<bool>>> = keys
            .iter()
            .filter(|lanes| !gone.contains(&infinite_db_vkey::codec::encode(&key(lanes, true))))
            .collect();
        for _ in 0..40 {
            let query = rand_lanes(&mut s, 5);
            let mut want: Vec<Vec<u8>> = live
                .iter()
                .filter(|lanes| overlap(lanes, &query))
                .map(|lanes| infinite_db_vkey::codec::encode(&key(lanes, true)))
                .collect();
            let mut got: Vec<Vec<u8>> = trie
                .candidates(&key(&query, false))
                .iter()
                .map(infinite_db_vkey::codec::encode)
                .collect();
            want.sort();
            got.sort();
            want.dedup();
            got.dedup();
            assert_eq!(want, got, "budget {budget}");
        }
    }
}

/// Keys used to pile up in the first cells whenever their order kept them
/// out of the cells already split, and every query and removal went through
/// the pile. No cell may hold more than its budget of keys that differ.
#[test]
fn no_order_of_arrival_piles_keys_up_in_a_cell() {
    let lane = |value: u32, len: u32| -> Vec<bool> {
        (0..len).rev().map(|bit| value >> bit & 1 == 1).collect()
    };
    type Order = fn(u32) -> (u32, u32);
    let orders: [(&str, Order); 4] = [
        ("a line", |i| (i, 5)),
        ("a diagonal", |i| (i, i)),
        ("clusters", |i| (i * 40_503 % 4 * 16_000 + i / 4, i % 7)),
        ("scattered", |i| {
            (i.wrapping_mul(40_503) & 0xFFFF, (i * 31) & 0xFFFF)
        }),
    ];
    for (name, place) in orders {
        let mut trie = Trie::new(8);
        let keys: Vec<Vec<Vec<bool>>> = (0..6_000)
            .map(|i| {
                let (x, y) = place(i);
                // Some keys are coarser than others.
                let len = if i % 5 == 0 { 12 } else { 16 };
                vec![lane(x >> (16 - len), len), lane(y, 16)]
            })
            .collect();
        for lanes in &keys {
            trie.insert(key(lanes, true)).unwrap();
        }
        let check = |trie: &Trie| {
            for (_, mut items) in trie.leaves() {
                items.dedup();
                assert!(items.len() <= 8, "{name}: {} keys in a cell", items.len());
            }
        };
        check(&trie);
        for lanes in keys.iter().step_by(2) {
            trie.remove(&key(lanes, true));
        }
        check(&trie);
        for lanes in &keys {
            trie.remove(&key(lanes, true));
        }
        assert!(trie.leaves().is_empty(), "{name}: every key was removed");
    }
}

#[test]
fn candidates_in_a_box_are_the_keys_that_meet_it() {
    use infinite_db_vkey::scalar::{BoxQuery, LaneSpan, intersects_box};
    let mut s = 7u64;
    for round in 0..20 {
        let lanes: Vec<_> = (0..2_000).map(|_| rand_lanes(&mut s, 12)).collect();
        let mut trie = Trie::new(if round % 2 == 0 { 4 } else { 64 });
        for (at, lanes) in lanes.iter().enumerate() {
            trie.insert(key(lanes, at % 3 != 0)).unwrap();
        }
        for _ in 0..40 {
            let ends = rand_lanes(&mut s, 12);
            let spans = ends.iter().map(|_| {
                s = s
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let (a, b) = (s >> 52, s >> 40 & 0xFFF);
                LaneSpan {
                    lo_bits: a.min(b) << 52,
                    hi_bits: a.max(b) << 52,
                    len_bits: 12,
                }
            });
            let region = BoxQuery {
                lanes: spans.collect(),
            };
            let sorted = |keys: Vec<VectorKey>| {
                let mut keys: Vec<_> = keys.iter().map(infinite_db_vkey::codec::encode).collect();
                keys.sort();
                keys
            };
            let all = lanes.iter().enumerate();
            let all = all.map(|(at, lanes)| key(lanes, at % 3 != 0));
            let wanted = all.filter(|key| intersects_box(key, &region)).collect();
            let wanted: Vec<VectorKey> = wanted;
            let found = trie.candidates_in(&region, wanted.len()).unwrap();
            if let Some(less) = wanted.len().checked_sub(1) {
                assert!(trie.candidates_in(&region, less).is_none());
            }
            assert_eq!(sorted(found), sorted(wanted));
        }
    }
}
