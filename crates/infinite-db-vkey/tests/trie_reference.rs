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
