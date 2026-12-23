//! Standing rules (D-R17, SES feedback R-13).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use infinite_db::claim::Endpoint;
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, RevisionId, SpaceId, TagId, TagSet};
use infinite_db_reader::standing::{Condition, Members, Rule, StandingRules, Step, Turned};
use infinite_db_reader::{ReaderError, Selector};

const STATE: TagId = TagId(1);
const ISSUED: u64 = 2;

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn claim(raw: u128, seq: u64, kind: &str, state: u64) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(STATE, state);
    Claim::new(
        id(raw),
        RevisionId::legacy(seq),
        SpaceId(1),
        Kind::new(kind),
    )
    .with_tags(tags)
}

fn link(raw: u128, seq: u64, kind: &str, from: u128, to: &[(u128, Option<u64>)]) -> Claim {
    let mut ends = vec![Endpoint::new("project".into(), id(from))];
    ends.extend(to.iter().map(|(node, pin)| {
        Endpoint::new("item".into(), id(*node)).with_pin(pin.map(RevisionId::legacy))
    }));
    claim(raw, seq, kind, 0).with_endpoints(ends)
}

fn kind(kind: &str) -> Selector {
    Selector::Kind(kind.into())
}

fn members(edge: &str) -> Members {
    Members::at(Step::over(edge, "project", "item"))
}

fn issued() -> Condition {
    Condition::Is(Selector::TagEq(STATE, ISSUED))
}

fn rule(holds: Condition) -> Rule {
    Rule {
        roots: kind("project"),
        holds,
    }
}

fn turned(rule: usize, root: u128, matches: bool) -> Turned {
    Turned {
        rule,
        root: id(root),
        matches,
    }
}

/// "Every calculation on the project is issued."
#[test]
fn a_rule_says_when_it_turns_and_what_it_rests_on() {
    let rules = vec![rule(Condition::every(
        members("about").among(kind("calc")),
        issued(),
    ))];
    let mut standing = StandingRules::new(rules);
    assert!(
        standing
            .apply_chunk(&[claim(1, 1, "project", 0)])
            .is_empty()
    );
    let empty = standing.verdict(0, id(1)).unwrap();
    assert!(!empty.matches && empty.members == 0, "nothing to prove it");

    let mut step = |claims: &[Claim]| standing.apply_chunk(claims);
    assert!(step(&[claim(10, 2, "calc", 0), claim(11, 2, "calc", ISSUED)]).is_empty());
    assert!(step(&[link(20, 3, "about", 1, &[(10, None)])]).is_empty());
    assert!(step(&[link(21, 3, "about", 1, &[(11, None), (12, None)])]).is_empty());
    assert_eq!(step(&[claim(10, 4, "calc", ISSUED)]), [turned(0, 1, true)]);
    // An edit that keeps the state turns nothing, and moves the proof.
    assert!(step(&[claim(10, 5, "calc", ISSUED)]).is_empty());
    let verdict = standing.verdict(0, id(1)).unwrap();
    assert_eq!((verdict.matches, verdict.members), (true, 2));
    assert_eq!(
        verdict.proof,
        [
            (id(10), Some(RevisionId::legacy(5))),
            (id(11), Some(RevisionId::legacy(2)))
        ]
    );
    // The end written last of all joins, and is not issued.
    assert_eq!(
        standing.apply_chunk(&[claim(12, 6, "calc", 0)]),
        [turned(0, 1, false)]
    );
    // Deleted, it is no member any more.
    assert_eq!(
        standing.apply_chunk(&[claim(12, 7, "calc", 0).with_tombstone(true)]),
        [turned(0, 1, true)]
    );
    // A root that goes stops matching, and an old revision changes nothing.
    assert_eq!(
        standing.apply_chunk(&[claim(1, 8, "project", 0).with_tombstone(true)]),
        [turned(0, 1, false)]
    );
    assert!(
        standing
            .apply_chunk(&[claim(1, 2, "project", 0)])
            .is_empty()
    );
    assert!(standing.verdict(0, id(1)).is_none());
}

/// Every input of the calc is the version the calc read.
#[test]
fn current_follows_the_pin() {
    let mut standing = StandingRules::new(vec![rule(Condition::every(
        members("reads"),
        Condition::Current,
    ))]);
    let start = [
        claim(1, 1, "project", 0),
        claim(5, 3, "source", 0),
        link(6, 4, "reads", 1, &[(5, Some(3))]),
    ];
    assert_eq!(standing.apply_chunk(&start), [turned(0, 1, true)]);
    assert_eq!(
        standing.apply_chunk(&[claim(5, 5, "source", 0)]),
        [turned(0, 1, false)]
    );
    assert_eq!(
        standing.apply_chunk(&[link(6, 6, "reads", 1, &[(5, Some(5))])]),
        [turned(0, 1, true)]
    );
    assert_eq!(
        standing.apply_chunk(&[claim(5, 7, "source", 0).with_tombstone(true)]),
        [turned(0, 1, false)],
        "a buried source is a member that does not hold"
    );
}

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 33) % sides
    }
}

/// The rule asked from nothing, over plain maps.
fn ask(live: &BTreeMap<NodeId, Claim>, at: NodeId, via: Option<&Endpoint>, c: &Condition) -> bool {
    let over = |m: &Members, holds: &Condition| -> Vec<bool> {
        let mut out = Vec::new();
        for edge in live.values().filter(|e| m.step.edge.matches(e)) {
            let role = |end: &&Endpoint, r: &str| end.role().as_str() == r;
            if !edge
                .endpoints()
                .iter()
                .any(|e| role(&e, &m.step.from) && e.node() == at)
            {
                continue;
            }
            for end in edge.endpoints().iter().filter(|e| role(e, &m.step.to)) {
                let member = match &m.among {
                    None => true,
                    Some(s) => live.get(&end.node()).is_some_and(|c| s.matches(c)),
                };
                if member {
                    out.push(ask(live, end.node(), Some(end), holds));
                }
            }
        }
        out
    };
    match c {
        Condition::Is(s) => live.get(&at).is_some_and(|c| s.matches(c)),
        Condition::Test(t) => live.get(&at).is_some_and(|c| t(c)),
        Condition::Current => via
            .and_then(Endpoint::pin)
            .is_some_and(|pin| live.get(&at).is_some_and(|c| c.revision() == pin)),
        Condition::All(p) => p.iter().all(|p| ask(live, at, via, p)),
        Condition::Any(p) => p.iter().any(|p| ask(live, at, via, p)),
        Condition::Not(p) => !ask(live, at, via, p),
        Condition::Every(m, h) => {
            let all = over(m, h);
            !all.is_empty() && all.iter().all(|h| *h)
        }
        Condition::Some(m, h) => over(m, h).contains(&true),
    }
}

/// Random edits to a small graph where everything can point at everything,
/// loops and self-links included. After each chunk the kept answers must be
/// those of a scan, and of a cold build.
#[test]
fn kept_answers_are_those_of_a_scan() {
    let nested = |inner: Condition| {
        Condition::every(
            members("uses"),
            Condition::Any(vec![
                Condition::some(members("about").among(kind("calc")), inner),
                Condition::negate(Condition::some(members("uses"), Condition::Current)),
            ]),
        )
    };
    let odd: infinite_db_reader::standing::ClaimTest =
        Arc::new(|claim| claim.revision().legacy_sequence() % 2 == 1);
    let rules = || {
        vec![
            rule(Condition::every(members("about"), issued())),
            rule(Condition::some(
                members("about").among(kind("calc")),
                Condition::Current,
            )),
            rule(nested(issued())),
            rule(Condition::negate(nested(Condition::Test(odd.clone())))),
            Rule {
                roots: Selector::True,
                holds: Condition::All(vec![nested(Condition::Current), issued()]),
            },
        ]
    };
    for seed in 1..=8 {
        let mut dice = Dice(seed);
        let mut standing = StandingRules::new(rules());
        let mut everything = Vec::new();
        let mut live: BTreeMap<NodeId, Claim> = BTreeMap::new();
        let mut matching: Vec<BTreeSet<NodeId>> = vec![BTreeSet::new(); 5];
        for seq in 1..250u64 {
            let mut chunk = Vec::new();
            for part in 0..=dice.roll(3) {
                let seq = seq * 10 + part;
                let raw = u128::from(dice.roll(24)) + 1;
                let next = match raw % 4 {
                    0 => claim(raw, seq, "project", dice.roll(3)),
                    1 => claim(raw, seq, "calc", dice.roll(3)),
                    kind => {
                        let to: Vec<(u128, Option<u64>)> = (0..=dice.roll(2))
                            .map(|_| {
                                let node = u128::from(dice.roll(24)) + 1;
                                let pin = live.get(&id(node)).filter(|_| dice.roll(2) == 0);
                                (node, pin.map(|c| c.revision().legacy_sequence()))
                            })
                            .collect();
                        let from = u128::from(dice.roll(24)) + 1;
                        let kind = if kind == 2 { "about" } else { "uses" };
                        link(raw, seq, kind, from, &to)
                    }
                };
                chunk.push(next.with_tombstone(dice.roll(6) == 0));
            }
            for claim in &chunk {
                live.remove(&claim.id());
                if !claim.tombstone() {
                    live.insert(claim.id(), claim.clone());
                }
            }
            everything.extend(chunk.iter().cloned());
            for turn in standing.apply_chunk(&chunk) {
                let changed = if turn.matches {
                    matching[turn.rule].insert(turn.root)
                } else {
                    matching[turn.rule].remove(&turn.root)
                };
                assert!(changed, "told once per turn");
            }
            for (at, rule) in rules().iter().enumerate() {
                let scan: BTreeSet<NodeId> = live
                    .values()
                    .filter(|c| rule.roots.matches(c) && ask(&live, c.id(), None, &rule.holds))
                    .map(Claim::id)
                    .collect();
                assert_eq!(matching[at], scan, "seed {seed}, step {seq}, rule {at}");
                assert!(standing.matching(at).eq(scan.iter().copied()));
            }
        }
        let mut cold = StandingRules::new(rules());
        cold.apply_chunk(&everything);
        for at in 0..5 {
            assert!(cold.matching(at).eq(standing.matching(at)));
            for root in cold.matching(at) {
                assert_eq!(cold.verdict(at, root), standing.verdict(at, root));
            }
        }
    }
}

fn commit(db: &InfiniteDb, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.assert_claims(&session, claims).unwrap();
    db.commit(&session).unwrap();
}

#[test]
fn rules_move_from_cut_to_cut_and_try_a_branch() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let seal = || db.seal(Duration::from_secs(5)).unwrap();
    let rules = vec![rule(Condition::every(members("about"), issued()))];
    commit(
        &db,
        vec![
            claim(1, 0, "project", 0),
            claim(10, 0, "calc", 0),
            link(20, 0, "about", 1, &[(10, None)]),
        ],
    );
    let first = seal();
    let mut standing = StandingRules::bootstrap(&db, &first, rules).unwrap();
    assert_eq!(standing.matching(0).count(), 0);

    commit(&db, vec![claim(10, 0, "calc", ISSUED)]);
    let second = seal();
    commit(&db, vec![claim(10, 0, "calc", 0)]);
    // At the second cut the calc is issued, whatever came after.
    assert_eq!(
        standing.advance(&db, &second).unwrap(),
        [turned(0, 1, true)]
    );
    assert!(standing.advance(&db, &second).unwrap().is_empty());
    assert!(matches!(
        standing.advance(&db, &first),
        Err(ReaderError::CutMismatch)
    ));
    assert_eq!(
        standing.advance(&db, &seal()).unwrap(),
        [turned(0, 1, false)]
    );

    // What if? Put a branch's claims on a clone, and commit nothing.
    let branch = db
        .fork_branch("what if", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    let mut session = db.open_branch_session(branch).unwrap();
    session.assert_claim(claim(10, 0, "calc", ISSUED)).unwrap();
    session.commit().unwrap();
    let view = db.branch_view(branch).unwrap();
    let written: Vec<Claim> = view
        .changed()
        .flat_map(|id| view.revisions(id).to_vec())
        .collect();
    assert_eq!(standing.clone().apply_chunk(&written), [turned(0, 1, true)]);
    assert_eq!(standing.matching(0).count(), 0);
}
