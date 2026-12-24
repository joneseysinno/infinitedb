//! Let a search find the worst case. A workload is a row of dials. Turn one,
//! measure the time for each unit of work, keep the change if the database
//! got slower. Then turn dials back one by one: those that still matter are
//! the recipe.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use infinite_db::{InfiniteDb, ReadView, RevisionId, SealedCut, TagId, TagSet};
use infinite_db_reader::admit;
use infinite_db_reader::algo::components::{strong_components, weak_components};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::combinator::project;
use infinite_db_reader::compose::{Binding, compose};
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::profile::Profile;

use crate::util::*;

/// Name, the calm setting, and the settings a search may pick.
type Dial = (&'static str, u64, &'static [u64]);

const CORE: &[Dial] = &[
    ("ids", 10_000, &[1, 10, 100, 1000, 10_000, 100_000]),
    ("endpoints per claim", 2, &[0, 2, 8, 64, 512]),
    ("nodes to point at", 10_000, &[1, 10, 1000, 10_000]),
    ("claims per commit", 100, &[1, 10, 100, 2000]),
    ("sessions kept open", 1, &[1, 10, 100, 1000]),
    ("new session each commit", 0, &[0, 1]),
    ("tags per claim", 1, &[0, 1, 16, 128]),
    ("tag values", 1000, &[1, 1000]),
    ("payload bytes", 64, &[0, 64, 4096, 65_536]),
    ("deletes, percent", 0, &[0, 10, 50, 90]),
    ("places, percent", 0, &[0, 50, 100]),
    ("chart cells", 65_536, &[1, 256, 65_536]),
    ("cuts held", 0, &[0, 1, 20]),
    ("lookups per commit", 1, &[0, 1, 10]),
    ("incident reads per commit", 0, &[0, 1, 10]),
    ("branch writes per commit", 0, &[0, 1, 5]),
    ("feed followers", 0, &[0, 1, 5]),
    ("index waits per commit", 0, &[0, 1]),
];

const READER: &[Dial] = &[
    ("nodes", 1000, &[100, 1000, 2000]),
    ("links per 10 nodes", 10, &[0, 10, 40]),
    ("ends per link", 2, &[2, 8, 64, 256]),
    ("tree fan-out", 16, &[1, 2, 16, 1000]),
    ("ids run backward", 0, &[0, 1]),
    ("links reach far", 1, &[0, 1]),
    ("weak", 0, &[0, 1]),
    ("strong", 0, &[0, 1]),
    ("zoom", 0, &[0, 1]),
    ("boundary_summary", 0, &[0, 1]),
    ("compose", 0, &[0, 1]),
    ("live edits", 1, &[0, 1]),
];

type Cost = fn(&[u64]) -> f64;

/// Nanoseconds for each unit of work, at most about two seconds of it.
fn core(d: &[u64]) -> f64 {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    admit_chart(&db, 1);
    let mut rng = Rng(1);
    let sessions: Vec<_> = (0..d[4]).map(|_| db.open_session().unwrap()).collect();
    let mut cuts = Vec::new();
    let branch = db.fork_branch("b", [S].into()).unwrap();
    let cursor = seal(&db);
    let mut feeds: Vec<_> = (0..d[16])
        .map(|_| db.subscribe(cursor.vector()).unwrap())
        .collect();
    let make = |rng: &mut Rng| {
        let raw = 100 + rng.below(d[0]) as u128;
        let mut tags = TagSet::new();
        for tag in 0..d[6] {
            tags.insert(TagId(tag as u32), rng.below(d[7]));
        }
        let claim = if rng.below(100) < d[10] {
            place_at(raw, 1, raw, rng.below(d[11]), rng.below(d[11]))
        } else {
            let ends: BTreeSet<u128> = (0..d[1])
                .map(|_| 1_000_000 + rng.below(d[2]) as u128)
                .collect();
            group(raw, ends).with_payload(vec![5; d[8] as usize])
        };
        claim.with_tags(tags).with_tombstone(rng.below(100) < d[9])
    };
    let mut units = 0f64;
    let start = Instant::now();
    let mut commits = 0u64;
    while start.elapsed() < Duration::from_millis(1500) && units < 1.5e6 {
        let own = (d[5] == 1).then(|| db.open_session().unwrap());
        let session = own
            .as_ref()
            .unwrap_or(&sessions[commits as usize % sessions.len()]);
        for _ in 0..d[3] {
            let claim = make(&mut rng);
            units += 1.0
                + claim.endpoints().len() as f64
                + d[6] as f64
                + claim.payload().len() as f64 / 512.0;
            db.assert_claim(session, claim).unwrap();
        }
        db.commit(session).unwrap();
        // A commit has a price of its own however few claims it carries.
        units += 100.0;
        for _ in 0..d[13] {
            db.fetch_latest(id(100 + rng.below(d[0]) as u128), ReadView::Live);
            units += 1.0;
        }
        for _ in 0..d[14] {
            let node = id(1_000_000 + rng.below(d[2]) as u128);
            units += 1.0 + db.incident(node, None, None, ReadView::Live).unwrap().len() as f64;
        }
        for _ in 0..d[15] {
            let claim = make(&mut rng);
            units += 20.0 + claim.endpoints().len() as f64;
            db.inner().append_branch(branch, vec![claim]).unwrap();
        }
        for feed in &mut feeds {
            units += 1.0 + feed.next_chunk(usize::MAX).len() as f64;
        }
        if d[17] == 1 {
            db.wait_indexes().unwrap();
            units += 10.0;
        }
        if (cuts.len() as u64) < d[12] {
            cuts.push(seal(&db));
        }
        for cut in &cuts {
            db.fetch_latest(id(100 + rng.below(d[0]) as u128), ReadView::Sealed(cut));
            units += 1.0;
        }
        commits += 1;
    }
    db.wait_indexes().unwrap();
    start.elapsed().as_secs_f64() * 1e9 / units
}

fn reader(d: &[u64]) -> f64 {
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let n = d[0] as u128;
    let mut rng = Rng(2);
    let name = |i: u128| if d[4] == 1 { n + 1 - i } else { i };
    let fan = d[3] as u128;
    let mut claims = Vec::new();
    for i in 1..n {
        claims.push(legacy(edge(
            "place",
            BIG + i,
            name(i.div_ceil(fan)),
            name(i + 1),
        )));
    }
    let mut ends_used = 0;
    for l in 0..n * d[1] as u128 / 10 {
        let from = 1 + rng.below(d[0]) as u128;
        let ends: BTreeSet<u128> = (0..d[2] as u128)
            .map(|k| {
                if d[5] == 1 {
                    name(1 + rng.below(d[0]) as u128)
                } else {
                    name(1 + (from + k) % n)
                }
            })
            .collect();
        ends_used += ends.len();
        if ends.len() > 1 && ends_used < 60_000 {
            claims.push(legacy(group(2 * BIG + l, ends)));
        }
    }
    let size: f64 = claims
        .iter()
        .map(|c| 1.0 + c.endpoints().len() as f64)
        .sum();
    let admitted = admit(&claims, &cut);
    let both = Bigraph::read(&admitted, &Profile::bigraph());
    let forest = both.map_ref(|b| b.forest().clone());
    let links = both.map_ref(|b| b.links().clone());
    let graph = ClaimGraph::from_admitted(&admitted, &Profile::hypergraph());
    let start = Instant::now();
    let mut steps = 1.0;
    let mut step = |on: u64, work: &mut dyn FnMut()| {
        if on == 1 {
            steps += 1.0;
            work();
        }
    };
    step(1, &mut || {
        drop(ClaimGraph::from_admitted(&admitted, &Profile::hypergraph()))
    });
    step(d[6], &mut || drop(weak_components(&graph)));
    step(d[7], &mut || drop(strong_components(&graph)));
    step(d[8], &mut || drop(project(&forest, &links, 1)));
    step(d[9], &mut || {
        both.value().boundary_summary(id(name(2)));
    });
    step(d[10], &mut || {
        let bind = [Binding {
            site: 0,
            root: id(name(1)),
        }];
        drop(compose(&both, &both, &bind));
    });
    step(d[11], &mut || {
        let mut live = IncrementalGraph::from_claims(Profile::hypergraph(), claims.clone());
        let last = claims.last().unwrap();
        for k in 0..20 {
            live.apply(&[last.at_revision(RevisionId::legacy(2 + k))]);
        }
        drop(live.view());
    });
    start.elapsed().as_secs_f64() * 1e9 / (size * steps)
}

pub fn run(which: &str, minutes: f64, seed: u64) {
    let (dials, cost): (&[Dial], Cost) = if which == "reader" {
        (READER, reader)
    } else {
        (CORE, core)
    };
    let calm: Vec<u64> = dials.iter().map(|d| d.1).collect();
    let base = (0..3).map(|_| cost(&calm)).fold(f64::INFINITY, f64::min);
    println!(
        "\n# worst-case search, {which}, seed {seed}: the calm workload costs {base:.0} ns a unit"
    );
    let mut rng = Rng(seed);
    let mut worst = (calm.clone(), base);
    let start = Instant::now();
    let budget = Duration::from_secs_f64(minutes * 60.0);
    let mut rounds = 0;
    // Three climbs from different places; the last one keeps the best.
    for climb in 0..3 {
        let mut here = calm.clone();
        if climb > 0 {
            for (at, dial) in dials.iter().enumerate() {
                here[at] = dial.2[rng.below(dial.2.len() as u64) as usize];
            }
        }
        let mut now = cost(&here);
        while start.elapsed() < budget.mul_f64((climb + 1) as f64 / 3.0) {
            let mut next = here.clone();
            for _ in 0..1 + rng.below(2) {
                let at = rng.below(dials.len() as u64) as usize;
                next[at] = dials[at].2[rng.below(dials[at].2.len() as u64) as usize];
            }
            let then = cost(&next);
            rounds += 1;
            if then > now * 1.05 {
                (here, now) = (next, then);
            }
        }
        println!("  climb {}: ×{:.0} the calm cost", climb + 1, now / base);
        if now > worst.1 {
            worst = (here, now);
        }
    }
    let (mut recipe, mut held) = worst;
    println!("  {rounds} workloads tried; worst ×{:.0}", held / base);
    for at in 0..dials.len() {
        if recipe[at] == calm[at] {
            continue;
        }
        let mut simpler = recipe.clone();
        simpler[at] = calm[at];
        let then = cost(&simpler);
        if then > held * 0.7 {
            recipe = simpler;
            held = held.max(then);
        }
    }
    println!(
        "  recipe (×{:.0}), everything else calm:",
        cost(&recipe) / base
    );
    for (at, dial) in dials.iter().enumerate() {
        if recipe[at] != calm[at] {
            println!("    {} = {} (calm {})", dial.0, recipe[at], calm[at]);
        }
    }
}
