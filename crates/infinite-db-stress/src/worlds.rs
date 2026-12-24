//! Five made-up worlds. Each goes after a different assumption, is built
//! from a seed, and checks its own answers.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use infinite_db::catalog::CompactionPolicy;
use infinite_db::merge::MergeStrategy;
use infinite_db::{
    BranchId, Claim, InfiniteDb, IngestOptions, Kind, NodeId, ReadView, TagId, TagSet,
};
use infinite_db_reader::algo::components::weak_components;
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::combinator::project;
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::rules::staleness_closure;
use infinite_db_reader::select::Selector;
use infinite_db_reader::source::CutSource;
use infinite_db_reader::standing::{Condition, Members, Rule, StandingRules, Step};

use crate::model::{Checked, Model, check};
use crate::util::*;

fn say(what: &str, value: impl std::fmt::Display) {
    println!("  {what:<44} {value}");
}

fn tail(what: &str, times: &mut [f64]) {
    let at = |t: &mut [f64], p| percentile(t, p);
    let row = format!(
        "p50 {:.3}  p99 {:.3}  p99.9 {:.3}  max {:.1} ms  ({} samples)",
        at(times, 0.5),
        at(times, 0.99),
        at(times, 0.999),
        at(times, 1.0),
        times.len()
    );
    say(what, row);
}

fn space(what: &str, dir: &std::path::Path, claims: usize) {
    let bytes = dir_bytes(dir);
    say(
        what,
        format!(
            "{:.0} MiB RAM, {:.0} MiB disk ({:.0} B a claim)",
            rss_mib(),
            bytes as f64 / 1048576.0,
            bytes as f64 / claims as f64
        ),
    );
}

fn rate(count: usize, took_ms: f64) -> String {
    format!(
        "{:.0} ms ({:.0} claims/s)",
        took_ms,
        count as f64 / took_ms * 1e3
    )
}

fn put(db: &InfiniteDb, claim: Claim) {
    let session = db.open_session().unwrap();
    db.assert_claim(&session, claim).unwrap();
    db.commit(&session).unwrap();
}

pub fn run(name: &str, size: usize) {
    println!("\n# {name}, size {size}");
    match name {
        "celebrity" => celebrity(size),
        "heartbeat" => heartbeat(size),
        "encyclopedia" => encyclopedia(size),
        "city" => city(size),
        "domino" => domino(size),
        _ => eprintln!("worlds: celebrity heartbeat encyclopedia city domino"),
    }
}

/// `size` follows among `size / 10` people; a few have most followers.
fn celebrity(size: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let people = size as u64 / 10;
    let follow = |i: usize| {
        let mut rng = Rng(i as u64 ^ 0xCE1EB);
        let who = rng.below(people) as u128;
        let whom = rng.skewed(people) as u128;
        (who, if who == whom { people as u128 } else { whom })
    };
    let load = ms(|| {
        let claims = (0..size).map(|i| {
            let (a, b) = follow(i);
            link(BIG + i as u128, a, b)
        });
        db.inner().ingest(claims, IngestOptions::default()).unwrap();
    });
    say("bulk load", rate(size, load));
    say(
        "indexes catch up",
        format!("{:.0} ms", ms(|| db.wait_indexes().unwrap())),
    );
    space("after the load", dir.path(), size);
    let mut degree: BTreeMap<u128, usize> = BTreeMap::new();
    for i in 0..size {
        let (a, b) = follow(i);
        *degree.entry(a).or_default() += 1;
        *degree.entry(b).or_default() += 1;
    }
    let (famous, followers) = degree.iter().max_by_key(|(_, count)| **count).unwrap();
    let (hub, rows) = time(|| {
        db.incident(id(*famous), None, None, ReadView::Live)
            .unwrap()
    });
    assert_eq!(rows.len(), *followers, "every follower of the most famous");
    say(
        "most famous",
        format!("{followers} followers, listed in {hub:.1} ms"),
    );
    let mut rng = Rng(5);
    let mut lookups = Vec::new();
    let mut edges = Vec::new();
    for _ in 0..20_000 {
        let i = rng.below(size as u64) as u128;
        lookups.push(ms(|| db.fetch_latest(id(BIG + i), ReadView::Live).unwrap()));
        let who = people as u128 / 2 + rng.below(people / 2) as u128;
        let (took, rows) = time(|| db.incident(id(who), None, None, ReadView::Live).unwrap());
        assert_eq!(rows.len(), degree.get(&who).copied().unwrap_or(0));
        edges.push(took);
    }
    tail("look up one follow", &mut lookups);
    tail("list one person's follows", &mut edges);
    let mut commits: Vec<f64> = (0..3000)
        .map(|i| ms(|| put(&db, link(3 * BIG + i, rng.below(people) as u128, *famous))))
        .collect();
    tail("follow the most famous (one commit each)", &mut commits);
    if size <= 1_000_000 {
        let source = CutSource {
            cut: seal(&db),
            scopes: Some(vec![S]),
        };
        let (load, admitted) = time(|| source.load(&db).unwrap());
        say("reader: load the claims", format!("{load:.0} ms"));
        let (read, graph) = time(|| ClaimGraph::from_admitted(&admitted, &Profile::hypergraph()));
        assert_eq!(graph.value().edges().len(), size + 3000);
        say("reader: build the graph", format!("{read:.0} ms"));
        let (weak, parts) = time(|| weak_components(&graph));
        say(
            "reader: components",
            format!("{weak:.0} ms, {} found", parts.value().len()),
        );
        say(
            "with the graph in memory",
            format!("{:.0} MiB RAM", rss_mib()),
        );
    }
    drop(db);
    say(
        "reopen",
        format!("{:.0} ms", ms(|| InfiniteDb::open(dir.path()).unwrap())),
    );
}

/// 1,000 sensors on 4 writers, `size` readings in all, ten to a commit,
/// while a view follows the feed and a reader holds the first cut.
fn heartbeat(size: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let reading = |sensor: u128, value: u64| {
        let mut tags = TagSet::new();
        tags.insert(TagId(1), value);
        // A sensor hangs on one of ten hubs, so the graph view has work.
        link(sensor, 5000 + sensor % 10, 6000 + value as u128 % 50).with_tags(tags)
    };
    load(&db, (0..1000).map(|s| reading(s, 0)).collect(), 1000);
    let first = seal(&db);
    let windows = 8;
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut graph =
                IncrementalGraph::bootstrap(&db, Profile::hypergraph(), &first).unwrap();
            let mut feed = db.subscribe(first.vector()).unwrap();
            let (mut worst_lag, mut seen, mut views) = (0, 0usize, Vec::new());
            loop {
                let last = done.load(Relaxed);
                let chunk = feed.next_chunk(5000);
                worst_lag = worst_lag.max(feed.remaining());
                seen += chunk.len();
                graph.apply(&chunk);
                views.push(ms(|| graph.view()));
                if chunk.is_empty() && last {
                    return (worst_lag, seen, views, graph);
                }
            }
        });
        for window in 0..windows {
            let each = size / windows / 4 / 10;
            let start = Instant::now();
            let mut times: Vec<f64> = std::thread::scope(|scope| {
                let writers: Vec<_> = (0..4u128)
                    .map(|w| {
                        let db = &db;
                        scope.spawn(move || {
                            let session = db.open_session().unwrap();
                            let mut rng = Rng(window as u64 * 10 + w as u64);
                            (0..each)
                                .map(|_| {
                                    let batch = (0..10).map(|_| {
                                        let sensor = w * 250 + rng.below(250) as u128;
                                        reading(sensor, rng.below(1000))
                                    });
                                    let batch: Vec<_> = batch.collect();
                                    ms(|| {
                                        db.assert_claims(&session, batch).unwrap();
                                        db.commit(&session).unwrap();
                                    })
                                })
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                writers
                    .into_iter()
                    .flat_map(|w| w.join().unwrap())
                    .collect()
            });
            let took = start.elapsed().as_secs_f64();
            let old = median(51, || db.fetch_latest(id(7), ReadView::Sealed(&first)));
            say(
                &format!("window {}", window + 1),
                format!(
                    "{:.0} readings/s, commit p50 {:.2} p99.9 {:.1} max {:.0} ms, first-cut read {:.4} ms, {:.0} MiB RAM",
                    (each * 40) as f64 / took,
                    percentile(&mut times, 0.5),
                    percentile(&mut times, 0.999),
                    percentile(&mut times, 1.0),
                    old,
                    rss_mib()
                ),
            );
        }
        db.wait_indexes().unwrap();
        done.store(true, Relaxed);
        let (lag, seen, mut views, graph) = watcher.join().unwrap();
        assert_eq!(
            seen,
            size / windows / 4 / 10 * windows * 40,
            "the feed skipped nothing"
        );
        say(
            "furthest the live view fell behind",
            format!("{lag} readings"),
        );
        tail("live view redraw", &mut views);
        let scratch = CutSource {
            cut: seal(&db),
            scopes: None,
        }
        .load(&db)
        .unwrap();
        let scratch = ClaimGraph::from_admitted(&scratch, &Profile::hypergraph());
        let row = |g: &ClaimGraph| -> Vec<_> {
            g.edges()
                .iter()
                .map(|e| (e.id, e.claim.revision(), e.endpoint_key()))
                .collect()
        };
        assert_eq!(
            row(&graph.view()),
            row(scratch.value()),
            "live view equals a fresh read"
        );
    });
    space("at the end", dir.path(), size);
    for sensor in [0, 500, 999] {
        assert_eq!(
            db.revision_count(id(sensor), ReadView::Sealed(&first), false),
            1
        );
    }
    say(
        "history of one sensor",
        format!("{:.1} ms", ms(|| db.history(id(7), ReadView::Live))),
    );
    let compact = ms(|| db.inner().compact(CompactionPolicy::KeepAll).unwrap());
    say("compact", format!("{compact:.0} ms"));
    space("after compaction", dir.path(), size);
    drop(db);
    say(
        "reopen",
        format!("{:.0} ms", ms(|| InfiniteDb::open(dir.path()).unwrap())),
    );
}

/// `size` edits to 5,000 articles; every tenth happens on a branch that is
/// later merged or dropped. The model checks every answer.
fn encyclopedia(size: usize) {
    const ARTICLES: u64 = 5000;
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let mut model = Model::default();
    let mut rng = Rng(11);
    let write = |model: &mut Model, claims: Vec<Claim>| {
        let session = db.open_session().unwrap();
        let revisions = db.assert_claims(&session, claims.clone()).unwrap();
        db.commit(&session).unwrap();
        model.commit(
            claims
                .into_iter()
                .zip(revisions)
                .map(|(c, r)| c.at_revision(r)),
        );
    };
    let article = |rng: &mut Rng, raw: u128| {
        let mut tags = TagSet::new();
        tags.insert(TagId(1), rng.below(30));
        let ends = [
            raw,
            100_000 + rng.skewed(ARTICLES) as u128,
            200_000 + rng.below(50) as u128,
        ];
        group(raw, ends)
            .with_tags(tags)
            .with_payload(vec![rng.next() as u8; 200])
    };
    write(
        &mut model,
        (0..ARTICLES as u128)
            .map(|raw| article(&mut rng, raw))
            .collect(),
    );
    let mut open: Vec<(BranchId, u64, BTreeMap<NodeId, Claim>)> = Vec::new();
    let (mut edits, mut forks, mut merges) = (Vec::new(), Vec::new(), Vec::new());
    let (mut merged, mut conflicts, mut dropped) = (0, 0, 0);
    let mut cuts = Vec::new();
    for step in 0..size {
        let raw = rng.skewed(ARTICLES) as u128;
        let claim = match rng.below(12) {
            0 => article(&mut rng, raw).with_tombstone(true),
            _ => article(&mut rng, raw),
        };
        if step % (size / 4) == 0 {
            cuts.push((seal(&db), model.commits));
        }
        if step % 10 != 0 {
            edits.push(ms(|| write(&mut model, vec![claim])));
            continue;
        }
        if open.len() < 200 {
            let (took, branch) = time(|| {
                db.fork_branch(&format!("draft {step}"), [S].into())
                    .unwrap()
            });
            forks.push(took);
            open.push((branch, model.commits, BTreeMap::new()));
        }
        let at = rng.below(open.len() as u64) as usize;
        db.inner()
            .append_branch(open[at].0, vec![claim.clone()])
            .unwrap();
        open[at].2.insert(claim.id(), claim);
        if open.len() >= 200 {
            let (branch, _, _) = open.remove(rng.below(200) as usize);
            if rng.below(4) == 0 {
                dropped += 1;
            } else {
                let (took, result) =
                    time(|| db.merge_branch(branch, MergeStrategy::Interactive).unwrap());
                merges.push(took);
                merged += 1;
                conflicts += result.conflicts.len();
                if !result.applied.is_empty() {
                    model.commit(result.applied);
                }
            }
            db.drop_branch(branch).unwrap();
        }
    }
    tail("edit an article", &mut edits);
    tail("fork a draft", &mut forks);
    tail("merge a draft", &mut merges);
    say(
        "drafts",
        format!(
            "{merged} merged, {dropped} dropped, {} still open, {conflicts} conflicts",
            open.len()
        ),
    );
    db.wait_indexes().unwrap();
    let verify = |db: &InfiniteDb, what: &str| {
        let mut seen = Checked::default();
        let mut rng = Rng(13);
        let mut answer = check(
            db,
            ReadView::Live,
            &model.picture(model.commits),
            3000,
            &mut rng,
            &mut seen,
        );
        for (cut, commits) in &cuts {
            let then = model.picture(*commits);
            answer = answer
                .and_then(|_| check(db, ReadView::Sealed(cut), &then, 1000, &mut rng, &mut seen));
        }
        for (branch, base, writes) in &open {
            let view = db.branch_view(*branch).unwrap();
            let picture = model.branch(*base, writes);
            answer = answer.and_then(|_| {
                check(
                    db,
                    ReadView::Branch(&view),
                    &picture,
                    50,
                    &mut rng,
                    &mut seen,
                )
            });
        }
        match answer {
            Ok(()) => say(what, format!("{} answers match the model", seen.answers)),
            Err(difference) => {
                println!("DIFFERENCE {what}: {difference}");
                std::process::exit(1);
            }
        }
    };
    verify(&db, "check");
    space("at the end", dir.path(), model.count());
    drop(db);
    let (reopen, db) = time(|| InfiniteDb::open(dir.path()).unwrap());
    say("reopen", format!("{reopen:.0} ms"));
    verify(&db, "check after reopening");
}

/// About `size` places: city, district, block, building, floor, room, part.
/// A 1,000-level nest hangs off one room, and zones overlap buildings.
fn city(size: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let mut rng = Rng(17);
    let mut claims = Vec::new();
    let mut next = 2u128;
    let mut level = vec![1u128];
    let mut levels = vec![1usize];
    let mut parents: BTreeMap<u128, usize> = BTreeMap::new();
    for fan in [10, 20, 10, 10, 8, usize::MAX] {
        let mut below = Vec::new();
        for parent in &level {
            let room = size.saturating_sub(claims.len());
            let fan = if fan == usize::MAX {
                size / level.len()
            } else {
                fan
            };
            for _ in 0..fan.min(room) {
                claims.push(place_at(
                    BIG + next,
                    *parent,
                    next,
                    rng.below(65_536),
                    rng.below(65_536),
                ));
                *parents.entry(*parent).or_default() += 1;
                below.push(next);
                next += 1;
            }
        }
        if below.is_empty() {
            break;
        }
        levels.push(below.len());
        level = below;
    }
    let mut deep = level[0];
    for _ in 0..1000 {
        claims.push(edge("place", BIG + next, deep, next));
        deep = next;
        next += 1;
    }
    let places = claims.len();
    let bolts = level.clone();
    for i in 0..places as u128 / 5 {
        let pick = |rng: &mut Rng| bolts[rng.below(bolts.len() as u64) as usize];
        let (a, b) = (pick(&mut rng), pick(&mut rng));
        claims.push(link(2 * BIG + i, a, if a == b { deep } else { b }));
    }
    let zones = 20u128;
    for i in 0..places as u128 / 10 {
        let member = 2 + rng.below(places as u64) as u128;
        claims.push(edge("member", 3 * BIG + i, 900_000_000 + i % zones, member));
    }
    let total = claims.len();
    say(
        "city",
        format!("{places} places, levels {levels:?} and a 1,000-deep nest"),
    );
    for parent in parents.keys() {
        admit_chart(&db, *parent);
    }
    admit_chart(&db, bolts[0]);
    let load = ms(|| {
        db.inner().ingest(claims, IngestOptions::default()).unwrap();
    });
    say("bulk load", rate(total, load));
    say(
        "indexes catch up",
        format!("{:.0} ms", ms(|| db.wait_indexes().unwrap())),
    );
    space("after the load", dir.path(), total);
    let whole = infinite_db_vkey::scalar::LaneSpan {
        lo_bits: 0,
        hi_bits: u64::MAX,
        len_bits: 16,
    };
    let everywhere = infinite_db_vkey::BoxQuery {
        lanes: vec![whole.clone(), whole],
    };
    let all: Vec<(u128, usize)> = parents.into_iter().collect();
    let mut boxes: Vec<f64> = (0..2000)
        .map(|_| {
            let (container, count) = all[rng.below(all.len() as u64) as usize];
            let (took, found) = time(|| {
                db.chart_box(id(container), &everywhere, ReadView::Live)
                    .unwrap()
            });
            // The nest starts without a key, so the chart leaves it out.
            assert!(
                found.len() == count,
                "chart of {container}: {} of {count}",
                found.len()
            );
            took
        })
        .collect();
    tail("list a container by position", &mut boxes);
    let source = CutSource {
        cut: seal(&db),
        scopes: Some(vec![S]),
    };
    let (load, admitted) = time(|| source.load(&db).unwrap());
    say("reader: load the claims", format!("{load:.0} ms"));
    let (read, higraph) = time(|| Higraph::read(&admitted, &Profile::higraph()));
    say("reader: build the higraph", format!("{read:.0} ms"));
    let both = higraph.map_ref(|h| h.bigraph().clone());
    let forest = both.map_ref(|b: &Bigraph| b.forest().clone());
    let links = both.map_ref(|b: &Bigraph| b.links().clone());
    for depth in [1, 3, 6] {
        let (took, view) = time(|| project(&forest, &links, depth).unwrap());
        let shown = view.value().as_ref().map(|g| g.edges().len()).unwrap_or(0);
        say(
            &format!("reader: zoom to level {depth}"),
            format!("{took:.0} ms, {shown} links shown"),
        );
    }
    for (what, node) in [("a bolt", bolts[5]), ("a building", 500), ("the city", 1)] {
        let (took, count) = time(|| both.value().boundary_summary(id(node)));
        say(
            &format!("reader: boundary_summary of {what}"),
            format!("{took:.1} ms ({count})"),
        );
    }
    say(
        "with the views in memory",
        format!("{:.0} MiB RAM", rss_mib()),
    );
}

/// Cell 1 feeds `size` cells directly; another `size` form a chain from it.
fn domino(size: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let n = size as u128;
    let cell = |raw: u128, fresh: u64| {
        let mut tags = TagSet::new();
        tags.insert(TagId(1), fresh);
        node(raw).with_tags(tags)
    };
    let mut claims: Vec<Claim> = (1..=2 * n).map(|raw| cell(raw, 1)).collect();
    claims.extend((2..=n).map(|raw| edge("uses", BIG + raw, raw, 1)));
    // Ids run against the chain, the worst order for a scan.
    let chain = |step: u128| if step == 0 { 1 } else { 2 * n + 1 - step };
    claims.extend(
        (1..=n).map(|step| edge("uses", 2 * BIG + 2 * n - step, chain(step), chain(step - 1))),
    );
    let total = claims.len();
    let load = ms(|| {
        db.inner().ingest(claims, IngestOptions::default()).unwrap();
        db.wait_indexes().unwrap();
    });
    say("bulk load", rate(total, load));
    let rule = Rule {
        roots: Selector::Kind("item".into()),
        holds: Condition::every(
            Members::at(Step::over("uses", "a", "b")),
            Condition::Is(Selector::TagEq(TagId(1), 1)),
        ),
    };
    let (boot, mut rules) = time(|| StandingRules::bootstrap(&db, &seal(&db), vec![rule]).unwrap());
    say("standing rule: start", format!("{boot:.0} ms"));
    put(&db, cell(1, 2));
    let (turn, turned) = time(|| rules.advance(&db, &seal(&db)).unwrap());
    assert_eq!(
        turned.len(),
        size,
        "every direct user and the first link of the chain turn"
    );
    say(
        "standing rule: one cell changed",
        format!("{turn:.0} ms, {} cells turned", turned.len()),
    );
    let links: Vec<Claim> = CutSource {
        cut: seal(&db),
        scopes: Some(vec![S]),
    }
    .load(&db)
    .unwrap()
    .claims()
    .iter()
    .filter(|claim| *claim.kind() == Kind::new("uses"))
    .cloned()
    .collect();
    for part in [size / 16, size / 8, size / 4] {
        let kept: Vec<Claim> = links
            .iter()
            .filter(|claim| {
                let raw = claim.id().raw();
                raw < 2 * BIG || raw >= 2 * BIG + 2 * n - part as u128
            })
            .cloned()
            .collect();
        let start = Instant::now();
        let stale = staleness_closure(
            &kept,
            "uses",
            "a",
            "b",
            |_| Some(1),
            |x| Some(if x == id(1) { 2 } else { 1 }),
        );
        assert_eq!(stale.len(), size - 1 + part);
        say(
            &format!("staleness_closure, chain of {part}"),
            format!(
                "{:.0} ms, {} stale",
                start.elapsed().as_secs_f64() * 1e3,
                stale.len()
            ),
        );
        if start.elapsed() > Duration::from_secs(20) {
            break;
        }
    }
    // Recalculate: one small commit per cell, with the rule following along.
    let count = size.min(20_000);
    let mut commits: Vec<f64> = (0..count as u128)
        .map(|i| ms(|| put(&db, cell(2 + i, 1))))
        .collect();
    tail("recalculate one cell", &mut commits);
    let (follow, _) = time(|| rules.advance(&db, &seal(&db)).unwrap());
    say(
        "standing rule: catch up",
        format!("{follow:.0} ms for {count} commits"),
    );
    space("at the end", dir.path(), total + count + 1);
}

/// Open loop: one-claim commits arrive at a fixed rate whether or not the
/// last one is done. Waiting time counts from when a commit was due.
pub fn knee(threads: usize) {
    println!("\n# knee: one-claim commits, a session each, {threads} writers");
    let mut last_good = 0;
    for rate in [250, 500, 1000, 2000, 3000, 4000, 6000, 8000, 12_000, 16_000] {
        let dir = tempfile::tempdir().unwrap();
        let db = InfiniteDb::open(dir.path()).unwrap();
        load(&db, (0..50_000).map(node).collect(), 2000);
        let count = rate * 4;
        let start = Instant::now() + Duration::from_millis(20);
        let turn = std::sync::atomic::AtomicUsize::new(0);
        let mut waits: Vec<f64> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        let mut waits = Vec::new();
                        loop {
                            let i = turn.fetch_add(1, Relaxed);
                            if i >= count {
                                return waits;
                            }
                            let due = start + Duration::from_secs_f64(i as f64 / rate as f64);
                            if let Some(early) = due.checked_duration_since(Instant::now()) {
                                std::thread::sleep(early);
                            }
                            put(&db, node(i as u128 * 7919 % 50_000));
                            waits.push(due.elapsed().as_secs_f64() * 1e3);
                        }
                    })
                })
                .collect();
            writers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect()
        });
        let done = count as f64 / start.elapsed().as_secs_f64();
        tail(&format!("{rate}/s asked, {done:.0}/s done"), &mut waits);
        if percentile(&mut waits, 0.99) > 100.0 {
            break;
        }
        last_good = rate;
    }
    say("last rate with p99 under 100 ms", format!("{last_good}/s"));
}
