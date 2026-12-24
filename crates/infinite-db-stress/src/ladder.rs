//! Every shape at n, 2n, 4n... The slope says how it scales: 1 is linear,
//! 2 is quadratic.

use std::collections::BTreeSet;
use std::hint::black_box;

use infinite_db::kind::Kind;
use infinite_db::merge::MergeStrategy;
use infinite_db::traversal::traverse;
use infinite_db::{
    CommitNote, FeedFilter, InfiniteDb, IngestOptions, OpenOptions, ReadView, RevisionId,
    SealedCut, SpaceId, TagId, TagSet, TraversalSpec, VersionVector,
};
use infinite_db_reader::algo::analytics::{
    center_periphery, constellations, modularity, weighted_constellations,
};
use infinite_db_reader::algo::components::{strong_components, topological, weak_components};
use infinite_db_reader::algo::faces::faces;
use infinite_db_reader::algo::traverse::{bfs, dfs, dijkstra};
use infinite_db_reader::cap::{Containment, Enclosure};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::combinator::{
    clique_expand, contract, difference, intersect, project, restrict_to_subtree, star_contract,
    star_expand, union,
};
use infinite_db_reader::compose::{Binding, compose};
use infinite_db_reader::family::bigraph::Bigraph;
use infinite_db_reader::family::chart::ChartView;
use infinite_db_reader::family::graph::simple_graph;
use infinite_db_reader::family::higraph::Higraph;
use infinite_db_reader::family::place::PlaceForest;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::projection::Projection;
use infinite_db_reader::rules::staleness_closure;
use infinite_db_reader::select::Selector;
use infinite_db_reader::source::{CutSource, EndScopeSource};
use infinite_db_reader::standing::{Condition, Members, Rule, StandingRules, Step};
use infinite_db_reader::{Sealed, admit};
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

use crate::util::*;

fn fresh() -> (tempfile::TempDir, InfiniteDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    (dir, db)
}

fn put(db: &InfiniteDb, session: &infinite_db::WriteSession, claim: infinite_db::Claim) {
    db.assert_claim(session, claim).unwrap();
    db.commit(session).unwrap();
}

fn tags(entries: impl IntoIterator<Item = (u32, u64)>) -> TagSet {
    let mut set = TagSet::new();
    for (tag, value) in entries {
        set.insert(TagId(tag), value);
    }
    set
}

pub fn run(only: &str) {
    let mut ladder = Ladder::new(only);
    writes(&mut ladder);
    reads(&mut ladder);
    history(&mut ladder);
    branches(&mut ladder);
    graphs(&mut ladder);
    places(&mut ladder);
    live(&mut ladder);
    println!("\n=== above x^1.5 and 5 ms ===");
    for line in &ladder.flagged {
        println!("{line}");
    }
}

fn writes(l: &mut Ladder) {
    l.run("hot-id", &[10_000, 20_000, 40_000, 80_000], |n| {
        let (_dir, db) = fresh();
        let s = db.open_session().unwrap();
        let write = ms(|| {
            for _ in 0..n / 1000 {
                db.assert_claims(&s, vec![node(1); 1000]).unwrap();
                db.commit(&s).unwrap();
            }
            db.wait_indexes().unwrap();
        });
        vec![
            ("write", write),
            ("one more", median(101, || put(&db, &s, node(1)))),
        ]
    });
    l.run("big-commit", &[25_000, 50_000, 100_000, 200_000], |n| {
        let (_dir, db) = fresh();
        let s = db.open_session().unwrap();
        db.assert_claims(&s, (0..n as u128).map(node).collect())
            .unwrap();
        vec![
            ("commit", ms(|| db.commit(&s).unwrap())),
            ("index", ms(|| db.wait_indexes().unwrap())),
        ]
    });
    l.run("ingest", &[50_000, 100_000, 200_000, 400_000], |n| {
        let (dir, db) = fresh();
        let load = ms(|| {
            db.inner()
                .ingest((0..n as u128).map(node), IngestOptions::default())
                .unwrap();
            db.wait_indexes().unwrap();
        });
        let s = db.open_session().unwrap();
        let mut k = 0;
        let lookup = median(1001, || {
            k = (k + 7919) % n as u128;
            db.fetch_latest(id(k), ReadView::Live).unwrap()
        });
        let commit = median(301, || {
            k = (k + 7919) % n as u128;
            put(&db, &s, node(k));
        });
        let compact = ms(|| {
            db.inner()
                .compact(infinite_db::catalog::CompactionPolicy::KeepAll)
                .unwrap()
        });
        drop(s);
        drop(db);
        vec![
            ("load", load),
            ("lookup", lookup),
            ("commit", commit),
            ("compact", compact),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
    l.run("wide-claim", &[20_000, 40_000, 80_000, 160_000], |n| {
        let (_dir, db) = fresh();
        let s = db.open_session().unwrap();
        let go = || {
            put(&db, &s, group(1, (0..n as u128).map(|i| 10 + i)));
            db.wait_indexes().unwrap();
        };
        vec![("write", ms(go)), ("edit", ms(go))]
    });
    l.run("many-tags", &[5_000, 10_000, 20_000, 40_000], |n| {
        let (_dir, db) = fresh();
        let s = db.open_session().unwrap();
        let claim = node(1).with_tags(tags((0..n as u32).map(|t| (t, 1))));
        let go = || {
            put(&db, &s, claim.clone());
            db.wait_indexes().unwrap();
        };
        vec![("write", ms(go)), ("edit", ms(go))]
    });
    l.run("many-scopes", &[5_000, 10_000, 20_000, 40_000], |n| {
        let (dir, db) = fresh();
        let write = ms(|| {
            load(
                &db,
                (0..n)
                    .map(|i| {
                        infinite_db::Claim::new(
                            id(i as u128),
                            RevisionId::ZERO,
                            SpaceId(i as u64 + 1),
                            Kind::new("item"),
                        )
                    })
                    .collect(),
                1000,
            )
        });
        let s = db.open_session().unwrap();
        let one = median(101, || put(&db, &s, node(5)));
        drop(s);
        drop(db);
        vec![
            ("write", write),
            ("one more", one),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
    l.run("many-kinds", &[5_000, 10_000, 20_000, 40_000], |n| {
        let (dir, db) = fresh();
        let write = ms(|| {
            load(
                &db,
                (0..n).map(|i| claim(i as u128, &format!("k{i}"))).collect(),
                1000,
            )
        });
        drop(db);
        vec![
            ("write", write),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
    l.run("tiny-commits", &[2_000, 4_000, 8_000, 16_000], |n| {
        // One session per command, as SES does.
        let (dir, db) = fresh();
        let mut revision = None;
        let write = ms(|| {
            for i in 0..n as u128 {
                let s = db.open_session().unwrap();
                let r = db.assert_claim(&s, node(i)).unwrap();
                db.commit_with(&s, &CommitNote::new("edit").because_of(id(77)))
                    .unwrap();
                revision.get_or_insert((s.id(), r));
            }
        });
        db.wait_indexes().unwrap();
        let (session, r) = revision.unwrap();
        let cut = median(21, || db.cut_for_revision(session, r).unwrap());
        let note = median(21, || db.commit_note(session, r).unwrap());
        let caused = median(5, || db.commits_caused_by(id(77)).unwrap());
        drop(db);
        vec![
            ("write", write),
            ("cut_for_revision(oldest)", cut),
            ("commit_note(oldest)", note),
            ("commits_caused_by", caused),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
}

fn reads(l: &mut Ladder) {
    l.run("scan", &[25_000, 50_000, 100_000, 200_000], |n| {
        let (_dir, db) = fresh();
        let claims = (0..n as u128)
            .map(|i| node(i).with_tags(tags([(1, (i % 100) as u64), (2, i as u64)])))
            .collect();
        let s = load(&db, claims, 2000);
        let cut = seal(&db);
        put(&db, &s, node(1));
        vec![
            (
                "live_ids",
                median(5, || db.live_ids(S, None, ReadView::Live)),
            ),
            (
                "live_ids at a cut",
                median(5, || db.live_ids(S, None, ReadView::Sealed(&cut))),
            ),
            (
                "find_by_tag 1%",
                median(5, || db.find_by_tag(S, None, TagId(1), 5, ReadView::Live)),
            ),
            (
                "find_by_tag one",
                median(51, || db.find_by_tag(S, None, TagId(2), 5, ReadView::Live)),
            ),
            ("query", median(3, || db.inner().query(S))),
            (
                "snapshot",
                ms(|| db.inner().capture_snapshot(BTreeSet::from([S])).unwrap()),
            ),
            ("export", ms(|| db.inner().export_claims())),
        ]
    });
    l.run("hub", &[50_000, 100_000, 200_000, 400_000], |n| {
        let (_dir, db) = fresh();
        let claims = (0..n as u128)
            .map(|i| edge("link", BIG + i, 1, 10 + i))
            .collect();
        let (write, s) = time(|| load(&db, claims, 1000));
        let mut k = 0;
        let one = median(51, || {
            k += 1;
            put(&db, &s, edge("link", 2 * BIG + k, 1, 5));
        });
        vec![
            ("write", write),
            (
                "incident(hub)",
                median(5, || {
                    db.incident(id(1), None, None, ReadView::Live).unwrap()
                }),
            ),
            (
                "incident(leaf)",
                median(101, || {
                    db.incident(id(20), None, None, ReadView::Live).unwrap()
                }),
            ),
            ("one more edge", one),
        ]
    });
    l.run("chart", &[20_000, 40_000, 80_000, 160_000], |n| {
        let (dir, db) = fresh();
        admit_chart(&db, 1);
        let mut rng = Rng(1);
        let claims = (0..n as u128)
            .map(|i| place_at(BIG + i, 1, 10 + i, rng.below(65_536), rng.below(65_536)))
            .collect();
        let (write, s) = time(|| load(&db, claims, 1000));
        let span = |lo: u64, hi: u64| LaneSpan {
            lo_bits: lo << 48,
            hi_bits: hi << 48,
            len_bits: 16,
        };
        let all = BoxQuery {
            lanes: vec![span(0, 65_535), span(0, 65_535)],
        };
        let small = BoxQuery {
            lanes: vec![span(100, 700), span(100, 700)],
        };
        let found = db.chart_box(id(1), &all, ReadView::Live).unwrap().len();
        assert_eq!(found, n, "the box covers the chart");
        let move_one = median(51, || {
            put(&db, &s, place_at(BIG, 1, 10, rng.below(65_536), 5));
            db.wait_indexes().unwrap();
        });
        let cut = seal(&db);
        let row = vec![
            ("write", write),
            (
                "whole box",
                median(3, || db.chart_box(id(1), &all, ReadView::Live).unwrap()),
            ),
            (
                "0.01% box",
                median(51, || db.chart_box(id(1), &small, ReadView::Live).unwrap()),
            ),
            (
                "0.01% box at a cut",
                median(21, || {
                    db.chart_box(id(1), &small, ReadView::Sealed(&cut)).unwrap()
                }),
            ),
            ("move one", move_one),
        ];
        drop(s);
        drop(db);
        [
            row,
            vec![("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap()))],
        ]
        .concat()
    });
    l.run("one-cell", &[5_000, 10_000, 20_000, 40_000], |n| {
        // Everything stands in the same spot.
        let (_dir, db) = fresh();
        admit_chart(&db, 1);
        let claims = (0..n as u128)
            .map(|i| place_at(BIG + i, 1, 10 + i, 5, 5))
            .collect();
        let (write, s) = time(|| load(&db, claims, 1000));
        let key = infinite_db_vkey::VectorKey::new(vec![lane(5, 16), lane(5, 16)]);
        assert_eq!(db.chart_cell(id(1), &key, ReadView::Live).unwrap().len(), n);
        vec![
            ("write", write),
            (
                "chart_cell",
                median(5, || db.chart_cell(id(1), &key, ReadView::Live).unwrap()),
            ),
            (
                "add one",
                median(51, || {
                    put(&db, &s, place_at(BIG, 1, 10, 5, 5));
                    db.wait_indexes().unwrap();
                }),
            ),
        ]
    });
    l.run("feed", &[25_000, 50_000, 100_000, 200_000], |n| {
        let (_dir, db) = fresh();
        let s = load(&db, (0..n as u128).map(node).collect(), 1000);
        let cut = seal(&db);
        let start = VersionVector::new();
        let drain = |filter: FeedFilter| {
            let mut feed = db.subscribe_where(&start, filter).unwrap();
            let mut seen = 0;
            loop {
                let chunk = feed.next_chunk(1000).len();
                if chunk == 0 {
                    return seen;
                }
                seen += chunk;
            }
        };
        assert_eq!(drain(FeedFilter::default()), n);
        let caught_up = median(51, || {
            let mut feed = db.subscribe(cut.vector()).unwrap();
            put(&db, &s, node(1));
            feed.next_chunk(10)
        });
        vec![
            ("read it all", ms(|| drain(FeedFilter::default()))),
            (
                "filter finds nothing",
                ms(|| drain(FeedFilter::kinds([Kind::new("none")]))),
            ),
            ("one commit, one chunk", caught_up),
            ("bootstrap", ms(|| db.bootstrap(&cut).unwrap())),
        ]
    });
    l.run("traverse", &[5_000, 10_000, 20_000, 40_000], |n| {
        let chain: Vec<_> = (0..n as u128)
            .map(|i| legacy(edge("link", BIG + i, i, i + 1)))
            .collect();
        let star: Vec<_> = (0..n as u128)
            .map(|i| legacy(edge("link", BIG + i, 1, i + 2)))
            .collect();
        let hyper = [legacy(group(BIG, 1..=n as u128))];
        let spec = TraversalSpec::new(id(1), S, usize::MAX);
        vec![
            ("chain", ms(|| traverse(&chain, &spec))),
            ("star", ms(|| traverse(&star, &spec))),
            ("one hyperedge", ms(|| traverse(&hyper, &spec))),
        ]
    });
}

fn history(l: &mut Ladder) {
    l.run("old-cuts", &[10_000, 20_000, 40_000, 80_000], |n| {
        // 100 ids edited in turn; a reader holds the first cut.
        let (_dir, db) = fresh();
        let s = load(&db, (0..100).map(node).collect(), 100);
        let old = seal(&db);
        for chunk in 0..n / 1000 {
            let edits = (0..1000)
                .map(|i| node((chunk * 1000 + i) as u128 % 100))
                .collect();
            db.assert_claims(&s, edits).unwrap();
            db.commit(&s).unwrap();
        }
        db.wait_indexes().unwrap();
        vec![
            (
                "fetch_latest at the old cut",
                median(101, || db.fetch_latest(id(5), ReadView::Sealed(&old))),
            ),
            (
                "live_ids at the old cut",
                median(11, || db.live_ids(S, None, ReadView::Sealed(&old))),
            ),
            (
                "live_ids now",
                median(11, || db.live_ids(S, None, ReadView::Live)),
            ),
            (
                "revision_count",
                median(11, || db.revision_count(id(5), ReadView::Live, true)),
            ),
            ("history", median(3, || db.history(id(5), ReadView::Live))),
            (
                "revision_where, never true",
                median(3, || db.revision_where(id(5), TagId(9), 9, ReadView::Live)),
            ),
        ]
    });
    l.run("graves", &[20_000, 40_000, 80_000, 160_000], |n| {
        let (dir, db) = fresh();
        let s = load(&db, (1..=n as u128).map(node).collect(), 2000);
        for raw in 11..=n as u128 {
            db.tombstone(&s, id(raw), S, Kind::new("item")).unwrap();
            if raw % 2000 == 0 {
                db.commit(&s).unwrap();
            }
        }
        db.commit(&s).ok();
        db.wait_indexes().unwrap();
        assert_eq!(db.live_ids(S, None, ReadView::Live).len(), 10);
        let live = median(5, || db.live_ids(S, None, ReadView::Live));
        drop(s);
        drop(db);
        vec![
            ("live_ids, 10 left", live),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
    l.run("open-sessions", &[500, 1000, 2000, 4000], |n| {
        let (_dir, db) = fresh();
        let (open, all) = time(|| {
            (0..n)
                .map(|_| db.open_session().unwrap())
                .collect::<Vec<_>>()
        });
        let mut k = 0;
        let commit = median(101, || {
            k += 1;
            put(&db, &all[n / 2], node(k));
        });
        vec![
            ("open all", open),
            ("commit", commit),
            ("seal", median(101, || seal(&db))),
        ]
    });
    l.run("split", &[25_000, 50_000, 100_000, 200_000], |n| {
        let (_dir, db) = fresh();
        load(&db, (0..n as u128).map(node).collect(), 2000);
        vec![("split_live", ms(|| db.inner().split_live(0).unwrap()))]
    });
    l.run("import", &[10_000, 20_000, 40_000, 80_000], |n| {
        let (_dir, db) = fresh();
        let (_dir2, there) = fresh();
        load(&db, (0..n as u128).map(node).collect(), 2000);
        let (export, batch) = time(|| db.inner().export_batch(db.inner().export_claims()).unwrap());
        let import = ms(|| there.inner().import_batch(batch).unwrap());
        assert_eq!(there.live_ids(S, None, ReadView::Live).len(), n);
        vec![("export", export), ("import", import)]
    });
}

fn branches(l: &mut Ladder) {
    l.run("many-branches", &[250, 500, 1000, 2000], |n| {
        let (dir, db) = fresh();
        drop(load(&db, (1..20_000).map(node).collect(), 1000));
        let fork = ms(|| {
            for i in 0..n {
                let branch = db.fork_branch(&format!("b{i}"), [S].into()).unwrap();
                db.inner().append_branch(branch, vec![node(5)]).unwrap();
            }
        });
        let list = median(11, || db.branches());
        drop(db);
        vec![
            ("fork and write", fork),
            ("branches()", list),
            ("reopen", ms(|| InfiniteDb::open(dir.path()).unwrap())),
        ]
    });
    l.run("big-branch", &[5_000, 10_000, 20_000, 40_000], |n| {
        let (_dir, db) = fresh();
        load(&db, (0..2 * n as u128).map(node).collect(), 2000);
        let branch = db.fork_branch("big", [S].into()).unwrap();
        let write = ms(|| {
            db.inner()
                .append_branch(
                    branch,
                    (0..n as u128)
                        .map(|i| node(i).with_payload(vec![9]))
                        .collect(),
                )
                .unwrap()
        });
        let (view_ms, view) = time(|| db.branch_view(branch).unwrap());
        let on = ReadView::Branch(&view);
        let row = vec![
            ("write", write),
            ("branch_view", view_ms),
            ("live_ids on it", median(3, || db.live_ids(S, None, on))),
            ("fetch on it", median(101, || db.fetch_latest(id(3), on))),
            (
                "one more write",
                median(5, || {
                    db.inner()
                        .append_branch(branch, vec![node(3).with_payload(vec![8])])
                        .unwrap()
                }),
            ),
        ];
        let merge = ms(|| {
            let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
            assert_eq!(merged.applied.len(), n);
        });
        [row, vec![("merge", merge)]].concat()
    });
    l.run("busy-branch", &[500, 1_000, 2_000, 4_000], |n| {
        // Autosave on a branch: one claim per commit.
        let (_dir, db) = fresh();
        load(&db, (0..1000).map(node).collect(), 1000);
        let branch = db.fork_branch("busy", [S].into()).unwrap();
        let write = ms(|| {
            for i in 0..n as u128 {
                db.inner()
                    .append_branch(branch, vec![node(i % 50)])
                    .unwrap();
            }
        });
        vec![
            ("n one-claim writes", write),
            ("branch_view", median(5, || db.branch_view(branch).unwrap())),
        ]
    });
}

fn graphs(l: &mut Ladder) {
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let hyper = |claims: &[infinite_db::Claim]| {
        ClaimGraph::from_admitted(&admit(claims, &cut), &Profile::hypergraph())
    };
    l.run("random-graph", &[5_000, 10_000, 20_000, 40_000], |n| {
        // Four edges per node, skewed toward a few famous nodes.
        let mut rng = Rng(7);
        let claims: Vec<_> = (0..4 * n as u128)
            .map(|i| {
                let a = rng.below(n as u64) as u128;
                let b = rng.skewed(n as u64) as u128;
                legacy(link(BIG + i, a, if a == b { n as u128 } else { b }))
            })
            .collect();
        let admitted = admit(&claims, &cut);
        let (read, g) = time(|| ClaimGraph::from_admitted(&admitted, &Profile::hypergraph()));
        assert_eq!(g.value().edges().len(), 4 * n);
        let blocks: Vec<Vec<_>> = (0..n as u128 / 10)
            .map(|b| (0..10).map(|i| id(b * 10 + i)).collect())
            .collect();
        let half = hyper(&claims[..2 * n]);
        let (groups_ms, groups) = time(|| constellations(&g));
        vec![
            ("read", read),
            ("weak", ms(|| weak_components(&g))),
            ("strong", ms(|| strong_components(&g))),
            ("bfs", ms(|| bfs(g.value(), id(1)))),
            ("dfs", ms(|| dfs(g.value(), id(1)))),
            ("dijkstra", ms(|| dijkstra(g.value(), id(1)))),
            ("constellations", groups_ms),
            ("weighted", ms(|| weighted_constellations(&g))),
            ("modularity", ms(|| modularity(g.value(), groups.value()))),
            ("merge_parallel", ms(|| g.value().merge_parallel())),
            ("union", ms(|| union(g.value(), half.value()))),
            ("intersect", ms(|| intersect(g.value(), half.value()))),
            ("difference", ms(|| difference(&g, &half).unwrap())),
            ("contract", ms(|| contract(&g, &blocks))),
            ("faces", ms(|| faces(g.value(), 1))),
        ]
    });
    l.run("ring", &[500, 1000, 2000, 4000], |n| {
        let claims: Vec<_> = (0..n as u128)
            .map(|i| legacy(link(BIG + i, 1 + i, 1 + (i + 1) % n as u128)))
            .collect();
        let g = hyper(&claims);
        vec![
            ("center_periphery", ms(|| center_periphery(&g))),
            ("weak", ms(|| weak_components(&g))),
            ("strong", ms(|| strong_components(&g))),
            ("constellations", ms(|| constellations(&g))),
        ]
    });
    l.run("arrow-chain", &[5_000, 10_000, 20_000, 40_000], |n| {
        let claims: Vec<_> = (0..n as u128)
            .map(|i| legacy(edge("link", BIG + i, i, i + 1)))
            .collect();
        let g = simple_graph(&admit(&claims, &cut), &Profile::digraph());
        assert_eq!(g.value().graph().edges().len(), n);
        vec![
            ("strong", ms(|| strong_components(&g))),
            ("topological", ms(|| topological(&g))),
        ]
    });
    l.run("hyperedge", &[250, 500, 1000, 2000], |n| {
        let g = hyper(&[legacy(group(BIG, 1..=n as u128))]);
        vec![
            ("weak", ms(|| weak_components(&g))),
            ("strong", ms(|| strong_components(&g))),
            ("bfs", ms(|| bfs(g.value(), id(1)))),
            ("dijkstra", ms(|| dijkstra(g.value(), id(1)))),
            ("constellations", ms(|| constellations(&g))),
            ("star_expand", ms(|| star_expand(g.value()))),
            (
                "star there and back",
                ms(|| star_contract(&star_expand(g.value()))),
            ),
            ("clique_expand (n² output)", ms(|| clique_expand(g.value()))),
        ]
    });
    l.run("reader-hub", &[5_000, 10_000, 20_000, 40_000], |n| {
        let claims: Vec<_> = (0..n as u128)
            .map(|i| legacy(link(BIG + i, 1, 2 + i)))
            .collect();
        let g = hyper(&claims);
        vec![
            ("weak", ms(|| weak_components(&g))),
            ("strong", ms(|| strong_components(&g))),
            ("dijkstra", ms(|| dijkstra(g.value(), id(1)))),
            ("constellations", ms(|| constellations(&g))),
        ]
    });
}

fn places(l: &mut Ladder) {
    let cut = SealedCut::at_ceiling(RevisionId::legacy(1));
    let tree = |n: usize, fan: u128| -> Vec<infinite_db::Claim> {
        let mut out = Vec::new();
        for i in 1..n as u128 {
            out.push(legacy(edge("place", BIG + i, i.div_ceil(fan), i + 1)));
            out.push(legacy(link(2 * BIG + i, i, i + 1)));
        }
        out
    };
    for (name, fan) in [("deep-places", 1), ("wide-places", 16)] {
        l.run(name, &[500, 1000, 2000, 4000], |n| {
            let admitted = admit(&tree(n, fan), &cut);
            let (read, both) = time(|| Bigraph::read(&admitted, &Profile::bigraph()));
            let forest: Sealed<PlaceForest> = both.map_ref(|b| b.forest().clone());
            let links = both.map_ref(|b| b.links().clone());
            assert_eq!(links.value().edges().len(), n - 1);
            let f = forest.value();
            let last = id(n as u128);
            vec![
                ("read", read),
                (
                    "zoom to depth 1",
                    ms(|| project(&forest, &links, 1).unwrap()),
                ),
                (
                    "depth_of all",
                    ms(|| {
                        for x in f.node_ids() {
                            black_box(f.depth_of(x));
                        }
                    }),
                ),
                (
                    "lowest_common",
                    ms(|| f.lowest_common(&[id(n as u128 / 2), last])),
                ),
                (
                    "home_of 100",
                    ms(|| {
                        for i in 1..=100 {
                            black_box(f.home_of(id(2 * BIG + i)));
                        }
                    }),
                ),
                (
                    "subtree",
                    ms(|| restrict_to_subtree(f, links.value(), id(1))),
                ),
                (
                    "boundary 100",
                    ms(|| {
                        for i in 1..=100 {
                            black_box(both.value().boundary_summary(id(i)));
                        }
                    }),
                ),
            ]
        });
    }
    l.run("compose", &[250, 500, 1000, 2000], |n| {
        // The outer document has n sites, each filled by a root of the inner one.
        let site = Profile::bigraph().site_tag;
        let outer: Vec<_> = (0..n as u128)
            .map(|i| {
                let mut set = TagSet::new();
                set.insert(site, i as u64);
                legacy(edge("place", BIG + i, 1, 10 + i).with_tags(set))
            })
            .collect();
        let inner: Vec<_> = (0..n as u128)
            .map(|i| legacy(edge("place", 3 * BIG + i, 1_000_000 + i, 2_000_000 + i)))
            .collect();
        let outer = Bigraph::read(&admit(&outer, &cut), &Profile::bigraph());
        let inner = Bigraph::read(&admit(&inner, &cut), &Profile::bigraph());
        let bindings: Vec<_> = (0..n as u128)
            .map(|i| Binding {
                site: i as u64,
                root: id(1_000_000 + i),
            })
            .collect();
        vec![("compose", ms(|| compose(&outer, &inner, &bindings)))]
    });
    l.run("blobs", &[125, 250, 500, 1000], |n| {
        let mut claims = Vec::new();
        for b in 0..n as u128 {
            for m in 0..4 {
                claims.push(legacy(edge(
                    "member",
                    BIG + b * 4 + m,
                    1 + b,
                    1_000_000 + b * 4 + m,
                )));
            }
            let next = (b + 1) % n as u128;
            claims.push(legacy(link(
                2 * BIG + b,
                1_000_000 + b * 4,
                1_000_000 + next * 4,
            )));
        }
        let (read, h) = time(|| Higraph::read(&admit(&claims, &cut), &Profile::higraph()));
        let blobs: Vec<_> = (1..=n as u128).map(id).collect();
        let (zoom, z) = time(|| h.laminar_zoom(&blobs));
        assert!(z.value().is_ok());
        vec![
            ("read", read),
            ("laminar_zoom", zoom),
            ("enclosure_report", ms(|| h.value().enclosure_report())),
            ("region_report", ms(|| h.value().region_report())),
        ]
    });
    l.run("nested-blobs", &[500, 1000, 2000, 4000], |n| {
        let claims: Vec<_> = (1..n as u128)
            .map(|i| legacy(edge("member", BIG + i, i, i + 1)))
            .collect();
        let h = Higraph::read(&admit(&claims, &cut), &Profile::higraph());
        vec![
            ("enclosed(outermost)", ms(|| h.value().enclosed(id(1)))),
            ("enclosure_report", ms(|| h.value().enclosure_report())),
            ("region_report", ms(|| h.value().region_report())),
        ]
    });
    l.run("chart-view", &[5_000, 10_000, 20_000, 40_000], |n| {
        let mut rng = Rng(3);
        let claims: Vec<_> = (0..n as u128)
            .map(|i| {
                legacy(place_at(
                    BIG + i,
                    1,
                    10 + i,
                    rng.below(65_536),
                    rng.below(65_536),
                ))
            })
            .collect();
        vec![(
            "read",
            ms(|| ChartView::from_admitted(&admit(&claims, &cut), &Profile::bigraph())),
        )]
    });
    l.run("links-on-links", &[500, 1000, 2000, 4000], |n| {
        let (_dir, db) = fresh();
        let n = n as u128;
        let mut claims = vec![node(1), node(2)];
        for i in 0..n {
            let below = if i == 0 { 1 } else { BIG + i - 1 };
            let e = edge("link", BIG + i, below, 2);
            claims.push(
                infinite_db::Claim::new(e.id(), RevisionId::ZERO, SpaceId(2), Kind::new("link"))
                    .with_directionality(e.directionality())
                    .with_endpoints(e.endpoints().to_vec()),
            );
        }
        load(&db, claims, 1000);
        let source = EndScopeSource {
            cut: seal(&db),
            node_scopes: vec![S],
        };
        let (load, admitted) = time(|| source.load(&db).unwrap());
        assert_eq!(admitted.claims().len() as u128, n + 2);
        vec![("EndScopeSource", load)]
    });
}

fn live(l: &mut Ladder) {
    l.run("stale-chain", &[1000, 2000, 4000, 8000], |n| {
        let run = |backward: bool| {
            let n = n as u128;
            let claims: Vec<_> = (1..n)
                .map(|i| {
                    let (user, source) = if backward {
                        (n - i, n + 1 - i)
                    } else {
                        (i + 1, i)
                    };
                    legacy(edge("uses", BIG + i, user, source))
                })
                .collect();
            let root = id(if backward { n } else { 1 });
            let (took, out) = time(|| {
                staleness_closure(
                    &claims,
                    "uses",
                    "a",
                    "b",
                    |_| Some(1),
                    |x| Some(if x == root { 2 } else { 1 }),
                )
            });
            assert_eq!(out.len() as u128, n - 1);
            took
        };
        vec![("bad id order", run(true)), ("good id order", run(false))]
    });
    l.run("live-graph", &[25_000, 50_000, 100_000, 200_000], |n| {
        let run = |claims: Vec<infinite_db::Claim>| {
            let (load, mut g) =
                time(|| IncrementalGraph::from_claims(Profile::hypergraph(), claims));
            let mut k = 1;
            let one = median(51, || {
                k += 1;
                g.apply(&[link(BIG + 5, 1, 900).at_revision(RevisionId::legacy(k))]);
            });
            (load, one, median(3, || g.view()))
        };
        let chain = run((0..n as u128)
            .map(|i| legacy(link(BIG + i, 1 + i, 2 + i)))
            .collect());
        let hub = run((0..n as u128)
            .map(|i| legacy(link(BIG + i, 1, 2 + i)))
            .collect());
        vec![
            ("load", chain.0),
            ("one edit", chain.1),
            ("view()", chain.2),
            ("hub: load", hub.0),
            ("hub: one edit", hub.1),
        ]
    });
    l.run("projection", &[25_000, 50_000, 100_000, 200_000], |n| {
        // Every claim falls under one key.
        let claims: Vec<_> = (0..n as u128).map(|i| legacy(node(i))).collect();
        let extract = |claim: &infinite_db::Claim| vec![claim.kind().as_str().to_string()];
        let (load, mut p) = time(|| Projection::from_claims(extract, claims));
        let mut k = 1;
        let one = median(51, || {
            k += 1;
            p.apply_chunk(&[node(5).at_revision(RevisionId::legacy(k))])
        });
        vec![("load", load), ("one edit", one)]
    });
    l.run("standing-chain", &[250, 500, 1000, 2000], |n| {
        // Each item is good when the one it uses is good, n deep in data but
        // one step in the rule, then a rule on a hub with n members.
        let step = Step::over("uses", "a", "b");
        let good = Condition::Is(Selector::TagEq(TagId(1), 1));
        let rule = Rule {
            roots: Selector::Kind("item".into()),
            holds: Condition::every(Members::at(step), good),
        };
        let mark = |raw: u128, value: u64, seq: u64| {
            node(raw)
                .with_tags(tags([(1, value)]))
                .at_revision(RevisionId::legacy(seq))
        };
        let hub = {
            let mut claims: Vec<_> = (0..n as u128 + 1).map(|i| mark(i, 1, 1)).collect();
            claims.extend((0..n as u128).map(|i| legacy(edge("uses", BIG + i, 0, i + 1))));
            claims
        };
        let shared = {
            let mut claims: Vec<_> = (0..n as u128 + 1).map(|i| mark(i, 1, 1)).collect();
            claims.extend((0..n as u128).map(|i| legacy(edge("uses", BIG + i, i + 1, 0))));
            claims
        };
        let run = |claims: Vec<infinite_db::Claim>, changed: u128, turns: usize| {
            let mut rules = StandingRules::new(vec![rule.clone()]);
            let load = ms(|| rules.apply_chunk(&claims));
            let (one, turned) = time(|| rules.apply_chunk(&[mark(changed, 2, 2)]));
            assert_eq!(turned.len(), turns);
            (load, one)
        };
        let a = run(hub, 5, 1);
        let b = run(shared, 0, n);
        vec![
            ("one root, n members: load", a.0),
            ("one member turns", a.1),
            ("n roots share one: load", b.0),
            ("the shared one turns", b.1),
        ]
    });
    l.run("cut-source", &[25_000, 50_000, 100_000, 200_000], |n| {
        let (_dir, db) = fresh();
        load(
            &db,
            (0..n as u128).map(|i| link(BIG + i, i, i + 1)).collect(),
            2000,
        );
        let source = CutSource {
            cut: seal(&db),
            scopes: Some(vec![S]),
        };
        vec![("load", ms(|| source.load(&db).unwrap()))]
    });
    l.run("memory-floor", &[200], |n| {
        // Small ledgers open at once on one runtime.
        let runtime = infinite_db::EngineRuntime::new(Default::default()).unwrap();
        let root = tempfile::tempdir().unwrap();
        let before = rss_mib();
        let (open, all) = time(|| {
            (0..n)
                .map(|i| {
                    let options = OpenOptions {
                        runtime: Some(runtime.clone()),
                        ..Default::default()
                    };
                    let db =
                        InfiniteDb::open_with(root.path().join(i.to_string()), options).unwrap();
                    load(&db, (0..1000).map(node).collect(), 1000);
                    db
                })
                .collect::<Vec<_>>()
        });
        println!("  {:.2} MiB per ledger", (rss_mib() - before) / n as f64);
        let mut k = 0;
        let commit = median(301, || {
            k += 1;
            let db = &all[k % n];
            put(db, &db.open_session().unwrap(), node(k as u128 % 1000));
        });
        vec![
            ("create all", open),
            ("commit on any", commit),
            ("close all", ms(|| drop(all))),
        ]
    });
}
