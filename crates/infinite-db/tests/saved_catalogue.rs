//! Index rows saved beside each block (D-050-88): an open reads them and no
//! block, and every answer is the one an open without them gives.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use infinite_db::catalog::CompactionPolicy;
use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, Polarity, Role};
use infinite_db::{
    Claim, Database, Kind, NodeId, OpenOptions, ReadView, RevisionId, SpaceId, TagId, TagSet,
    VersionVector,
};

const LINKS: u128 = 400;
const NODES: u128 = 50;

fn options(saved_catalogue: bool) -> OpenOptions {
    let mut options = OpenOptions {
        shard_count: 2,
        saved_catalogue,
        ..OpenOptions::default()
    };
    options.io.hot_segment_seal_threshold = 60;
    options
}

fn open(root: &Path, saved_catalogue: bool) -> Database {
    Database::open_with(root, options(saved_catalogue)).unwrap()
}

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

/// Link `raw` as edit `round` left it: later ones have other ends, another
/// tag value and, some of them, another scope or kind.
fn link(raw: u128, round: u64) -> Claim {
    let seed = raw * 7 + u128::from(round) * 13;
    let scope = if round > 0 && raw % 3 == 0 { 2 } else { 1 };
    let kind = if round > 0 && raw % 5 == 0 {
        "pipe"
    } else {
        "link"
    };
    let end = |at: u128, polarity| {
        Endpoint::new(Role::new("end"), id(at % NODES + 1)).with_polarity(polarity)
    };
    let mut tags = TagSet::new();
    tags.insert(TagId(1), seed as u64 % 9);
    Claim::new(id(raw), RevisionId::ZERO, SpaceId(scope), Kind::new(kind))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            end(seed, Polarity::Tail),
            end(seed + 1, Polarity::Head),
        ])
        .with_tags(tags)
        .with_payload(vec![round as u8])
}

fn commit(db: &Database, claims: impl IntoIterator<Item = Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

/// Links, edits of some and burials of others, most of it in blocks.
fn write(db: &Database, from: u128, round: u64) {
    let all: Vec<u128> = (from..from + LINKS).collect();
    for some in all.chunks(25) {
        commit(db, some.iter().map(|raw| link(*raw, 0)));
    }
    let edited = all.iter().filter(|raw| *raw % 4 == 0);
    commit(db, edited.map(|raw| link(*raw, round)));
    let buried = all.iter().filter(|raw| *raw % 11 == 0);
    commit(db, buried.map(|raw| link(*raw, round).with_tombstone(true)));
}

/// What a caller can ask, link by link, node by node and scope by scope.
fn answers(db: &Database, links: u128) -> Vec<String> {
    db.wait_indexes().unwrap();
    let cut = db.read().seal(std::time::Duration::from_secs(10)).unwrap();
    let mut out = Vec::new();
    for raw in 1000..1000 + links + 2 {
        for view in [ReadView::Live, ReadView::Sealed(&cut)] {
            out.push(format!("{raw}: {:?}", db.fetch_latest(id(raw), view)));
            out.push(format!("{raw}: {:?}", db.history(id(raw), view)));
            out.push(format!("{raw}: {:?}", db.presence_in(id(raw), view)));
            out.push(format!(
                "{raw}: {}",
                db.revision_count(id(raw), view, false)
            ));
        }
    }
    let pipe = Kind::new("pipe");
    for node in 1..NODES + 2 {
        for kind in [None, Some(&pipe)] {
            let mut live = db.incident(id(node), None, kind);
            live.sort_by_key(|(claim, polarity)| (*claim, *polarity == Polarity::Head));
            let mut sealed = db.incident_sealed(id(node), None, kind, &cut).unwrap();
            sealed.sort_by_key(|(claim, polarity)| (*claim, *polarity == Polarity::Head));
            out.push(format!("node {node}: {live:?} {sealed:?}"));
        }
    }
    for scope in [SpaceId(1), SpaceId(2), SpaceId(3)] {
        for view in [ReadView::Live, ReadView::Sealed(&cut)] {
            out.push(format!("{scope:?}: {:?}", db.live_ids(scope, None, view)));
            for value in 0..9 {
                let tagged = db.find_by_tag(scope, None, TagId(1), value, view);
                out.push(format!("{scope:?} tag {value}: {tagged:?}"));
            }
        }
        let last = db.last_commit(scope);
        let last = last.map(|commit| (commit.session, commit.revision));
        out.push(format!("{scope:?} last changed by {last:?}"));
    }
    let mut feed = db.subscribe(&VersionVector::new()).unwrap();
    out.push(format!("feed: {:?}", feed.next_chunk(usize::MAX)));
    out.push(format!("all: {:?}", db.export_claims()));
    out
}

fn same(left: &[String], right: &[String]) {
    assert_eq!(left.len(), right.len());
    for (left, right) in left.iter().zip(right) {
        assert_eq!(left, right);
    }
}

/// Files under `root` whose name ends in `end`.
fn files(root: &Path, end: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut dirs = vec![root.join("shards")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.to_string_lossy().ends_with(end) {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

#[test]
fn an_open_reads_catalogues_and_answers_the_same() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = open(root, false);
    write(&db, 1000, 1);
    // An open does read the older revisions of what is still in the log.
    db.seal().unwrap();
    let expected = answers(&db, LINKS);
    drop(db);
    assert!(files(root, ".cat").is_empty(), "nobody asked for them");

    // The first open that wants them makes them, the next reads them.
    drop(open(root, true));
    let blocks = files(root, ".blk").len();
    assert!(blocks > 4);
    assert_eq!(files(root, ".cat").len(), blocks);
    let db = open(root, true);
    let reads = db.block_cache_stats();
    assert_eq!(reads.misses, 0, "the open read a block: {reads:?}");
    same(&answers(&db, LINKS), &expected);

    // Edits of saved links, and new ones, on top.
    let edits = (1000..1000 + LINKS).filter(|raw| raw % 7 == 0);
    commit(&db, edits.map(|raw| link(raw, 2)));
    write(&db, 1000 + LINKS, 1);
    let expected = answers(&db, LINKS * 2);
    drop(db);
    let blocks = files(root, ".blk").len();
    assert_eq!(files(root, ".cat").len(), blocks, "a seal writes one too");
    for saved in [true, false, true] {
        same(&answers(&open(root, saved), LINKS * 2), &expected);
    }

    let db = open(root, true);
    db.compact(CompactionPolicy::KeepAll).unwrap();
    same(&answers(&db, LINKS * 2), &expected);
    commit(&db, [link(1001, 3)]);
    let expected = answers(&db, LINKS * 2);
    drop(db);
    assert_eq!(files(root, ".cat").len(), files(root, ".blk").len());
    for saved in [true, false] {
        same(&answers(&open(root, saved), LINKS * 2), &expected);
    }
}

/// The filter that says which links were edited is wrong about one id in a
/// hundred, also about ids no block has.
#[test]
fn links_written_after_the_open_are_found_from_their_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), true);
    write(&db, 1000, 1);
    drop(db);
    let db = open(dir.path(), true);
    let far = |raw: u128| {
        let mut claim = link(raw, 0);
        claim = claim.with_endpoints(vec![
            Endpoint::new(Role::new("end"), id(raw + 1_000_000)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("end"), id(1)).with_polarity(Polarity::Head),
        ]);
        claim
    };
    commit(&db, (100_000..103_000).map(far));
    for raw in 100_000..103_000 {
        let found = db.incident(id(raw + 1_000_000), None, None);
        assert_eq!(found, [(id(raw), Polarity::Tail)]);
    }
}

#[test]
fn a_lost_or_damaged_catalogue_changes_no_answer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = open(root, true);
    write(&db, 1000, 1);
    let expected = answers(&db, LINKS);
    drop(db);
    let whole: BTreeMap<PathBuf, Vec<u8>> = files(root, ".cat")
        .into_iter()
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect();
    let blocks = files(root, ".blk").len();

    // One gone, one of another block, one cut short, and what a crash left.
    let paths: Vec<&PathBuf> = whole.keys().collect();
    std::fs::remove_file(paths[0]).unwrap();
    std::fs::copy(paths[2], paths[1]).unwrap();
    std::fs::write(paths[3], &whole[paths[3]][..100]).unwrap();
    std::fs::write(paths[0].with_extension("cat.tmp"), b"half").unwrap();
    std::fs::write(paths[0].with_file_name("00000000000000ff.cat"), b"old").unwrap();
    same(&answers(&open(root, true), LINKS), &expected);
    assert_eq!(files(root, ".cat").len(), blocks);
    assert!(files(root, ".tmp").is_empty());
    drop(open(root, true));

    // A changed byte in each part of the file.
    let path = paths[0];
    let bytes = std::fs::read(path).unwrap();
    for at in (0..bytes.len()).step_by((bytes.len() / 24).max(1)) {
        let mut bad = bytes.clone();
        bad[at] ^= 1 << (at % 8);
        std::fs::write(path, bad).unwrap();
        same(&answers(&open(root, true), LINKS), &expected);
    }
}

fn spoil(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    std::fs::write(path, bytes).unwrap();
}

/// An open does not read the blocks, so it does not see damage in one. The
/// read that comes to it stops, and the next open sets the block aside.
#[test]
fn a_damaged_block_is_set_aside_by_the_open_after_the_read_that_found_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = open(root, true);
    write(&db, 1000, 1);
    db.seal().unwrap();
    drop(db);
    spoil(&files(root, ".blk")[0]);

    let db = open(root, true);
    assert!(db.quarantined_blocks().is_empty());
    // An edit of what is in it is refused before anything is written.
    let session = db.open_session().unwrap();
    let edits = (1000..1000 + LINKS).map(|raw| db.assert_claim(&session, link(raw, 2)));
    let refused = edits.filter(Result::is_err).count();
    assert!(refused > 0 && refused < LINKS as usize, "{refused}");
    db.commit(&session).unwrap();
    db.wait_indexes().unwrap();
    let read = catch_unwind(AssertUnwindSafe(|| db.export_claims()));
    assert!(
        read.is_err(),
        "damage must not read as claims that are absent"
    );
    drop(db);
    let db = open(root, true);
    assert_eq!(db.quarantined_blocks().len(), 1);
    assert!(!db.export_claims().is_empty(), "the rest is still read");
}

/// The indexes need the older revisions of what is still in the log.
#[test]
fn an_open_that_needs_a_damaged_page_sets_the_block_aside_itself() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = open(root, true);
    write(&db, 1000, 1);
    db.seal().unwrap();
    // One edit in the middle of each block's page.
    commit(
        &db,
        (1000..1000 + LINKS).step_by(20).map(|raw| link(raw, 2)),
    );
    drop(db);
    let blocks = files(root, ".blk");
    spoil(&blocks[0]);
    let db = open(root, true);
    assert_eq!(db.quarantined_blocks().len(), 1);
    assert_eq!(
        db.history(id(1000), ReadView::Live)
            .last()
            .unwrap()
            .payload(),
        [2]
    );
}
