//! Filtered feeds and finding an old revision by its tag (D-050-69, SES
//! feedback F-21 and F-23).

use std::collections::BTreeSet;
use std::time::Duration;

use infinite_db::{
    Claim, FeedFilter, FeedStream, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId, TagId,
    TagSet, VersionVector,
};

fn claim(id: u128, scope: u64, kind: &str) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(scope),
        Kind::new(kind),
    )
}

fn write(db: &InfiniteDb, claims: impl IntoIterator<Item = Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

fn ids(stream: &mut FeedStream, n: usize) -> Vec<u128> {
    let chunk = stream.next_chunk(n);
    chunk.iter().map(|claim| claim.id().raw()).collect()
}

#[test]
fn a_filtered_stream_skips_the_rest_and_its_cursor_moves_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    write(
        &db,
        (0..100u128).map(|id| {
            let kind = if id % 10 == 0 { "check.of" } else { "wall" };
            claim(id, u64::from(id >= 50), kind)
        }),
    );
    let start = VersionVector::new();
    let checks = || FeedFilter::kinds([Kind::new("check.of")]);
    let mut stream = db.subscribe_where(&start, checks()).unwrap();
    assert_eq!(stream.remaining(), 10);
    assert_eq!(ids(&mut stream, 3), [0, 10, 20]);
    let mut rest = db.subscribe_where(&stream.cursor(), checks()).unwrap();
    assert_eq!(ids(&mut rest, 100), [30, 40, 50, 60, 70, 80, 90]);

    let both = FeedFilter::scopes([SpaceId(1)]).and_kinds([Kind::new("check.of")]);
    let mut stream = db.subscribe_where(&start, both).unwrap();
    assert_eq!(ids(&mut stream, 100), [50, 60, 70, 80, 90]);

    // Nothing passed, and the cursor still says all of it was seen.
    let none = FeedFilter::kinds([Kind::new("file.on")]);
    let mut stream = db.subscribe_where(&start, none).unwrap();
    assert!(ids(&mut stream, 100).is_empty());
    let mut whole = db.subscribe(&stream.cursor()).unwrap();
    assert!(ids(&mut whole, 100).is_empty());

    // An open stream follows later commits.
    write(&db, [claim(200, 1, "wall"), claim(201, 1, "check.of")]);
    assert_eq!(ids(&mut rest, 100), [201]);
}

#[test]
fn a_filtered_stream_sees_what_leaves_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    write(&db, [claim(1, 1, "check.of"), claim(2, 1, "check.of")]);
    let filter = FeedFilter::scopes([SpaceId(1)]).and_kinds([Kind::new("check.of")]);
    let mut stream = db.subscribe_where(&VersionVector::new(), filter).unwrap();
    assert_eq!(ids(&mut stream, 10), [1, 2]);
    // One deleted under another kind, one moved to another scope.
    write(
        &db,
        [
            claim(1, 1, "gone").with_tombstone(true),
            claim(2, 7, "check.of"),
        ],
    );
    assert_eq!(ids(&mut stream, 10), [1, 2]);
    write(&db, [claim(2, 7, "check.of")]);
    assert!(ids(&mut stream, 10).is_empty(), "it left before this one");
}

#[test]
fn an_old_revision_is_found_by_its_tag() {
    const VERSION: TagId = TagId(9);
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    let body = |version: u64, payload: u8| {
        let mut tags = TagSet::new();
        tags.insert(VERSION, version);
        claim(1, 1, "template")
            .with_tags(tags)
            .with_payload(vec![payload])
    };
    let id = NodeId::from_raw(1);
    // Version 1 twice: a rename does not change the content's version.
    for (version, payload) in [(1, 0), (1, 1), (2, 2)] {
        write(&db, [body(version, payload)]);
    }
    let cut = db.seal(Duration::from_secs(5)).unwrap();
    write(&db, [body(3, 3)]);
    let found = |version, view| {
        db.revision_where(id, VERSION, version, view)
            .map(|claim| claim.payload()[0])
    };
    assert_eq!(found(1, ReadView::Live), Some(1));
    assert_eq!(found(3, ReadView::Live), Some(3));
    assert_eq!(found(3, ReadView::Sealed(&cut)), None);
    assert_eq!(found(4, ReadView::Live), None);

    let back: Vec<Claim> = db.history_rev(id, ReadView::Live).collect();
    let mut forward = db.history(id, ReadView::Live);
    forward.reverse();
    assert_eq!(back, forward);

    write(&db, [claim(1, 1, "template").with_tombstone(true)]);
    assert_eq!(found(3, ReadView::Live), None);
    write(&db, [body(5, 5)]);
    assert_eq!(found(3, ReadView::Live), None, "from before the burial");
    assert_eq!(db.history_rev(id, ReadView::Live).count(), 1);
    let kinds: BTreeSet<Kind> = back.iter().map(|claim| claim.kind().clone()).collect();
    assert_eq!(kinds.len(), 1);
}
