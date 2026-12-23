//! A branch merge applies what the branch changed and nothing else
//! (D-050-66, SES feedback F-18).

use std::collections::BTreeSet;

use infinite_db::merge::MergeStrategy;
use infinite_db::{BranchId, Claim, InfiniteDb, Kind, NodeId, ReadView, RevisionId, SpaceId};

const STRATEGIES: [MergeStrategy; 4] = [
    MergeStrategy::PreferTarget,
    MergeStrategy::PreferSource,
    MergeStrategy::PreferHigherRevision,
    MergeStrategy::Interactive,
];

fn member(id: u128, payload: u8) -> Claim {
    Claim::new(
        NodeId::from_raw(id),
        RevisionId::ZERO,
        SpaceId(1),
        Kind::new("member"),
    )
    .with_payload(vec![payload])
}

fn write(db: &InfiniteDb, claims: impl IntoIterator<Item = Claim>) {
    let session = db.open_session().unwrap();
    for claim in claims {
        db.assert_claim(&session, claim).unwrap();
    }
    db.commit(&session).unwrap();
}

fn ledger(members: u128) -> (tempfile::TempDir, InfiniteDb, BranchId) {
    let dir = tempfile::tempdir().unwrap();
    let db = InfiniteDb::open(dir.path()).unwrap();
    write(&db, (1..=members).map(|id| member(id, 1)));
    let branch = db
        .fork_branch("what if", BTreeSet::from([SpaceId(1)]))
        .unwrap();
    (dir, db, branch)
}

fn live(db: &InfiniteDb, id: u128) -> Option<u8> {
    db.fetch_latest(NodeId::from_raw(id), ReadView::Live)
        .map(|claim| claim.payload()[0])
}

#[test]
fn one_edit_applies_one_claim_at_any_ledger_size() {
    for members in [20, 5_000] {
        let (_dir, db, branch) = ledger(members);
        db.inner()
            .append_branch(branch, vec![member(7, 2)])
            .unwrap();
        let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
        assert_eq!(merged.applied.len(), 1);
        assert!(merged.conflicts.is_empty());
        assert_eq!(live(&db, 7), Some(2));
        assert_eq!(
            db.revision_count(NodeId::from_raw(8), ReadView::Live, false),
            1,
            "an untouched id keeps its version"
        );
        let again = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
        assert!(again.applied.is_empty() && again.conflicts.is_empty());
    }
}

#[test]
fn a_branch_that_changed_nothing_merges_nothing() {
    for strategy in STRATEGIES {
        let (_dir, db, branch) = ledger(10);
        write(&db, [member(8, 5), member(9, 1).with_tombstone(true)]);
        let merged = db.merge_branch(branch, strategy).unwrap();
        assert!(merged.applied.is_empty(), "{strategy:?}");
        assert!(merged.conflicts.is_empty(), "{strategy:?}");
        assert_eq!(live(&db, 8), Some(5));
        assert_eq!(live(&db, 9), None, "{strategy:?}: the delete stands");
    }
}

#[test]
fn a_delete_on_main_conflicts_with_an_edit_on_the_branch() {
    for (strategy, conflicts, after) in [
        (MergeStrategy::Interactive, 1, None),
        (MergeStrategy::PreferTarget, 0, None),
        (MergeStrategy::PreferSource, 0, Some(9)),
    ] {
        let (_dir, db, branch) = ledger(10);
        db.inner()
            .append_branch(branch, vec![member(7, 9)])
            .unwrap();
        write(&db, [member(7, 1).with_tombstone(true)]);
        let merged = db.merge_branch(branch, strategy).unwrap();
        assert_eq!(merged.conflicts.len(), conflicts, "{strategy:?}");
        assert_eq!(live(&db, 7), after, "{strategy:?}");
    }
}

#[test]
fn a_delete_on_the_branch_conflicts_with_an_edit_on_main() {
    for (strategy, conflicts, after) in [
        (MergeStrategy::Interactive, 1, Some(5)),
        (MergeStrategy::PreferTarget, 0, Some(5)),
        (MergeStrategy::PreferSource, 0, None),
    ] {
        let (_dir, db, branch) = ledger(10);
        db.inner()
            .append_branch(branch, vec![member(7, 1).with_tombstone(true)])
            .unwrap();
        write(&db, [member(7, 5)]);
        let merged = db.merge_branch(branch, strategy).unwrap();
        assert_eq!(merged.conflicts.len(), conflicts, "{strategy:?}");
        assert_eq!(live(&db, 7), after, "{strategy:?}");
    }
    let (_dir, db, branch) = ledger(10);
    db.inner()
        .append_branch(branch, vec![member(7, 1).with_tombstone(true)])
        .unwrap();
    let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
    assert_eq!(merged.applied.len(), 1);
    assert_eq!(live(&db, 7), None);
}

#[test]
fn appends_at_once_all_reach_the_file() {
    let (dir, db, branch) = ledger(1);
    std::thread::scope(|scope| {
        for lane in 0..4u128 {
            let db = &db;
            scope.spawn(move || {
                for n in 0..25 {
                    db.inner()
                        .append_branch(branch, vec![member(100 + lane * 25 + n, 3)])
                        .unwrap();
                }
            });
        }
    });
    drop(db);
    let db = InfiniteDb::open(dir.path()).unwrap();
    let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
    assert_eq!(merged.applied.len(), 100);
}
