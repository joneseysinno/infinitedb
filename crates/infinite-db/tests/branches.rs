//! Reading and writing a branch (D-050-71, SES feedback F-19).

use std::collections::BTreeSet;
use std::io::Write;

use infinite_db::catalog::{AxisSpec, ChartSpec};
use infinite_db::claim::Endpoint;
use infinite_db::index::chart::encode_place_key;
use infinite_db::kind::{Directionality, Polarity};
use infinite_db::merge::MergeStrategy;
use infinite_db::{
    BranchId, Claim, Database, EngineError, InfiniteDb, Kind, NodeId, ReadView, RevisionId,
    SpaceId, TagId, TagSet,
};
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};
use infinite_db_vkey::{Lane, VectorKey};

const SPACE: SpaceId = SpaceId(1);
const STATUS: TagId = TagId(9);

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn step(raw: u128, status: u64, needs: &[u128]) -> Claim {
    let mut tags = TagSet::new();
    tags.insert(STATUS, status);
    let kind = if raw % 3 == 0 { "gate" } else { "step" };
    let claim = Claim::new(id(raw), RevisionId::ZERO, SPACE, Kind::new(kind))
        .with_payload(vec![raw as u8, status as u8])
        .with_tags(tags);
    if needs.is_empty() {
        return claim;
    }
    let end =
        |node, role: &str, polarity| Endpoint::new(role.into(), id(node)).with_polarity(polarity);
    let mut ends = vec![end(needs[needs.len() - 1] % 7 + 1, "for", Polarity::Head)];
    ends.extend(needs.iter().map(|node| end(*node, "needs", Polarity::Tail)));
    claim
        .with_directionality(Directionality::Directed)
        .with_endpoints(ends)
}

fn open(dir: &tempfile::TempDir) -> InfiniteDb {
    InfiniteDb::open(dir.path()).unwrap()
}

fn commit(db: &InfiniteDb, claims: Vec<Claim>) {
    let session = db.open_session().unwrap();
    db.assert_claims(&session, claims).unwrap();
    db.commit(&session).unwrap();
}

fn commit_on(db: &InfiniteDb, branch: BranchId, claims: Vec<Claim>) -> Vec<RevisionId> {
    let mut session = db.open_branch_session(branch).unwrap();
    let revisions = claims
        .into_iter()
        .map(|claim| session.assert_claim(claim).unwrap())
        .collect();
    session.commit().unwrap();
    revisions
}

fn fork(db: &InfiniteDb, name: &str) -> BranchId {
    db.fork_branch(name, BTreeSet::from([SPACE])).unwrap()
}

/// A small deterministic generator, so a failure repeats.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 33) % sides
    }

    fn edits(&mut self, count: u64) -> Vec<Claim> {
        (0..count)
            .map(|_| {
                let raw = u128::from(self.roll(40)) + 1;
                let needs: Vec<u128> = (0..self.roll(3))
                    .map(|_| u128::from(self.roll(40)) + 1)
                    .collect();
                step(raw, self.roll(4), &needs).with_tombstone(self.roll(5) == 0)
            })
            .collect()
    }
}

/// Everything the reads say about ids 1 to 40, without revisions, which
/// two ledgers never share.
fn picture(db: &InfiniteDb, view: ReadView<'_>) -> Vec<String> {
    let mut out = Vec::new();
    for kind in [None, Some(Kind::new("step")), Some(Kind::new("gate"))] {
        out.push(format!("{:?}", db.live_ids(SPACE, kind.as_ref(), view)));
        for status in 0..4 {
            let found = db.find_by_tag(SPACE, kind.as_ref(), STATUS, status, view);
            out.push(format!("{found:?}"));
        }
        for raw in 1..=40 {
            for polarity in [None, Some(Polarity::Tail), Some(Polarity::Head)] {
                let rows = db.incident(id(raw), polarity, kind.as_ref(), view);
                out.push(format!("{:?}", rows.unwrap()));
            }
        }
    }
    let payloads = |claims: Vec<Claim>| -> Vec<Vec<u8>> {
        claims
            .iter()
            .map(|claim| claim.payload().to_vec())
            .collect()
    };
    for raw in 1..=40 {
        let latest = db.fetch_latest(id(raw), view);
        out.push(format!("{:?}", latest.map(|c| c.payload().to_vec())));
        out.push(format!("{:?}", payloads(db.fetch(id(raw), view))));
        out.push(format!("{:?}", payloads(db.history(id(raw), view))));
        let back: Vec<Claim> = db.history_rev(id(raw), view).collect();
        out.push(format!("{:?}", payloads(back)));
        for since in [false, true] {
            out.push(format!("{}", db.revision_count(id(raw), view, since)));
        }
        for status in 0..4 {
            let was = db.revision_where(id(raw), STATUS, status, view);
            out.push(format!("{:?}", was.map(|c| c.payload().to_vec())));
        }
        let presence = db.presence_in(id(raw), view);
        out.push(format!("{} {}", presence.is_silent(), presence.is_buried()));
    }
    out
}

/// The branch must read as a second ledger does that got the same edits on
/// main, however main moves on after the fork.
#[test]
fn a_branch_reads_as_main_would_with_the_same_edits() {
    for seed in 1..=6 {
        let (dir, twin_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut db, twin) = (open(&dir), open(&twin_dir));
        let mut dice = Dice(seed);
        for _ in 0..4 {
            let edits = dice.edits(20);
            commit(&db, edits.clone());
            commit(&twin, edits);
        }
        let branch = fork(&db, "what if");
        for round in 0..5 {
            let edits = dice.edits(8);
            commit_on(&db, branch, edits.clone());
            commit(&twin, edits);
            commit(&db, dice.edits(8));
            if round == 2 {
                drop(db);
                db = open(&dir);
            }
            let view = db.branch_view(branch).unwrap();
            assert_eq!(
                picture(&db, ReadView::Branch(&view)),
                picture(&twin, ReadView::Live),
                "seed {seed}, round {round}"
            );
        }
    }
}

#[test]
fn a_view_keeps_what_it_saw_and_main_sees_none_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    commit(&db, vec![step(1, 0, &[])]);
    let branch = fork(&db, "what if");
    let before = db.branch_view(branch).unwrap();
    let mut session = db.open_branch_session(branch).unwrap();
    session.assert_claim(step(2, 1, &[1])).unwrap();
    assert!(
        db.branch_view(branch).unwrap().changed().next().is_none(),
        "asserted, not committed"
    );
    session.commit().unwrap();
    let after = db.branch_view(branch).unwrap();
    assert_eq!(db.live_ids(SPACE, None, ReadView::Branch(&before)), [id(1)]);
    assert_eq!(
        db.live_ids(SPACE, None, ReadView::Branch(&after)),
        [id(1), id(2)]
    );
    assert_eq!(db.live_ids(SPACE, None, ReadView::Live), [id(1)]);
    db.drop_branch(branch).unwrap();
    assert_eq!(db.live_ids(SPACE, None, ReadView::Branch(&after)).len(), 2);
}

#[test]
fn a_dropped_branch_is_gone_and_its_id_stays_unused() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "plan");
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    db.drop_branch(branch).unwrap();
    assert!(
        !dir.path()
            .join(format!("branches/{}.ovl", branch.0))
            .exists()
    );
    let gone = |err| matches!(err, EngineError::BranchNotFound(id) if id == branch);
    assert!(gone(db.branch_view(branch).unwrap_err()));
    assert!(gone(db.open_branch_session(branch).err().unwrap()));
    assert!(gone(
        db.merge_branch(branch, MergeStrategy::PreferSource)
            .unwrap_err()
    ));
    drop(db);
    let db = open(&dir);
    let next = fork(&db, "plan");
    assert_ne!(next, branch, "the name is free again, the id is not");
    let names: Vec<String> = db.branches().into_iter().map(|b| b.name).collect();
    assert_eq!(names, ["main", "plan"]);
    assert!(db.drop_branch(BranchId::MAIN).is_err());
}

#[test]
fn a_commit_costs_what_it_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    let size = || {
        std::fs::metadata(dir.path().join(format!("branches/{}.ovl", branch.0)))
            .unwrap()
            .len()
    };
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    let one = size();
    commit_on(&db, branch, (2..500).map(|n| step(n, 0, &[1])).collect());
    let many = size();
    commit_on(&db, branch, vec![step(1, 1, &[])]);
    assert!(size() - many <= one);
}

#[test]
fn a_torn_commit_is_left_out_and_written_over() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let whole = std::fs::metadata(&path).unwrap().len();
    commit_on(&db, branch, vec![step(2, 0, &[]), step(3, 0, &[])]);
    let full = std::fs::read(&path).unwrap();
    drop(db);
    for keep in [whole + 1, whole + 30, full.len() as u64 - 1] {
        std::fs::write(&path, &full[..keep as usize]).unwrap();
        let db = open(&dir);
        let view = db.branch_view(branch).unwrap();
        assert_eq!(view.changed().collect::<Vec<_>>(), [id(1)]);
        assert!(db.inner().torn_branch_logs()[&branch].contains("ends early"));
        commit_on(&db, branch, vec![step(4, 0, &[])]);
        drop(db);
        let db = open(&dir);
        assert!(db.inner().torn_branch_logs().is_empty());
        let view = db.branch_view(branch).unwrap();
        assert_eq!(view.changed().collect::<Vec<_>>(), [id(1), id(4)]);
    }
    // Damage with a good commit after it is not a torn tail.
    let mut damaged = full.clone();
    damaged[whole as usize - 1] ^= 1;
    std::fs::write(&path, &damaged).unwrap();
    assert!(InfiniteDb::open(dir.path()).is_err());
}

/// D-050-86.
#[test]
fn a_damaged_last_commit_is_reported_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    let other = fork(&db, "fine");
    commit_on(&db, other, vec![step(9, 0, &[])]);
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let whole = std::fs::metadata(&path).unwrap().len() as usize;
    commit_on(&db, branch, vec![step(2, 0, &[])]);
    drop(db);
    let full = std::fs::read(&path).unwrap();
    for at in whole..full.len() {
        let mut damaged = full.clone();
        damaged[at] ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        // Reading does not change the log, so every open says so.
        for _ in 0..2 {
            let db = open(&dir);
            let torn = db.inner().torn_branch_logs();
            assert_eq!(torn.keys().collect::<Vec<_>>(), [&branch], "byte {at}");
            let view = db.branch_view(branch).unwrap();
            assert_eq!(view.changed().collect::<Vec<_>>(), [id(1)]);
        }
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
    }
    let copy = |n| {
        dir.path()
            .join(format!("branches/{}.ovl.damaged{n}", branch.0))
    };
    assert!(!copy(1).exists());
    let damaged = std::fs::read(&path).unwrap();
    let db = open(&dir);
    commit_on(&db, branch, vec![step(3, 0, &[])]);
    commit_on(&db, branch, vec![step(4, 0, &[])]);
    assert_eq!(std::fs::read(copy(1)).unwrap(), damaged);
    assert!(!copy(2).exists());
    drop(db);
    let db = open(&dir);
    assert!(db.inner().torn_branch_logs().is_empty());
    let view = db.branch_view(branch).unwrap();
    assert_eq!(view.changed().collect::<Vec<_>>(), [id(1), id(3), id(4)]);
    db.drop_branch(branch).unwrap();
    assert!(!copy(1).exists());
}

/// A damaged length hid every commit after it.
#[test]
fn damage_before_a_whole_commit_is_refused_wherever_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let whole = std::fs::metadata(&path).unwrap().len() as usize;
    commit_on(&db, branch, vec![step(2, 0, &[1])]);
    drop(db);
    let full = std::fs::read(&path).unwrap();
    // The start of an encrypted log is a header that damage refuses too.
    let start = match infinite_db::open::testing_encrypted() {
        true => 48,
        false => 8,
    };
    for at in start..whole {
        for bit in [0, 7] {
            let mut damaged = full.clone();
            damaged[at] ^= 1 << bit;
            std::fs::write(&path, &damaged).unwrap();
            let refused = InfiniteDb::open(dir.path()).err().expect("refused");
            assert!(
                refused.to_string().contains("whole commits follow"),
                "byte {at}"
            );
        }
    }
}

/// A crash in a large commit is an ordinary thing, so the search for what
/// follows it must not make the next open slow.
#[test]
fn a_large_torn_commit_opens_quickly() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    commit_on(&db, branch, vec![step(1, 0, &[])]);
    commit_on(
        &db,
        branch,
        (2..60_000)
            .map(|n| step(n, 0, &[1]).with_payload(vec![0; 40]))
            .collect(),
    );
    drop(db);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let full = std::fs::read(&path).unwrap();
    std::fs::write(&path, &full[..full.len() - 1]).unwrap();
    let start = std::time::Instant::now();
    let db = open(&dir);
    let took = start.elapsed();
    assert_eq!(db.inner().torn_branch_logs().len(), 1);
    println!("{} MB in {took:?}", full.len() >> 20);
    assert!(took.as_secs() < 5, "{took:?}");
}

/// Overlays before 0.7.0 were bare claims, one after another.
#[test]
fn an_overlay_from_before_the_log_is_read_and_carried_over() {
    if infinite_db::open::testing_encrypted() {
        return; // About the bytes of a plain database.
    }
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    commit(&db, vec![step(1, 0, &[])]);
    let branch = fork(&db, "old");
    drop(db);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let mut file = std::fs::File::create(&path).unwrap();
    for claim in [step(1, 1, &[]), step(2, 1, &[1])] {
        let bytes = infinite_db::claim_codec::encode_claim(&claim);
        file.write_all(&(bytes.len() as u32).to_le_bytes()).unwrap();
        file.write_all(&bytes).unwrap();
    }
    drop(file);
    for round in 0..2u64 {
        let db = open(&dir);
        commit_on(&db, branch, vec![step(3, round, &[1])]);
        let view = db.branch_view(branch).unwrap();
        let view = ReadView::Branch(&view);
        assert_eq!(db.live_ids(SPACE, None, view), [id(1), id(2), id(3)]);
        assert_eq!(db.fetch_latest(id(1), view).unwrap().payload(), [1, 1]);
        assert_eq!(db.history(id(3), view).len() as u64, round + 1);
    }
}

fn approval(raw: u128, of: u128, pin: RevisionId) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, SPACE, Kind::new("approval"))
        .with_endpoints(vec![Endpoint::new("of".into(), id(of)).with_pin(Some(pin))])
}

#[test]
fn a_merge_moves_pins_to_the_revisions_main_got() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = open(&dir);
    commit(&db, vec![step(50, 0, &[])]);
    let branch = fork(&db, "what if");
    let drawn = commit_on(&db, branch, vec![step(50, 1, &[])])[0];
    // The approval sorts before what it approves.
    commit_on(&db, branch, vec![approval(7, 50, drawn)]);
    let merged = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
    assert_eq!((merged.applied.len(), merged.conflicts.len()), (2, 0));
    let pin = |db: &InfiniteDb| {
        let approval = db.fetch_latest(id(7), ReadView::Live).unwrap();
        approval.endpoints()[0].pin().unwrap()
    };
    let on_main = db.fetch_latest(id(50), ReadView::Live).unwrap();
    assert_eq!(pin(&db), on_main.revision());

    for _ in 0..2 {
        let again = db.merge_branch(branch, MergeStrategy::Interactive).unwrap();
        assert!(again.applied.is_empty() && again.conflicts.is_empty());
        drop(db);
        db = open(&dir);
    }
    // Main moves on; the branch's approval still means the merged revision.
    commit(&db, vec![step(50, 3, &[])]);
    commit_on(&db, branch, vec![approval(8, 50, drawn)]);
    let merged = db
        .merge_branch(branch, MergeStrategy::PreferTarget)
        .unwrap();
    assert_eq!(merged.applied.len(), 1);
    assert_eq!(
        merged.applied[0].endpoints()[0].pin(),
        Some(on_main.revision())
    );
}

#[test]
fn a_pin_main_cannot_follow_is_a_conflict_and_is_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    let first = commit_on(&db, branch, vec![step(50, 1, &[])])[0];
    let approved = commit_on(&db, branch, vec![approval(7, 50, first)])[0];
    // Approving the approval hangs on it, and the drawing was redrawn.
    commit_on(
        &db,
        branch,
        vec![approval(8, 7, approved), step(50, 2, &[])],
    );
    let merged = db
        .merge_branch(branch, MergeStrategy::PreferSource)
        .unwrap();
    let ids = |claims: Vec<NodeId>| claims.into_iter().collect::<BTreeSet<_>>();
    assert_eq!(
        ids(merged.applied.iter().map(Claim::id).collect()),
        BTreeSet::from([id(50)])
    );
    assert_eq!(
        ids(merged.conflicts.iter().map(|c| c.id).collect()),
        BTreeSet::from([id(7), id(8)])
    );
    assert_eq!(db.live_ids(SPACE, None, ReadView::Live), [id(50)]);
}

#[test]
fn a_branch_refuses_what_main_would() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let branch = fork(&db, "what if");
    let mut session = db.open_branch_session(branch).unwrap();
    let bad = Claim::new(id(1), RevisionId::ZERO, SPACE, Kind::new(" "));
    assert!(matches!(
        session.assert_claim(bad),
        Err(EngineError::Validation(_))
    ));
    session.commit().unwrap();
    assert!(db.branch_view(branch).unwrap().changed().next().is_none());
}

#[test]
fn a_branch_moves_places_in_a_chart() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let wall = id(1);
    let lanes = ChartSpec {
        axes: vec![AxisSpec { max_bits: 8 }],
    };
    db.inner().catalog().admit_chart(wall, lanes).unwrap();
    let key = |mark: u8| VectorKey::new(vec![Lane::from_bools(&[mark == 1, true], true)]);
    let place = |raw: u128, mark: u8| {
        infinite_db::merge::place(
            id(raw),
            RevisionId::ZERO,
            encode_place_key(1, &key(mark)),
            vec![
                Endpoint::new("container".into(), wall).with_polarity(Polarity::Tail),
                Endpoint::new("child".into(), id(raw + 100)).with_polarity(Polarity::Head),
            ],
        )
    };
    commit(&db, vec![place(11, 1), place(12, 2), place(13, 2)]);
    let branch = fork(&db, "what if the wall moves");
    commit_on(
        &db,
        branch,
        vec![
            place(12, 1),
            place(13, 2).with_tombstone(true),
            place(14, 2),
        ],
    );
    let view = db.branch_view(branch).unwrap();
    let at = |mark, view| db.chart_cell(wall, &key(mark), view).unwrap();
    assert_eq!(at(1, ReadView::Branch(&view)), [id(11), id(12)]);
    assert_eq!(at(2, ReadView::Branch(&view)), [id(14)]);
    assert_eq!(at(1, ReadView::Live), [id(11)]);
    assert_eq!(at(2, ReadView::Live), [id(12), id(13)]);
    let everywhere = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 1,
        }],
    };
    let boxed = db.chart_box(wall, &everywhere, ReadView::Branch(&view));
    assert_eq!(boxed.unwrap(), [id(11), id(12), id(14)]);
}

/// One damaged branch log must not keep the whole database shut for good
/// (D-050-96).
#[test]
fn a_damaged_branch_log_is_repaired_and_keeps_its_whole_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir);
    let (branch, other) = (fork(&db, "what if"), fork(&db, "sound"));
    commit_on(&db, other, vec![step(9, 0, &[])]);
    let path = dir.path().join(format!("branches/{}.ovl", branch.0));
    let mut ends = Vec::new();
    for n in 1..=4 {
        commit_on(&db, branch, vec![step(n, 0, &[])]);
        ends.push(std::fs::metadata(&path).unwrap().len());
    }
    drop(db);
    let repair = || {
        let key = infinite_db::OpenOptions::default().encryption;
        Database::repair_branch_logs_with(dir.path(), key.as_ref())
    };
    assert_eq!(repair().unwrap(), []);
    let mut damaged = std::fs::read(&path).unwrap();
    damaged[ends[0] as usize + 30] ^= 1;
    std::fs::write(&path, &damaged).unwrap();
    assert!(InfiniteDb::open(dir.path()).is_err());

    let repairs = repair().unwrap();
    assert_eq!(repairs.len(), 1);
    assert_eq!((repairs[0].branch, repairs[0].kept), (branch, 3));
    let lost = repairs[0].lost.first().unwrap();
    assert_eq!((repairs[0].lost.len(), lost), (1, &(ends[0]..ends[1])));
    assert_eq!(std::fs::read(&repairs[0].damaged_copy).unwrap(), damaged);
    assert_eq!(repair().unwrap(), []);

    let db = open(&dir);
    let changed = |branch| {
        let view = db.branch_view(branch).unwrap();
        view.changed().collect::<Vec<_>>()
    };
    assert_eq!(changed(branch), [id(1), id(3), id(4)]);
    assert_eq!(changed(other), [id(9)]);
    commit_on(&db, branch, vec![step(5, 0, &[])]);
    drop(db);

    // The start of the log is gone. An encrypted one cannot be read then.
    let mut damaged = std::fs::read(&path).unwrap();
    damaged[..8].fill(0xEE);
    std::fs::write(&path, &damaged).unwrap();
    assert!(InfiniteDb::open(dir.path()).is_err());
    let kept = repair().unwrap()[0].kept;
    let encrypted = infinite_db::open::testing_encrypted();
    assert_eq!(kept, if encrypted { 0 } else { 4 });
    let db = open(&dir);
    assert_eq!(db.branch_view(branch).unwrap().changed().count(), kept);
}
