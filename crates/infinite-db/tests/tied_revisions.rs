//! Ledgers that hold the same claims give the same answers, whatever order
//! the claims reached them in, also when stamps tie (D-050-93).

use std::collections::BTreeMap;

use infinite_db::claim::Endpoint;
use infinite_db::kind::{Directionality, KIND_PLACE, Polarity, Role};
use infinite_db::replica::{ImportBatch, ReplicaId, Writer};
use infinite_db::{
    Claim, Database, EngineError, HlcStamp, Kind, NodeId, OpenOptions, ReadView, RevisionId,
    SessionId, SpaceId, TagId, TagSet, WriteSession,
};
use infinite_db_vkey::VectorKey;
use infinite_db_vkey::key::Lane;
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

const SCOPE: SpaceId = SpaceId(1);
const TAG: TagId = TagId(1);

struct Db {
    db: Database,
    dir: tempfile::TempDir,
    options: OpenOptions,
}

impl std::ops::Deref for Db {
    type Target = Database;
    fn deref(&self) -> &Database {
        &self.db
    }
}

impl Db {
    fn new() -> Self {
        Self::with(OpenOptions::default())
    }

    fn with(options: OpenOptions) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open_with(dir.path(), options.clone()).unwrap();
        Self { db, dir, options }
    }

    fn reopen(self) -> Self {
        let Self { db, dir, options } = self;
        drop(db);
        let db = Database::open_with(dir.path(), options.clone()).unwrap();
        Self { db, dir, options }
    }

    fn put(&self, session: &WriteSession, claim: Claim) -> RevisionId {
        let revision = self.assert_claim(session, claim).unwrap();
        self.commit(session).unwrap();
        revision
    }

    /// Every claim of `raw`, packaged for another ledger.
    fn send(&self, raw: u128) -> ImportBatch {
        self.export_batch(self.claims_for(id(raw))).unwrap()
    }

    /// The live payload of `raw`.
    fn reads(&self, raw: u128) -> Option<Vec<u8>> {
        let claim = self.fetch_latest(id(raw), ReadView::Live)?;
        Some(claim.payload().to_vec())
    }
}

fn id(raw: u128) -> NodeId {
    NodeId::from_raw(raw)
}

fn member(raw: u128, payload: &[u8]) -> Claim {
    Claim::new(id(raw), RevisionId::ZERO, SCOPE, Kind::new("member")).with_payload(payload.to_vec())
}

/// One claim from a computer whose clock is a day ahead. Whoever holds it
/// stamps right above it, so two ledgers' next edits tie.
fn from_a_fast_clock(raw: u128) -> ImportBatch {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let writer = Writer {
        replica: ReplicaId(77),
        session: SessionId(1),
    };
    let stamp = HlcStamp {
        physical_ms: now.as_millis() as u64 + 86_400_000,
        logical: 0,
        session: 1,
        sequence: 1,
    };
    let claim = member(raw, b"start").at_revision(RevisionId::from_stamp(stamp));
    ImportBatch {
        source: writer.replica,
        writers: BTreeMap::from([(SessionId(1), writer)]),
        claims: vec![claim],
    }
}

/// Two ledgers that hold one claim and then each change it, not knowing of
/// the other's change. The two stamps tie.
fn two_edits(left: Claim, right: Claim) -> (Db, Db) {
    let raw = left.id().raw();
    let (a, b) = (Db::new(), Db::new());
    let start = from_a_fast_clock(raw);
    for (db, edit) in [(&a, left), (&b, right)] {
        db.import_batch(start.clone()).unwrap();
        let session = db.open_session().unwrap();
        db.put(&session, edit);
    }
    let time = |db: &Db| {
        let stamp = db.claims_for(id(raw)).last().unwrap().revision().stamp();
        (stamp.physical_ms, stamp.logical)
    };
    assert_eq!(time(&a), time(&b), "the edits tie");
    (a, b)
}

fn exchange(a: &Db, b: &Db, raw: u128) {
    let (to_b, to_a) = (a.send(raw), b.send(raw));
    b.import_batch(to_b).unwrap();
    a.import_batch(to_a).unwrap();
}

#[test]
fn tied_edits_read_the_same_on_both_ledgers() {
    // Which of the two replica ids is lower is chance, so go a few rounds.
    for _ in 0..4 {
        let (a, b) = two_edits(member(1, b"from a"), member(1, b"from b"));
        exchange(&a, &b, 1);
        let agreed = a.reads(1);
        assert!(agreed.is_some());
        assert_eq!(agreed, b.reads(1));
        // Sending everything again changes nothing, nor does a reopen.
        exchange(&a, &b, 1);
        let (a, b) = (a.reopen(), b.reopen());
        assert_eq!((a.reads(1), b.reads(1)), (agreed.clone(), agreed));
        // The next edit is newer than both, everywhere.
        let session = b.open_session().unwrap();
        b.put(&session, member(1, b"settled"));
        exchange(&a, &b, 1);
        assert_eq!(a.reads(1).as_deref(), Some(&b"settled"[..]));
        assert_eq!(b.reads(1).as_deref(), Some(&b"settled"[..]));
    }
}

#[test]
fn a_tied_edit_and_delete_read_the_same_on_both_ledgers() {
    for _ in 0..4 {
        let gone = member(1, b"").with_tombstone(true);
        let (a, b) = two_edits(member(1, b"kept"), gone);
        exchange(&a, &b, 1);
        assert_eq!(a.reads(1), b.reads(1));
        assert_eq!(
            a.live_ids(SCOPE, None, ReadView::Live),
            b.live_ids(SCOPE, None, ReadView::Live)
        );
        let since = |db: &Db| db.history(id(1), ReadView::Live).len();
        assert_eq!(since(&a), since(&b));
    }
}

/// The order can be asked for, and it is the one the reads use.
#[test]
fn a_ledger_says_who_wrote_what_it_shows() {
    let (a, b) = two_edits(member(1, b"from a"), member(1, b"from b"));
    exchange(&a, &b, 1);
    let shown = |db: &Db| {
        let claim = db.fetch_latest(id(1), ReadView::Live).unwrap();
        db.writer_of(claim.session()).unwrap()
    };
    assert_eq!(shown(&a), shown(&b));
    let order = a.claim_order();
    let claims = a.claims_for(id(1));
    for pair in claims.windows(2) {
        assert!(order.is_newer(pair[1].revision(), pair[0].revision()));
        assert!(!order.is_newer(pair[0].revision(), pair[1].revision()));
    }
    assert_eq!(order.latest(&claims), [claims.last().unwrap().clone()]);
}

// ---------------------------------------------------------------------------
// Any arrival order
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            items.swap(at, self.below(at + 1));
        }
    }
}

const IDS: usize = 8;
const NODES: usize = 4;

fn key(value: usize) -> VectorKey {
    let bits: Vec<bool> = (0..3).map(|bit| value >> bit & 1 == 1).collect();
    VectorKey::new(vec![Lane::from_bools(&bits, true)])
}

/// Ids 1 and 2 are places, 3 is a judgment and the rest are links. They
/// move between scopes, change tags and get buried.
fn any_claim(rng: &mut Rng, revision: RevisionId) -> Claim {
    let raw = rng.below(IDS) as u128 + 1;
    let node = |rng: &mut Rng| id(rng.below(NODES) as u128 + 100);
    let (kind, payload) = match raw {
        1..=2 => {
            let mut payload = infinite_db::validate::encode_place_lanes(Some(1));
            payload.extend_from_slice(&infinite_db_vkey::codec::encode(&key(rng.below(8))));
            (KIND_PLACE, payload)
        }
        3 => (
            infinite_db::kind::KIND_JUDGMENT,
            infinite_db::judgment_codec::encode_verdict("pass", RevisionId::legacy(1)),
        ),
        _ => (["flow", "link"][rng.below(2)], vec![rng.below(250) as u8]),
    };
    let scope = SpaceId(1 + rng.below(2) as u64);
    let mut tags = TagSet::new();
    tags.insert(TAG, rng.below(3) as u64);
    let (tail, head) = (node(rng), node(rng));
    Claim::new(id(raw), revision, scope, Kind::new(kind))
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("from"), tail).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("to"), head).with_polarity(Polarity::Head),
        ])
        .with_tags(tags)
        .with_payload(payload)
        .with_tombstone(rng.below(4) == 0)
}

/// Everything a ledger says about the records, with nothing in it that is
/// its own business, such as local session numbers.
fn answers(db: &Db) -> Vec<String> {
    let mut out = Vec::new();
    let truth = |claim: &Claim| {
        let writer = db.writer_of(claim.session()).unwrap();
        let form = db.origin_form(claim).unwrap();
        format!("{writer:?} {form:?}")
    };
    let cut = db.read().cut();
    for view in [ReadView::Live, ReadView::Sealed(&cut)] {
        for raw in 1..=IDS as u128 {
            let at = id(raw);
            out.push(format!(
                "latest {:?}",
                db.fetch_latest(at, view).as_ref().map(truth)
            ));
            let history: Vec<_> = db.history(at, view).iter().map(truth).collect();
            out.push(format!("history {history:?}"));
            let back: Vec<_> = db
                .history_rev(at, view)
                .map(|claim| truth(&claim))
                .collect();
            out.push(format!("history from the end {back:?}"));
            out.push(format!("count {}", db.revision_count(at, view, true)));
            for value in 0..3 {
                let found = db.revision_where(at, TAG, value, view);
                out.push(format!("tagged {:?}", found.as_ref().map(truth)));
            }
        }
        for scope in [SpaceId(1), SpaceId(2)] {
            out.push(format!("live {:?}", db.live_ids(scope, None, view)));
            for value in 0..3 {
                let found = db.find_by_tag(scope, None, TAG, value, view);
                out.push(format!("tag {value} {found:?}"));
            }
        }
    }
    for raw in 1..=IDS as u128 {
        let every: Vec<_> = db.claims_for(id(raw)).iter().map(truth).collect();
        out.push(format!("every {every:?}"));
        let picture = db.live_view();
        let every: Vec<_> = picture.fetch(id(raw)).iter().map(truth).collect();
        out.push(format!("in one picture {every:?}"));
        let presence = db.presence(id(raw), &cut).unwrap();
        out.push(format!(
            "presence {}",
            format!("{presence:?}").split('{').next().unwrap()
        ));
    }
    out.push(format!("judged {:?}", db.judgment_subjects()));
    let whole = BoxQuery {
        lanes: vec![LaneSpan {
            lo_bits: 0,
            hi_bits: u64::MAX,
            len_bits: 3,
        }],
    };
    for raw in 0..NODES as u128 {
        let node = id(raw + 100);
        let mut ends = db.incident(node, None, None);
        ends.sort_by_key(|end| format!("{end:?}"));
        let mut sealed = db.incident_sealed(node, None, None, &cut).unwrap();
        sealed.sort_by_key(|end| format!("{end:?}"));
        out.push(format!("ends {ends:?} {sealed:?}"));
        let mut places = db.chart_box(node, &whole);
        places.sort();
        let mut sealed = db.chart_box_sealed(node, &whole, &cut).unwrap();
        sealed.sort();
        out.push(format!("places {places:?} {sealed:?}"));
        for value in 0..8 {
            out.push(format!(
                "cell {value} {:?}",
                db.chart_cell(node, &key(value))
            ));
        }
    }
    out
}

/// Three ledgers write claims whose stamps mostly tie, then hear of each
/// other's in different orders and pieces. A fourth wrote nothing.
#[test]
fn the_same_claims_in_any_order_give_the_same_answers() {
    for seed in 1..=8u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let ledgers: Vec<Db> = (0..4)
            .map(|at| {
                let mut options = OpenOptions {
                    shard_count: 2,
                    saved_catalogue: at % 2 == 1,
                    ..OpenOptions::default()
                };
                options.io.hot_segment_seal_threshold = 7;
                Db::with(options)
            })
            .collect();
        for db in &ledgers[..3] {
            for _ in 0..2 {
                let session = db.open_session().unwrap().id();
                let mut logical = 0;
                let claims = (1..=12).map(|sequence| {
                    logical += 1 + rng.below(2) as u16;
                    let stamp = HlcStamp {
                        physical_ms: 1_700_000_000_000,
                        logical,
                        session: session.0,
                        sequence,
                    };
                    any_claim(&mut rng, RevisionId::from_stamp(stamp))
                });
                db.merge_claims(claims.collect()).unwrap();
            }
        }
        let mut news: Vec<(usize, Claim)> = Vec::new();
        for (from, db) in ledgers.iter().enumerate() {
            news.extend(db.export_claims().into_iter().map(|claim| (from, claim)));
        }
        let mut seen = Vec::new();
        for (at, db) in ledgers.iter().enumerate() {
            let mut order: Vec<usize> = (0..news.len()).filter(|n| news[*n].0 != at).collect();
            rng.shuffle(&mut order);
            while !order.is_empty() {
                let some = order.split_off(order.len() - (1 + rng.below(9)).min(order.len()));
                for (from, sender) in ledgers.iter().enumerate() {
                    let picked = some.iter().filter(|n| news[**n].0 == from);
                    let claims = picked.map(|n| news[*n].1.clone()).collect();
                    let batch = sender.export_batch(claims).unwrap();
                    db.import_batch(batch).unwrap();
                }
            }
            seen.push(answers(db));
        }
        for db in ledgers {
            seen.push(answers(&db.reopen()));
        }
        for (at, other) in seen.iter().enumerate() {
            for (left, right) in seen[0].iter().zip(other) {
                assert_eq!(left, right, "seed {seed}, ledger {at}");
            }
        }
    }
}

/// Revision `time` of claim 1 by one of two writers whose clocks agree.
fn at_the_same_time(writer: u128, time: u32, payload: &[u8]) -> ImportBatch {
    let session = SessionId(5);
    let stamp = HlcStamp {
        physical_ms: 1_700_000_000_000 + u64::from(time),
        logical: 0,
        session: session.0,
        sequence: 1,
    };
    let claim = Claim::new(
        id(1),
        RevisionId::from_stamp(stamp),
        SCOPE,
        Kind::new("member"),
    )
    .with_payload(payload.to_vec());
    let writer = Writer {
        replica: ReplicaId(writer),
        session,
    };
    ImportBatch {
        source: writer.replica,
        writers: [(session, writer)].into(),
        claims: vec![claim],
    }
}

/// An import finds a claim in a long history by its time, and by its writer
/// where times are equal (D-050-103).
#[test]
fn each_of_two_writers_is_found_among_equal_times() {
    let db = Db::new();
    for time in 0..40 {
        db.import_batch(at_the_same_time(70, time, b"seventy"))
            .unwrap();
        db.import_batch(at_the_same_time(71, time, b"seventy-one"))
            .unwrap();
    }
    assert_eq!(db.claims_for(id(1)).len(), 80);
    for time in 0..40 {
        db.import_batch(at_the_same_time(71, time, b"seventy-one"))
            .unwrap();
        db.import_batch(at_the_same_time(70, time, b"seventy"))
            .unwrap();
        for writer in [70, 71] {
            let twin = db.import_batch(at_the_same_time(writer, time, b"another"));
            assert!(matches!(twin, Err(EngineError::TwinRevision { .. })));
        }
    }
    assert_eq!(db.claims_for(id(1)).len(), 80);
}
