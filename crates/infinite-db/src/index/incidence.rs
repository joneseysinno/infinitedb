//! `NodeId → (claim id, polarity)` for the latest live revision of each claim.
//! The rows are keyed by `(node, kind)`, so a kind-filtered lookup does not
//! walk every edge on a hub (D-050-24), and one of every kind ranges over the
//! node's keys (D-050-83).

use std::collections::BTreeMap;

use super::runs::{polarity_byte, polarity_of};
use super::shared_vec::SharedVec;
use imbl::OrdMap;

use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{Kind, Polarity};
use crate::options::ReverseIndex;
use crate::packed_revision::{PackedId, PackedRevision};
use crate::presence::Standing;
use crate::saved::Saved;
use crate::shard_view::RevisionList;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidenceRow {
    pub node: NodeId,
    pub claim: NodeId,
    pub polarity: Polarity,
    pub space: SpaceId,
    pub revision: RevisionId,
    pub session: crate::hlc::SessionId,
    pub kind: Kind,
}

/// That a claim has a revision, without what it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Revision {
    pub id: NodeId,
    pub revision: RevisionId,
    pub session: crate::hlc::SessionId,
    pub tombstone: bool,
}

/// A row as it is held in memory: what its key does not say.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    claim: PackedId,
    /// `extra` is the polarity.
    revision: PackedRevision,
    space: SpaceId,
}

const _: () = assert!(std::mem::size_of::<Row>() == 48);

impl Row {
    fn new(claim: &Claim, polarity: Polarity) -> Self {
        let mut revision = PackedRevision::new(claim.revision(), claim.session(), false);
        revision.extra = polarity_byte(polarity);
        Self {
            claim: claim.id().into(),
            revision,
            space: claim.scope(),
        }
    }

    fn full(&self, node: NodeId, kind: &Kind) -> IncidenceRow {
        IncidenceRow {
            node,
            claim: self.claim.into(),
            polarity: polarity_of(self.revision.extra),
            space: self.space,
            revision: self.revision.revision(),
            session: self.revision.session(),
            kind: kind.clone(),
        }
    }
}

/// One end of a claim, before its row is made.
struct End<'a> {
    node: PackedId,
    claim: &'a Claim,
    /// Which of the claim's endpoints it is.
    at: usize,
}

impl End<'_> {
    /// By node and kind as the map is, then as the claims were admitted.
    fn order(a: &Self, b: &Self) -> std::cmp::Ordering {
        let node = |end: &Self| NodeId::from(end.node);
        node(a)
            .cmp(&node(b))
            .then_with(|| a.claim.kind().cmp(b.claim.kind()))
            .then_with(|| a.claim.residence_key().cmp(&b.claim.residence_key()))
            .then_with(|| a.at.cmp(&b.at))
    }
}

/// The rows of sealed blocks, in their catalogues (D-050-88). A claim that
/// was written again since the open is not looked for there: all its rows
/// and revisions are in memory.
#[derive(Debug, Clone)]
struct Below {
    saved: std::sync::Arc<Saved>,
    policy: std::sync::Arc<ReverseIndex>,
}

impl PartialEq for Below {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.saved, &other.saved) && self.policy == other.policy
    }
}

impl Eq for Below {}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncidenceIndex {
    below: Option<Below>,
    rows: OrdMap<(NodeId, Kind), SharedVec<Row>>,
    /// Every admitted revision of a claim, oldest first. Live queries keep
    /// the latest. A claim that is not here has one revision, the one its
    /// rows name: most claims are never revised (D-050-83).
    revisions: OrdMap<NodeId, SharedVec<PackedRevision>>,
    /// Older rows, spilled to sorted run files (D-050-58).
    runs: super::runs::Runs,
    /// Rows held in `rows` now.
    memory_rows: usize,
    /// Which revision of a claim is its latest (D-050-93).
    order: ClaimOrder,
}

impl IncidenceIndex {
    pub fn from_claims(claims: &[Claim]) -> Self {
        let mut index = Self::default();
        let mut ordered: Vec<&Claim> = claims.iter().collect();
        ordered.sort_by_key(|claim| (claim.id(), claim.revision()));
        for claim in ordered {
            index.admit_one(claim);
        }
        index
    }

    /// [`Self::from_claims`] under a reverse-index policy, keeping only the
    /// rows whose node `keep` accepts.
    pub fn from_claims_with(
        claims: &[Claim],
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
    ) -> Self {
        let mut claims = claims.to_vec();
        claims.sort_by_key(Claim::residence_key);
        Self::from_runs(vec![claims], policy, keep, None, ClaimOrder::default())
    }

    /// [`Self::from_claims_with`] of `runs`, which share no id and are each
    /// sorted by id, then revision. Rows go to runs under `spill` as they
    /// pass its row budget, so a rebuild never holds them all.
    pub(crate) fn from_runs(
        runs: Vec<Vec<Claim>>,
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
        spill: Option<std::sync::Arc<super::runs::Spill>>,
        order: ClaimOrder,
    ) -> Self {
        let mut index = Self {
            order,
            ..Self::default()
        };
        let limit = spill.as_ref().map_or(usize::MAX, |spill| spill.rows);
        index.runs.spill = spill;
        let mut ends: Vec<End> = Vec::new();
        for claims in &runs {
            for revisions in claims.chunk_by(|a, b| a.id() == b.id()) {
                for claim in revisions {
                    let indexed = policy.indexes(claim.kind().as_str());
                    if revisions.len() > 1 && (indexed || index.revisions.contains_key(&claim.id()))
                    {
                        index.note_revision(claim);
                    }
                    if !indexed || claim.tombstone() {
                        continue;
                    }
                    let kept = claim.endpoints().iter().enumerate();
                    ends.extend(
                        kept.filter(|(_, end)| keep(end.node()))
                            .map(|(at, end)| End {
                                node: end.node().into(),
                                claim,
                                at,
                            }),
                    );
                }
                if ends.len() >= limit {
                    index.insert_ends(&mut ends);
                    index.maybe_spill();
                }
            }
        }
        index.insert_ends(&mut ends);
        index
    }

    /// Add the rows of `ends`, whose nodes and kinds may have some already,
    /// and empty it. Sorted first, so each list is made once at its length
    /// and the map is filled in order. A list that grows a row at a time is
    /// copied for each.
    fn insert_ends(&mut self, ends: &mut Vec<End>) {
        self.memory_rows += ends.len();
        ends.sort_unstable_by(End::order);
        for list in ends.chunk_by(|a, b| a.node == b.node && a.claim.kind() == b.claim.kind()) {
            let key = (list[0].node.into(), list[0].claim.kind().clone());
            let rows = list
                .iter()
                .map(|end| Row::new(end.claim, end.claim.endpoints()[end.at].polarity()));
            match self.rows.get_mut(&key) {
                Some(held) => rows.for_each(|row| held.push_back(row)),
                None => {
                    self.rows.insert(key, rows.collect());
                }
            }
        }
        ends.clear();
    }

    /// Read the rows of sealed blocks from `saved`, those `policy` indexes.
    pub(crate) fn set_saved(
        &mut self,
        saved: std::sync::Arc<Saved>,
        policy: std::sync::Arc<ReverseIndex>,
    ) {
        self.below = Some(Below { saved, policy });
    }

    /// Spill to `spill` from now on (`None` keeps every row in memory).
    pub(crate) fn set_spill(&mut self, spill: Option<std::sync::Arc<super::runs::Spill>>) {
        self.runs.spill = spill;
    }

    /// Runs this index reads, and spills that failed and kept their rows
    /// in memory.
    pub(crate) fn run_stats(&self) -> (usize, u64, u64) {
        let rows = self.runs.runs.iter().map(|run| run.rows()).sum();
        (self.runs.runs.len(), rows, self.runs.failures)
    }

    /// Write the rows held in memory to a sorted run once they pass the
    /// spill budget. A failed write keeps them in memory: reads stay
    /// correct, only memory is not capped.
    pub(crate) fn maybe_spill(&mut self) {
        let Some(spill) = self.runs.spill.clone() else {
            return;
        };
        if self.memory_rows < spill.rows {
            return;
        }
        let mut rows: Vec<IncidenceRow> = self.iter().collect();
        super::runs::sort_rows(&mut rows);
        let mut next = self.runs.clone();
        match super::runs::Run::write(&spill, &rows).and_then(|run| next.push(run)) {
            Ok(()) => {
                self.runs = next;
                self.rows = OrdMap::new();
                self.memory_rows = 0;
            }
            Err(_) => {
                self.runs.failures += 1;
                // Try again only after as many rows again.
                self.memory_rows = 0;
            }
        }
    }

    /// Admit `claim` if its kind is indexed, with rows only for the nodes
    /// `keep` accepts (a partition keeps the nodes that route to it). Its
    /// revision is always recorded, so rows an earlier revision left here
    /// stop being live even when this revision's rows land elsewhere. A
    /// claim of a kind that is not indexed records its revision only when
    /// an earlier revision of the same id left rows; otherwise it is
    /// skipped entirely.
    pub fn admit_one_with(
        &mut self,
        claim: &Claim,
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
    ) {
        if policy.indexes(claim.kind().as_str()) {
            self.note_revision(claim);
            if !claim.tombstone() {
                self.insert_claim_where(claim, keep);
            }
        } else if self.revisions.contains_key(&claim.id()) {
            self.note_revision(claim);
        }
    }

    /// Admit a claim no other revision of which is known. Only its rows are
    /// kept. The caller must [`Self::note`] this revision if another one
    /// turns up.
    pub(crate) fn admit_sole(
        &mut self,
        claim: &Claim,
        policy: &crate::options::ReverseIndex,
        keep: impl Fn(NodeId) -> bool,
    ) {
        if policy.indexes(claim.kind().as_str()) && !claim.tombstone() {
            self.insert_claim_where(claim, keep);
        }
    }

    /// Compare revisions by `order` from now on. For an empty index.
    pub(crate) fn set_order(&mut self, order: ClaimOrder) {
        self.order = order;
    }

    /// Record `claim`'s revision in the ledger's order. Commits can arrive in
    /// another one, and the newest stamp is the latest (D-050-33, D-050-73).
    fn note_revision(&mut self, claim: &Claim) {
        self.note(Revision {
            id: claim.id(),
            revision: claim.revision(),
            session: claim.session(),
            tombstone: claim.tombstone(),
        });
    }

    /// Record a revision without its rows. Noting one twice is harmless.
    pub(crate) fn note(&mut self, noted: Revision) {
        let row = PackedRevision::new(noted.revision, noted.session, noted.tombstone);
        self.revisions
            .entry(noted.id)
            .or_default()
            .insert_once_by(row, |a, b| self.order.compare(a.revision(), b.revision()));
    }

    pub fn admit_one(&mut self, claim: &Claim) {
        self.note_revision(claim);
        if !claim.tombstone() {
            self.insert_claim(claim);
        }
    }

    /// Rows visible at `cut`. The latest admitted revision of each claim wins,
    /// including a tombstone, so a past cut still sees the revision it admits.
    pub fn incident_at(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
        admits: impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Vec<IncidenceRow> {
        let rows = self.rows_for(node, kind);
        let mut chosen: BTreeMap<NodeId, RevisionId> = BTreeMap::new();
        for row in &rows {
            if chosen.contains_key(&row.claim) {
                continue;
            }
            let Some(visible) = self.latest_admitted(row, &admits).live() else {
                continue;
            };
            chosen.insert(row.claim, visible);
        }
        rows.into_iter()
            .filter(|row| chosen.get(&row.claim) == Some(&row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .filter(|row| kind.is_none_or(|want| &row.kind == want))
            .collect()
    }

    /// Rows held in memory; rows spilled to runs are not visited.
    pub fn iter(&self) -> impl Iterator<Item = IncidenceRow> + '_ {
        self.rows
            .iter()
            .flat_map(|((node, kind), rows)| rows.iter().map(|row| row.full(*node, kind)))
    }

    pub fn incident(
        &self,
        node: NodeId,
        polarity: Option<Polarity>,
        kind: Option<&Kind>,
    ) -> Vec<IncidenceRow> {
        self.rows_for(node, kind)
            .into_iter()
            .filter(|row| self.latest_live(row).live() == Some(row.revision))
            .filter(|row| polarity.is_none_or(|want| row.polarity == want))
            .filter(|row| kind.is_none_or(|want| &row.kind == want))
            .collect()
    }

    pub fn count(&self, node: NodeId, polarity: Option<Polarity>, kind: Option<&Kind>) -> usize {
        self.incident(node, polarity, kind).len()
    }

    /// Rows naming `node`: those in catalogues, then those in runs, oldest
    /// run first, then those in memory.
    fn rows_for(&self, node: NodeId, kind: Option<&Kind>) -> Vec<IncidenceRow> {
        let mut rows: Vec<IncidenceRow> = Vec::new();
        if let Some(below) = &self.below {
            rows = below.saved.ends(node, |found| {
                kind.is_none_or(|want| want == found) && below.policy.indexes(found.as_str())
            });
            rows.retain(|row| !self.revisions.contains_key(&row.claim));
        }
        for run in self.runs.runs.iter() {
            rows.extend(run.rows_for(node, kind));
        }
        match kind {
            Some(kind) => {
                if let Some(held) = self.rows.get(&(node, kind.clone())) {
                    rows.extend(held.iter().map(|row| row.full(node, kind)));
                }
            }
            // No kind sorts before the empty one.
            None => rows.extend(
                self.rows
                    .range((node, Kind::new(""))..)
                    .take_while(|((at, _), _)| *at == node)
                    .flat_map(|((_, kind), held)| held.iter().map(|row| row.full(node, kind))),
            ),
        }
        rows
    }

    fn insert_claim(&mut self, claim: &Claim) {
        self.insert_claim_where(claim, |_| true);
    }

    fn insert_claim_where(&mut self, claim: &Claim, keep: impl Fn(NodeId) -> bool) {
        for endpoint in claim.endpoints() {
            let node = endpoint.node();
            if !keep(node) {
                continue;
            }
            self.rows
                .entry((node, claim.kind().clone()))
                .or_default()
                .push_back(Row::new(claim, endpoint.polarity()));
            self.memory_rows += 1;
        }
    }

    /// The revisions of `claim`, if the catalogues have it with more than
    /// one. The row says all there is to know of any other.
    fn saved_history(&self, claim: NodeId) -> Option<RevisionList> {
        let base = self.below.as_ref()?.saved.of(claim)?;
        base.may_be_revised(claim).then(|| base.history(claim))?
    }

    /// The latest revision of the claim `row` came from.
    fn latest_live(&self, row: &IncidenceRow) -> Standing {
        self.latest_admitted(row, &|_, _| true)
    }

    fn latest_admitted(
        &self,
        row: &IncidenceRow,
        admits: &impl Fn(crate::hlc::SessionId, RevisionId) -> bool,
    ) -> Standing {
        let sole = || admits(row.session, row.revision).then_some((row.revision, false));
        let latest = match self.revisions.get(&row.claim) {
            None => match self.saved_history(row.claim) {
                None => sole(),
                Some(history) => {
                    let mut newest = history.iter().rev();
                    let latest = newest.find(|meta| admits(meta.session(), meta.revision()));
                    latest.map(|meta| (meta.revision(), meta.tombstone()))
                }
            },
            Some(revisions) => revisions
                .iter()
                .rev()
                .find(|revision| admits(revision.session(), revision.revision()))
                .map(|revision| (revision.revision(), revision.tombstone)),
        };
        Standing::of(latest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::claim::Endpoint;
    use crate::kind::{Directionality, Role};

    fn directed(id: u128, tail: u128, head: u128) -> Claim {
        directed_kind(id, tail, head, "flow")
    }

    fn directed_kind(id: u128, tail: u128, head: u128, kind: &str) -> Claim {
        Claim::new(
            NodeId::from_raw(id),
            RevisionId::legacy(1),
            SpaceId(1),
            Kind::new(kind),
        )
        .with_directionality(Directionality::Directed)
        .with_endpoints(vec![
            Endpoint::new(Role::new("n"), NodeId::from_raw(tail)).with_polarity(Polarity::Tail),
            Endpoint::new(Role::new("n"), NodeId::from_raw(head)).with_polarity(Polarity::Head),
        ])
    }

    #[test]
    fn a_hub_counts_outgoing_and_incoming_separately() {
        let mut claims = Vec::new();
        for id in 1u128..=120 {
            let other = id % 100 + 10;
            let edge = if id % 3 == 0 {
                directed(id, other, 200)
            } else {
                directed(id, 200, other)
            };
            claims.push(edge);
        }
        let index = IncidenceIndex::from_claims(&claims);
        let hub = NodeId::from_raw(200);
        assert_eq!(index.count(hub, Some(Polarity::Tail), None), 80);
        assert_eq!(index.count(hub, Some(Polarity::Head), None), 40);
        assert_eq!(index.incident(hub, Some(Polarity::Tail), None).len(), 80);
    }

    #[test]
    fn kind_filter_reads_only_that_kind() {
        let index = IncidenceIndex::from_claims(&[
            directed_kind(1, 200, 2, "flow"),
            directed_kind(2, 200, 3, "link"),
            directed_kind(3, 200, 4, "flow"),
        ]);
        let hub = NodeId::from_raw(200);
        let flow = Kind::new("flow");
        assert_eq!(index.incident(hub, None, None).len(), 3);
        assert_eq!(index.incident(hub, None, Some(&flow)).len(), 2);
        assert_eq!(
            index.incident(hub, Some(Polarity::Tail), Some(&flow)).len(),
            2
        );
    }

    #[test]
    fn a_kind_change_moves_the_row() {
        let first = directed_kind(1, 2, 3, "flow");
        let second = directed_kind(1, 2, 3, "link").at_revision(RevisionId::legacy(2));
        let index = IncidenceIndex::from_claims(&[first, second]);
        let node = NodeId::from_raw(2);
        assert!(
            index
                .incident(node, None, Some(&Kind::new("flow")))
                .is_empty()
        );
        assert_eq!(
            index.incident(node, None, Some(&Kind::new("link"))).len(),
            1
        );
    }

    #[test]
    fn a_past_cut_still_sees_the_revision_it_admits() {
        let live = directed(1, 2, 3);
        let dead = live
            .clone()
            .at_revision(RevisionId::legacy(2))
            .with_tombstone(true);
        let index = IncidenceIndex::from_claims(&[live, dead]);
        let rows = index.incident_at(NodeId::from_raw(2), None, None, |_session, revision| {
            revision <= RevisionId::legacy(1)
        });
        assert_eq!(rows.len(), 1);
        assert!(
            index
                .incident_at(NodeId::from_raw(2), None, None, |_session, _revision| true)
                .is_empty()
        );
    }

    #[test]
    fn a_tombstone_drops_that_claims_rows() {
        let live = directed(1, 2, 3);
        let dead = live
            .clone()
            .at_revision(RevisionId::legacy(2))
            .with_tombstone(true);
        let index = IncidenceIndex::from_claims(&[live, dead]);
        assert_eq!(index.count(NodeId::from_raw(2), None, None), 0);
        assert!(
            index
                .incident(NodeId::from_raw(2), None, Some(&Kind::new("flow")))
                .is_empty()
        );
    }

    fn sorted(mut rows: Vec<IncidenceRow>) -> Vec<IncidenceRow> {
        rows.sort_by(|a, b| {
            (
                a.node,
                a.claim,
                a.revision,
                a.kind.as_str(),
                a.polarity as u8,
            )
                .cmp(&(
                    b.node,
                    b.claim,
                    b.revision,
                    b.kind.as_str(),
                    b.polarity as u8,
                ))
        });
        rows
    }

    /// Hubs, kind changes, tombstones and several revisions of one claim,
    /// spread across many runs, read the same as an index held in memory.
    #[test]
    fn spilled_runs_read_the_same_as_memory() {
        let dir = tempfile::tempdir().unwrap();
        let spill = std::sync::Arc::new(super::super::runs::Spill::create(dir.path(), 64).unwrap());
        let policy = crate::options::ReverseIndex::All;
        let mut memory = IncidenceIndex::default();
        let mut spilled = IncidenceIndex::default();
        spilled.set_spill(Some(spill));
        let mut cuts = Vec::new();
        for round in 0..6u64 {
            let mut batch = Vec::new();
            for id in 0..400u128 {
                if (id + round as u128) % 3 != 0 {
                    continue;
                }
                let hub = 9_000 + (id % 4);
                let kind = if (id + round as u128) % 2 == 0 {
                    "flow"
                } else {
                    "wire"
                };
                let claim = Claim::new(
                    NodeId::from_raw(id),
                    RevisionId::legacy(round + 1),
                    SpaceId(1),
                    Kind::new(kind),
                )
                .with_directionality(Directionality::Directed)
                .with_endpoints(vec![
                    Endpoint::new(Role::new("n"), NodeId::from_raw(hub))
                        .with_polarity(Polarity::Tail),
                    Endpoint::new(Role::new("n"), NodeId::from_raw(10_000 + id * 7 % 97))
                        .with_polarity(Polarity::Head),
                ])
                .with_tombstone(id % 11 == 0 && round == 4);
                batch.push(claim);
            }
            for claim in &batch {
                memory.admit_one_with(claim, &policy, |_| true);
                spilled.admit_one_with(claim, &policy, |_| true);
            }
            spilled.maybe_spill();
            cuts.push(round + 1);
        }
        let (runs, rows, failures) = spilled.run_stats();
        assert!(
            runs >= 2 && rows > 0 && failures == 0,
            "{runs} runs, {rows} rows"
        );
        let nodes: Vec<u128> = (9_000..9_004).chain(10_000..10_097).collect();
        for node in nodes {
            let node = NodeId::from_raw(node);
            for kind in [None, Some(Kind::new("flow")), Some(Kind::new("wire"))] {
                for polarity in [None, Some(Polarity::Tail), Some(Polarity::Head)] {
                    assert_eq!(
                        sorted(spilled.incident(node, polarity, kind.as_ref())),
                        sorted(memory.incident(node, polarity, kind.as_ref())),
                    );
                    for &cut in &cuts {
                        let admits = |_s, revision: RevisionId| revision <= RevisionId::legacy(cut);
                        assert_eq!(
                            sorted(spilled.incident_at(node, polarity, kind.as_ref(), admits)),
                            sorted(memory.incident_at(node, polarity, kind.as_ref(), admits)),
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_rebuild_in_runs_matches_admitting_one_by_one() {
        // Hubs, self-loops, revisions that change kind, and tombstones.
        let mut claims = Vec::new();
        for id in 1..=600u64 {
            let (tail, head) = (u128::from(id * 7 % 11), u128::from(id * 5 % 13));
            for revision in 0..=(id % 3) {
                let kind = ["flow", "link", "skip"][((id / 3 + revision) % 3) as usize];
                let claim = directed_kind(u128::from(id), tail, head, kind)
                    .at_revision(RevisionId::legacy(id * 4 + revision));
                claims.push(if revision == 2 && id % 2 == 0 {
                    claim.with_tombstone(true)
                } else {
                    claim
                });
            }
        }
        let policy = crate::options::ReverseIndex::Except(["skip".to_string()].into());
        let keep = |node: NodeId| node.raw() % 4 != 1;
        let mut want = IncidenceIndex::default();
        for group in claims.chunk_by(|a, b| a.id() == b.id()) {
            match group {
                [claim] => want.admit_sole(claim, &policy, keep),
                all => all
                    .iter()
                    .for_each(|claim| want.admit_one_with(claim, &policy, keep)),
            }
        }
        for shards in [1, 3, 8] {
            let mut runs = vec![Vec::new(); shards];
            for claim in &claims {
                runs[claim.id().raw() as usize % shards].push(claim.clone());
            }
            let got = IncidenceIndex::from_runs(runs, &policy, keep, None, ClaimOrder::default());
            assert_eq!(got, want, "{shards} runs");
        }
    }
}
