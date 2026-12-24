//! Random operations on infinite-db and on the model, checked against each
//! other. One seed is one run, so a difference can be replayed.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use infinite_db::catalog::CompactionPolicy;
use infinite_db::merge::MergeStrategy;
use infinite_db::{
    BranchId, Claim, FeedError, FeedStream, InfiniteDb, Kind, NodeId, OpenOptions, ReadView,
    RevisionId, SealedCut, SpaceId, TagId, TagSet, VersionVector, WriteSession,
};
use infinite_db_reader::claim_graph::ClaimGraph;
use infinite_db_reader::incremental::IncrementalGraph;
use infinite_db_reader::profile::Profile;
use infinite_db_reader::source::CutSource;

use crate::model::{Checked, Model, check, content};
use crate::util::*;

const CONTAINERS: [u128; 2] = [1, 2];

struct Writer {
    session: WriteSession,
    pending: Vec<Claim>,
}

struct Fork {
    id: BranchId,
    base: u64,
    writes: BTreeMap<NodeId, Claim>,
}

struct Run<'p> {
    path: &'p Path,
    options: OpenOptions,
    db: Option<InfiniteDb>,
    rng: Rng,
    model: Model,
    writers: Vec<Writer>,
    cuts: Vec<(SealedCut, u64)>,
    forks: Vec<Fork>,
    feed: Option<FeedStream>,
    fed: BTreeSet<(NodeId, RevisionId)>,
    graph: Option<IncrementalGraph>,
    names: u64,
    ids: u64,
    seen: Checked,
    rebuilds: u64,
}

/// Seeds `first..first + seeds`, `steps` operations each.
pub fn run(first: u64, seeds: u64, steps: u64) -> bool {
    let mut failed = 0;
    let mut total = Checked::default();
    let mut rebuilds = 0;
    for seed in first..first + seeds {
        let dir = tempfile::tempdir().unwrap();
        let mut run = Run::new(dir.path(), seed);
        let mut log = Vec::new();
        for step in 0..steps {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run.step()));
            let outcome = outcome.unwrap_or_else(|_| Err("panicked".into()));
            match outcome {
                Ok(what) => log.push(what),
                Err(difference) => {
                    failed += 1;
                    println!("DIFFERENCE seed {seed} step {step}: {difference}");
                    let from = log.len().saturating_sub(12);
                    println!("   after: {}", log[from..].join(", "));
                    break;
                }
            }
        }
        total.answers += run.seen.answers;
        total.behind += run.seen.behind;
        rebuilds += run.rebuilds;
    }
    println!(
        "truth: {seeds} seeds, {steps} steps each, {} answers compared, {} refused as behind retention, {rebuilds} feed rebuilds, {failed} seeds differ",
        total.answers, total.behind
    );
    failed == 0
}

impl<'p> Run<'p> {
    fn new(path: &'p Path, seed: u64) -> Self {
        let mut rng = Rng(seed);
        // Small limits, so the rare paths run often.
        let options = OpenOptions {
            shard_count: [1, 2, 8][rng.below(3) as usize],
            memory_budget: (rng.below(2) == 0).then_some(1 << 20),
            index_memory_bytes: (rng.below(2) == 0).then_some(4 << 10),
            checkpoint_commits: 1 + rng.below(8),
            saved_catalogue: rng.below(2) == 0,
            ..Default::default()
        };
        let db = InfiniteDb::open_with(path, options.clone()).unwrap();
        for container in CONTAINERS {
            admit_chart(&db, container);
        }
        let ids = [10, 60, 400][rng.below(3) as usize];
        Self {
            path,
            options,
            feed: Some(db.subscribe(&VersionVector::new()).unwrap()),
            db: Some(db),
            rng,
            model: Model::default(),
            writers: Vec::new(),
            cuts: Vec::new(),
            forks: Vec::new(),
            fed: BTreeSet::new(),
            graph: None,
            names: 0,
            ids,
            seen: Checked::default(),
            rebuilds: 0,
        }
    }

    fn claim(&mut self, branch: bool) -> Claim {
        let raw = 100 + self.rng.below(self.ids) as u128;
        let near = |rng: &mut Rng, ids: u64| 100 + rng.below(ids) as u128;
        let mut tags = TagSet::new();
        tags.insert(TagId(1), self.rng.below(4));
        let made = match self.rng.below(10) {
            0..=3 => claim(raw, "item").with_payload(self.rng.next().to_le_bytes().to_vec()),
            4..=6 => {
                let count = 1 + self.rng.below(5);
                // The reader skips links with fewer than two ends. A set: a claim may not name one node twice in one role.
                let mut ends: BTreeSet<u128> =
                    (0..count).map(|_| near(&mut self.rng, self.ids)).collect();
                ends.insert(3);
                group(raw, ends)
            }
            7 => edge("uses", raw, near(&mut self.rng, self.ids), 7),
            _ => {
                let container = CONTAINERS[self.rng.below(2) as usize];
                let (x, y) = (self.rng.below(65_536), self.rng.below(4));
                place_at(raw, container, 50 + self.rng.below(30) as u128, x, y)
            }
        };
        let made = made.with_tags(tags);
        let made = if !branch && self.rng.below(8) == 0 {
            in_scope(&made, SpaceId(2))
        } else {
            made
        };
        if self.rng.below(6) == 0 {
            made.with_tombstone(true)
        } else {
            made
        }
    }

    fn step(&mut self) -> Result<String, String> {
        let pick = self.rng.below(100);
        let fail = |what: &str, err: &dyn std::fmt::Display| format!("{what} failed: {err}");
        match pick {
            0..=39 => {
                if self.writers.is_empty() || (self.writers.len() < 4 && self.rng.below(5) == 0) {
                    let session = self
                        .db()
                        .open_session()
                        .map_err(|e| fail("open_session", &e))?;
                    self.writers.push(Writer {
                        session,
                        pending: Vec::new(),
                    });
                }
                let at = self.rng.below(self.writers.len() as u64) as usize;
                let count = if self.rng.below(12) == 0 {
                    300
                } else {
                    1 + self.rng.below(5)
                };
                for _ in 0..count {
                    let claim = self.claim(false);
                    let db = self.db.as_ref().unwrap();
                    let writer = &mut self.writers[at];
                    let revision = db
                        .assert_claim(&writer.session, claim.clone())
                        .map_err(|e| fail("assert", &e))?;
                    writer.pending.push(claim.at_revision(revision));
                }
                Ok(format!("assert {count} on {at}"))
            }
            40..=59 => {
                let Some(at) = self.writers.iter().position(|w| !w.pending.is_empty()) else {
                    return Ok("nothing to commit".into());
                };
                let at = at + self.rng.below((self.writers.len() - at) as u64) as usize;
                if self.writers[at].pending.is_empty() {
                    return Ok("nothing to commit".into());
                }
                let db = self.db.as_ref().unwrap();
                db.commit(&self.writers[at].session)
                    .map_err(|e| fail("commit", &e))?;
                let pending = std::mem::take(&mut self.writers[at].pending);
                self.model.commit(pending);
                if self.rng.below(5) == 0 {
                    self.writers.remove(at);
                }
                Ok(format!("commit {at}"))
            }
            60..=64 => {
                let cut = seal(self.db());
                self.cuts.push((cut, self.model.commits));
                if self.cuts.len() > 5 {
                    let at = self.rng.below(5) as usize;
                    self.cuts.remove(at);
                }
                Ok("seal".into())
            }
            65..=76 => self.compare(),
            77..=79 => self.follow_feed(),
            80..=81 => self.compare_graph(),
            82..=83 => {
                self.names += 1;
                let name = format!("b{}", self.names);
                let id = self
                    .db()
                    .fork_branch(&name, [S].into())
                    .map_err(|e| fail("fork", &e))?;
                self.forks.push(Fork {
                    id,
                    base: self.model.commits,
                    writes: BTreeMap::new(),
                });
                Ok("fork".into())
            }
            84..=88 => {
                if self.forks.is_empty() {
                    return Ok("no branch".into());
                }
                let at = self.rng.below(self.forks.len() as u64) as usize;
                let claims: Vec<Claim> = (0..1 + self.rng.below(6))
                    .map(|_| self.claim(true))
                    .collect();
                let id = self.forks[at].id;
                self.db()
                    .inner()
                    .append_branch(id, claims.clone())
                    .map_err(|e| fail("branch write", &e))?;
                for claim in claims {
                    self.forks[at].writes.insert(claim.id(), claim);
                }
                Ok("branch write".into())
            }
            89..=90 => self.merge(),
            91 => {
                self.db()
                    .inner()
                    .compact(CompactionPolicy::KeepAll)
                    .map_err(|e| fail("compact", &e))?;
                Ok("compact".into())
            }
            92 => {
                self.db()
                    .inner()
                    .checkpoint()
                    .map_err(|e| fail("checkpoint", &e))?;
                Ok("checkpoint".into())
            }
            93 => {
                self.db()
                    .inner()
                    .seal()
                    .map_err(|e| fail("seal blocks", &e))?;
                Ok("seal blocks".into())
            }
            94 => {
                let shards = self.db().inner().occupancy().len() as u64;
                if shards > 24 {
                    return Ok("enough shards".into());
                }
                let shard = self.rng.below(shards) as u16;
                let split = self.db().inner().split_live(shard);
                Ok(format!("split {shard}: {}", split.is_ok()))
            }
            95..=97 => {
                let cursor = self.feed.take().map(|feed| feed.cursor());
                self.writers.clear();
                self.db = None;
                // Mostly on, so that catalogues are read as often as written.
                self.options.saved_catalogue = self.rng.below(4) != 0;
                let db = InfiniteDb::open_with(self.path, self.options.clone())
                    .map_err(|e| fail("reopen", &e))?;
                // The chart catalog is not stored: a caller admits its charts
                // again at every open.
                for container in CONTAINERS {
                    admit_chart(&db, container);
                }
                self.feed = cursor.and_then(|cursor| db.subscribe(&cursor).ok());
                self.db = Some(db);
                self.compare()?;
                let saved = self.options.saved_catalogue;
                Ok(format!("reopen, saved catalogue: {saved}"))
            }
            _ => {
                // Hand over half the writers without committing.
                if self.writers.len() > 1 {
                    self.writers.remove(0);
                }
                Ok("drop a writer".into())
            }
        }
    }

    fn db(&self) -> &InfiniteDb {
        self.db.as_ref().unwrap()
    }

    fn compare(&mut self) -> Result<String, String> {
        let db = self.db.as_ref().unwrap();
        db.wait_indexes().map_err(|e| e.to_string())?;
        let (rng, seen) = (&mut self.rng, &mut self.seen);
        let now = self.model.picture(self.model.commits);
        check(db, ReadView::Live, &now, 60, rng, seen).map_err(|e| format!("live: {e}"))?;
        for (cut, commits) in &self.cuts {
            let then = self.model.picture(*commits);
            check(db, ReadView::Sealed(cut), &then, 25, rng, seen)
                .map_err(|e| format!("cut at commit {commits}: {e}"))?;
        }
        for fork in &self.forks {
            let view = db
                .branch_view(fork.id)
                .map_err(|e| format!("branch_view: {e}"))?;
            let picture = self.model.branch(fork.base, &fork.writes);
            check(db, ReadView::Branch(&view), &picture, 25, rng, seen)
                .map_err(|e| format!("branch: {e}"))?;
        }
        Ok("compare".into())
    }

    /// The feed hands out every committed revision once and nothing else.
    fn follow_feed(&mut self) -> Result<String, String> {
        self.db().wait_indexes().map_err(|e| e.to_string())?;
        let Some(feed) = &mut self.feed else {
            // Behind retention: start over, as a reader is told to.
            let cut = seal(self.db.as_ref().unwrap());
            self.rebuilds += 1;
            self.fed = self.committed();
            self.feed = match self.db().subscribe(cut.vector()) {
                Ok(feed) => Some(feed),
                Err(err) => return Err(format!("subscribe at a fresh cut: {err}")),
            };
            return Ok("feed rebuild".into());
        };
        loop {
            let chunk = feed.next_chunk(1 + self.rng.below(50) as usize);
            if chunk.is_empty() {
                break;
            }
            for claim in chunk {
                if !self.fed.insert((claim.id(), claim.revision())) {
                    return Err(format!(
                        "feed repeated {:?} {:?}",
                        claim.id(),
                        claim.revision()
                    ));
                }
            }
        }
        let wanted = self.committed();
        if self.fed != wanted {
            let missing: Vec<_> = wanted.difference(&self.fed).take(3).collect();
            let extra: Vec<_> = self.fed.difference(&wanted).take(3).collect();
            return Err(format!("feed: missing {missing:?}, extra {extra:?}"));
        }
        self.seen.answers += 1;
        Ok("feed".into())
    }

    fn committed(&self) -> BTreeSet<(NodeId, RevisionId)> {
        let records = self.model.ids.values().flatten();
        records
            .map(|record| (record.claim.id(), record.claim.revision()))
            .collect()
    }

    /// A graph kept up to date by the feed equals one read from scratch,
    /// and both hold the model's links.
    fn compare_graph(&mut self) -> Result<String, String> {
        let db = self.db.as_ref().unwrap();
        let cut = seal(db);
        let profile = Profile::hypergraph();
        let graph = match &mut self.graph {
            Some(graph) => {
                match db.subscribe(graph.cursor()) {
                    Ok(mut feed) => loop {
                        let chunk = feed.next_chunk(64);
                        if chunk.is_empty() {
                            break;
                        }
                        graph.apply(&chunk);
                    },
                    Err(FeedError::BehindRetention { .. }) => {
                        self.rebuilds += 1;
                        *graph = IncrementalGraph::bootstrap(db, profile.clone(), &cut)
                            .map_err(|e| format!("graph rebuild: {e}"))?;
                    }
                    Err(err) => return Err(format!("graph feed: {err}")),
                }
                graph
            }
            None => self.graph.insert(
                IncrementalGraph::bootstrap(db, profile.clone(), &cut)
                    .map_err(|e| format!("graph bootstrap: {e}"))?,
            ),
        };
        let source = CutSource { cut, scopes: None };
        let admitted = source.load(db).map_err(|e| format!("load: {e}"))?;
        let scratch = ClaimGraph::from_admitted(&admitted, &profile);
        let shape = |graph: &ClaimGraph| -> BTreeMap<NodeId, (RevisionId, Vec<NodeId>)> {
            let edges = graph.edges().into_iter();
            edges
                .map(|e| (e.id, (e.claim.revision(), e.endpoint_key())))
                .collect()
        };
        let (kept, scratch) = (shape(&graph.view()), shape(scratch.value()));
        if kept != scratch {
            let odd: Vec<_> = kept
                .iter()
                .filter(|(id, row)| scratch.get(id) != Some(row))
                .chain(scratch.iter().filter(|(id, row)| kept.get(id) != Some(row)))
                .take(3)
                .collect();
            return Err(format!(
                "graph from the feed differs from one read at the cut: {odd:?}"
            ));
        }
        let now = self.model.picture(self.model.commits);
        let links: BTreeMap<_, _> = now
            .live()
            .filter(|claim| *claim.kind() == Kind::new("link"))
            .map(|claim| {
                let mut ends: Vec<NodeId> = claim.endpoints().iter().map(|e| e.node()).collect();
                ends.sort();
                (claim.id(), (claim.revision(), ends))
            })
            .collect();
        let held: BTreeMap<_, _> = scratch.into_iter().collect();
        if links != held {
            let odd: Vec<_> = links
                .iter()
                .filter(|(id, row)| held.get(id) != Some(row))
                .take(3)
                .collect();
            return Err(format!(
                "graph differs from the model ({} against {}): {odd:?}",
                held.len(),
                links.len()
            ));
        }
        self.seen.answers += 2;
        Ok("graph".into())
    }

    fn merge(&mut self) -> Result<String, String> {
        if self.forks.is_empty() {
            return Ok("no branch".into());
        }
        let fork = self
            .forks
            .remove(self.rng.below(self.forks.len() as u64) as usize);
        let strategy = match self.rng.below(3) {
            0 => MergeStrategy::PreferSource,
            1 => MergeStrategy::PreferTarget,
            _ => MergeStrategy::Interactive,
        };
        let live = |claim: Option<&Claim>| claim.filter(|claim| !claim.tombstone()).map(content);
        let mut wanted = BTreeMap::new();
        let mut conflicts = BTreeSet::new();
        let mut places = BTreeSet::new();
        for (id, source) in &fork.writes {
            let base = self.model.newest(*id, fork.base);
            let target = self.model.newest(*id, self.model.commits);
            let sides = [base, target, Some(source)];
            if sides
                .iter()
                .flatten()
                .any(|claim| claim.kind().as_str() == "place")
            {
                // Content and position merge apart; only the store's own
                // report is used for these.
                places.insert(*id);
                continue;
            }
            let (base, target, source) = (live(base), live(target), live(Some(source)));
            if source == base || source == target {
                continue;
            }
            if target != base {
                match strategy {
                    MergeStrategy::PreferTarget => continue,
                    MergeStrategy::Interactive => {
                        conflicts.insert(*id);
                        continue;
                    }
                    _ => {}
                }
            }
            wanted.insert(*id, source);
        }
        let merged = self
            .db()
            .merge_branch(fork.id, strategy)
            .map_err(|e| format!("merge failed: {e}"))?;
        let applied: BTreeMap<NodeId, Option<Claim>> = merged
            .applied
            .iter()
            .filter(|claim| !places.contains(&claim.id()))
            .map(|claim| (claim.id(), live(Some(claim))))
            .collect();
        if applied != wanted {
            let odd = |a: &BTreeMap<NodeId, _>, b: &BTreeMap<NodeId, Option<Claim>>| {
                a.iter()
                    .filter(|(id, claim)| b.get(id) != Some(claim))
                    .take(2)
                    .map(|(id, c)| format!("{id:?} {c:?}"))
                    .collect::<Vec<_>>()
            };
            return Err(format!(
                "merge {strategy:?}: wanted only {:?}, got only {:?}",
                odd(&wanted, &applied),
                odd(&applied, &wanted)
            ));
        }
        let reported: BTreeSet<NodeId> = merged
            .conflicts
            .iter()
            .map(|c| c.id)
            .filter(|id| !places.contains(id))
            .collect();
        if strategy == MergeStrategy::Interactive && reported != conflicts {
            return Err(format!(
                "merge conflicts: wanted {conflicts:?}, got {reported:?}"
            ));
        }
        if !merged.applied.is_empty() {
            self.model.commit(merged.applied);
        }
        self.db()
            .drop_branch(fork.id)
            .map_err(|e| format!("drop_branch: {e}"))?;
        self.seen.answers += 2;
        Ok(format!("merge {strategy:?}"))
    }
}

pub fn in_scope(claim: &Claim, scope: SpaceId) -> Claim {
    Claim::new(claim.id(), RevisionId::ZERO, scope, claim.kind().clone())
        .with_directionality(claim.directionality())
        .with_endpoints(claim.endpoints().to_vec())
        .with_tags(claim.tags().clone())
        .with_payload(claim.payload().to_vec())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_few_seeds_agree_with_the_model() {
        assert!(super::run(1, 6, 200));
    }
}
