//! A tiny, slow, obviously correct ledger, and the check that infinite-db
//! gives the same answers.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use infinite_db::kind::{KIND_PLACE, Polarity};
use infinite_db::{
    Claim, EngineError, InfiniteDb, Kind, NodeId, Presence, ReadView, RevisionId, SpaceId, TagId,
};
use infinite_db_vkey::scalar::{BoxQuery, LaneSpan};

use crate::util::*;

#[derive(Clone)]
pub struct Record {
    pub claim: Claim,
    /// Which commit published it, counting from 1.
    pub commit: u64,
}

/// Every committed revision, in a list per id.
#[derive(Clone, Default)]
pub struct Model {
    pub ids: BTreeMap<NodeId, Vec<Record>>,
    pub commits: u64,
}

/// What is live in one view: the newest stamp of each id, unless buried.
pub struct Picture<'a> {
    pub latest: BTreeMap<NodeId, &'a Claim>,
    pub revisions: BTreeMap<NodeId, usize>,
    by_node: HashMap<NodeId, BTreeSet<(NodeId, u8)>>,
    by_tag: BTreeMap<(SpaceId, TagId, u64), BTreeSet<NodeId>>,
    by_scope: BTreeMap<SpaceId, BTreeSet<NodeId>>,
    by_chart: BTreeMap<NodeId, BTreeSet<NodeId>>,
}

fn side(polarity: Polarity) -> u8 {
    match polarity {
        Polarity::Tail => 0,
        Polarity::Head => 1,
        _ => 2,
    }
}

/// A claim without who wrote it and when.
pub fn content(claim: &Claim) -> Claim {
    claim
        .at_revision(RevisionId::ZERO)
        .with_provenance(Default::default())
        .with_exhumation(None)
        .with_origin(None)
}

impl Model {
    /// Publish one commit.
    pub fn commit(&mut self, claims: impl IntoIterator<Item = Claim>) {
        self.commits += 1;
        for claim in claims {
            let commit = self.commits;
            self.ids
                .entry(claim.id())
                .or_default()
                .push(Record { claim, commit });
        }
    }

    pub fn count(&self) -> usize {
        self.ids.values().map(Vec::len).sum()
    }

    /// The newest stamp of `id`, buried or not, after `commits` commits.
    pub fn newest(&self, id: NodeId, commits: u64) -> Option<&Claim> {
        self.ids
            .get(&id)?
            .iter()
            .filter(|record| record.commit <= commits)
            .map(|record| &record.claim)
            .max_by_key(|claim| claim.revision())
    }

    pub fn picture(&self, commits: u64) -> Picture<'_> {
        let mut latest = BTreeMap::new();
        let mut revisions = BTreeMap::new();
        for (id, records) in &self.ids {
            let seen = records.iter().filter(|r| r.commit <= commits).count();
            if let Some(claim) = self.newest(*id, commits) {
                revisions.insert(*id, seen);
                latest.insert(*id, claim);
            }
        }
        Picture::of(latest, revisions)
    }

    /// `base` with the newest branch write of each id on top.
    pub fn branch<'a>(&'a self, base: u64, writes: &'a BTreeMap<NodeId, Claim>) -> Picture<'a> {
        let mut picture = self.picture(base);
        for (id, claim) in writes {
            picture.latest.insert(*id, claim);
        }
        Picture::of(picture.latest, BTreeMap::new())
    }
}

impl<'a> Picture<'a> {
    fn of(latest: BTreeMap<NodeId, &'a Claim>, revisions: BTreeMap<NodeId, usize>) -> Self {
        let mut picture = Self {
            latest,
            revisions,
            by_node: HashMap::new(),
            by_tag: BTreeMap::new(),
            by_scope: BTreeMap::new(),
            by_chart: BTreeMap::new(),
        };
        for (id, claim) in &picture.latest {
            if claim.tombstone() {
                continue;
            }
            picture
                .by_scope
                .entry(claim.scope())
                .or_default()
                .insert(*id);
            for (tag, value) in claim.tags().iter() {
                let key = (claim.scope(), tag, value);
                picture.by_tag.entry(key).or_default().insert(*id);
            }
            for end in claim.endpoints() {
                let row = (*id, side(end.polarity()));
                picture.by_node.entry(end.node()).or_default().insert(row);
                if claim.kind().as_str() == KIND_PLACE && end.polarity() == Polarity::Tail {
                    picture.by_chart.entry(end.node()).or_default().insert(*id);
                }
            }
        }
        picture
    }

    pub fn live(&self) -> impl Iterator<Item = &'a Claim> + '_ {
        self.latest
            .values()
            .copied()
            .filter(|claim| !claim.tombstone())
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Checked {
    pub answers: u64,
    /// Reads refused because history below the floor is gone. Honest, so
    /// not a difference.
    pub behind: u64,
}

fn same<T: PartialEq + std::fmt::Debug>(what: &str, wanted: &T, got: &T) -> Result<(), String> {
    if wanted == got {
        return Ok(());
    }
    let cut = |value: &T| format!("{value:?}").chars().take(400).collect::<String>();
    Err(format!(
        "{what}\n   wanted {}\n   got    {}",
        cut(wanted),
        cut(got)
    ))
}

/// Compare `db` at `view` with the picture. `sample` caps the ids and nodes
/// asked about one by one; whole-scope answers are always compared in full.
pub fn check(
    db: &InfiniteDb,
    view: ReadView<'_>,
    picture: &Picture<'_>,
    sample: usize,
    rng: &mut Rng,
    seen: &mut Checked,
) -> Result<(), String> {
    let on_branch = matches!(view, ReadView::Branch(_));
    let ids: Vec<NodeId> = picture.latest.keys().copied().collect();
    let picks: Vec<NodeId> = if ids.len() <= sample {
        ids
    } else {
        (0..sample)
            .map(|_| ids[rng.below(ids.len() as u64) as usize])
            .collect()
    };
    for id in picks {
        let newest = picture.latest[&id];
        let wanted = (!newest.tombstone()).then(|| newest.clone());
        let got = db.fetch_latest(id, view);
        if on_branch {
            same(
                &format!("fetch_latest {id:?}"),
                &wanted.as_ref().map(content),
                &got.as_ref().map(content),
            )?;
        } else {
            same(
                &format!("fetch_latest {id:?}"),
                &wanted.map(plain),
                &got.map(plain),
            )?;
            let state = match db.presence_in(id, view) {
                Presence::Silent => 0,
                Presence::Buried { last } if last == newest.revision() => 1,
                Presence::Present(_) => 2,
                other => return Err(format!("presence of {id:?}: {other:?}")),
            };
            same(
                &format!("presence {id:?}"),
                &if newest.tombstone() { 1 } else { 2 },
                &state,
            )?;
            let count = db.revision_count(id, view, false) as usize;
            same(
                &format!("revision_count {id:?}"),
                &picture.revisions[&id],
                &count,
            )?;
            same(
                &format!("fetch {id:?} length"),
                &count,
                &db.fetch(id, view).len(),
            )?;
        }
        seen.answers += 4;
    }
    let sorted = |mut ids: Vec<NodeId>| {
        ids.sort();
        ids
    };
    for (scope, wanted) in &picture.by_scope {
        if on_branch && *scope != S {
            continue;
        }
        let wanted: Vec<NodeId> = wanted.iter().copied().collect();
        same(
            "live_ids",
            &wanted,
            &sorted(db.live_ids(*scope, None, view)),
        )?;
        let kind = Kind::new("link");
        let links: Vec<NodeId> = wanted
            .into_iter()
            .filter(|id| *picture.latest[id].kind() == kind)
            .collect();
        same(
            "live_ids of links",
            &links,
            &sorted(db.live_ids(*scope, Some(&kind), view)),
        )?;
        seen.answers += 2;
    }
    for ((scope, tag, value), wanted) in sampled(&picture.by_tag, sample, rng) {
        if on_branch && *scope != S {
            continue;
        }
        let wanted: Vec<NodeId> = wanted.iter().copied().collect();
        let got = sorted(db.find_by_tag(*scope, None, *tag, *value, view));
        same(&format!("find_by_tag {tag:?}={value}"), &wanted, &got)?;
        seen.answers += 1;
    }
    if on_branch {
        return Ok(());
    }
    let mut nodes: Vec<_> = picture.by_node.iter().collect();
    nodes.sort_by_key(|(node, _)| **node);
    if nodes.len() > sample {
        nodes = (0..sample)
            .map(|_| nodes[rng.below(nodes.len() as u64) as usize])
            .collect();
    }
    for (node, wanted) in nodes {
        match db.incident(*node, None, None, view) {
            Ok(rows) => {
                let got: BTreeSet<_> = rows.iter().map(|(id, p)| (*id, side(*p))).collect();
                same(&format!("incident {node:?} rows"), &got.len(), &rows.len())?;
                same(&format!("incident {node:?}"), wanted, &got)?;
                seen.answers += 1;
            }
            Err(EngineError::BehindRetention { .. }) => seen.behind += 1,
            Err(err) => return Err(format!("incident {node:?}: {err}")),
        }
    }
    let whole = LaneSpan {
        lo_bits: 0,
        hi_bits: u64::MAX,
        len_bits: 16,
    };
    let everywhere = BoxQuery {
        lanes: vec![whole.clone(), whole],
    };
    for (container, wanted) in &picture.by_chart {
        match db.chart_box(*container, &everywhere, view) {
            Ok(got) => {
                let wanted: Vec<NodeId> = wanted.iter().copied().collect();
                same(&format!("chart_box {container:?}"), &wanted, &sorted(got))?;
                seen.answers += 1;
            }
            Err(EngineError::BehindRetention { .. }) => seen.behind += 1,
            Err(err) => return Err(format!("chart_box {container:?}: {err}")),
        }
    }
    Ok(())
}

/// What a reader must get back: content and stamp.
fn plain(claim: Claim) -> (Claim, RevisionId) {
    (content(&claim), claim.revision())
}

fn sampled<'m, K: Ord, V>(
    map: &'m BTreeMap<K, V>,
    cap: usize,
    rng: &mut Rng,
) -> Vec<(&'m K, &'m V)> {
    let all: Vec<_> = map.iter().collect();
    if all.len() <= cap {
        return all;
    }
    (0..cap)
        .map(|_| all[rng.below(all.len() as u64) as usize])
        .collect()
}
