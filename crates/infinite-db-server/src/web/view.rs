//! What one login sees of one moment.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::Rc;

use infinite_db::claim::PayloadState;
use infinite_db::kind::{Directionality, Polarity, SystemKind};
use infinite_db::kind_catalog::DirectionalityPolicy;
use infinite_db::kind_definition::KindDefinitionClaim;
use infinite_db::provenance::Provenance;
use infinite_db::{Claim, InfiniteDb, Kind, NodeId, Presence, ReadView, SpaceId, TagId};
use infinite_db_sync::meaning::{Meaning, definition_id};
use infinite_db_sync::protocol::{Access, Id};
use serde::Serialize;
use serde_json::value::RawValue;

use super::{Query, Wide, malformed, show};
use crate::hosted::{Hosted, Moment, covers};
use crate::server::{Answer, Refusal};

const MAX_DEPTH: u64 = 6;

/// Whether `access` lets a login see `claim`, or change it over the web.
pub(super) fn sees(access: &Access, claim: &Claim) -> bool {
    access.is_whole() || covers(access, claim)
}

/// Whether what is written down about `kind` in `space` is for this login.
/// Who may read a record may know what it means.
pub(super) fn covers_kind(access: &Access, space: SpaceId, kind: &str) -> bool {
    let spaces = access.spaces.as_ref();
    let kinds = access.kinds.as_ref();
    spaces.is_none_or(|spaces| spaces.contains(&space.0))
        && kinds.is_none_or(|kinds| kinds.contains(kind))
}

/// The newest revision of `id`, a delete too.
pub(super) fn newest(db: &InfiniteDb, id: NodeId, view: ReadView) -> Option<Claim> {
    match db.presence_in(id, view) {
        Presence::Silent => None,
        Presence::Buried { last } => {
            let all = db.fetch(id, view);
            all.into_iter().rfind(|claim| claim.revision() == last)
        }
        live => live.claim().cloned(),
    }
}

/// The definition of `kind` in `space`, as it is now.
pub(super) fn definition(
    db: &InfiniteDb,
    space: SpaceId,
    kind: &str,
    view: ReadView,
) -> Option<KindDefinitionClaim> {
    let claim = db.fetch_latest(definition_id(space, kind), view)?;
    let names = db.inner().system_kind_names();
    let named = names.is(claim.kind().as_str(), SystemKind::KindDefinition);
    let found = KindDefinitionClaim::decode(claim.payload()).ok()?;
    (named && claim.scope() == space && found.kind == kind).then_some(found)
}

#[derive(Serialize)]
struct Link {
    role: String,
    record: Id,
    #[serde(skip_serializing_if = "Option::is_none")]
    end: Option<&'static str>,
    /// The link is to this revision of the record, and not to a later one.
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    tags: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct Record {
    id: Id,
    space: Wide,
    kind: String,
    revision: String,
    saved_ms: u64,
    /// The database it was written in.
    writer: Id,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'static str>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    denied: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<Box<RawValue>>,
    /// Instead of `value`, when nothing says how to read it.
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    tags: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    directed: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    links: Vec<Link>,
    /// What else the record has, that a change over the web would drop.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    more: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    distance: Option<u64>,
}

/// Parts of `claim` that are not in a [`Record`].
pub(super) fn more(claim: &Claim) -> Vec<&'static str> {
    let has = [
        ("provenance", *claim.provenance() != Provenance::default()),
        ("valid_to", claim.valid_to().is_some()),
        (
            "world_time",
            claim.world_validity().is_some() || claim.world_time().is_some(),
        ),
        ("headstone", claim.headstone().is_some()),
        ("exhumation", claim.exhumation().is_some()),
        ("signatures", !claim.signatures().is_empty()),
        ("extensions", !claim.unknown_extensions().is_empty()),
    ];
    let has = has.into_iter().filter(|(_, has)| *has);
    has.map(|(what, _)| what).collect()
}

/// Records for one answer, as many as fit.
struct Page {
    records: Vec<Box<RawValue>>,
    left: usize,
    bytes: usize,
}

impl Page {
    /// Takes at least one record. `false` when this one did not fit.
    fn put(&mut self, record: Box<RawValue>) -> bool {
        let size = record.get().len();
        if self.left == 0 || (size > self.bytes && !self.records.is_empty()) {
            return false;
        }
        self.left -= 1;
        self.bytes = self.bytes.saturating_sub(size);
        self.records.push(record);
        true
    }
}

#[derive(Serialize)]
struct Records {
    moment: String,
    records: Vec<Box<RawValue>>,
    /// Ask again with this as `after`, or as `skip` of a history. With the
    /// same moment as `at`, nothing comes twice and nothing is missed.
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<String>,
}

pub(super) struct View<'a> {
    hosted: &'a Hosted,
    access: &'a Access,
    moment: Moment,
    page_bytes: usize,
    meanings: RefCell<HashMap<(SpaceId, String), Rc<Meaning>>>,
}

impl<'a> View<'a> {
    pub fn of(
        hosted: &'a Hosted,
        access: &'a Access,
        at: Option<&str>,
        page_bytes: usize,
    ) -> Result<Self, Refusal> {
        Ok(Self {
            hosted,
            access,
            moment: hosted.moment(at)?,
            page_bytes,
            meanings: RefCell::default(),
        })
    }

    fn cut(&self) -> ReadView<'_> {
        ReadView::Sealed(&self.moment.cut)
    }

    /// The newest revision of `id`. One that is not for this login is not
    /// there, in any answer.
    fn claim(&self, id: NodeId) -> Option<Claim> {
        let claim = newest(self.hosted.db(), id, self.cut())?;
        sees(self.access, &claim).then_some(claim)
    }

    /// How to read `kind`. It is what is written down today, also for an old
    /// moment: a program may describe its records long after it made them.
    fn meaning(&self, space: SpaceId, kind: &str) -> Rc<Meaning> {
        let mut known = self.meanings.borrow_mut();
        let found = known.entry((space, kind.to_string())).or_insert_with(|| {
            let found = definition(self.hosted.db(), space, kind, ReadView::Live);
            Rc::new(found.map_or_else(Meaning::default, |definition| {
                Meaning::parse(&definition.payload_encoding)
            }))
        });
        Rc::clone(found)
    }

    fn show(&self, claim: &Claim, distance: Option<u64>) -> Result<Box<RawValue>, Refusal> {
        let meaning = self.meaning(claim.scope(), claim.kind().as_str());
        let tags = |tags: &infinite_db::TagSet| {
            let tags = tags.iter().map(|(id, value)| {
                let id = id.0.to_string();
                let name = meaning.tags.get(&id).cloned().unwrap_or(id);
                (name, value.to_string())
            });
            tags.collect::<BTreeMap<_, _>>()
        };
        let mut links = Vec::with_capacity(claim.endpoints().len());
        for end in claim.endpoints() {
            let pin = end.pin().map(|pin| self.hosted.revision_name(pin));
            links.push(Link {
                role: end.role().as_str().to_string(),
                record: Id(end.node().raw()),
                end: match end.polarity() {
                    Polarity::Tail => Some("tail"),
                    Polarity::Head => Some("head"),
                    Polarity::Neutral => None,
                },
                revision: pin.transpose()?,
                tags: tags(end.tags()),
            });
        }
        let state = match claim.payload_state() {
            PayloadState::Value => None,
            PayloadState::Pending => Some("pending"),
            PayloadState::Blank => Some("blank"),
            _ => Some("other"),
        };
        let has_value = state.is_none() && !claim.tombstone();
        let value = has_value.then(|| show::value(claim.payload(), &meaning));
        let value = value.flatten();
        let writer = self.hosted.db().inner().writer_of(claim.session())?;
        let record = Record {
            id: Id(claim.id().raw()),
            space: Wide(claim.scope().0),
            kind: claim.kind().as_str().to_string(),
            revision: self.hosted.revision_name(claim.revision())?,
            saved_ms: claim.revision().stamp().physical_ms,
            writer: Id(writer.replica.0),
            deleted: claim.tombstone(),
            state,
            denied: claim.denied(),
            bytes: (has_value && value.is_none()).then(|| show::base64(claim.payload())),
            value,
            tags: tags(claim.tags()),
            directed: claim.directionality() == Directionality::Directed,
            links,
            more: more(claim),
            distance,
        };
        show::raw(&record).ok_or_else(Refusal::unavailable)
    }

    fn page(&self, limit: usize) -> Page {
        Page {
            records: Vec::new(),
            left: limit,
            bytes: self.page_bytes,
        }
    }

    fn records(&self, page: Page, next: Option<String>) -> Answer {
        Answer::json(&Records {
            moment: self.moment.name.clone(),
            records: page.records,
            next,
        })
    }

    pub fn one(&self, id: NodeId) -> Result<Answer, Refusal> {
        #[derive(Serialize)]
        struct One<'a> {
            moment: &'a str,
            record: Box<RawValue>,
        }
        let claim = self.claim(id).ok_or_else(Refusal::not_found)?;
        Ok(Answer::json(&One {
            moment: &self.moment.name,
            record: self.show(&claim, None)?,
        }))
    }

    /// What `ids` are, from the one after `after` on.
    fn some(
        &self,
        ids: impl IntoIterator<Item = NodeId>,
        after: Option<NodeId>,
        limit: usize,
        wanted: impl Fn(&Claim) -> bool,
    ) -> Result<Answer, Refusal> {
        let mut page = self.page(limit);
        let mut last = None;
        for id in ids {
            if after.is_some_and(|after| id <= after) {
                continue;
            }
            let claim = self.claim(id);
            let Some(claim) = claim.filter(|claim| !claim.tombstone() && wanted(claim)) else {
                continue;
            };
            if !page.put(self.show(&claim, None)?) {
                let next = last.map(|last: NodeId| last.to_string());
                return Ok(self.records(page, next));
            }
            last = Some(id);
        }
        Ok(self.records(page, None))
    }

    pub fn list(&self, ask: &Query) -> Result<Answer, Refusal> {
        let space = SpaceId(ask.needed("space")?);
        let kind = ask.get("kind").map(Kind::new);
        let limit = ask.limit(100, 1000)?;
        let after = ask.record("after")?;
        let spaces = self.access.spaces.as_ref();
        if spaces.is_some_and(|spaces| !spaces.contains(&space.0)) {
            return Ok(self.records(self.page(limit), None));
        }
        let tag = match (ask.get("tag"), ask.number("value")?) {
            (None, None) => None,
            (Some(tag), Some(value)) => {
                let named = || {
                    let meaning = self.meaning(space, kind.as_ref()?.as_str());
                    meaning.tag_named(tag)
                };
                let id = tag.parse().ok().or_else(named).ok_or_else(|| {
                    malformed("a tag is a number, or a name that the definition of `kind` gives it")
                })?;
                Some((TagId(id), value))
            }
            _ => return Err(malformed("`tag` and `value` go together")),
        };
        let db = self.hosted.db();
        let ids = match tag {
            Some((tag, value)) => db.find_by_tag(space, kind.as_ref(), tag, value, self.cut()),
            None => db.live_ids(space, kind.as_ref(), self.cut()),
        };
        // What the records mean is not one of them, unless it is asked for.
        let names = db.inner().system_kind_names();
        let meaning = names.kind_for(SystemKind::KindDefinition);
        self.some(ids, after, limit, |claim| {
            kind.is_some() || *claim.kind() != meaning
        })
    }

    pub fn history(&self, id: NodeId, ask: &Query) -> Result<Answer, Refusal> {
        let skip = ask.number("skip")?.unwrap_or(0) as usize;
        let mut page = self.page(ask.limit(100, 1000)?);
        // One that is out of sight now is so with all of its past.
        self.claim(id).ok_or_else(Refusal::not_found)?;
        let all = self.hosted.db().fetch(id, self.cut());
        let all = all.iter().rev().filter(|claim| sees(self.access, claim));
        for (at, claim) in all.enumerate().skip(skip) {
            if !page.put(self.show(claim, None)?) {
                return Ok(self.records(page, Some(at.to_string())));
            }
        }
        Ok(self.records(page, None))
    }

    /// Records that name `id`, by id.
    fn naming(&self, id: NodeId, kind: Option<&Kind>) -> Result<BTreeSet<NodeId>, Refusal> {
        let rows = self.hosted.db().incident(id, None, kind, self.cut())?;
        Ok(rows.into_iter().map(|(claim, _)| claim).collect())
    }

    pub fn links(&self, id: NodeId, ask: &Query) -> Result<Answer, Refusal> {
        let kind = ask.get("kind").map(Kind::new);
        let ids = self.naming(id, kind.as_ref())?;
        let (after, limit) = (ask.record("after")?, ask.limit(100, 1000)?);
        // It is not said whether `id` itself is there.
        self.some(ids, after, limit, |claim| {
            claim.endpoints().iter().any(|end| end.node() == id)
        })
    }

    /// The record, and what can be reached from it in `depth` steps. A step
    /// is from a record to one that it names, or that names it: with two, a
    /// beam has its connections and what each of them connects to.
    pub fn around(&self, id: NodeId, ask: &Query) -> Result<Answer, Refusal> {
        #[derive(Serialize)]
        struct Around<'a> {
            moment: &'a str,
            records: Vec<Box<RawValue>>,
            /// There is more in this distance than is here.
            truncated: bool,
        }
        let depth = ask.number("depth")?.unwrap_or(2).min(MAX_DEPTH);
        let mut page = self.page(ask.limit(1000, 10_000)?);
        let first = self.claim(id).filter(|claim| !claim.tombstone());
        let first = first.ok_or_else(Refusal::not_found)?;
        let mut known = BTreeSet::from([id]);
        let mut waiting = VecDeque::from([(first, 0)]);
        let mut truncated = false;
        while let Some((claim, distance)) = waiting.pop_front() {
            if !page.put(self.show(&claim, Some(distance))?) {
                truncated = true;
                break;
            }
            if distance == depth {
                continue;
            }
            let mut next = self.naming(claim.id(), None)?;
            next.extend(claim.endpoints().iter().map(|end| end.node()));
            for id in next {
                // What waits is in memory: no more than can be answered.
                if waiting.len() >= page.left {
                    truncated |= !known.contains(&id) && self.live(id).is_some();
                    if truncated {
                        break;
                    }
                } else if known.insert(id) {
                    waiting.extend(self.live(id).map(|claim| (claim, distance + 1)));
                }
            }
        }
        Ok(Answer::json(&Around {
            moment: &self.moment.name,
            records: page.records,
            truncated,
        }))
    }

    fn live(&self, id: NodeId) -> Option<Claim> {
        self.claim(id).filter(|claim| !claim.tombstone())
    }

    pub fn kinds(&self, ask: &Query) -> Result<Answer, Refusal> {
        #[derive(Serialize)]
        struct Described {
            space: Wide,
            kind: String,
            description: String,
            owner: String,
            roles: Vec<String>,
            direction: &'static str,
            encoding: String,
            #[serde(flatten)]
            meaning: Meaning,
        }
        let space = SpaceId(ask.needed("space")?);
        let db = self.hosted.db();
        let names = db.inner().system_kind_names();
        let kind = names.kind_for(SystemKind::KindDefinition);
        let mut all = Vec::new();
        for id in db.live_ids(space, Some(&kind), self.cut()) {
            let Some(claim) = db.fetch_latest(id, self.cut()) else {
                continue;
            };
            let Ok(found) = KindDefinitionClaim::decode(claim.payload()) else {
                continue;
            };
            if id != definition_id(space, &found.kind)
                || !covers_kind(self.access, space, &found.kind)
            {
                continue;
            }
            let meaning = Meaning::parse(&found.payload_encoding);
            let word = found.payload_encoding.split(' ').next();
            all.push(Described {
                space: Wide(space.0),
                kind: found.kind,
                description: found.description,
                owner: found.owner,
                roles: found.roles,
                direction: match found.directionality {
                    DirectionalityPolicy::Free => "free",
                    DirectionalityPolicy::ObligateDirected => "directed",
                    DirectionalityPolicy::ObligateUndirected => "undirected",
                },
                encoding: word.unwrap_or_default().to_string(),
                meaning,
            });
        }
        all.sort_by(|a, b| a.kind.cmp(&b.kind));
        Ok(Answer::json(&serde_json::json!({
            "moment": self.moment.name,
            "kinds": all,
        })))
    }
}
