//! Changes over the web: all of a request or nothing, and never over what
//! the sender has not seen.

use std::collections::{BTreeMap, HashMap, HashSet};

use infinite_db::catalog::CatalogSnapshot;
use infinite_db::claim::{Endpoint, PayloadState};
use infinite_db::kind::{Directionality, Polarity, Role, SystemKind};
use infinite_db::kind_catalog::DirectionalityPolicy;
use infinite_db::kind_definition::KindDefinitionClaim;
use infinite_db::validate::validate_claim;
use infinite_db::{
    Claim, CommitNote, ERROR_SCOPE, InfiniteDb, Kind, NOTE_SCOPE, NodeId, ReadView, RevisionId,
    SpaceId, TagId, TagSet,
};
use infinite_db_sync::meaning::{Described, Direction, Format, Meaning, definition_id};
use infinite_db_sync::protocol::{Code, Id};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::view::{covers_kind, definition, more, newest, sees};
use super::{Who, Wide, malformed, show};
use crate::hosted::Hosted;
use crate::server::{Answer, Refusal, parse};

const MAX_CHANGES: usize = 10_000;
const MAX_LINKS: usize = 10_000;
/// A note and who it is from have to fit in the 1024 bytes of a commit note.
const MAX_NOTE: usize = infinite_db::commit_note::MAX_NOTE_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    retry_key: Option<String>,
    note: Option<String>,
    changes: Vec<Change>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    /// Left out: a new record, whose id comes from the retry key.
    id: Option<Id>,
    space: Wide,
    kind: String,
    /// The revision the sender saw. Left out: there was none.
    based_on: Option<String>,
    #[serde(default)]
    delete: bool,
    value: Option<Box<RawValue>>,
    bytes: Option<String>,
    state: Option<Unsaid>,
    #[serde(default)]
    tags: BTreeMap<String, Wide>,
    #[serde(default)]
    directed: bool,
    #[serde(default)]
    links: Vec<NewLink>,
    /// Go on, though the record has something a change here cannot keep.
    #[serde(default)]
    drop_more: bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Unsaid {
    Pending,
    Blank,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewLink {
    role: String,
    record: Id,
    end: Option<End>,
    revision: Option<String>,
    #[serde(default)]
    tags: BTreeMap<String, Wide>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum End {
    Tail,
    Head,
}

/// The note of a save: who it is from, and how to know it again.
#[derive(Serialize, Deserialize)]
struct Note {
    /// The program's login, by its name.
    by: String,
    login: String,
    /// What was asked, as a hash.
    request: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

impl Note {
    fn of(who: &Who, body: &[u8], note: Option<String>) -> Result<(Self, Vec<u8>), Refusal> {
        let note = Self {
            by: who.name.chars().take(60).collect(),
            login: who.login.to_string(),
            request: blake3::hash(body).to_hex().to_string(),
            note,
        };
        let bytes = serde_json::to_vec(&note).expect("plain data");
        match bytes.len() <= MAX_NOTE {
            true => Ok((note, bytes)),
            false => Err(malformed("the note is too long: about 500 bytes fit")),
        }
    }
}

/// An id that the same login gets for the same key and place every time.
fn derived(who: &Who, key: &str, place: &str) -> NodeId {
    let mut hash = blake3::Hasher::new_derive_key("infinite-db 2027 web save id");
    for part in [who.login, key, place] {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    let bytes = hash.finalize();
    let bytes = bytes.as_bytes()[..16].try_into().expect("16 bytes");
    NodeId::from_raw(u128::from_le_bytes(bytes))
}

fn conflict(why: &str, current: Option<String>) -> Refusal {
    let mut refusal = Refusal::new(Code::Conflict, why);
    refusal.0.current = current;
    refusal
}

fn outside() -> Refusal {
    Refusal::new(
        Code::OutsideGrant,
        "this is outside what the login may change",
    )
}

pub(super) fn save(hosted: &Hosted, who: &Who, body: &[u8]) -> Result<Answer, Refusal> {
    if !who.access.web {
        return Err(Refusal::forbidden());
    }
    let request: Request = parse(body)?;
    if !(1..=MAX_CHANGES).contains(&request.changes.len()) {
        return Err(malformed(format!("between 1 and {MAX_CHANGES} changes")));
    }
    let key = request.retry_key.as_deref();
    if key.is_some_and(|key| key.is_empty() || key.len() > 200) {
        return Err(malformed("a retry key is up to 200 bytes, and not empty"));
    }
    let mut ids = Vec::with_capacity(request.changes.len());
    let mut known = HashSet::new();
    for (at, change) in request.changes.iter().enumerate() {
        let id = match (change.id, key) {
            (Some(id), _) => NodeId::from_raw(id.0),
            (None, Some(key)) => derived(who, key, &at.to_string()),
            (None, None) => {
                let why =
                    "a record without an id needs a retry_key, or a retry would make it twice";
                return Err(about(malformed(why), at));
            }
        };
        if !known.insert(id) {
            return Err(about(malformed("the same record twice"), at));
        }
        ids.push(id);
    }
    let note_id = key.map_or_else(NodeId::generate, |key| derived(who, key, "note"));
    let (note, note_bytes) = Note::of(who, body, request.note)?;

    // Nobody writes from the first check to the commit.
    hosted.edit(|db| {
        Ok((|| {
            if hosted.is_broken() {
                return Err(Refusal::unavailable());
            }
            if let Some(before) = newest(db, note_id, ReadView::Live) {
                let before: Option<Note> = serde_json::from_slice(before.payload()).ok();
                return match before.is_some_and(|before| before.request == note.request) {
                    true => Ok(()),
                    false => Err(conflict("this retry key was used for another save", None)),
                };
            }
            let mut made = Making {
                hosted,
                db,
                who,
                meanings: HashMap::new(),
            };
            let mut claims = Vec::with_capacity(ids.len() + 1);
            for (at, (id, change)) in ids.iter().zip(&request.changes).enumerate() {
                claims.push(made.claim(*id, change).map_err(|why| about(why, at))?);
            }
            // Last, as the engine puts its own: then who follows the
            // database knows that the save ends here.
            claims.push(
                Claim::new(
                    note_id,
                    RevisionId::ZERO,
                    NOTE_SCOPE,
                    SystemKind::CommitNote.kind(),
                )
                .with_payload(note_bytes),
            );
            let session = db.open_session()?;
            db.assert_claims(&session, claims)?;
            db.commit(&session)?;
            Ok(())
        })())
    })??;
    receipt(hosted, note_id, &ids)
}

fn about(mut refusal: Refusal, change: usize) -> Refusal {
    refusal.0.change = Some(change as u32);
    refusal
}

/// What the save with this note did. It is read from the database, so a
/// retry is answered as the first time was.
fn receipt(hosted: &Hosted, note: NodeId, ids: &[NodeId]) -> Result<Answer, Refusal> {
    #[derive(Serialize)]
    struct Saved {
        id: Id,
        revision: String,
    }
    #[derive(Serialize)]
    struct Receipt {
        moment: String,
        saved: Vec<Saved>,
    }
    let note = newest(hosted.db(), note, ReadView::Live).ok_or_else(Refusal::unavailable)?;
    let (moment, claims) = hosted.save_of(note.session(), note.revision())?;
    let revisions: HashMap<_, _> = claims.iter().map(|c| (c.id(), c.revision())).collect();
    let mut saved = Vec::with_capacity(ids.len());
    for id in ids {
        let revision = revisions.get(id).ok_or_else(Refusal::unavailable)?;
        saved.push(Saved {
            id: Id(id.raw()),
            revision: hosted.revision_name(*revision)?,
        });
    }
    Ok(Answer::json(&Receipt { moment, saved }))
}

/// Behind the gate.
struct Making<'a> {
    hosted: &'a Hosted,
    db: &'a InfiniteDb,
    who: &'a Who<'a>,
    meanings: HashMap<(SpaceId, String), Meaning>,
}

impl Making<'_> {
    fn meaning(&mut self, space: SpaceId, kind: &str) -> &Meaning {
        let db = self.db;
        let key = (space, kind.to_string());
        self.meanings.entry(key).or_insert_with(|| {
            let found = definition(db, space, kind, ReadView::Live);
            found.map_or_else(Meaning::default, |found| {
                Meaning::parse(&found.payload_encoding)
            })
        })
    }

    /// The claim that `change` makes, if it may.
    fn claim(&mut self, id: NodeId, change: &Change) -> Result<Claim, Refusal> {
        let space = SpaceId(change.space.0);
        let kind = Kind::new(&change.kind);
        let names = self.db.inner().system_kind_names();
        if names.of(&change.kind).is_some() || [NOTE_SCOPE, ERROR_SCOPE].contains(&space) {
            return Err(malformed("this kind and this space belong to the database"));
        }
        let empty = Claim::new(id, RevisionId::ZERO, space, kind);
        if !sees(self.who.access, &empty) {
            return Err(outside());
        }
        self.check_base(id, change, &empty)?;
        let claim = match change.delete {
            true => {
                let plain = change.value.is_none()
                    && change.bytes.is_none()
                    && change.state.is_none()
                    && change.tags.is_empty()
                    && change.links.is_empty();
                if !plain {
                    return Err(malformed("a delete has nothing else in it"));
                }
                empty.with_tombstone(true)
            }
            false => self.filled(empty, change)?,
        };
        // Links may go to records that are not here: some may never come.
        validate_claim(&claim, &CatalogSnapshot::default())
            .map_err(|err| malformed(err.to_string()))?;
        Ok(claim)
    }

    /// The record is as the sender saw it, and the sender's to change.
    fn check_base(&self, id: NodeId, change: &Change, next: &Claim) -> Result<(), Refusal> {
        if !self.who.access.is_whole() {
            // What it takes the place of counts too, as in a sync.
            let stored = self.db.inner().claims_for(id);
            if !stored.iter().all(|claim| sees(self.who.access, claim)) {
                return Err(outside());
            }
        }
        let now = newest(self.db, id, ReadView::Live);
        let current = now
            .as_ref()
            .map(|now| self.hosted.revision_name(now.revision()));
        let current = current.transpose()?;
        if current != change.based_on {
            let why = match (&current, &change.based_on) {
                (None, _) => "there is no such record",
                (_, None) => "the record is there already; say which revision this is based on",
                _ => "the record was changed since; read it again",
            };
            return Err(conflict(why, current));
        }
        let Some(now) = now else {
            return match change.delete {
                true => Err(malformed("a delete names the revision it is based on")),
                false => Ok(()),
            };
        };
        if now.tombstone() && change.delete {
            return Err(malformed("the record is deleted already"));
        }
        if (now.scope(), now.kind()) != (next.scope(), next.kind()) {
            return Err(malformed(
                "a record keeps its space and its kind; make another one",
            ));
        }
        let more = more(&now);
        if !(now.tombstone() || change.delete || change.drop_more || more.is_empty()) {
            return Err(malformed(format!(
                "the record has {}, which would be gone; say `drop_more` if it may",
                more.join(", ")
            )));
        }
        Ok(())
    }

    fn filled(&mut self, empty: Claim, change: &Change) -> Result<Claim, Refusal> {
        let (db, hosted, who) = (self.db, self.hosted, self.who);
        let meaning = self.meaning(empty.scope(), &change.kind);
        let (state, payload) = match (&change.state, &change.value, &change.bytes) {
            (None, Some(value), None) => (PayloadState::Value, written(value, meaning)?),
            (None, None, Some(bytes)) => {
                let bytes = show::from_base64(bytes);
                let bytes = bytes.ok_or_else(|| malformed("`bytes` is not base64"))?;
                (PayloadState::Value, bytes)
            }
            (Some(Unsaid::Pending), None, None) => (PayloadState::Pending, Vec::new()),
            (Some(Unsaid::Blank), None, None) => (PayloadState::Blank, Vec::new()),
            _ => return Err(malformed("one of `value`, `bytes` and `state`")),
        };
        if change.links.len() > MAX_LINKS {
            return Err(malformed(format!("more than {MAX_LINKS} links")));
        }
        let mut ends = Vec::with_capacity(change.links.len());
        for link in &change.links {
            let node = NodeId::from_raw(link.record.0);
            let pin = match &link.revision {
                None => None,
                Some(name) => Some(pinned(hosted, db, who, node, name)?),
            };
            let polarity = match link.end {
                None => Polarity::Neutral,
                Some(End::Tail) => Polarity::Tail,
                Some(End::Head) => Polarity::Head,
            };
            ends.push(
                Endpoint::new(Role::new(&link.role), node)
                    .with_polarity(polarity)
                    .with_pin(pin)
                    .with_tags(tags(&link.tags, meaning)?),
            );
        }
        Ok(empty
            .with_payload_state(state)
            .with_payload(payload)
            .with_tags(tags(&change.tags, meaning)?)
            .with_directionality(match change.directed {
                true => Directionality::Directed,
                false => Directionality::Undirected,
            })
            .with_endpoints(ends))
    }
}

/// A revision of `node` by its name, as it is numbered here.
fn pinned(
    hosted: &Hosted,
    db: &InfiniteDb,
    who: &Who,
    node: NodeId,
    name: &str,
) -> Result<RevisionId, Refusal> {
    for claim in db.inner().claims_for(node) {
        if sees(who.access, &claim) && hosted.revision_name(claim.revision())? == name {
            return Ok(claim.revision());
        }
    }
    Err(malformed("a link names a revision that is not there"))
}

fn tags(tags: &BTreeMap<String, Wide>, meaning: &Meaning) -> Result<TagSet, Refusal> {
    let mut out = TagSet::new();
    for (name, value) in tags {
        let id = name.parse().ok().or_else(|| meaning.tag_named(name));
        let id = TagId(id.ok_or_else(|| malformed(format!("there is no tag {name}")))?);
        if out.get(id).is_some() {
            return Err(malformed(format!("the tag {name} is there twice")));
        }
        out.insert(id, value.0);
    }
    Ok(out)
}

/// The bytes of `value`, for the kinds where there is one way to write it.
/// Numbered fields are for the program that numbers them: it may have rules
/// for them that are not written down.
fn written(value: &RawValue, meaning: &Meaning) -> Result<Vec<u8>, Refusal> {
    match meaning.format {
        Some(Format::Json) if meaning.skip == 0 => Ok(value.get().as_bytes().to_vec()),
        Some(Format::Text) if meaning.skip == 0 => {
            let text: String = serde_json::from_str(value.get())
                .map_err(|_| malformed("the value of this kind is a text"))?;
            Ok(text.into_bytes())
        }
        _ => Err(malformed(
            "`value` is for kinds described as json or utf-8; describe this one, or send `bytes`",
        )),
    }
}

/// The claim that says what `new` says, if this login may say it.
fn definition_claim(hosted: &Hosted, who: &Who, new: Described) -> Result<Claim, Refusal> {
    let (space, kind) = (SpaceId(new.space), new.kind);
    if !covers_kind(who.access, space, &kind) {
        return Err(outside());
    }
    let names = hosted.db().inner().system_kind_names();
    let nobody = NodeId::from_raw(0);
    let sample = Claim::new(nobody, RevisionId::ZERO, space, Kind::new(&kind));
    if names.of(&kind).is_some()
        || [NOTE_SCOPE, ERROR_SCOPE].contains(&space)
        || validate_claim(&sample, &CatalogSnapshot::default()).is_err()
    {
        let why = format!("{kind} is not a name for a kind, or one of the database's");
        return Err(malformed(why));
    }
    if new.tags.keys().any(|tag| tag.parse::<u32>().is_err())
        || new.tags.values().any(|name| name.parse::<u32>().is_ok())
    {
        return Err(malformed(
            "tags are names by number, such as {\"16\": \"code\"}",
        ));
    }
    let meaning = Meaning {
        format: Some(new.encoding),
        skip: new.skip,
        fields: new.fields,
        tags: new.tags,
    };
    let definition = KindDefinitionClaim::new(&kind, meaning.encoding())
        .with_description(new.description)
        .with_owner(new.owner)
        .with_roles(new.roles)
        .with_directionality(match new.direction {
            None | Some(Direction::Free) => DirectionalityPolicy::Free,
            Some(Direction::Directed) => DirectionalityPolicy::ObligateDirected,
            Some(Direction::Undirected) => DirectionalityPolicy::ObligateUndirected,
        });
    Ok(definition.claim(definition_id(space, &kind), space))
}

/// Write down what records of some kinds are. The last one who does is right,
/// and what was there before stays in the history. What is there already is
/// not written again, so a program can say it all each time it starts.
pub(super) fn define(hosted: &Hosted, who: &Who, body: &[u8]) -> Result<Answer, Refusal> {
    // A login that syncs could send the same as a save.
    if !(who.access.web || who.access.write) {
        return Err(Refusal::forbidden());
    }
    let all: Vec<Described> = parse(body)?;
    let mut claims = Vec::with_capacity(all.len());
    let mut known = HashSet::new();
    for (at, new) in all.into_iter().enumerate() {
        let claim = definition_claim(hosted, who, new).map_err(|why| about(why, at))?;
        if !known.insert(claim.id()) {
            return Err(about(malformed("the same kind twice"), at));
        }
        claims.push(claim);
    }
    let (_, note) = Note::of(who, body, None)?;
    let written = hosted.edit(|db| {
        Ok((|| {
            if hosted.is_broken() {
                return Err(Refusal::unavailable());
            }
            let mut new = Vec::new();
            for claim in claims {
                let now = newest(db, claim.id(), ReadView::Live);
                match now {
                    Some(now) if now.kind() != claim.kind() => return Err(Refusal::forbidden()),
                    Some(now) if !now.tombstone() && now.payload() == claim.payload() => {}
                    _ => new.push(claim),
                }
            }
            let written = new.len();
            if written > 0 {
                let session = db.open_session()?;
                db.assert_claims(&session, new)?;
                db.commit_with(&session, &CommitNote::new(note))?;
            }
            Ok(written)
        })())
    })??;
    Ok(Answer::json(&serde_json::json!({ "written": written })))
}
