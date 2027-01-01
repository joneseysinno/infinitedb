//! The index rows of sealed blocks, read from their catalogues (D-050-88).
//!
//! With [`crate::OpenOptions::saved_catalogue`], each block gets a catalogue
//! beside it with every row the indexes make from its claims, and an open
//! whose blocks all have one reads no claim. What was sealed at the open is
//! then the *base*: it never changes, and lives on disk. What comes later is
//! held in memory as before, on top of it. The rule that joins the two is
//! that memory knows everything about the ids it has: the first write to an
//! id of the base brings its whole history into memory.
//!
//! The rows are made from the block and nothing else, so when a catalogue
//! cannot be read any more the block gives the same rows again.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use crate::block::{BlockId, Layout, SealedBlock};
use crate::block_cache::BlockCache;
use crate::block_codec::{IdRow, block_path};
use crate::claim::Claim;
use crate::claim_order::ClaimOrder;
use crate::hlc::SessionId;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::index::feed::FeedEntry;
use crate::index::incidence::IncidenceRow;
use crate::index::runs::{EntryKey, ever_key, polarity_byte, polarity_of, tag_key};
use crate::kind::{Kind, SystemKind, SystemKindNames};
use crate::routing::Router;
use crate::sealed::{self, FileCipher, FileKind, HEADER, Root};
use crate::shard_view::{RevisionList, RevisionMeta};
use crate::sidecar::{
    Builder, Catalogue, Covered, Filter, Reader, Scan, Summary, TableRow, damaged, put_bytes,
    revision_bytes,
};
use crate::tags::TagSet;

/// Every revision, by id and revision.
const REVISIONS: u8 = 1;
/// Tags and scopes to ids, under the keys of [`crate::index::runs`].
const KEYS: u8 = 2;
/// Nodes to the claims that name them.
const ENDS: u8 = 3;
/// Every revision, by session and revision.
const FEED: u8 = 4;
/// The newest revision of each session that changed a scope.
const SCOPES: u8 = 5;
/// Claims of the kinds an open must read: see [`read_at_open`].
const SYSTEM: u8 = 6;

/// Which ids the block has.
const IDS: u8 = 1;
/// Which of them had another revision, in this block or before it. An id
/// that no block says this of has one revision.
const REVISED: u8 = 2;
/// Which nodes its claims name.
const NODES: u8 = 3;
/// Where the pages of the block are.
const LAYOUT: u8 = 4;

/// Whether a claim of `kind` is needed in memory from the start: the chart
/// and the judgments are, and the recipes say what is indexed.
fn read_at_open(kind: &str) -> bool {
    let names = SystemKindNames::BareAndPrefixed;
    [
        SystemKind::Place,
        SystemKind::Judgment,
        SystemKind::IndexRecipe,
    ]
    .into_iter()
    .any(|system| names.is(kind, system))
}

fn catalogue_path(root: &(impl Root + ?Sized), id: BlockId) -> PathBuf {
    block_path(root, id).with_extension("cat")
}

/// Delete the catalogue of a block that is gone.
pub(crate) fn remove(root: &(impl Root + ?Sized), id: BlockId) -> io::Result<()> {
    crate::fsio::remove_file(&catalogue_path(root, id)).map(drop)
}

/// What tells the block file at `path` from every other: its length, and its
/// checksum, or a hash of the random header it has when it is encrypted.
/// `None` for a block from before blocks had checksums.
type Identity = (u64, [u8; 32], Option<FileCipher>);

fn identity(root: &(impl Root + ?Sized), path: &Path) -> io::Result<Option<Identity>> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut start = [0; HEADER];
    if len < HEADER as u64 {
        return Ok(None);
    }
    file.read_exact(&mut start)?;
    if let Some(cipher) = sealed::cipher(root, path, FileKind::Block, &start)? {
        return Ok(Some((len, *blake3::hash(&start).as_bytes(), Some(cipher))));
    }
    let mut trailer = [0; crate::block_codec::TRAILER_LEN];
    file.seek(SeekFrom::End(-(trailer.len() as i64)))?;
    file.read_exact(&mut trailer)?;
    let sum = crate::block_codec::trailer_sum(&trailer);
    Ok(sum.map(|sum| (len, sum, None)))
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

/// The key of a revision row.
fn revision_key(id: NodeId, revision: RevisionId) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(&id.raw().to_be_bytes());
    key.extend_from_slice(&revision_bytes(revision));
    key
}

/// The id that starts `key`.
fn id_of(key: &[u8]) -> io::Result<NodeId> {
    let raw = Reader(key).array()?;
    Ok(NodeId::from_raw(u128::from_be_bytes(raw)))
}

/// The rows of `table` that `claims`, the block `local`, give. Sorted, each
/// key once. Only for tables that the block alone decides.
fn rows_of(table: u8, claims: &[Claim], local: u64) -> Vec<TableRow> {
    let mut rows: Vec<TableRow> = Vec::with_capacity(claims.len());
    match table {
        REVISIONS => rows.extend(claims.iter().map(|claim| revision_row(claim, local))),
        KEYS => {
            for claim in claims {
                let id = claim.id().raw().to_be_bytes();
                let mut push = |key: EntryKey, value| {
                    rows.push(([&key[..], &id].concat(), vec![value]));
                };
                push(ever_key(claim.scope()), u8::from(claim.tombstone()));
                for (tag, value) in claim.tags().iter().filter(|_| !claim.tombstone()) {
                    push(tag_key(claim.scope(), tag, value), 0);
                }
            }
        }
        ENDS => {
            for claim in claims.iter().filter(|claim| !claim.tombstone()) {
                for (at, end) in claim.endpoints().iter().enumerate() {
                    let mut key = Vec::with_capacity(52);
                    key.extend_from_slice(&end.node().raw().to_be_bytes());
                    key.extend_from_slice(&claim.id().raw().to_be_bytes());
                    key.extend_from_slice(&revision_bytes(claim.revision()));
                    key.extend_from_slice(&(at as u32).to_be_bytes());
                    let mut value = vec![polarity_byte(end.polarity())];
                    value.extend_from_slice(&claim.session().0.to_le_bytes());
                    value.extend_from_slice(&claim.scope().0.to_le_bytes());
                    put_bytes(&mut value, claim.kind().as_str().as_bytes());
                    rows.push((key, value));
                }
            }
        }
        FEED => rows.extend(claims.iter().map(|claim| {
            let mut key = Vec::with_capacity(20);
            key.extend_from_slice(&claim.session().0.to_be_bytes());
            key.extend_from_slice(&revision_bytes(claim.revision()));
            (key, claim.id().raw().to_be_bytes().to_vec())
        })),
        SYSTEM => rows.extend(
            claims
                .iter()
                .filter(|claim| read_at_open(claim.kind().as_str()))
                .map(|claim| (revision_key(claim.id(), claim.revision()), Vec::new())),
        ),
        _ => unreachable!("the block does not decide table {table}"),
    }
    rows.sort_unstable();
    // The tombstone flag of a scope entry is only read of an id with one
    // revision, so which of several rows stays makes no difference.
    rows.dedup_by(|next, kept| next.0 == kept.0);
    rows
}

fn revision_row(claim: &Claim, local: u64) -> TableRow {
    let kind = claim.kind().as_str().as_bytes();
    let mut value = Vec::with_capacity(28 + kind.len());
    value.push(u8::from(claim.tombstone()));
    value.extend_from_slice(&claim.session().0.to_le_bytes());
    value.extend_from_slice(&claim.scope().0.to_le_bytes());
    value.extend_from_slice(&local.to_le_bytes());
    put_bytes(&mut value, kind);
    value.extend_from_slice(&claim.tags().encode());
    (revision_key(claim.id(), claim.revision()), value)
}

/// Kinds repeat from row to row, and a [`Kind`] is shared text.
#[derive(Default)]
struct Kinds(Option<Kind>);

impl Kinds {
    fn read(&mut self, bytes: &[u8]) -> io::Result<Kind> {
        let text = std::str::from_utf8(bytes).map_err(|_| damaged("a kind is not text"))?;
        match &self.0 {
            Some(kind) if kind.as_str() == text => Ok(kind.clone()),
            _ => Ok(self.0.insert(Kind::new(text)).clone()),
        }
    }
}

fn revision_of(key: &[u8], value: &[u8], kinds: &mut Kinds) -> io::Result<IdRow> {
    let id = id_of(key)?;
    let mut from = Reader(&key[16..]);
    let revision = from.revision()?;
    from.end()?;
    let mut from = Reader(value);
    let tombstone = from.u8()? != 0;
    let session = SessionId(from.u32()?);
    let scope = SpaceId(from.u64()?);
    let block = from.u64()?;
    let kind = kinds.read(from.bytes()?)?;
    let (tags, used) = TagSet::decode(from.0).map_err(|_| damaged("the tags of a row"))?;
    from.take(used)?;
    from.end()?;
    let meta = RevisionMeta::from_parts(revision, session, tombstone, scope, kind, block, tags);
    Ok((id, meta))
}

fn end_of(key: &[u8], value: &[u8], kinds: &mut Kinds) -> io::Result<IncidenceRow> {
    let mut from = Reader(key);
    let node = NodeId::from_raw(u128::from_be_bytes(from.array()?));
    let claim = NodeId::from_raw(u128::from_be_bytes(from.array()?));
    let revision = from.revision()?;
    let mut from = Reader(value);
    let polarity = polarity_of(from.u8()?);
    let session = SessionId(from.u32()?);
    let space = SpaceId(from.u64()?);
    let kind = kinds.read(from.bytes()?)?;
    from.end()?;
    Ok(IncidenceRow {
        node,
        claim,
        polarity,
        space,
        revision,
        session,
        kind,
    })
}

fn feed_of(key: &[u8], value: &[u8]) -> io::Result<FeedEntry> {
    let mut from = Reader(key);
    let session = SessionId(u32::from_be_bytes(from.array()?));
    let revision = from.revision()?;
    let id = id_of(value)?;
    Ok(FeedEntry {
        session,
        revision,
        id,
    })
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

/// Whether the block file `id` has the catalogue it needs.
pub(crate) fn is_written(
    root: &(impl Root + ?Sized),
    id: BlockId,
    cache: &Arc<BlockCache>,
) -> bool {
    matches!(ShardBase::part(root, id, cache), Ok(Some(_)))
}

/// Write the catalogue of `block`, whose file is durable. `history` gives an
/// id's revisions, those of the block among them. Returns false for a block
/// without a checksum, which cannot have a catalogue.
pub(crate) fn write<'a>(
    root: &(impl Root + ?Sized),
    block: &SealedBlock,
    history: impl Fn(NodeId) -> Option<Cow<'a, RevisionList>>,
) -> io::Result<bool> {
    let id = block.id();
    let identity = identity(root, &block_path(root, id))?;
    let (Some((len, sum, _)), Some(layout)) = (identity, block.layout()) else {
        return Ok(false);
    };
    let decoded = block.decoded();
    let claims = decoded.claims();
    let mut summary = Summary::new(Covered {
        shard: id.shard,
        local: id.local,
        len,
        sum,
        claims: claims.len() as u64,
    });
    let mut revised = Vec::new();
    // A revision changes its scope and the one the id was in before.
    let mut scopes = std::collections::BTreeMap::new();
    let mut later = Vec::new();
    for claim in claims {
        summary.note(claim.session(), claim.revision());
        let mut changed = |scope: SpaceId| {
            let newest = scopes
                .entry((scope.0, claim.session().0))
                .or_insert(claim.revision());
            *newest = claim.revision().max(*newest);
        };
        changed(claim.scope());
        let history = history(claim.id());
        if let Some(history) = history.filter(|history| history.len() > 1) {
            revised.push(claim.id());
            if let Some(before) = history.before(claim.revision()) {
                changed(before.scope);
            }
            // One that was sealed first did not know of this one.
            if let Some(next) = history.after(claim.revision()) {
                if next.scope != claim.scope() {
                    later.push((claim.scope().0, next.session().0, next.revision()));
                }
            }
        }
    }
    for (scope, session, revision) in later {
        let newest = scopes.entry((scope, session)).or_insert(revision);
        *newest = revision.max(*newest);
    }
    revised.sort_unstable();
    revised.dedup();
    let mut out = Builder::create(root, &catalogue_path(root, id))?;
    for table in [REVISIONS, KEYS, ENDS, FEED, SYSTEM] {
        let rows = rows_of(table, claims, id.local);
        for (key, value) in &rows {
            out.push(table, key, value)?;
        }
        // The rows are in order of the ids they start with.
        let blob = match table {
            REVISIONS => IDS,
            ENDS => NODES,
            _ => continue,
        };
        let mut ids = Vec::with_capacity(rows.len());
        for (key, _) in &rows {
            ids.push(id_of(key)?);
        }
        ids.dedup();
        out.blob(blob, Filter::of(ids.into_iter()).bytes())?;
    }
    for ((scope, session), revision) in scopes {
        let key = [&scope.to_be_bytes()[..], &session.to_be_bytes()].concat();
        out.push(SCOPES, &key, &revision_bytes(revision))?;
    }
    out.blob(REVISED, Filter::of(revised.into_iter()).bytes())?;
    out.blob(LAYOUT, &layout.encode())?;
    out.finish(&summary)?;
    Ok(true)
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// A block and its catalogue.
#[derive(Debug)]
struct Part {
    catalogue: Catalogue,
    block: SealedBlock,
    ids: OnceLock<Filter>,
    revised: OnceLock<Filter>,
    nodes: OnceLock<Filter>,
    /// The rows of each table, made from the block when the catalogue could
    /// not be read.
    spare: [OnceLock<Vec<TableRow>>; 4],
}

impl Part {
    fn filter<'a>(&'a self, blob: u8, held: &'a OnceLock<Filter>) -> &'a Filter {
        held.get_or_init(|| {
            let read = self.catalogue.blob(blob).and_then(Filter::decode);
            read.unwrap_or_else(|_| Filter::any())
        })
    }

    fn may_hold(&self, id: NodeId) -> bool {
        self.filter(IDS, &self.ids).may_hold(id)
    }

    fn spare(&self, table: u8) -> &[TableRow] {
        self.spare[usize::from(table - 1)].get_or_init(|| {
            let decoded = self.block.decoded();
            rows_of(table, decoded.claims(), self.block.id().local)
        })
    }

    /// What `read` makes of the rows of `table` from `key` on. It says
    /// whether to go on, and adds what it wants to the list it is given.
    fn read<T>(
        &self,
        table: u8,
        key: &[u8],
        mut read: impl FnMut(&[u8], &[u8], &mut Vec<T>) -> io::Result<bool>,
    ) -> Vec<T> {
        let mut out = Vec::new();
        let mut failed = None;
        let saved = self.catalogue.from(table, key, |key, value| {
            let on = read(key, value, &mut out);
            on.unwrap_or_else(|err| {
                failed = Some(err);
                false
            })
        });
        if saved.is_ok() && failed.is_none() {
            return out;
        }
        out.clear();
        let rows = self.spare(table);
        let from = rows.partition_point(|row| row.0.as_slice() < key);
        for (key, value) in &rows[from..] {
            if !read(key, value, &mut out).expect("rows made from a block decode") {
                break;
            }
        }
        out
    }

    fn revisions(&self, id: NodeId) -> Vec<RevisionMeta> {
        let prefix = id.raw().to_be_bytes();
        let mut kinds = Kinds::default();
        self.read(REVISIONS, &prefix, |key, value, out| {
            let ours = key.starts_with(&prefix);
            if ours {
                out.push(revision_of(key, value, &mut kinds)?.1);
            }
            Ok(ours)
        })
    }

    /// Which claims are of the kinds an open must read.
    fn system_keys(&self) -> io::Result<Vec<(NodeId, RevisionId)>> {
        let mut keys = Vec::new();
        let mut scan = self.catalogue.scan(SYSTEM);
        while let Some((key, _)) = scan.next()? {
            keys.push((id_of(&key)?, Reader(&key[16..]).revision()?));
        }
        Ok(keys)
    }

    /// `table` front to back.
    fn scan(&self, table: u8) -> PartScan<'_> {
        PartScan {
            part: self,
            table,
            saved: Some(self.catalogue.scan(table)),
            at: 0,
        }
    }
}

struct PartScan<'a> {
    part: &'a Part,
    table: u8,
    /// `None` once the catalogue failed.
    saved: Option<Scan<'a>>,
    /// Rows given so far.
    at: usize,
}

impl Iterator for PartScan<'_> {
    type Item = TableRow;

    fn next(&mut self) -> Option<TableRow> {
        if let Some(saved) = &mut self.saved {
            match saved.next() {
                Ok(row) => {
                    self.at += 1;
                    return row;
                }
                Err(_) => self.saved = None,
            }
        }
        self.at += 1;
        self.part.spare(self.table).get(self.at - 1).cloned()
    }
}

/// The blocks of one shard, each with its catalogue.
#[derive(Debug)]
pub(crate) struct ShardBase {
    /// By block number.
    parts: Vec<Part>,
    /// The catalogues keep rows by address. Which revision is newer is
    /// decided when they are read (D-050-93).
    order: ClaimOrder,
}

/// The saved half of a shard, and its blocks.
pub(crate) struct Opened {
    pub base: ShardBase,
    /// In the order of the numbers.
    pub blocks: Vec<SealedBlock>,
}

impl ShardBase {
    /// The base over the block files numbered `locals`, if every one has a
    /// catalogue that is of that very file. Otherwise the blocks themselves
    /// must be read. They must be too where a crash may have left a claim in
    /// two blocks: the newer one then has no catalogue, because a block gets
    /// one only once nothing else holds its claims.
    pub fn open(
        root: &(impl Root + ?Sized),
        shard: u16,
        locals: &[u64],
        cache: &Arc<BlockCache>,
        order: &ClaimOrder,
    ) -> Option<Opened> {
        if locals.is_empty() {
            return None;
        }
        let mut parts = Vec::with_capacity(locals.len());
        for local in locals {
            let id = BlockId {
                shard,
                local: *local,
            };
            match Self::part(root, id, cache) {
                Ok(Some(part)) => parts.push(part),
                // Whatever is wrong with it, the block says all it said.
                Ok(None) | Err(_) => return None,
            }
        }
        parts.sort_by_key(|part| part.block.id().local);
        Some(Opened {
            blocks: parts.iter().map(|part| part.block.clone()).collect(),
            base: Self {
                parts,
                order: order.clone(),
            },
        })
    }

    fn part(
        root: &(impl Root + ?Sized),
        id: BlockId,
        cache: &Arc<BlockCache>,
    ) -> io::Result<Option<Part>> {
        let path = block_path(root, id);
        let catalogue = Catalogue::open(root, &catalogue_path(root, id))?;
        let covered = catalogue.summary().block;
        let Some((len, sum, cipher)) = identity(root, &path)? else {
            return Ok(None);
        };
        if (covered.shard, covered.local, covered.len, covered.sum)
            != (id.shard, id.local, len, sum)
        {
            return Ok(None);
        }
        let layout = Layout::decode(&catalogue.blob(LAYOUT)?, cipher)?;
        let block = SealedBlock::stored(id, covered.claims as usize, path, layout, cache);
        Ok(Some(Part {
            catalogue,
            block,
            ids: OnceLock::new(),
            revised: OnceLock::new(),
            nodes: OnceLock::new(),
            spare: Default::default(),
        }))
    }

    pub fn summaries(&self) -> impl Iterator<Item = &Summary> {
        self.parts.iter().map(|part| part.catalogue.summary())
    }

    /// The revisions of `id`, oldest first.
    pub fn history(&self, id: NodeId) -> Option<RevisionList> {
        let mut rows: Vec<RevisionMeta> = Vec::new();
        for part in self.parts.iter().filter(|part| part.may_hold(id)) {
            rows.extend(part.revisions(id));
        }
        // Mostly in order already: blocks are sealed in time order.
        (!rows.is_empty()).then(|| RevisionList::sorted(rows, &self.order))
    }

    /// Whether `id`, which the base has, may have more than one revision.
    pub fn may_be_revised(&self, id: NodeId) -> bool {
        self.parts
            .iter()
            .any(|part| part.filter(REVISED, &part.revised).may_hold(id))
    }

    /// Ids that `key` led to in some block, with the flag beside each. Not
    /// in order, and an id comes once for each block.
    pub fn candidates(&self, key: &EntryKey) -> Vec<(NodeId, bool)> {
        let mut out = Vec::new();
        for part in &self.parts {
            out.extend(part.read(KEYS, key, |row, value, out| {
                let ours = row.starts_with(key);
                if ours {
                    let flag = value.first().is_some_and(|flag| *flag != 0);
                    out.push((id_of(&row[key.len()..])?, flag));
                }
                Ok(ours)
            }));
        }
        out
    }

    /// Hand `each` every id with its revisions, in id order.
    pub fn for_each_history(&self, mut each: impl FnMut(NodeId, RevisionList)) {
        let mut kinds = Kinds::default();
        let mut scans: Vec<_> = self.parts.iter().map(|part| part.scan(REVISIONS)).collect();
        let mut heads: BinaryHeap<Reverse<(TableRow, usize)>> = scans
            .iter_mut()
            .enumerate()
            .filter_map(|(at, scan)| Some(Reverse((scan.next()?, at))))
            .collect();
        let mut open: Option<(NodeId, Vec<RevisionMeta>)> = None;
        while let Some(Reverse(((key, value), at))) = heads.pop() {
            let (id, meta) =
                revision_of(&key, &value, &mut kinds).expect("a checked revision row decodes");
            match &mut open {
                Some((open, rows)) if *open == id => rows.push(meta),
                _ => {
                    if let Some((id, rows)) = open.replace((id, vec![meta])) {
                        each(id, RevisionList::sorted(rows, &self.order));
                    }
                }
            }
            if let Some(row) = scans[at].next() {
                heads.push(Reverse((row, at)));
            }
        }
        if let Some((id, rows)) = open {
            each(id, RevisionList::sorted(rows, &self.order));
        }
    }

    /// Every claim of `id`, oldest first.
    pub fn claims_of(&self, id: NodeId) -> Vec<Claim> {
        let parts = self.parts.iter().filter(|part| part.may_hold(id));
        let mut claims: Vec<Claim> = parts.flat_map(|part| part.block.of_id(id)).collect();
        self.order.sort_by(&mut claims, Claim::revision);
        claims
    }

    /// The rows naming `node` whose kind `indexed` accepts.
    fn ends(&self, node: NodeId, indexed: &impl Fn(&Kind) -> bool, out: &mut Vec<IncidenceRow>) {
        let prefix = node.raw().to_be_bytes();
        for part in &self.parts {
            if !part.filter(NODES, &part.nodes).may_hold(node) {
                continue;
            }
            let mut kinds = Kinds::default();
            out.extend(part.read(ENDS, &prefix, |key, value, out| {
                let ours = key.starts_with(&prefix);
                if ours {
                    let row = end_of(key, value, &mut kinds)?;
                    if indexed(&row.kind) {
                        out.push(row);
                    }
                }
                Ok(ours)
            }));
        }
    }

    /// Hand `each` the newest revision of every session that changed a
    /// scope. An error when a catalogue cannot be read: what a block alone
    /// says is not enough then.
    pub fn scope_changes(
        &self,
        mut each: impl FnMut(SpaceId, SessionId, RevisionId),
    ) -> io::Result<()> {
        for part in &self.parts {
            let mut scan = part.catalogue.scan(SCOPES);
            while let Some((key, value)) = scan.next()? {
                let mut from = Reader(&key);
                let scope = SpaceId(u64::from_be_bytes(from.array()?));
                let session = SessionId(u32::from_be_bytes(from.array()?));
                each(scope, session, Reader(&value).revision()?);
            }
        }
        Ok(())
    }

    /// The block, if there is one, that has claims of `id` and cannot be
    /// read. Its catalogue is deleted, so that the next open reads it whole.
    pub fn unreadable(
        &self,
        root: &(impl Root + ?Sized),
        id: NodeId,
    ) -> io::Result<Option<BlockId>> {
        for part in self.parts.iter().filter(|part| part.may_hold(id)) {
            let rows = part.revisions(id).into_iter();
            let keys: Vec<_> = rows.map(|row| (id, row.revision())).collect();
            if !part.block.can_read(&keys) {
                remove(root, part.block.id())?;
                return Ok(Some(part.block.id()));
            }
        }
        Ok(None)
    }

    /// Delete the catalogue of each block that has a page an open over the
    /// tail claims `tail` needs and cannot read. Returns whether there was
    /// one: that shard's blocks must be read after all.
    pub fn drop_unreadable(&self, root: &(impl Root + ?Sized), tail: &[Claim]) -> io::Result<bool> {
        let mut found = false;
        for part in &self.parts {
            let mut keys = part.system_keys().unwrap_or_default();
            for id in tail.iter().map(Claim::id).filter(|id| part.may_hold(*id)) {
                let rows = part.revisions(id).into_iter();
                keys.extend(rows.map(|row| (id, row.revision())));
            }
            if !part.block.can_read(&keys) {
                remove(root, part.block.id())?;
                found = true;
            }
        }
        Ok(found)
    }

    /// The claims an open must read, by id, then revision.
    pub fn system_claims(&self) -> Vec<Claim> {
        let mut out = Vec::new();
        for part in &self.parts {
            let Ok(keys) = part.system_keys() else {
                let decoded = part.block.decoded();
                let system = |claim: &&Claim| read_at_open(claim.kind().as_str());
                out.extend(decoded.claims().iter().filter(system).cloned());
                continue;
            };
            let slots = keys.iter().enumerate();
            let slots: Vec<_> = slots.map(|(at, key)| (at, key.0, key.1)).collect();
            let mut found = vec![None; keys.len()];
            part.block.find_many(&slots, &mut found);
            out.extend(found.into_iter().flatten());
        }
        out.sort_by_key(Claim::residence_key);
        out
    }
}

/// The bases of every shard, for the indexes that are not by shard. It keeps
/// the router it was made with: a shard that splits later changes nothing
/// about what was sealed.
#[derive(Debug)]
pub(crate) struct Saved {
    router: Arc<Router>,
    shards: Vec<Option<Arc<ShardBase>>>,
}

impl Saved {
    /// `None` when no shard has a base.
    pub fn new(router: Arc<Router>, shards: Vec<Option<Arc<ShardBase>>>) -> Option<Arc<Self>> {
        let any = shards.iter().any(Option::is_some);
        any.then(|| Arc::new(Self { router, shards }))
    }

    pub fn of(&self, id: NodeId) -> Option<&ShardBase> {
        self.shards[self.router.route(id)].as_deref()
    }

    pub fn bases(&self) -> impl Iterator<Item = &ShardBase> {
        self.shards.iter().flatten().map(Arc::as_ref)
    }

    /// The rows naming `node` whose kind `indexed` accepts, by kind, then as
    /// the claims were written.
    pub fn ends(&self, node: NodeId, indexed: impl Fn(&Kind) -> bool) -> Vec<IncidenceRow> {
        let mut out = Vec::new();
        for base in self.bases() {
            base.ends(node, &indexed, &mut out);
        }
        out.sort_by(|a, b| {
            let key = |row: &IncidenceRow| (row.claim, row.revision);
            a.kind.cmp(&b.kind).then_with(|| key(a).cmp(&key(b)))
        });
        out
    }

    /// The newest revision of each session, more than once for some.
    pub fn newest(&self) -> impl Iterator<Item = (SessionId, RevisionId)> {
        let summaries = self.bases().flat_map(ShardBase::summaries);
        summaries.flat_map(|summary| {
            let newest = summary.newest.iter();
            newest.map(|(session, revision)| (SessionId(*session), *revision))
        })
    }

    /// Whether a block holds this revision.
    pub fn knows(&self, session: SessionId, revision: RevisionId) -> bool {
        let wanted = [&session.0.to_be_bytes()[..], &revision_bytes(revision)].concat();
        self.bases().flat_map(|base| &base.parts).any(|part| {
            let newest = part.catalogue.summary().newest.get(&session.0);
            newest.is_some_and(|newest| revision <= *newest)
                && !part
                    .read(FEED, &wanted, |key, _, out| {
                        if key == wanted.as_slice() {
                            out.push(());
                        }
                        Ok(false)
                    })
                    .is_empty()
        })
    }

    /// The feed's entries of `session` after `before`, up to `last`. Not in
    /// order.
    pub fn feed_within(
        &self,
        session: SessionId,
        before: RevisionId,
        last: RevisionId,
    ) -> Vec<FeedEntry> {
        let mut out = Vec::new();
        let prefix = session.0.to_be_bytes();
        let from = [&prefix[..], &revision_bytes(before)].concat();
        for part in self.bases().flat_map(|base| &base.parts) {
            let newest = part.catalogue.summary().newest.get(&session.0);
            if newest.is_none_or(|newest| *newest <= before) {
                continue;
            }
            out.extend(part.read(FEED, &from, |key, value, out| {
                if !key.starts_with(&prefix) {
                    return Ok(false);
                }
                let entry = feed_of(key, value)?;
                let within = entry.revision <= last;
                if within && entry.revision > before {
                    out.push(entry);
                }
                Ok(within)
            }));
        }
        out
    }

    /// The feed's entries that are newer than what `seen` says of their
    /// session. Not in order.
    pub fn feed_after(&self, seen: impl Fn(SessionId) -> RevisionId) -> Vec<FeedEntry> {
        let mut out = Vec::new();
        for part in self.bases().flat_map(|base| &base.parts) {
            let summary = part.catalogue.summary();
            let behind = |(session, newest): &(&u32, &RevisionId)| {
                let seen = seen(SessionId(**session));
                (**newest > seen).then_some((SessionId(**session), seen))
            };
            let wanted: Vec<_> = summary.newest.iter().filter_map(|at| behind(&at)).collect();
            if wanted.is_empty() {
                continue;
            }
            if wanted.len() > 64 {
                // Most of the block: one pass is quicker than many lookups.
                let entries = part
                    .scan(FEED)
                    .map(|(key, value)| feed_of(&key, &value).expect("a checked feed row decodes"));
                out.extend(entries.filter(|entry| entry.revision > seen(entry.session)));
                continue;
            }
            for (session, seen) in wanted {
                let session = session.0.to_be_bytes();
                let from = [&session[..], &revision_bytes(seen)].concat();
                out.extend(part.read(FEED, &from, |key, value, out| {
                    let ours = key.starts_with(&session);
                    if ours && key > from.as_slice() {
                        out.push(feed_of(key, value)?);
                    }
                    Ok(ours)
                }));
            }
        }
        out
    }
}

/// Remove what no block needs: catalogues whose block is gone, and files a
/// crash left half written.
pub(crate) fn sweep(dir: &Path, locals: &[Option<u64>]) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let left = match name.strip_suffix(".cat") {
            Some(stem) => {
                u64::from_str_radix(stem, 16).is_ok_and(|local| !locals.contains(&Some(local)))
            }
            None => name.ends_with(".cat.tmp"),
        };
        if left {
            crate::fsio::remove_file(&path)?;
        }
    }
    Ok(())
}
