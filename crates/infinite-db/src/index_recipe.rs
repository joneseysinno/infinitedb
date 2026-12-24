//! Declared indexes (D-050-56): an index is a claim in the graph.
//!
//! The ledger is neutral: it records claims and their history and needs
//! only one map per shard, the latest revision of each id, to check a
//! commit. Everything a read needs on top of that is an index, and an index
//! is declared by a claim of kind [`KIND_INDEX_RECIPE`]. Its payload is an
//! [`IndexRecipe`]: which tags get a tag index and which kinds get reverse
//! (node to claim) rows. The recipe is testimony, with history and
//! provenance like any claim. The rows it asks for are a cache derived from
//! the ledger, rebuilt at open, never written as claims.
//!
//! The live recipes together make the [`IndexPlan`]. With no live recipe
//! the plan indexes every tag, and reverse rows follow
//! `OpenOptions::reverse_index`, exactly as before. Once any recipe is
//! live, only what some recipe names is indexed. A commit that changes a
//! recipe rebuilds the affected rows before it returns, so the next read
//! sees the new plan.
//!
//! An index only makes a read faster, never different: `find_by_tag` on a
//! tag no recipe names scans the live rows instead and returns the same ids.

use crate::sealed::{self, Root};
use std::collections::BTreeSet;

use crate::claim::Claim;
use crate::ids::{NodeId, RevisionId, SpaceId};
use crate::kind::{SystemKind, SystemKindNames};
use crate::options::ReverseIndex;
use crate::tags::TagId;

/// Reserved kind: a declared index. The payload is an encoded [`IndexRecipe`].
pub const KIND_INDEX_RECIPE: &str = "index_recipe";

const MAGIC: &[u8; 4] = b"IDXR";
/// Version 1 named tags and reverse kinds; version 2 adds scopes and
/// charts (D-050-57). A version 1 recipe still decodes, and indexes every
/// scope and chart, as it did when it was written.
const VERSION: u8 = 2;

/// Which members of a set an index covers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Select<T: Ord> {
    /// None of them.
    #[default]
    Nothing,
    /// Only these.
    Only(BTreeSet<T>),
    /// All of them.
    All,
}

impl<T: Ord + Clone> Select<T> {
    pub fn contains(&self, value: &T) -> bool {
        match self {
            Select::Nothing => false,
            Select::Only(set) => set.contains(value),
            Select::All => true,
        }
    }

    /// What either covers.
    pub fn union(&self, other: &Self) -> Self {
        match (self, other) {
            (Select::All, _) | (_, Select::All) => Select::All,
            (Select::Nothing, x) | (x, Select::Nothing) => x.clone(),
            (Select::Only(a), Select::Only(b)) => Select::Only(a.union(b).cloned().collect()),
        }
    }
}

/// What one declared index asks to have indexed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexRecipe {
    /// Tags whose `(scope, tag, value) -> ids` rows are kept.
    pub tags: Select<TagId>,
    /// Kinds whose claims get reverse rows, so `incident` finds them.
    pub reverse_kinds: Select<String>,
    /// Scopes whose id sets are kept, so `live_ids` and scope queries do
    /// not scan (D-050-57).
    pub scopes: Select<SpaceId>,
    /// Containers whose chart (the vector-key index of their `place`
    /// claims) is kept, so chart reads do not rebuild it (D-050-57).
    pub charts: Select<NodeId>,
}

impl IndexRecipe {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_tags(mut self, tags: impl IntoIterator<Item = TagId>) -> Self {
        self.tags = self.tags.union(&Select::Only(tags.into_iter().collect()));
        self
    }

    pub fn with_all_tags(mut self) -> Self {
        self.tags = Select::All;
        self
    }

    pub fn with_reverse_kinds<S: Into<String>>(
        mut self,
        kinds: impl IntoIterator<Item = S>,
    ) -> Self {
        let kinds = Select::Only(kinds.into_iter().map(Into::into).collect());
        self.reverse_kinds = self.reverse_kinds.union(&kinds);
        self
    }

    pub fn with_all_reverse_kinds(mut self) -> Self {
        self.reverse_kinds = Select::All;
        self
    }

    pub fn with_scopes(mut self, scopes: impl IntoIterator<Item = SpaceId>) -> Self {
        self.scopes = self
            .scopes
            .union(&Select::Only(scopes.into_iter().collect()));
        self
    }

    pub fn with_all_scopes(mut self) -> Self {
        self.scopes = Select::All;
        self
    }

    /// Keep the charts of these containers.
    pub fn with_charts(mut self, containers: impl IntoIterator<Item = NodeId>) -> Self {
        self.charts = self
            .charts
            .union(&Select::Only(containers.into_iter().collect()));
        self
    }

    pub fn with_all_charts(mut self) -> Self {
        self.charts = Select::All;
        self
    }

    /// Everything, as an undeclared database indexes.
    pub fn everything() -> Self {
        Self {
            tags: Select::All,
            reverse_kinds: Select::All,
            scopes: Select::All,
            charts: Select::All,
        }
    }

    /// The claim that declares this index. `id` names the index node; a
    /// later revision of the same id changes it, a tombstone removes it.
    pub fn claim(&self, id: NodeId, scope: SpaceId) -> Claim {
        self.claim_named(id, scope, SystemKindNames::default())
    }

    /// [`Self::claim`] for a database whose system kinds are spelled
    /// `names`: `idb:index_recipe` where bare names are user kinds
    /// (D-050-61).
    pub fn claim_named(&self, id: NodeId, scope: SpaceId, names: SystemKindNames) -> Claim {
        Claim::new(
            id,
            RevisionId::ZERO,
            scope,
            names.kind_for(SystemKind::IndexRecipe),
        )
        .with_payload(self.encode())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        encode_select(&mut out, &self.tags, |out, tag| {
            out.extend_from_slice(&tag.0.to_le_bytes())
        });
        encode_select(&mut out, &self.reverse_kinds, |out, kind| {
            let bytes = kind.as_bytes();
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        });
        encode_select(&mut out, &self.scopes, |out, scope| {
            out.extend_from_slice(&scope.0.to_le_bytes())
        });
        encode_select(&mut out, &self.charts, |out, container| {
            out.extend_from_slice(&container.raw().to_le_bytes())
        });
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut r = Reader { bytes, at: 0 };
        if r.take(4)? != MAGIC {
            return Err(RecipeError("not an index recipe"));
        }
        let version = r.take(1)?[0];
        if version != 1 && version != VERSION {
            return Err(RecipeError("unknown index recipe version"));
        }
        let tags = decode_select(&mut r, |r| Ok(TagId(r.u32()?)))?;
        let reverse_kinds = decode_select(&mut r, |r| {
            let len = r.u32()? as usize;
            String::from_utf8(r.take(len)?.to_vec()).map_err(|_| RecipeError("kind is not UTF-8"))
        })?;
        let (scopes, charts) = if version == 1 {
            (Select::All, Select::All)
        } else {
            (
                decode_select(&mut r, |r| Ok(SpaceId(r.u64()?)))?,
                decode_select(&mut r, |r| Ok(NodeId::from_raw(r.u128()?)))?,
            )
        };
        if r.at != bytes.len() {
            return Err(RecipeError("trailing bytes after the index recipe"));
        }
        Ok(Self {
            tags,
            reverse_kinds,
            scopes,
            charts,
        })
    }
}

/// A malformed index recipe payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipeError(pub &'static str);

impl std::fmt::Display for RecipeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

fn encode_select<T: Ord>(out: &mut Vec<u8>, select: &Select<T>, item: impl Fn(&mut Vec<u8>, &T)) {
    match select {
        Select::Nothing => out.push(0),
        Select::All => out.push(2),
        Select::Only(set) => {
            out.push(1);
            out.extend_from_slice(&(set.len() as u32).to_le_bytes());
            for value in set {
                item(out, value);
            }
        }
    }
}

fn decode_select<T: Ord>(
    r: &mut Reader<'_>,
    item: impl Fn(&mut Reader<'_>) -> Result<T, RecipeError>,
) -> Result<Select<T>, RecipeError> {
    match r.take(1)?[0] {
        0 => Ok(Select::Nothing),
        2 => Ok(Select::All),
        1 => {
            let n = r.u32()? as usize;
            let mut set = BTreeSet::new();
            for _ in 0..n {
                set.insert(item(r)?);
            }
            Ok(Select::Only(set))
        }
        _ => Err(RecipeError("unknown selection tag")),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], RecipeError> {
        let end = self
            .at
            .checked_add(n)
            .filter(|&end| end <= self.bytes.len())
            .ok_or(RecipeError("index recipe is truncated"))?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u32(&mut self) -> Result<u32, RecipeError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, RecipeError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn u128(&mut self) -> Result<u128, RecipeError> {
        Ok(u128::from_le_bytes(self.take(16)?.try_into().unwrap()))
    }
}

/// What the live recipes together ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexPlan {
    /// Live recipe claims. Zero means nothing was declared: index all tags,
    /// and reverse rows follow `OpenOptions::reverse_index`.
    pub recipes: usize,
    pub tags: Select<TagId>,
    pub reverse: ReverseIndex,
    pub scopes: Select<SpaceId>,
    pub charts: Select<NodeId>,
}

impl IndexPlan {
    /// The plan with no recipe declared.
    pub fn undeclared(reverse: &ReverseIndex) -> Self {
        Self {
            recipes: 0,
            tags: Select::All,
            reverse: reverse.clone(),
            scopes: Select::All,
            charts: Select::All,
        }
    }

    /// The plan for these live recipes, or [`Self::undeclared`] if none.
    pub fn from_recipes<'a>(
        recipes: impl IntoIterator<Item = &'a IndexRecipe>,
        undeclared_reverse: &ReverseIndex,
    ) -> Self {
        let mut count = 0;
        let mut tags = Select::Nothing;
        let mut reverse = Select::Nothing;
        let mut scopes = Select::Nothing;
        let mut charts = Select::Nothing;
        for recipe in recipes {
            count += 1;
            tags = tags.union(&recipe.tags);
            reverse = reverse.union(&recipe.reverse_kinds);
            scopes = scopes.union(&recipe.scopes);
            charts = charts.union(&recipe.charts);
        }
        if count == 0 {
            return Self::undeclared(undeclared_reverse);
        }
        Self {
            recipes: count,
            tags,
            reverse: match reverse {
                Select::All => ReverseIndex::All,
                Select::Only(kinds) => ReverseIndex::Only(kinds),
                Select::Nothing => ReverseIndex::Only(BTreeSet::new()),
            },
            scopes,
            charts,
        }
    }

    /// The plan for every live recipe among `claims`, which must be sorted
    /// by `(id, revision)` so the last of each id is its latest.
    pub fn from_sorted_claims(claims: &[Claim], undeclared_reverse: &ReverseIndex) -> Self {
        Self::from_sorted_claims_named(claims, undeclared_reverse, SystemKindNames::default())
    }

    /// [`Self::from_sorted_claims`] in a database whose system kinds are
    /// spelled `names` (D-050-61).
    pub fn from_sorted_claims_named(
        claims: &[Claim],
        undeclared_reverse: &ReverseIndex,
        names: SystemKindNames,
    ) -> Self {
        let recipes = latest_recipes(claims, names);
        Self::from_recipes(recipes.iter(), undeclared_reverse)
    }

    pub fn indexes_tag(&self, tag: TagId) -> bool {
        self.tags.contains(&tag)
    }
}

/// The live recipes among `claims`, sorted by `(id, revision)`. A recipe
/// that does not decode is skipped; validation refuses it at commit.
pub(crate) fn latest_recipes(claims: &[Claim], names: SystemKindNames) -> Vec<IndexRecipe> {
    claims
        .chunk_by(|a, b| a.id() == b.id())
        .filter_map(|group| group.last())
        .filter(|claim| {
            names.is(claim.kind().as_str(), SystemKind::IndexRecipe) && !claim.tombstone()
        })
        .filter_map(|claim| IndexRecipe::decode(claim.payload()).ok())
        .collect()
}

/// Where the last open's tag selection is cached, so the next open loads
/// shards under it and builds the tag index once. Only a cache: open
/// recomputes the plan from the ledger and corrects it.
pub(crate) fn plan_cache_path(root: &(impl Root + ?Sized)) -> std::path::PathBuf {
    root.path().join("meta").join("index_plan.bin")
}

/// The cached tag and scope selection, or everything if there is none or
/// it is unreadable.
pub(crate) fn read_cached_filters(root: &(impl Root + ?Sized)) -> crate::shard_view::IndexFilters {
    sealed::read_whole(root, &plan_cache_path(root))
        .ok()
        .and_then(|bytes| IndexRecipe::decode(&bytes).ok())
        .map_or_else(crate::shard_view::IndexFilters::all, |recipe| {
            crate::shard_view::IndexFilters {
                tags: recipe.tags,
                scopes: recipe.scopes,
            }
        })
}

pub(crate) fn write_cached_filters(
    root: &(impl Root + ?Sized),
    filters: &crate::shard_view::IndexFilters,
) -> std::io::Result<()> {
    if *filters == crate::shard_view::IndexFilters::all() {
        // The default needs no file; an old one must not narrow the next open.
        return match std::fs::remove_file(plan_cache_path(root)) {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err),
            _ => Ok(()),
        };
    }
    let recipe = IndexRecipe {
        tags: filters.tags.clone(),
        scopes: filters.scopes.clone(),
        ..IndexRecipe::everything()
    };
    sealed::write_whole(root, &plan_cache_path(root), &recipe.encode())
}

impl IndexPlan {
    /// What the derivation workers build under for this plan.
    pub(crate) fn derive_plan(&self) -> crate::index::DerivePlan {
        crate::index::DerivePlan {
            reverse: self.reverse.clone(),
            charts: self.charts.clone(),
        }
    }

    /// The filters shards build their maps under for this plan.
    pub(crate) fn view_filters(&self) -> crate::shard_view::IndexFilters {
        crate::shard_view::IndexFilters {
            tags: self.tags.clone(),
            scopes: self.scopes.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recipe_round_trips() {
        let recipe = IndexRecipe::new()
            .with_tags([TagId(2), TagId(7)])
            .with_reverse_kinds(["contains", "IFCWALL"]);
        assert_eq!(IndexRecipe::decode(&recipe.encode()), Ok(recipe));
        let all = IndexRecipe::new().with_all_tags();
        assert_eq!(IndexRecipe::decode(&all.encode()), Ok(all));
        assert!(IndexRecipe::decode(b"IDXR\x01\x01\x05").is_err());
        assert!(IndexRecipe::decode(b"nope").is_err());
    }

    #[test]
    fn the_plan_is_the_union_of_recipes() {
        let a = IndexRecipe::new().with_tags([TagId(1)]);
        let b = IndexRecipe::new()
            .with_tags([TagId(2)])
            .with_reverse_kinds(["contains"]);
        let plan = IndexPlan::from_recipes([&a, &b], &ReverseIndex::All);
        assert_eq!(plan.recipes, 2);
        assert!(plan.indexes_tag(TagId(1)) && plan.indexes_tag(TagId(2)));
        assert!(!plan.indexes_tag(TagId(3)));
        assert!(plan.reverse.indexes("contains"));
        assert!(!plan.reverse.indexes("IFCWALL"));
        // Nothing declared: everything, as before.
        let none = IndexPlan::from_recipes([], &ReverseIndex::only(["x"]));
        assert!(none.indexes_tag(TagId(9)));
        assert!(none.reverse.indexes("x") && !none.reverse.indexes("y"));
    }
}
