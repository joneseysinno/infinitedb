//! Rules kept current from the claim feed (D-R17).
//!
//! A [`Rule`] says which claims are its roots and what must hold at one:
//! "every calculation on this project is issued". [`StandingRules`] keeps
//! the answers and reports what changed: which roots started to match and
//! which stopped. A change costs what it touches. A rule over a project of
//! 5,000 members does not read the other 4,999 again.
//!
//! `every` and `not` claim absence, so rules answer at a cut (D-R7):
//! [`StandingRules::advance`] moves them from one cut to a later one.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use infinite_db::claim::{Claim, Endpoint};
use infinite_db::sealed_cut::SealedCut;
use infinite_db::session::VersionVector;
use infinite_db::{ClaimOrder, InfiniteDb, NodeId, RevisionId};

use crate::ReaderError;
use crate::select::Selector;
use crate::source::join_claim;

/// A walk over one kind of relationship: from the ends with role `from` to
/// the ends with role `to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    /// Which claims are the relationship.
    pub edge: Selector,
    /// The role of the end the walk starts at.
    pub from: String,
    /// The role of the ends it arrives at.
    pub to: String,
}

impl Step {
    /// A step over claims of `kind`.
    pub fn over(kind: impl Into<String>, from: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            edge: Selector::Kind(kind.into()),
            from: from.into(),
            to: to.into(),
        }
    }
}

/// The members a quantifier ranges over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Members {
    /// How a node reaches its members.
    pub step: Step,
    /// `Some`: only ends with a live claim that matches. `None`: every end,
    /// also one whose claim is buried or was never written.
    pub among: Option<Selector>,
}

impl Members {
    /// Every end `step` arrives at.
    pub fn at(step: Step) -> Self {
        Self { step, among: None }
    }

    /// Only the ends with a live claim that matches.
    pub fn among(mut self, selector: Selector) -> Self {
        self.among = Some(selector);
        self
    }
}

/// A caller's own test of a claim.
pub type ClaimTest = Arc<dyn Fn(&Claim) -> bool + Send + Sync>;

/// What must hold at a node.
#[derive(Clone)]
pub enum Condition {
    /// The node has a live claim that matches.
    Is(Selector),
    /// The node has a live claim that passes the caller's test, for what no
    /// tag says. The test may read only the claim it is given.
    Test(ClaimTest),
    /// The end that led here pins the node's latest revision, and the node
    /// is live. False at a root, which nothing led to.
    Current,
    /// Every part holds.
    All(Vec<Condition>),
    /// Some part holds.
    Any(Vec<Condition>),
    /// The part does not hold.
    Not(Box<Condition>),
    /// There is a member, and the condition holds at each. No member proves
    /// nothing: to accept that too, use
    /// `Any([Every(m, c), Not(Some(m, All([])))])`.
    Every(Members, Box<Condition>),
    /// The condition holds at one member or more.
    Some(Members, Box<Condition>),
}

impl Condition {
    /// [`Condition::Every`].
    pub fn every(members: Members, holds: Condition) -> Self {
        Self::Every(members, Box::new(holds))
    }

    /// [`Condition::Some`].
    pub fn some(members: Members, holds: Condition) -> Self {
        Self::Some(members, Box::new(holds))
    }

    /// [`Condition::Not`].
    pub fn negate(inner: Condition) -> Self {
        Self::Not(Box::new(inner))
    }
}

/// A question asked at every root.
#[derive(Clone)]
pub struct Rule {
    /// Which live claims are asked about.
    pub roots: Selector,
    /// What must hold at one for it to match.
    pub holds: Condition,
}

/// A root that started or stopped matching a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Turned {
    /// The rule's place in the list given at the start.
    pub rule: usize,
    /// The root.
    pub root: NodeId,
    /// Whether it matches now. A root that is no longer one stops matching.
    pub matches: bool,
}

/// How one rule stands at one root.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Verdict {
    /// The rule holds here.
    pub matches: bool,
    /// Members the rule's outermost quantifiers range over, a member once
    /// for each relationship that leads to it. An `Every` over zero does
    /// not hold for want of anything to prove it.
    pub members: usize,
    /// The members that hold, at the revision that does: what a `true`
    /// rests on. `None` for a member with no live claim.
    pub proof: Vec<(NodeId, Option<RevisionId>)>,
}

/// One end of one relationship, seen from the node it is a member of: that
/// node, the relationship, and the end's place in it.
type Link = (NodeId, NodeId, usize);

/// Everything one quantifier ranges over, at every node.
#[derive(Debug, Clone, Default)]
struct Ledger {
    /// The node at the link's end, and whether the condition holds there.
    /// `None`: that node is no member as it is now.
    links: BTreeMap<Link, (NodeId, Option<bool>)>,
    by_edge: BTreeMap<NodeId, Vec<Link>>,
    by_end: BTreeMap<NodeId, BTreeSet<Link>>,
    /// Node to its member count and how many hold.
    counts: BTreeMap<NodeId, (usize, usize)>,
}

impl Ledger {
    fn insert(&mut self, link: Link, end: NodeId) {
        if self.links.insert(link, (end, None)).is_none() {
            self.by_edge.entry(link.1).or_default().push(link);
            self.by_end.entry(end).or_default().insert(link);
        }
    }

    fn remove_edge(&mut self, edge: NodeId, moved: &mut BTreeSet<NodeId>) {
        for link in self.by_edge.remove(&edge).unwrap_or_default() {
            self.weigh(link, None, moved);
            let Some((end, _)) = self.links.remove(&link) else {
                continue;
            };
            if let Some(links) = self.by_end.get_mut(&end) {
                links.remove(&link);
                if links.is_empty() {
                    self.by_end.remove(&end);
                }
            }
        }
    }

    /// Record how the member at `link` stands now.
    fn weigh(&mut self, link: Link, now: Option<bool>, moved: &mut BTreeSet<NodeId>) {
        let Some((_, state)) = self.links.get_mut(&link) else {
            return;
        };
        let before = std::mem::replace(state, now);
        if before == now {
            return;
        }
        let (members, holding) = self.counts.entry(link.0).or_default();
        if let Some(held) = before {
            *members -= 1;
            *holding -= usize::from(held);
        }
        if let Some(held) = now {
            *members += 1;
            *holding += usize::from(held);
        }
        if *members == 0 {
            self.counts.remove(&link.0);
        }
        moved.insert(link.0);
    }

    fn count(&self, node: NodeId) -> (usize, usize) {
        self.counts.get(&node).copied().unwrap_or_default()
    }

    fn at(&self, node: NodeId) -> impl Iterator<Item = (&Link, &(NodeId, Option<bool>))> {
        let first = (node, NodeId::from_raw(0), 0);
        let last = (node, NodeId::from_raw(u128::MAX), usize::MAX);
        self.links.range(first..=last)
    }
}

/// A condition with each quantifier in it replaced by its place in the list
/// of quantifiers. One comes after every quantifier inside it.
#[derive(Clone)]
enum Plan {
    Is(Selector),
    Test(ClaimTest),
    Current,
    All(Vec<Plan>),
    Any(Vec<Plan>),
    Not(Box<Plan>),
    Every(usize),
    Some(usize),
}

#[derive(Clone)]
struct Quantifier {
    members: Members,
    holds: Plan,
}

/// Rules over one set of claims, kept current. A clone is independent, so a
/// caller can apply claims nobody committed to one and see what would turn.
#[derive(Clone)]
pub struct StandingRules {
    rules: Vec<(Selector, Plan)>,
    quantifiers: Vec<Quantifier>,
    ledgers: Vec<Ledger>,
    /// Latest claim of each id, tombstones included.
    by_id: BTreeMap<NodeId, Claim>,
    matching: Vec<BTreeSet<NodeId>>,
    cursor: VersionVector,
    order: ClaimOrder,
}

impl StandingRules {
    /// The rules over no claims.
    ///
    /// Claims given to [`Self::apply_chunk`] are then compared as those of a
    /// ledger that imports nothing; [`Self::bootstrap`] and
    /// [`Self::advance`] take the ledger's own order (D-R20).
    pub fn new(rules: Vec<Rule>) -> Self {
        let mut quantifiers = Vec::new();
        let rules: Vec<(Selector, Plan)> = rules
            .into_iter()
            .map(|rule| (rule.roots, compile(rule.holds, &mut quantifiers)))
            .collect();
        Self {
            ledgers: vec![Ledger::default(); quantifiers.len()],
            matching: vec![BTreeSet::new(); rules.len()],
            rules,
            quantifiers,
            by_id: BTreeMap::new(),
            cursor: VersionVector::default(),
            order: ClaimOrder::default(),
        }
    }

    /// The rules at `cut`. Ask [`Self::matching`] for where they stand.
    pub fn bootstrap(
        db: &InfiniteDb,
        cut: &SealedCut,
        rules: Vec<Rule>,
    ) -> Result<Self, ReaderError> {
        let mut standing = Self::new(rules);
        standing.order = db.inner().claim_order();
        let (base, _) = db.bootstrap(cut)?;
        standing.apply_chunk(&base);
        standing.cursor = cut.vector().clone();
        Ok(standing)
    }

    /// Move on to a later cut and say what turned, by rule and root.
    ///
    /// Fails with [`ReaderError::CutMismatch`] when `cut` does not cover
    /// what is applied already, and with `FeedError::BehindRetention` when
    /// the feed no longer reaches back that far; bootstrap again then.
    pub fn advance(
        &mut self,
        db: &InfiniteDb,
        cut: &SealedCut,
    ) -> Result<Vec<Turned>, ReaderError> {
        let vector = cut.vector();
        let folded = vector.is_empty()
            || (vector.folded_below() >= self.cursor.folded_below()
                && vector.folded_ceiling() >= self.cursor.folded_ceiling());
        let covered = folded
            && self
                .cursor
                .iter()
                .all(|(session, revision)| cut.admits_revision(*session, *revision));
        if !covered {
            return Err(ReaderError::CutMismatch);
        }
        self.order = db.inner().claim_order();
        let mut chunk = db.subscribe(&self.cursor)?.next_chunk(usize::MAX);
        // The feed runs on past the cut; the next advance reads that again.
        chunk.retain(|claim| cut.admits(claim));
        let turned = self.apply_chunk(&chunk);
        self.cursor = cut.vector().clone();
        Ok(turned)
    }

    /// Merge claims and say what turned. Chunks may come in any order and
    /// repeat (INV-R-REBUILD), but the answer in between two chunks is that
    /// of a cut only if the claims so far are a cut's.
    pub fn apply_chunk(&mut self, chunk: &[Claim]) -> Vec<Turned> {
        // Nodes where some condition may answer otherwise than before.
        let mut moved = BTreeSet::new();
        for claim in chunk {
            if join_claim(&mut self.by_id, claim, &self.order) {
                moved.insert(claim.id());
            }
        }
        if moved.is_empty() {
            return Vec::new();
        }
        let changed: Vec<NodeId> = moved.iter().copied().collect();
        for at in 0..self.quantifiers.len() {
            // Quantifiers inside this one are done, and `moved` names the
            // nodes where they changed.
            let mut ledger = std::mem::take(&mut self.ledgers[at]);
            let mut stale = BTreeSet::new();
            for edge in &changed {
                ledger.remove_edge(*edge, &mut moved);
                self.link(at, *edge, &mut ledger);
                stale.extend(ledger.by_edge.get(edge).into_iter().flatten().copied());
            }
            for node in &moved {
                stale.extend(ledger.by_end.get(node).into_iter().flatten().copied());
            }
            for link in stale {
                let state = self.state_of(at, link, &ledger);
                ledger.weigh(link, state, &mut moved);
            }
            self.ledgers[at] = ledger;
        }
        self.settle(&moved)
    }

    /// Roots that match rule `rule`, in id order.
    pub fn matching(&self, rule: usize) -> impl Iterator<Item = NodeId> + '_ {
        self.matching.get(rule).into_iter().flatten().copied()
    }

    /// How rule `rule` stands at `root`, or `None` if that is no live root
    /// of it.
    pub fn verdict(&self, rule: usize, root: NodeId) -> Option<Verdict> {
        let (roots, holds) = self.rules.get(rule)?;
        if !roots.matches(self.live(root)?) {
            return None;
        }
        let mut verdict = Verdict {
            matches: self.matching[rule].contains(&root),
            ..Verdict::default()
        };
        self.gather(holds, root, &mut verdict);
        Some(verdict)
    }

    fn gather(&self, plan: &Plan, node: NodeId, out: &mut Verdict) {
        match plan {
            Plan::Is(_) | Plan::Test(_) | Plan::Current => {}
            Plan::All(parts) | Plan::Any(parts) => {
                for part in parts {
                    self.gather(part, node, out);
                }
            }
            Plan::Not(part) => self.gather(part, node, out),
            Plan::Every(at) | Plan::Some(at) => {
                out.members += self.ledgers[*at].count(node).0;
                for (_, (member, holds)) in self.ledgers[*at].at(node) {
                    if *holds == Some(true) {
                        out.proof
                            .push((*member, self.live(*member).map(Claim::revision)));
                    }
                }
            }
        }
    }

    fn live(&self, id: NodeId) -> Option<&Claim> {
        self.by_id.get(&id).filter(|claim| !claim.tombstone())
    }

    /// Add the links `edge` makes for quantifier `at`.
    fn link(&self, at: usize, edge: NodeId, ledger: &mut Ledger) {
        let step = &self.quantifiers[at].members.step;
        let Some(claim) = self.live(edge).filter(|claim| step.edge.matches(claim)) else {
            return;
        };
        let role = |end: &Endpoint, role: &str| end.role().as_str() == role;
        for from in claim.endpoints().iter().filter(|end| role(end, &step.from)) {
            for (place, to) in claim.endpoints().iter().enumerate() {
                if role(to, &step.to) {
                    ledger.insert((from.node(), edge, place), to.node());
                }
            }
        }
    }

    /// Whether the end of `link` is a member, and if so whether it holds.
    fn state_of(&self, at: usize, link: Link, ledger: &Ledger) -> Option<bool> {
        let quantifier = &self.quantifiers[at];
        let (end, _) = ledger.links.get(&link)?;
        if let Some(among) = &quantifier.members.among {
            if !among.matches(self.live(*end)?) {
                return None;
            }
        }
        let via = self.live(link.1)?.endpoints().get(link.2)?;
        Some(self.holds(&quantifier.holds, *end, Some(via)))
    }

    /// Whether `plan` holds at `node`, reached by the end `via`. Costs the
    /// size of the plan, not the members'.
    fn holds(&self, plan: &Plan, node: NodeId, via: Option<&Endpoint>) -> bool {
        match plan {
            Plan::Is(selector) => self.live(node).is_some_and(|claim| selector.matches(claim)),
            Plan::Test(test) => self.live(node).is_some_and(|claim| test(claim)),
            Plan::Current => via
                .and_then(Endpoint::pin)
                .is_some_and(|pin| self.live(node).is_some_and(|claim| claim.revision() == pin)),
            Plan::All(parts) => parts.iter().all(|part| self.holds(part, node, via)),
            Plan::Any(parts) => parts.iter().any(|part| self.holds(part, node, via)),
            Plan::Not(part) => !self.holds(part, node, via),
            Plan::Every(at) => {
                let (members, holding) = self.ledgers[*at].count(node);
                members > 0 && holding == members
            }
            Plan::Some(at) => self.ledgers[*at].count(node).1 > 0,
        }
    }

    fn settle(&mut self, moved: &BTreeSet<NodeId>) -> Vec<Turned> {
        let mut out = Vec::new();
        for rule in 0..self.rules.len() {
            for root in moved {
                let matches = self.live(*root).is_some_and(|claim| {
                    let (roots, holds) = &self.rules[rule];
                    roots.matches(claim) && self.holds(holds, *root, None)
                });
                let turned = if matches {
                    self.matching[rule].insert(*root)
                } else {
                    self.matching[rule].remove(root)
                };
                if turned {
                    out.push(Turned {
                        rule,
                        root: *root,
                        matches,
                    });
                }
            }
        }
        out
    }
}

fn compile(condition: Condition, quantifiers: &mut Vec<Quantifier>) -> Plan {
    let mut parts = |parts: Vec<Condition>| {
        parts
            .into_iter()
            .map(|part| compile(part, quantifiers))
            .collect()
    };
    match condition {
        Condition::Is(selector) => Plan::Is(selector),
        Condition::Test(test) => Plan::Test(test),
        Condition::Current => Plan::Current,
        Condition::All(all) => Plan::All(parts(all)),
        Condition::Any(any) => Plan::Any(parts(any)),
        Condition::Not(part) => Plan::Not(Box::new(compile(*part, quantifiers))),
        Condition::Every(members, holds) => Plan::Every(quantify(members, *holds, quantifiers)),
        Condition::Some(members, holds) => Plan::Some(quantify(members, *holds, quantifiers)),
    }
}

fn quantify(members: Members, holds: Condition, quantifiers: &mut Vec<Quantifier>) -> usize {
    let holds = compile(holds, quantifiers);
    quantifiers.push(Quantifier { members, holds });
    quantifiers.len() - 1
}
