//! Walks that read each edge once, however many ends it has.
//!
//! One edge over n nodes puts every one of them next to every other. Listing
//! neighbours node by node reads that edge n times, n ends each. Where
//! [`Adjacency::by_ends`] says that an edge leads from every end that may
//! enter it to every end it may be left through, the edge can be a stop of
//! its own: node, edge, node. A walk over those stops costs the ends there
//! are, not the pairs.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap};

use infinite_db::ids::NodeId;

use crate::cap::{Adjacency, Dir, may_enter, may_exit};

/// Up to this many ends, reading an edge again is cheaper than remembering it.
pub(crate) const NARROW: usize = 8;

/// A wide edge as a walk remembers it.
struct Wide {
    edge: NodeId,
    /// Nodes that may enter, sorted.
    entrants: Vec<NodeId>,
    /// Nodes it leads to, sorted.
    exits: Vec<NodeId>,
}

/// A walk from one node. It reads only the edges it reaches.
pub(crate) struct Walk<'a, G: Adjacency> {
    graph: &'a G,
    asked: Dir,
    rule: Option<Dir>,
    slots: HashMap<NodeId, usize>,
    wide: Vec<Wide>,
}

impl<'a, G: Adjacency> Walk<'a, G> {
    pub(crate) fn new(graph: &'a G, dir: Dir) -> Self {
        Self {
            graph,
            asked: dir,
            rule: graph.by_ends(dir),
            slots: HashMap::new(),
            wide: Vec::new(),
        }
    }

    /// The wide edges `node` enters, as slots of `self.wide`. The steps over
    /// every other edge go to `step` as `(edge, next)`, in no order.
    fn leave(&mut self, node: NodeId, mut step: impl FnMut(NodeId, NodeId)) -> Vec<usize> {
        let Some(dir) = self.rule else {
            for (edge, next) in self.graph.out_edges(node, self.asked) {
                step(edge, next);
            }
            return Vec::new();
        };
        let mut entered = Vec::new();
        for edge in self.graph.incident_edges(node) {
            let ends = self.graph.endpoints_of(*edge);
            if ends.len() <= NARROW {
                if may_enter(dir, node, ends) {
                    for end in ends {
                        if end.node != node && may_exit(dir, end.polarity) {
                            step(*edge, end.node);
                        }
                    }
                }
                continue;
            }
            let slot = *self.slots.entry(*edge).or_insert_with(|| {
                let (entrants, exits) = crate::cap::sides(dir, ends);
                self.wide.push(Wide {
                    edge: *edge,
                    entrants,
                    exits,
                });
                self.wide.len() - 1
            });
            if self.wide[slot].entrants.binary_search(&node).is_ok() {
                entered.push(slot);
            }
        }
        entered
    }

    /// The steps out of `node` as `(edge, next)`, in no order.
    ///
    /// A wide edge is walked for the first node that enters it only. That
    /// suits a walk that leaves nodes nearest first: a later entrant has
    /// nothing nearer to offer.
    pub(crate) fn once(&mut self, node: NodeId, mut step: impl FnMut(NodeId, NodeId)) {
        for slot in self.leave(node, &mut step) {
            let wide = &mut self.wide[slot];
            for next in std::mem::take(&mut wide.exits) {
                if next != node {
                    step(wide.edge, next);
                }
            }
        }
    }
}

/// One node of a depth-first path: where it can still go.
struct Open {
    /// Steps over narrow edges not tried yet, lowest first.
    narrow: std::vec::IntoIter<NodeId>,
    /// The lowest node each source had to offer when last asked. A source is
    /// a wide edge's slot, or `None` for the narrow steps.
    offers: BinaryHeap<Reverse<(NodeId, Option<usize>)>>,
}

/// Depth-first preorder from `start`, lowest neighbour first.
///
/// Iterative, so a deep chain costs heap, not call stack (M1).
pub(crate) fn preorder<G: Adjacency>(graph: &G, start: NodeId, dir: Dir) -> Vec<NodeId> {
    let mut walk = Walk::new(graph, dir);
    let mut seen = BTreeSet::new();
    let mut order = Vec::new();
    // Per wide edge, how many of its exits are known to be visited. Shared by
    // the whole path, because a visit is never undone.
    let mut passed: Vec<usize> = Vec::new();
    let mut path: Vec<Open> = Vec::new();
    let mut arrived = Some(start);
    loop {
        if let Some(node) = arrived.take() {
            seen.insert(node);
            order.push(node);
            let mut narrow = Vec::new();
            let entered = walk.leave(node, |_, next| narrow.push(next));
            passed.resize(walk.wide.len(), 0);
            narrow.sort();
            let mut open = Open {
                narrow: narrow.into_iter(),
                offers: BinaryHeap::new(),
            };
            for source in entered.into_iter().map(Some).chain([None]) {
                offer(&mut open, source, &walk.wide, &mut passed, &seen);
            }
            path.push(open);
        }
        let Some(open) = path.last_mut() else {
            return order;
        };
        let Some(Reverse((next, source))) = open.offers.pop() else {
            path.pop();
            continue;
        };
        if !seen.contains(&next) {
            arrived = Some(next);
        }
        offer(open, source, &walk.wide, &mut passed, &seen);
    }
}

/// Put the lowest unvisited node `source` still leads to among the offers.
fn offer(
    open: &mut Open,
    source: Option<usize>,
    wide: &[Wide],
    passed: &mut [usize],
    seen: &BTreeSet<NodeId>,
) {
    let next = match source {
        None => open.narrow.find(|next| !seen.contains(next)),
        Some(slot) => {
            let exits = &wide[slot].exits;
            while exits
                .get(passed[slot])
                .is_some_and(|next| seen.contains(next))
            {
                passed[slot] += 1;
            }
            exits.get(passed[slot]).copied()
        }
    };
    if let Some(next) = next {
        open.offers.push(Reverse((next, source)));
    }
}

/// An edge as a stop between nodes, by position.
#[cfg_attr(not(feature = "analytics"), allow(dead_code))]
pub(crate) struct Fan {
    /// The edge.
    pub(crate) edge: NodeId,
    /// Whether every node with this fan shares it. A fan of its own already
    /// leaves out the node it starts from; a shared one lists every exit.
    pub(crate) shared: bool,
    /// Positions it leads to, ascending.
    pub(crate) exits: Vec<u32>,
}

/// A whole graph as nodes and [`Fan`]s, both by position.
#[cfg_attr(not(feature = "analytics"), allow(dead_code))]
pub(crate) struct Fans {
    /// The graph's nodes, sorted, then any others its edges lead to.
    pub(crate) ids: Vec<NodeId>,
    /// How many of `ids` the graph lists as nodes.
    pub(crate) listed: usize,
    /// The fans each node enters.
    pub(crate) out: Vec<Vec<u32>>,
    pub(crate) fans: Vec<Fan>,
    /// Whether the graph gave its adjacency by ends.
    pub(crate) by_ends: bool,
}

impl Fans {
    pub(crate) fn read<G: Adjacency>(graph: &G, dir: Dir) -> Self {
        let mut ids = graph.nodes();
        ids.sort();
        ids.dedup();
        let listed = ids.len();
        let mut at: HashMap<NodeId, u32> = HashMap::with_capacity(listed);
        for (place, node) in ids.iter().enumerate() {
            at.insert(*node, place as u32);
        }
        let mut out: Vec<Vec<u32>> = vec![Vec::new(); listed];
        let mut fans: Vec<Fan> = Vec::new();
        let rule = graph.by_ends(dir);
        let mut read = std::collections::HashSet::new();
        let mut place = 0;
        // `ids` grows as edges lead to nodes the graph does not list.
        while place < ids.len() {
            let node = ids[place];
            let mut position = |node: NodeId, out: &mut Vec<Vec<u32>>| -> u32 {
                *at.entry(node).or_insert_with(|| {
                    ids.push(node);
                    out.push(Vec::new());
                    ids.len() as u32 - 1
                })
            };
            if let Some(dir) = rule {
                for edge in graph.incident_edges(node) {
                    if !read.insert(*edge) {
                        continue;
                    }
                    let (entrants, exits) = crate::cap::sides(dir, graph.endpoints_of(*edge));
                    for entrant in entrants {
                        let entrant = position(entrant, &mut out);
                        out[entrant as usize].push(fans.len() as u32);
                    }
                    let mut exits: Vec<u32> = exits
                        .into_iter()
                        .map(|exit| position(exit, &mut out))
                        .collect();
                    exits.sort();
                    fans.push(Fan {
                        edge: *edge,
                        shared: true,
                        exits,
                    });
                }
            } else {
                let mut steps = graph.out_edges(node, dir);
                steps.sort();
                steps.dedup();
                for group in steps.chunk_by(|left, right| left.0 == right.0) {
                    let mut exits: Vec<u32> = group
                        .iter()
                        .map(|(_, next)| position(*next, &mut out))
                        .collect();
                    exits.sort();
                    out[place].push(fans.len() as u32);
                    fans.push(Fan {
                        edge: group[0].0,
                        shared: false,
                        exits,
                    });
                }
            }
            place += 1;
        }
        Self {
            ids,
            listed,
            out,
            fans,
            by_ends: rule.is_some(),
        }
    }

    /// The nodes at `places`, sorted.
    pub(crate) fn named(&self, places: impl IntoIterator<Item = u32>) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = places
            .into_iter()
            .map(|place| self.ids[place as usize])
            .collect();
        nodes.sort();
        nodes
    }
}

/// Breadth-first distances over [`Fans`], reused from start to start.
#[cfg(feature = "analytics")]
pub(crate) struct Distances {
    /// The run that last reached each node.
    node_run: Vec<u32>,
    fan_run: Vec<u32>,
    run: u32,
    /// Nodes in the order the last start reached them, with their distance.
    pub(crate) reached: Vec<(u32, u32)>,
}

#[cfg(feature = "analytics")]
impl Distances {
    pub(crate) fn new(fans: &Fans) -> Self {
        Self {
            node_run: vec![0; fans.ids.len()],
            fan_run: vec![0; fans.fans.len()],
            run: 0,
            reached: Vec::new(),
        }
    }

    pub(crate) fn from(&mut self, fans: &Fans, start: u32) {
        self.run += 1;
        self.reached.clear();
        self.node_run[start as usize] = self.run;
        self.reached.push((start, 0));
        let mut next = 0;
        while let Some((node, distance)) = self.reached.get(next).copied() {
            next += 1;
            for fan in &fans.out[node as usize] {
                if std::mem::replace(&mut self.fan_run[*fan as usize], self.run) == self.run {
                    continue;
                }
                for exit in &fans.fans[*fan as usize].exits {
                    if self.node_run[*exit as usize] != self.run {
                        self.node_run[*exit as usize] = self.run;
                        self.reached.push((*exit, distance + 1));
                    }
                }
            }
        }
    }
}
