//! Center, periphery, constellations, modularity (R19).
//!
//! Communities are label propagation with id-ordered updates. A node keeps its
//! label on a tie. That keeps a path of five as one constellation and lets a
//! heavier edge pull a boundary node.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use infinite_db::ids::NodeId;

use crate::algo::fan::{Distances, Fans, NARROW};
use crate::cap::{Adjacency, Dir, Weights};
use crate::mono::Sealed;

/// Per-component center and periphery.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ComponentCenters {
    /// Component members, sorted.
    pub members: Vec<NodeId>,
    /// Minimum eccentricity.
    pub center: Vec<NodeId>,
    /// Maximum eccentricity.
    pub periphery: Vec<NodeId>,
}

/// Modularity of a partition. Undefined when the graph has no edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Modularity {
    /// No edges, or no nodes.
    Undefined,
    /// `num / den` in lowest terms. This is Q.
    Ratio {
        /// Signed numerator.
        num: i64,
        /// Positive denominator.
        den: u64,
    },
}

/// Center and periphery of each undirected component.
///
/// Exact. A walk from one node bounds the eccentricity of every other, so
/// most graphs need few walks. A graph where no node is more central than
/// another, such as a ring, still needs one walk per node.
pub fn center_periphery<G: Adjacency>(sealed: &Sealed<G>) -> Sealed<Vec<ComponentCenters>> {
    let graph = Fans::read(sealed.value(), Dir::Both);
    let mut walk = Distances::new(&graph);
    let mut seen = vec![false; graph.ids.len()];
    let mut rows = Vec::new();
    for start in 0..graph.listed as u32 {
        if seen[start as usize] {
            continue;
        }
        walk.from(&graph, start);
        let members: Vec<u32> = walk
            .reached
            .iter()
            .map(|(node, _)| *node)
            .filter(|node| !std::mem::replace(&mut seen[*node as usize], true))
            .collect();
        let bounds = eccentricities(&graph, &mut walk, &members);
        let min = bounds.iter().map(|(_, high)| *high).min().unwrap_or(0);
        let max = bounds.iter().map(|(low, _)| *low).max().unwrap_or(0);
        let at = |value: u32| {
            let nodes = members.iter().zip(&bounds);
            graph.named(
                nodes
                    .filter(|(_, bound)| **bound == (value, value))
                    .map(|(node, _)| *node),
            )
        };
        rows.push(ComponentCenters {
            center: at(min),
            periphery: at(max),
            members: graph.named(members.iter().copied()),
        });
    }
    rows.sort_by_key(|row| row.members[0]);
    sealed.map_ref(|_| rows)
}

/// Lower and upper bounds on the eccentricity of each member. They meet for
/// every member that has the least or the greatest.
fn eccentricities(graph: &Fans, walk: &mut Distances, members: &[u32]) -> Vec<(u32, u32)> {
    let mut place = vec![u32::MAX; graph.ids.len()];
    for (at, node) in members.iter().enumerate() {
        place[*node as usize] = at as u32;
    }
    // Members on exactly the same edges are one step apart and equally far
    // from all else, so one walk settles them all.
    let mut alike: HashMap<&[u32], Vec<usize>> = HashMap::new();
    if graph.by_ends {
        for (at, node) in members.iter().enumerate() {
            let edges = graph.out[*node as usize].as_slice();
            alike.entry(edges).or_default().push(at);
        }
    }
    let mut bounds = vec![(0u32, u32::MAX); members.len()];
    let mut farthest = true;
    loop {
        let least = bounds.iter().map(|(_, high)| *high).min().unwrap_or(0);
        let most = bounds.iter().map(|(low, _)| *low).max().unwrap_or(0);
        // A member matters while its bounds are apart and it may still be
        // in the center or in the periphery.
        let open = bounds
            .iter()
            .enumerate()
            .filter(|(_, (low, high))| low != high && (*low <= least || *high >= most));
        // By turns the member that may be farthest out and the one that may
        // be most central: the two tighten opposite bounds.
        let pick = if farthest {
            open.max_by_key(|(at, (_, high))| (*high, Reverse(*at)))
        } else {
            open.min_by_key(|(at, (low, _))| (*low, *at))
        };
        let Some((at, _)) = pick else {
            return bounds;
        };
        farthest = !farthest;
        walk.from(graph, members[at]);
        let reached = walk
            .reached
            .iter()
            .map(|(node, distance)| (place[*node as usize], *distance))
            .filter(|(at, _)| *at != u32::MAX);
        let far = reached.clone().map(|(_, distance)| distance).max();
        let far = far.unwrap_or(0);
        // Distances are the same both ways only where the ends alone decide.
        if graph.by_ends {
            for (at, distance) in reached {
                let (low, high) = &mut bounds[at as usize];
                *low = (*low).max(distance).max(far - distance);
                *high = (*high).min(far + distance);
            }
            for twin in &alike[graph.out[members[at] as usize].as_slice()] {
                bounds[*twin] = (far, far);
            }
        }
        bounds[at] = (far, far);
    }
}

/// Label-propagation communities. Each community is sorted. Communities are sorted by first id.
pub fn constellations<G: Adjacency + Weights>(sealed: &Sealed<G>) -> Sealed<Vec<Vec<NodeId>>> {
    let graph = sealed.value();
    let mut vote = Vote::new(graph);
    // Positions follow id order, so a lower position is a lower id.
    let nodes = 0..vote.graph.listed as u32;
    for _ in 0..nodes.len().max(1) {
        let mut changed = false;
        for node in nodes.clone() {
            if let Some(label) = vote.better_label(node) {
                vote.relabel(node, label);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    let mut groups: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for node in nodes {
        groups
            .entry(vote.label[node as usize])
            .or_default()
            .push(node);
    }
    let mut communities: Vec<Vec<NodeId>> = groups
        .into_values()
        .map(|group| vote.graph.named(group))
        .collect();
    communities.sort_by_key(|community| community[0]);
    sealed.map_ref(|_| communities)
}

/// How many nodes of one wide edge have each label.
#[derive(Default)]
struct Tally {
    count: HashMap<u32, u64>,
    /// Labels by count, most first, then lowest label first.
    ranked: BTreeSet<(Reverse<u64>, u32)>,
}

impl Tally {
    fn set(&mut self, label: u32, count: u64) {
        let before = if count == 0 {
            self.count.remove(&label)
        } else {
            self.count.insert(label, count)
        };
        if let Some(before) = before {
            self.ranked.remove(&(Reverse(before), label));
        }
        if count > 0 {
            self.ranked.insert((Reverse(count), label));
        }
    }

    fn of(&self, label: u32) -> u64 {
        self.count.get(&label).copied().unwrap_or(0)
    }
}

/// The state of label propagation. A wide edge keeps a count per label, so
/// that each of its nodes reads the leading labels and not every other node.
struct Vote {
    graph: Fans,
    weight: Vec<u64>,
    label: Vec<u32>,
    /// One per fan. `None` for a narrow edge, whose exits are read directly.
    tally: Vec<Option<Tally>>,
}

impl Vote {
    fn new<G: Adjacency + Weights>(graph: &G) -> Self {
        let mut fans = Fans::read(graph, Dir::Both);
        let listed = fans.listed as u32;
        for fan in &mut fans.fans {
            fan.exits.retain(|exit| *exit < listed);
        }
        let tally = fans.fans.iter().map(|fan| {
            (fan.shared && fan.exits.len() > NARROW).then(|| {
                let mut tally = Tally::default();
                for exit in &fan.exits {
                    tally.set(*exit, 1);
                }
                tally
            })
        });
        Self {
            weight: fans
                .fans
                .iter()
                .map(|fan| graph.weight_of(fan.edge).max(1))
                .collect(),
            label: (0..listed).collect(),
            tally: tally.collect(),
            graph: fans,
        }
    }

    /// The label with the most weight around `node`, lowest first among
    /// equals, if it outweighs the one `node` has.
    fn better_label(&self, node: u32) -> Option<u32> {
        let own = self.label[node as usize];
        let mut narrow: BTreeMap<u32, u64> = BTreeMap::new();
        let mut wide: Vec<(&Tally, u64)> = Vec::new();
        for fan in &self.graph.out[node as usize] {
            let weight = self.weight[*fan as usize];
            if let Some(tally) = &self.tally[*fan as usize] {
                wide.push((tally, weight));
                continue;
            }
            let fan = &self.graph.fans[*fan as usize];
            for exit in &fan.exits {
                if *exit != node || !fan.shared {
                    *narrow.entry(self.label[*exit as usize]).or_default() += weight;
                }
            }
        }
        let score = |label: u32| {
            let wide = wide.iter().map(|(tally, weight)| {
                // The edge counts `node` itself under its own label.
                (tally.of(label) - u64::from(label == own)) * weight
            });
            narrow.get(&label).copied().unwrap_or(0) + wide.sum::<u64>()
        };
        let mut best = (score(own), Reverse(own));
        let floor = best.0;
        for label in narrow.keys() {
            best = best.max((score(*label), Reverse(*label)));
        }
        // Read the wide edges' labels in step, most common first. A label not
        // read yet scores at most `rest`. It can equal `rest` only by coming
        // after every label just read, so it is higher than all of them.
        let mut ranks: Vec<_> = wide
            .iter()
            .map(|(tally, weight)| (tally.ranked.iter(), *weight))
            .collect();
        loop {
            let mut rest = 0;
            let mut highest = 0;
            for (rank, weight) in &mut ranks {
                if let Some((Reverse(count), label)) = rank.next() {
                    rest += count * *weight;
                    highest = highest.max(*label);
                    best = best.max((score(*label), Reverse(*label)));
                }
            }
            // `rest` is 0 once every list is at its end.
            if rest == 0 || best.0 > rest || (best.0 == rest && best.1.0 <= highest) {
                break;
            }
        }
        (best.0 > floor).then_some(best.1.0)
    }

    fn relabel(&mut self, node: u32, label: u32) {
        let before = std::mem::replace(&mut self.label[node as usize], label);
        for fan in &self.graph.out[node as usize] {
            if let Some(tally) = &mut self.tally[*fan as usize] {
                tally.set(before, tally.of(before) - 1);
                tally.set(label, tally.of(label) + 1);
            }
        }
    }
}

/// Communities from link weights. Heavier edges keep a boundary node.
pub fn weighted_constellations(
    graph: &Sealed<crate::claim_graph::ClaimGraph>,
) -> Sealed<Vec<Vec<NodeId>>> {
    constellations(graph)
}

/// Modularity of `partition`. Undefined when the graph has no edges.
pub fn modularity<G: Adjacency>(graph: &G, partition: &[Vec<NodeId>]) -> Modularity {
    let mut degree: BTreeMap<NodeId, u64> = BTreeMap::new();
    let mut edges: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
    for node in graph.nodes() {
        for next in graph.neighbours(node, Dir::Both) {
            if node < next {
                edges.insert((node, next));
            } else if next < node {
                edges.insert((next, node));
            }
            *degree.entry(node).or_default() += 1;
        }
    }
    let m = edges.len() as u64;
    if m == 0 {
        return Modularity::Undefined;
    }
    let twom = 2 * m;
    let mut num: i128 = 0;
    // Blocks may overlap, so a node can be in several.
    let mut blocks_of: BTreeMap<NodeId, Vec<usize>> = BTreeMap::new();
    let mut degree_sum = vec![0i128; partition.len()];
    for (at, block) in partition.iter().enumerate() {
        for node in block.iter().copied().collect::<BTreeSet<_>>() {
            blocks_of.entry(node).or_default().push(at);
            degree_sum[at] += i128::from(degree.get(&node).copied().unwrap_or(0));
        }
    }
    let mut internal = vec![0i128; partition.len()];
    for (left, right) in &edges {
        let (Some(left), Some(right)) = (blocks_of.get(left), blocks_of.get(right)) else {
            continue;
        };
        for block in left {
            if right.binary_search(block).is_ok() {
                internal[*block] += 2;
            }
        }
    }
    for (internal, degree_sum) in internal.into_iter().zip(degree_sum) {
        num += internal * i128::from(twom) - degree_sum * degree_sum;
    }
    let den = i128::from(twom) * i128::from(twom);
    let (num, den) = reduce(num, den);
    Modularity::Ratio {
        num: num as i64,
        den: den as u64,
    }
}

fn reduce(mut num: i128, mut den: i128) -> (i128, i128) {
    if den < 0 {
        num = -num;
        den = -den;
    }
    let mut a = num.abs();
    let mut b = den;
    while b != 0 {
        let next = a % b;
        a = b;
        b = next;
    }
    if a == 0 {
        return (0, 1);
    }
    (num / a, den / a)
}
