//! Capabilities a view can offer (D-R4).
//!
//! Algorithms ask for the traits they use. A family implements a set of them.
//! Nothing here inherits from another family.

use infinite_db::ids::NodeId;
use infinite_db::kind::Polarity;

use crate::claim_graph::End;
use crate::mono::Resolved;

/// The node set.
pub trait Nodes {
    /// Nodes in id order.
    fn nodes(&self) -> Vec<NodeId>;
    /// Whether `id` is in the node set.
    fn has_node(&self, id: NodeId) -> bool;
}

/// Edges incident to a node, and the endpoints of an edge.
pub trait Incidence: Nodes {
    /// Edge ids incident to `node`, in id order.
    fn incident_edges(&self, node: NodeId) -> &[NodeId];
    /// Endpoints of `edge`.
    fn endpoints_of(&self, edge: NodeId) -> &[End];
}

/// Which side of a directed edge a walk follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Dir {
    /// Heads reachable from this tail.
    Out,
    /// Tails that point at this head.
    In,
    /// Either side. Undirected edges use this.
    Both,
}

/// Neighbours derived from incidence.
///
/// `out_edges` names the edge, so [`crate::cap::Weights`] can price a step.
/// The default walks [`Incidence`] and keeps an edge when `dir` matches polarity.
pub trait Adjacency: Incidence {
    /// `(edge, next node)` pairs reached by leaving `node` in `dir`.
    fn out_edges(&self, node: NodeId, dir: Dir) -> Vec<(NodeId, NodeId)> {
        default_out_edges(self, node, dir)
    }

    /// The direction whose polarity rule [`Self::out_edges`] follows, when
    /// that rule is all there is to it: an edge leads from each incident
    /// node that may enter it to each other end it may be left through.
    ///
    /// Algorithms then read an edge once instead of once per end, so an edge
    /// over n nodes costs n and not n². `None`, the default, is always
    /// right: they ask [`Self::out_edges`] node by node.
    fn by_ends(&self, dir: Dir) -> Option<Dir> {
        let _ = dir;
        None
    }

    /// Neighbour nodes, sorted and unique.
    fn neighbours(&self, node: NodeId, dir: Dir) -> Vec<NodeId> {
        let mut next: Vec<NodeId> = self
            .out_edges(node, dir)
            .into_iter()
            .map(|(_, node)| node)
            .collect();
        next.sort();
        next.dedup();
        next
    }
}

pub(crate) fn default_out_edges<G: Incidence + ?Sized>(
    graph: &G,
    node: NodeId,
    dir: Dir,
) -> Vec<(NodeId, NodeId)> {
    let mut found = Vec::new();
    for edge in graph.incident_edges(node) {
        let ends = graph.endpoints_of(*edge);
        if !may_enter(dir, node, ends) {
            continue;
        }
        for end in ends {
            if end.node != node && may_exit(dir, end.polarity) {
                found.push((*edge, end.node));
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

/// Whether an end of polarity `end` can start a step in `dir`.
fn enters(dir: Dir, end: Polarity) -> bool {
    match dir {
        Dir::Both => true,
        Dir::Out => matches!(end, Polarity::Tail | Polarity::Neutral),
        Dir::In => matches!(end, Polarity::Head | Polarity::Neutral),
    }
}

/// Whether a step in `dir` can finish at an end of polarity `end`.
pub(crate) fn may_exit(dir: Dir, end: Polarity) -> bool {
    match dir {
        Dir::Both => true,
        Dir::Out => matches!(end, Polarity::Head | Polarity::Neutral),
        Dir::In => matches!(end, Polarity::Tail | Polarity::Neutral),
    }
}

/// Whether a step in `dir` can start at `node`, one of `ends`.
pub(crate) fn may_enter(dir: Dir, node: NodeId, ends: &[End]) -> bool {
    ends.iter()
        .any(|end| end.node == node && enters(dir, end.polarity))
}

/// Nodes that may enter an edge in `dir`, and nodes it leads to. Both sorted.
pub(crate) fn sides(dir: Dir, ends: &[End]) -> (Vec<NodeId>, Vec<NodeId>) {
    let side = |keep: &dyn Fn(Polarity) -> bool| {
        let mut nodes: Vec<NodeId> = ends
            .iter()
            .filter(|end| keep(end.polarity))
            .map(|end| end.node)
            .collect();
        nodes.sort();
        nodes.dedup();
        nodes
    };
    (
        side(&|end| enters(dir, end)),
        side(&|end| may_exit(dir, end)),
    )
}

/// Edge weight. Missing weights are 1.
pub trait Weights {
    /// Weight of `edge`, or 0 when the edge is absent.
    fn weight_of(&self, edge: NodeId) -> u64;
}

/// Place-forest parent and depth. Answers are resolved or reported (D-R8).
pub trait Containment {
    /// The single parent, or a conflict.
    fn parent_of(&self, node: NodeId) -> Resolved<Option<NodeId>>;
    /// Children that name `node` as a parent, sorted.
    fn children_of(&self, node: NodeId) -> Vec<NodeId>;
    /// Parent chain from the parent up to the root.
    fn ancestors_of(&self, node: NodeId) -> Resolved<Vec<NodeId>>;
    /// Hops to the root. A root is 0.
    fn depth_of(&self, node: NodeId) -> Resolved<usize>;
    /// Deepest node that contains every id in `nodes`.
    fn lowest_common(&self, nodes: &[NodeId]) -> Resolved<Option<NodeId>>;
    /// Lowest common container of an edge's endpoints.
    fn home_of(&self, edge: NodeId) -> Resolved<Option<NodeId>>;
}

/// Higraph enclosure. Reachability, not the place parent.
pub trait Enclosure {
    /// Nodes reachable from `blob` along place and member edges, excluding `blob`.
    fn enclosed(&self, blob: NodeId) -> Vec<NodeId>;
    /// Whether `blob` reaches `node`.
    fn encloses(&self, blob: NodeId, node: NodeId) -> bool;
}

/// Boundary and distributive endpoints.
pub trait Attachment {
    /// `(edge, role, node, mode)` rows for attachments on `node`.
    fn attachments(&self, node: NodeId) -> Vec<AttachmentRow>;
}

/// One tagged endpoint.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AttachmentRow {
    /// Edge that carries the tag.
    pub edge: NodeId,
    /// Endpoint role.
    pub role: String,
    /// Endpoint node.
    pub node: NodeId,
    /// Boundary or distributive.
    pub mode: AttachMode,
}

/// How an endpoint attaches to a blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum AttachMode {
    /// The endpoint is the boundary of the blob.
    Boundary,
    /// The endpoint stands for every enclosed member.
    Distributive,
}

/// Orthogonal regions.
pub trait Regions {
    /// Region id, then the member nodes, both sorted.
    fn regions(&self) -> Vec<(u64, Vec<NodeId>)>;
}

/// Named boundary attachments.
pub trait Ports {
    /// Ports whose endpoint node is the home container, named by role.
    fn ports(&self) -> Vec<PortRow>;
}

/// A port attachment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PortRow {
    /// Link edge.
    pub edge: NodeId,
    /// Role used as the port name.
    pub role: String,
    /// Container the port sits on.
    pub node: NodeId,
}

/// Sites and open names for composition.
pub trait Interface {
    /// Site node and its index.
    fn sites(&self) -> Vec<(NodeId, u64)>;
    /// Open name value and the endpoints that carry it.
    fn open_names(&self) -> Vec<(u64, Vec<NodeId>)>;
}

/// One endpoint as a capability sees it.
pub fn end_view(node: NodeId, role: &str, polarity: Polarity) -> End {
    End {
        node,
        role: role.to_string(),
        polarity,
        tags: Vec::new(),
    }
}

#[cfg(feature = "chart")]
pub use chart_cap::{Position, Positions};

#[cfg(feature = "chart")]
mod chart_cap {
    use super::*;
    use infinite_db_vkey::{BoxQuery, VectorKey};

    /// A node's key in one container's chart.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Position {
        /// Container the key is filed under.
        pub container: NodeId,
        /// Vector key from the place payload.
        pub key: VectorKey,
    }

    /// Chart positions.
    pub trait Positions {
        /// Key of `node`, if a place claim carried one.
        fn position(&self, node: NodeId) -> Option<Position>;
        /// Nodes whose key equals `key` in `container`.
        fn cell(&self, container: NodeId, key: &VectorKey) -> Vec<NodeId>;
        /// Nodes whose key meets `region` in `container`.
        fn boxed(&self, container: NodeId, region: &BoxQuery) -> Vec<NodeId>;
    }
}
