//! Flow vectors grounded on chart positions (D-R14).
//!
//! Direction is the per-lane difference of the tail and head keys in the
//! lowest common chart-bearing container. `quantize_direction` matches
//! `infinite_db::reader_sdk` bit for bit. The id-subtraction example in the
//! core is a shape demo (INV-R-CORE-UNTOUCHED).

use std::collections::{BTreeMap, BTreeSet};

use infinite_db::SealedCut;
use infinite_db::ids::NodeId;
use infinite_db::kind::{Directionality, Polarity};
use infinite_db_vkey::key::Lane;

use crate::cap::Containment;
use crate::claim_graph::ClaimGraph;
use crate::family::chart::ChartView;
use crate::family::place::PlaceForest;
use crate::mono::Sealed;

/// Default bucket width. Same constant as the core reader SDK.
pub const DEFAULT_BITS_PER_AXIS: u32 = 3;

/// One directed edge's displacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowVector {
    /// Edge id.
    pub edge: NodeId,
    /// Head minus tail, one component per lane.
    pub delta: Vec<i32>,
    /// [`quantize_direction`] of `delta`.
    pub quantized: Vec<u32>,
}

/// One axis of `quantize_direction`. Copied from `reader_sdk::quantize_axis`.
pub fn quantize_axis(delta: i32, bits_per_axis: u32) -> u32 {
    let max_level = (1u32 << bits_per_axis).saturating_sub(1);
    if delta == 0 {
        return 0;
    }
    let sign = if delta > 0 { 1u32 } else { 0u32 };
    let mag = delta.unsigned_abs().min(max_level);
    1 + sign * (max_level + 1) + mag
}

/// Bucket every lane. Bit-compatible with the core helper.
pub fn quantize_direction(delta: &[i32], bits_per_axis: u32) -> Vec<u32> {
    delta
        .iter()
        .map(|component| quantize_axis(*component, bits_per_axis))
        .collect()
}

/// Directed edges that have positions in a common chart.
pub fn flow_vectors(
    links: &ClaimGraph,
    forest: &PlaceForest,
    chart: &ChartView,
    cut: &SealedCut,
) -> Sealed<Vec<FlowVector>> {
    let mut flows = Vec::new();
    for edge in links.edges() {
        if edge.claim.directionality() != Directionality::Directed || edge.claim.tombstone() {
            continue;
        }
        let Some(vector) = vector_of(edge.id, &edge.ends, forest, chart) else {
            continue;
        };
        flows.push(vector);
    }
    flows.sort_by_key(|flow| flow.edge);
    Sealed::new(flows, cut)
}

/// Group edge ids by quantized direction.
pub fn group_by_direction(flows: &[FlowVector]) -> BTreeMap<Vec<u32>, Vec<NodeId>> {
    let mut groups: BTreeMap<Vec<u32>, Vec<NodeId>> = BTreeMap::new();
    for flow in flows {
        groups
            .entry(flow.quantized.clone())
            .or_default()
            .push(flow.edge);
    }
    for group in groups.values_mut() {
        group.sort();
    }
    groups
}

/// Inclusive box on the raw delta.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectionBox {
    /// Low corner, one value per lane.
    pub min: Vec<i32>,
    /// High corner, one value per lane.
    pub max: Vec<i32>,
}

/// Edges whose delta leaves the box.
pub fn outside_box<'a>(flows: &'a [FlowVector], region: &DirectionBox) -> Vec<&'a FlowVector> {
    flows.iter().filter(|flow| !inside(flow, region)).collect()
}

fn inside(flow: &FlowVector, region: &DirectionBox) -> bool {
    if flow.delta.len() != region.min.len() || flow.delta.len() != region.max.len() {
        return false;
    }
    flow.delta
        .iter()
        .zip(region.min.iter().zip(region.max.iter()))
        .all(|(value, (low, high))| value >= low && value <= high)
}

fn vector_of(
    edge: NodeId,
    ends: &[crate::claim_graph::End],
    forest: &PlaceForest,
    chart: &ChartView,
) -> Option<FlowVector> {
    let tails: Vec<NodeId> = ends
        .iter()
        .filter(|end| end.polarity == Polarity::Tail)
        .map(|end| end.node)
        .collect();
    let heads: Vec<NodeId> = ends
        .iter()
        .filter(|end| end.polarity == Polarity::Head)
        .map(|end| end.node)
        .collect();
    let tail = *tails.first()?;
    let head = *heads.first()?;
    let container = common_chart(forest, chart, tail, head)?;
    let tail_key = chart.key_in(tail, container)?;
    let head_key = chart.key_in(head, container)?;
    if tail_key.lane_count() != head_key.lane_count() {
        return None;
    }
    let delta: Vec<i32> = tail_key
        .lanes
        .iter()
        .zip(head_key.lanes.iter())
        .map(|(from, to)| lane_coord(to) - lane_coord(from))
        .collect();
    let quantized = quantize_direction(&delta, DEFAULT_BITS_PER_AXIS);
    Some(FlowVector {
        edge,
        delta,
        quantized,
    })
}

fn common_chart(
    forest: &PlaceForest,
    chart: &ChartView,
    tail: NodeId,
    head: NodeId,
) -> Option<NodeId> {
    let crate::mono::Resolved::Known(Some(home)) = forest.lowest_common(&[tail, head]) else {
        return None;
    };
    let mut cursor = Some(home);
    let mut best: Option<(usize, NodeId)> = None;
    let mut guard = 0;
    while let Some(node) = cursor {
        if chart.has_chart(node)
            && chart.key_in(tail, node).is_some()
            && chart.key_in(head, node).is_some()
        {
            let depth = match forest.depth_of(node) {
                crate::mono::Resolved::Known(depth) => depth,
                _ => 0,
            };
            if best.map(|(have, _)| depth >= have).unwrap_or(true) {
                best = Some((depth, node));
            }
        }
        cursor = match forest.parent_of(node) {
            crate::mono::Resolved::Known(parent) => parent,
            _ => None,
        };
        guard += 1;
        if guard > 64 {
            break;
        }
    }
    best.map(|(_, node)| node)
}

fn lane_coord(lane: &Lane) -> i32 {
    let bits = u32::from(lane.len_bits.min(31));
    if bits == 0 {
        return 0;
    }
    let shift = 64 - bits;
    (lane.bits >> shift) as i32
}

/// Nodes with a flow, for the reopen test.
pub fn flow_edges(flows: &[FlowVector]) -> BTreeSet<NodeId> {
    flows.iter().map(|flow| flow.edge).collect()
}
