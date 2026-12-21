//! Chart positions (R11).
//!
//! A place payload's vector key is the node's position in its container.
//! Nodes with no keyed place have no position.

use std::collections::BTreeMap;

use infinite_db::catalog::ChartSpec;
use infinite_db::claim::Claim;
use infinite_db::ids::NodeId;
use infinite_db::kind::{Polarity, SystemKind, SystemKindNames};
use infinite_db_vkey::codec;
use infinite_db_vkey::scalar::intersects_box;
use infinite_db_vkey::{BoxQuery, VectorKey};

use crate::cap::{Position, Positions};
use crate::claim_graph::endpoint_polarity;
use crate::mono::Sealed;
use crate::profile::Profile;
use crate::source::{Admitted, latest};

/// Positions read from `chart` and `place` claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChartView {
    charts: BTreeMap<NodeId, ChartSpec>,
    /// Child → placements (container, key), ordered by container id.
    placed: BTreeMap<NodeId, Vec<(NodeId, VectorKey)>>,
}

impl ChartView {
    /// Decode chart specs and place keys.
    pub fn from_claims(claims: &[Claim], profile: &Profile) -> Self {
        Self::from_claims_named(claims, profile, SystemKindNames::default())
    }

    /// [`Self::from_claims`] for a database whose system kinds are spelled
    /// `names` (`Database::system_kind_names`): only a system `chart` claim
    /// is read as a chart spec.
    pub fn from_claims_named(claims: &[Claim], profile: &Profile, names: SystemKindNames) -> Self {
        let mut charts = BTreeMap::new();
        for claim in latest(claims) {
            if !names.is(claim.kind().as_str(), SystemKind::Chart) {
                continue;
            }
            let Some(container) = claim.endpoints().first().map(|end| end.node()) else {
                continue;
            };
            if let Some(spec) = ChartSpec::decode(claim.payload()) {
                charts.insert(container, spec);
            }
        }
        let mut placed: BTreeMap<NodeId, Vec<(NodeId, VectorKey)>> = BTreeMap::new();
        for claim in crate::claim_graph::kind_claims_in(claims, &profile.containment_kind_list()) {
            let Some(key) = decode_place_key(claim.payload()) else {
                continue;
            };
            let Some(container) = tail(&claim, profile) else {
                continue;
            };
            let Some(child) = head(&claim, profile) else {
                continue;
            };
            placed.entry(child).or_default().push((container, key));
        }
        for rows in placed.values_mut() {
            rows.sort_by_key(|(container, _)| *container);
        }
        Self { charts, placed }
    }

    /// [`Self::from_claims`] sealed at the cut that admitted `claims`.
    pub fn from_admitted(admitted: &Admitted, profile: &Profile) -> Sealed<Self> {
        Sealed::new(
            Self::from_claims(admitted.claims(), profile),
            admitted.cut(),
        )
    }

    /// Containers that have a chart spec.
    pub fn charts(&self) -> Vec<NodeId> {
        self.charts.keys().copied().collect()
    }

    /// The key of `node` filed in `container`, if any.
    pub fn key_in(&self, node: NodeId, container: NodeId) -> Option<VectorKey> {
        self.placed
            .get(&node)?
            .iter()
            .find(|(at, _)| *at == container)
            .map(|(_, key)| key.clone())
    }

    /// Whether `container` has a chart spec.
    pub fn has_chart(&self, container: NodeId) -> bool {
        self.charts.contains_key(&container)
    }
}

impl Positions for ChartView {
    fn position(&self, node: NodeId) -> Option<Position> {
        let (container, key) = self.placed.get(&node)?.first()?;
        Some(Position {
            container: *container,
            key: key.clone(),
        })
    }

    fn cell(&self, container: NodeId, key: &VectorKey) -> Vec<NodeId> {
        let wanted = codec::encode(key);
        let mut nodes = Vec::new();
        for (node, rows) in &self.placed {
            if rows
                .iter()
                .any(|(at, placed)| *at == container && codec::encode(placed) == wanted)
            {
                nodes.push(*node);
            }
        }
        nodes.sort();
        nodes
    }

    fn boxed(&self, container: NodeId, region: &BoxQuery) -> Vec<NodeId> {
        let mut nodes = Vec::new();
        for (node, rows) in &self.placed {
            if rows
                .iter()
                .any(|(at, key)| *at == container && intersects_box(key, region))
            {
                nodes.push(*node);
            }
        }
        nodes.sort();
        nodes
    }
}

pub(crate) fn decode_place_key(payload: &[u8]) -> Option<VectorKey> {
    if payload.first().copied() == Some(1) && payload.len() > 3 {
        return codec::decode(&payload[3..]).ok();
    }
    codec::decode(payload).ok()
}

fn tail(claim: &Claim, profile: &Profile) -> Option<NodeId> {
    claim
        .endpoints()
        .iter()
        .find(|end| endpoint_polarity(claim.kind().as_str(), end, profile) == Polarity::Tail)
        .map(|end| end.node())
}

fn head(claim: &Claim, profile: &Profile) -> Option<NodeId> {
    claim
        .endpoints()
        .iter()
        .find(|end| endpoint_polarity(claim.kind().as_str(), end, profile) == Polarity::Head)
        .map(|end| end.node())
}
