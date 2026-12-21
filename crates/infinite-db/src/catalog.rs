//! Scope and chart catalog. Published with `ArcSwap`, replaced copy-on-write.
//! Chart specs are immutable once admitted (D-B5).

use std::collections::BTreeMap;
use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::ids::{NodeId, SpaceId};
use crate::kind_catalog::{KindCatalog, UnknownKindPolicy};

/// How compaction treats history. History is testimony and is never dropped
/// (D-050-36): `KeepAll` is the only policy. The enum is non-exhaustive so a
/// policy that moves blocks without dropping them (archival tiers) can join it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompactionPolicy {
    KeepAll,
}

/// One axis of a chart. Storage does not interpret the axis type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AxisSpec {
    pub max_bits: u16,
}

/// Lane count and widths. Immutable once admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChartSpec {
    pub axes: Vec<AxisSpec>,
}

impl ChartSpec {
    pub fn well_formed(&self) -> bool {
        !self.axes.is_empty() && self.axes.iter().all(|axis| axis.max_bits > 0)
    }

    pub fn lane_count(&self) -> usize {
        self.axes.len()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(self.axes.len() as u16).to_le_bytes());
        for axis in &self.axes {
            out.extend_from_slice(&axis.max_bits.to_le_bytes());
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 2 {
            return None;
        }
        let n = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        if bytes.len() != 2 + n * 2 {
            return None;
        }
        let mut axes = Vec::with_capacity(n);
        for i in 0..n {
            let at = 2 + i * 2;
            axes.push(AxisSpec {
                max_bits: u16::from_le_bytes([bytes[at], bytes[at + 1]]),
            });
        }
        Some(Self { axes })
    }
}

/// How claims in a scope take up its slots (D-050-44).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Allocation {
    /// Testimony: several sessions may speak about one id, and a collision
    /// is reported, not refused. The default.
    #[default]
    Shared,
    /// Allocation: an id is a slot. Once one session holds it live, a claim
    /// on it from another session is refused until the slot is buried.
    Exclusive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeEntry {
    pub scope_node: NodeId,
    pub compaction: CompactionPolicy,
    pub allocation: Allocation,
    pub error_scope: Option<SpaceId>,
    pub chart: Option<NodeId>,
}

/// Immutable picture a writer is allowed to see.
#[derive(Debug, Clone)]
pub struct CatalogSnapshot {
    pub scopes: BTreeMap<SpaceId, ScopeEntry>,
    pub charts: BTreeMap<NodeId, ChartSpec>,
    pub kinds: KindCatalog,
    /// Which spellings are system kinds in this database (D-050-61).
    pub kind_names: crate::kind::SystemKindNames,
}

impl Default for CatalogSnapshot {
    fn default() -> Self {
        Self {
            scopes: BTreeMap::new(),
            charts: BTreeMap::new(),
            kinds: KindCatalog::new(UnknownKindPolicy::AllowUnknown),
            kind_names: crate::kind::SystemKindNames::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogAdmitError {
    ChartImmutable(NodeId),
}

/// Writers load a snapshot. Publishers replace it. Readers do not take a lock.
pub struct ScopeCatalog {
    inner: ArcSwap<CatalogSnapshot>,
}

impl ScopeCatalog {
    pub fn new() -> Self {
        Self {
            inner: ArcSwap::from_pointee(CatalogSnapshot::default()),
        }
    }

    /// A catalog for a database whose system kinds are spelled `names`.
    pub fn with_kind_names(names: crate::kind::SystemKindNames) -> Self {
        Self {
            inner: ArcSwap::from_pointee(CatalogSnapshot {
                kind_names: names,
                ..CatalogSnapshot::default()
            }),
        }
    }

    pub fn snapshot(&self) -> Arc<CatalogSnapshot> {
        self.inner.load_full()
    }

    pub fn publish_scope(&self, id: SpaceId, entry: ScopeEntry) {
        self.inner.rcu(|current| {
            let mut next = CatalogSnapshot::clone(current);
            next.scopes.insert(id, entry.clone());
            next
        });
    }

    pub fn publish_kinds(&self, kinds: KindCatalog) {
        self.inner.rcu(|current| {
            let mut next = CatalogSnapshot::clone(current);
            next.kinds = kinds.clone();
            next
        });
    }

    /// Admit a chart. A second specification of the same node is rejected,
    /// including a specification that matches the first.
    pub fn admit_chart(&self, id: NodeId, spec: ChartSpec) -> Result<(), CatalogAdmitError> {
        loop {
            let current = self.inner.load_full();
            if current.charts.contains_key(&id) {
                return Err(CatalogAdmitError::ChartImmutable(id));
            }
            let mut next = CatalogSnapshot::clone(&current);
            next.charts.insert(id, spec.clone());
            let previous = self.inner.compare_and_swap(&current, Arc::new(next));
            if Arc::ptr_eq(&previous, &current) {
                return Ok(());
            }
        }
    }
}

impl Default for ScopeCatalog {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn a_respecified_chart_is_rejected() {
        let catalog = ScopeCatalog::new();
        let id = NodeId::from_raw(1);
        let spec = ChartSpec {
            axes: vec![AxisSpec { max_bits: 4 }],
        };
        catalog.admit_chart(id, spec.clone()).unwrap();
        assert_eq!(
            catalog.admit_chart(id, spec),
            Err(CatalogAdmitError::ChartImmutable(id))
        );
    }

    #[test]
    fn eight_readers_keep_loading_while_scopes_are_published() {
        let catalog = Arc::new(ScopeCatalog::new());
        let reads = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let catalog = Arc::clone(&catalog);
            let reads = Arc::clone(&reads);
            handles.push(thread::spawn(move || {
                let start = std::time::Instant::now();
                while start.elapsed() < Duration::from_millis(50) {
                    let _snap = catalog.snapshot();
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        for i in 0..200u64 {
            catalog.publish_scope(
                SpaceId(i),
                ScopeEntry {
                    scope_node: NodeId::from_raw(i as u128),
                    compaction: CompactionPolicy::KeepAll,
                    allocation: Allocation::Shared,
                    error_scope: None,
                    chart: None,
                },
            );
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert!(reads.load(Ordering::Relaxed) > 0);
        assert_eq!(catalog.snapshot().scopes.len(), 200);
    }
}
