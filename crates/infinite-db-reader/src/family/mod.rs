//! Structure families. Each one is a view, not a subtype of another (D-R4).

#[cfg(feature = "bigraph")]
pub mod bigraph;
#[cfg(feature = "chart")]
pub mod chart;
#[cfg(feature = "graph")]
pub mod graph;
#[cfg(feature = "higraph")]
pub mod higraph;
#[cfg(feature = "hyper")]
pub mod hyper;
#[cfg(feature = "place")]
pub mod place;
