//! Structure families. Each one is a view, not a subtype of another (D-R4).

#[cfg(feature = "bigraph")]
#[cfg_attr(docsrs, doc(cfg(feature = "bigraph")))]
pub mod bigraph;
#[cfg(feature = "chart")]
#[cfg_attr(docsrs, doc(cfg(feature = "chart")))]
pub mod chart;
pub mod graph;
#[cfg(feature = "higraph")]
#[cfg_attr(docsrs, doc(cfg(feature = "higraph")))]
pub mod higraph;
pub mod hyper;
#[cfg(feature = "place")]
#[cfg_attr(docsrs, doc(cfg(feature = "place")))]
pub mod place;
