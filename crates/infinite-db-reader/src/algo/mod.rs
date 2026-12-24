//! Algorithms generic over capabilities.

pub mod components;
pub mod faces;
mod fan;
pub mod traverse;

#[cfg(feature = "analytics")]
pub mod analytics;
#[cfg(all(feature = "chart", feature = "place"))]
pub mod flow;
