//! Axis-type tags. Storage does not branch on these. Readers and chart specs do.

/// Measured axis: coordinates, time, loads, dimensions.
pub const AXIS_MEASURED: u32 = 1;
/// Structural axis: paths, grids, editions, taxonomies.
pub const AXIS_STRUCTURAL: u32 = 2;
/// Relational axis: one lane per endpoint structural key.
pub const AXIS_RELATIONAL: u32 = 3;
