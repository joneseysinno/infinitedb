//! Integration-test entry. The harness itself lives in `mod.rs`, which is the
//! path the 0.5 plan names.

#[path = "mod.rs"]
mod harness;

#[path = "physical_independence.rs"]
mod physical_independence;

#[path = "rebuild.rs"]
mod rebuild;
