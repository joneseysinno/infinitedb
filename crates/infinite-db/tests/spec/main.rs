//! Integration-test entry. The harness itself lives in `mod.rs`, which is the
//! path the 0.5 plan names.

#[path = "mod.rs"]
mod harness;

#[path = "physical_independence.rs"]
mod physical_independence;

#[path = "rebuild.rs"]
mod rebuild;

#[path = "core_port.rs"]
mod core_port;

#[path = "invariants.rs"]
mod invariants;

#[cfg(feature = "server")]
#[path = "core_server.rs"]
mod core_server;
