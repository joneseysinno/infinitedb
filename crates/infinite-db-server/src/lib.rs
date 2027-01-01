//! Keeps the shared copies of many databases.
//!
//! Each computer has its own database and works without the network.
//! `infinite-db-sync` sends its saves here and fetches everybody else's. The
//! server knows databases, logins and saves, and nothing about what is in
//! them: what a claim means, and who wins when two people changed the same
//! thing, is for the program.
//!
//! [`Server`] does the work and knows no network. [`http`] puts it on one.

mod control;
mod hosted;
pub mod http;
mod limits;
mod server;
mod web;

pub use hosted::Hosted;
pub use server::{Answer, Options, Refusal, Server, restore};
