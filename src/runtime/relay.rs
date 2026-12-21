//! Product relay orchestration.
//!
//! Relay modules bridge local product I/O and sender/stream owners. They may
//! coordinate tasks, but carrier policy and exact-flight state live elsewhere.

mod client;
mod client_delivery;
pub(super) mod control;
mod diagnostics;
mod discovery;
pub(super) mod flow;
pub(super) mod io;
pub(super) mod lifecycle;
pub(super) mod open;
pub(super) mod remote;
mod server;
mod server_delivery;
mod service;

#[cfg(test)]
pub(super) use control::request_retained_frontier_candidate;
#[cfg(test)]
pub(super) use flow::*;
#[cfg(test)]
pub(super) use io::*;
pub(in crate::runtime) use server::{ServerReliableRelayContext, ServerReliableRelayService};
