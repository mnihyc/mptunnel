//! Product sender ownership.
//!
//! Request and response senders share bounded work queues and carrier-neutral
//! model vocabulary. Each direction owns its own state machine and dispatch
//! transaction; neither TCP nor QUIC owns product offsets.

mod queue;
mod request;
mod response;
mod work;
/// Within an eligible alternate tier, spend the second FIN on demonstrated
/// forward service when available. Peer ingress breaks ties within that tier.
fn terminal_alternate_preference(forward_qualified: bool, peer_ingress: bool) -> (bool, bool) {
    (!forward_qualified, !peer_ingress)
}

pub(in crate::runtime) use crate::runtime::path::prepared::PreparedOriginalClaim;
#[cfg(not(test))]
pub(in crate::runtime) use queue::{
    ReliableRelayQueuedWork, ReliableRelayQueuedWorkKind, ReliableRelaySenderQueue,
    reliable_relay_can_read_product_source, reliable_relay_sender_queue_limit,
    reliable_relay_sender_queue_read_budget,
};
#[cfg(not(test))]
pub(in crate::runtime) use request::{
    ClientQueuedDispatch, RelayRecvProgressSend, RequestPreparedSource, RequestProductState,
    RequestSenderService, SharedRequestProduct, WeakSharedRequestProduct,
    claim_prepared_request_data, notify_request_peers_if_targeted,
};
#[cfg(not(test))]
pub(in crate::runtime) use response::{
    PreparedResponseSource, ResponsePreparedCommitError, ResponsePreparedSourceCommit,
    ResponseProductState, ServerResponseSenderService, SharedResponseProduct,
    WeakSharedResponseProduct, claim_prepared_response_data, notify_response_peers_if_targeted,
    publish_prepared_response_work,
};
#[cfg(not(test))]
pub(in crate::runtime) use work::{
    CarrierEmitMode, RelaySendCause, ServerReinjectionOutputIdentity,
    sender_optional_reinjection_startup_floor_bytes,
    sender_reinjection_minimum_useful_attempt_bytes,
};

#[cfg(test)]
pub(super) use queue::*;
#[cfg(test)]
pub(super) use request::*;
#[cfg(test)]
pub(super) use response::*;
#[cfg(test)]
pub(super) use work::*;

#[cfg(test)]
pub(in crate::runtime) use response::r3_completion_snapshot_for_test;
