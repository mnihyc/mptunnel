//! Response-direction sender ownership.
//!
//! The service owns queued connection data. Scheduling ranks immutable live
//! path observations, and dispatch revalidates one exact identity before the
//! binding records connection flight and publishes a carrier command.

mod dispatch;
#[cfg(test)]
mod multipath;
mod owner;
mod prepared;
mod refusal;
mod scheduling;
mod service;
#[cfg(test)]
#[path = "response/tests_test_support.rs"]
pub(super) mod test_support;

use crate::model::path::CarrierPathKey;
use crate::protocol::Frame;
use crate::runtime::sender::RelaySendCause;
use crate::runtime::stream::response::ResponseStreamBinding;

pub(super) type ResponseOutputIdentity = (CarrierPathKey, u64);

/// One stable configured slot may own at most one current local publication
/// of the same Product range.
///
/// Native suppression deadlines and physical replacement do not transfer that
/// authority while the predecessor remains in Product scheduling membership.
/// Product DataACK releases the range; serialized membership removal transfers
/// publication authority to an attached successor.
pub(super) fn response_reinjection_avoid_outputs(
    binding: &ResponseStreamBinding,
    frame: &Frame,
    cause: RelaySendCause,
) -> Vec<ResponseOutputIdentity> {
    if cause.is_reinjection() {
        binding.reinjection_avoid_outputs_for_frame(frame)
    } else {
        Vec::new()
    }
}

pub(in crate::runtime) use owner::{SharedResponseProduct, WeakSharedResponseProduct};
pub(in crate::runtime) use prepared::{
    PreparedResponseSource, ResponsePreparedCommitError, ResponsePreparedSourceCommit,
    ResponseProductState, claim_prepared_response_data, notify_response_peers_if_targeted,
    publish_prepared_response_work,
};
pub(in crate::runtime) use service::ServerResponseSenderService;

// Diagnostic test bridge: preserve the real final response projection without
// exposing private scheduling internals in non-test builds.
#[cfg(test)]
pub(in crate::runtime) fn r3_completion_snapshot_for_test(
    target: &crate::runtime::stream::response::ResponseSenderPathTarget,
) -> crate::scheduler::PathSnapshot {
    scheduling::response_completion_snapshot(target)
}
